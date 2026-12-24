#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "rules/schema_evolution.hpp"

#include "core/transaction_program.hpp"
#include "core/openivm_constants.hpp"
#include "core/openivm_debug.hpp"
#include "core/parser_plan_helpers.hpp"
#include "core/parser_ddl.hpp"
#include "core/published_view.hpp"
#include "core/refresh_locks.hpp"
#include "core/refresh_metadata.hpp"
#include "core/sql_utils.hpp"
#include "rules/column_hider.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/enums/database_modification_type.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/list.hpp"
#include "duckdb/planner/bound_constraint.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/storage/table/update_state.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/meta_transaction.hpp"

#include <unordered_set>

namespace duckdb {

static bool NamesMatch(const string &left, const string &right) {
	auto lparts = SqlUtils::ParseQualifiedIdentifier(left);
	auto rparts = SqlUtils::ParseQualifiedIdentifier(right);
	for (idx_t i = 0; i < MinValue(lparts.size(), rparts.size()); i++) {
		const auto &l = lparts[lparts.size() - i - 1];
		const auto &r = rparts[rparts.size() - i - 1];
		if (!l.empty() && !r.empty() && !StringUtil::CIEquals(l, r)) {
			return false;
		}
	}
	return true;
}

// The changed columns of one view's metadata row, with their new values.
using MetadataUpdates = vector<pair<string, Value>>;

static void AddAlias(unordered_set<string> &aliases, const string &alias) {
	if (!alias.empty()) {
		aliases.insert(StringUtil::Lower(alias));
		aliases.insert(StringUtil::Lower(SqlUtils::LastIdentifierPart(alias)));
	}
}

static void AddLocalTableAliases(TableRef &ref, const string &table_name, unordered_set<string> &all_aliases,
                                 unordered_set<string> &target_aliases) {
	AddAlias(all_aliases, ref.alias.GetIdentifierName());
	if (ref.type == TableReferenceType::JOIN) {
		auto &join = ref.Cast<JoinRef>();
		AddLocalTableAliases(*join.left, table_name, all_aliases, target_aliases);
		AddLocalTableAliases(*join.right, table_name, all_aliases, target_aliases);
		return;
	}
	if (ref.type != TableReferenceType::BASE_TABLE) {
		return;
	}
	auto &base = ref.Cast<BaseTableRef>();
	AddAlias(all_aliases, base.Table().GetIdentifierName());
	if (!NamesMatch(base.GetQualifiedName().ToString(), table_name)) {
		return;
	}
	AddAlias(target_aliases, base.Table().GetIdentifierName());
	AddAlias(target_aliases, ref.alias.GetIdentifierName());
}

static bool ColumnRefTargetsTable(const ColumnRefExpression &ref, const unordered_set<string> &aliases,
                                  bool allow_unqualified) {
	if (ref.ColumnNames().size() == 1) {
		return allow_unqualified;
	}
	for (idx_t i = 0; i + 1 < ref.ColumnNames().size(); i++) {
		if (aliases.count(StringUtil::Lower(ref.ColumnNames()[i].GetIdentifierName()))) {
			return true;
		}
	}
	return false;
}

// A column rename on one source table, applied to the stored view SQL.
struct ColumnRename {
	const string &table_name;
	const string &old_name;
	const string &new_name;

	bool Matches(const string &source) const {
		return !source.empty() && NamesMatch(source, table_name);
	}

	bool RenameFields(const string &source, std::initializer_list<string *> fields) const {
		if (!Matches(source)) {
			return false;
		}
		bool changed = false;
		for (auto field : fields) {
			if (StringUtil::CIEquals(*field, old_name)) {
				*field = new_name;
				changed = true;
			}
		}
		return changed;
	}

	bool RewriteExpressions(const string &qualifier, std::initializer_list<string *> expressions,
	                        vector<string> *additional = nullptr) const {
		unordered_set<string> qualifiers;
		AddAlias(qualifiers, qualifier);
		bool changed = false;
		for (auto expr : expressions) {
			changed |= SqlUtils::RewriteColumnReferences(*expr, old_name, new_name, qualifiers, true);
		}
		if (additional) {
			for (auto &expr : *additional) {
				changed |= SqlUtils::RewriteColumnReferences(expr, old_name, new_name, qualifiers, true);
			}
		}
		return changed;
	}
};

static bool RewriteQueryNodeScoped(QueryNode &node, const ColumnRename &rename, unordered_set<string> targets) {
	bool changed = false;
	auto visit_query = [&](QueryNode &child) {
		changed |= RewriteQueryNodeScoped(child, rename, targets);
	};
	for (auto &kv : node.cte_map.map) {
		visit_query(*kv.second->query_node);
	}

	// Local aliases shadow inherited names. Only a local target permits unqualified references.
	unordered_set<string> local_targets;
	if (node.type == QueryNodeType::SELECT_NODE) {
		unordered_set<string> local;
		AddLocalTableAliases(*node.Cast<SelectNode>().from_table, rename.table_name, local, local_targets);
		for (auto &alias : local) {
			targets.erase(alias);
		}
		targets.insert(local_targets.begin(), local_targets.end());
	} else if (node.type == QueryNodeType::SET_OPERATION_NODE) {
		for (auto &child : node.Cast<SetOperationNode>().children) {
			visit_query(*child);
		}
	} else {
		throw NotImplementedException("Query node type not implemented for schema metadata rewrite");
	}

	auto rewrite = [&](ParsedExpression &expr) {
		SqlUtils::VisitSubqueries(expr, visit_query);
		ParsedExpressionIterator::VisitExpressionMutable<ColumnRefExpression>(expr, [&](ColumnRefExpression &ref) {
			if (!ref.ColumnNames().empty() &&
			    StringUtil::CIEquals(ref.ColumnNames().back().GetIdentifierName(), rename.old_name) &&
			    ColumnRefTargetsTable(ref, targets, !local_targets.empty())) {
				ref.ColumnNamesMutable().back() = Identifier(rename.new_name);
				changed = true;
			}
		});
	};
	SqlUtils::ForEachNodeExpression(node, rewrite);
	if (node.type == QueryNodeType::SELECT_NODE) {
		auto visit_table = [&](unique_ptr<TableRef> &ref) {
			if (ref->type == TableReferenceType::PIVOT) {
				for (auto &column : ref->Cast<PivotRef>().pivots) {
					for (auto &expr : column.pivot_expressions) {
						if (expr) {
							rewrite(*expr);
						}
					}
					for (auto &entry : column.entries) {
						if (entry.expr) {
							rewrite(*entry.expr);
						}
					}
				}
			} else if (ref->type == TableReferenceType::SHOW_REF && ref->Cast<ShowRef>().query) {
				visit_query(*ref->Cast<ShowRef>().query);
			} else if (ref->type == TableReferenceType::INVALID) {
				throw InternalException("Invalid table reference while rewriting materialized view schema metadata");
			}
		};
		SqlUtils::VisitFrom(node.Cast<SelectNode>().from_table, visit_table, rewrite, visit_query);
	}
	return changed;
}

static void PreserveTopLevelOutputAliases(SelectStatement &stmt, const vector<string> &output_columns) {
	if (!stmt.node || stmt.node->type != QueryNodeType::SELECT_NODE) {
		return;
	}
	auto &select = stmt.node->Cast<SelectNode>();
	if (select.select_list.size() != output_columns.size()) {
		return;
	}
	for (idx_t i = 0; i < output_columns.size(); i++) {
		select.select_list[i]->SetAlias(Identifier(output_columns[i]));
	}
}

// A dependency probe passes no `updates`.
static bool RewriteStoredViewQuery(ClientContext &context, RefreshMetadata &metadata, const string &view_name,
                                   const ColumnRename &rename, optional_ptr<MetadataUpdates> updates = nullptr) {
	auto rewrite = [&](const string &column, const string &sql) {
		if (sql.empty()) {
			return false;
		}
		Parser parser(SqlUtils::BuiltinParserOptions(context));
		parser.ParseQuery(sql);
		if (parser.statements.empty() || parser.statements[0]->type != StatementType::SELECT_STATEMENT) {
			throw CatalogException("Cannot rewrite materialized view '" + view_name +
			                       "' after column rename: stored query is not a SELECT");
		}
		auto &stmt = parser.statements[0]->Cast<SelectStatement>();
		bool changed = RewriteQueryNodeScoped(*stmt.node, rename, {});
		if (!changed) {
			return false;
		}
		if (!updates) {
			return true;
		}
		auto internal_location = metadata.GetInternalLocation(view_name);
		bool shared_storage = SharesNativePublicationStorage(context, internal_location.catalog_name,
		                                                     internal_location.schema_name, view_name);
		auto &data = SqlUtils::GetTable(context, internal_location.catalog_name, internal_location.schema_name,
		                                shared_storage ? PublishedViewName(view_name)
		                                               : IncrementalTableNames::DataTableName(view_name));
		vector<string> output_columns;
		for (auto &column : data.GetColumns().Physical()) {
			if (shared_storage && column.Name().GetIdentifierName() == openivm::PUBLISHED_ORDINAL_COL) {
				continue;
			}
			output_columns.push_back(column.Name().GetIdentifierName());
		}
		PreserveTopLevelOutputAliases(stmt, output_columns);
		updates->emplace_back(column, stmt.ToString());
		return true;
	};
	bool changed = rewrite("sql_string", metadata.GetViewQuery(view_name));
	return rewrite("group_recompute_affected_query", metadata.GetGroupRecomputeAffectedQuery(view_name)) || changed;
}

// A dependency probe uses the same source matching and expression walk as a rename,
// but stops at the first match without writing to the catalog.
static bool VisitAuxMetadata(RefreshMetadata &metadata, const string &view, const ColumnRename &rename,
                             optional_ptr<MetadataUpdates> updates = nullptr) {
	bool updated = false;
	RefreshMetadata::DistinctAuxMeta distinct;
	if (metadata.GetDistinctAuxMeta(view, distinct) && rename.Matches(distinct.source)) {
		if (distinct.source_exprs.size() != distinct.cols.size()) {
			distinct.source_exprs = distinct.cols;
		}
		if (rename.RewriteExpressions(distinct.source, {&distinct.filter}, &distinct.source_exprs)) {
			if (!updates) {
				return true;
			}
			updated = true;
			updates->emplace_back("distinct_aux_meta_json", RefreshMetadata::DistinctAuxMetaToJson(distinct));
		}
	}
	RefreshMetadata::FilteredGroupCountAuxMeta filtered;
	if (metadata.GetFilteredGroupCountAuxMeta(view, filtered) && rename.Matches(filtered.source)) {
		if (!updates && (StringUtil::CIEquals(filtered.group_col, rename.old_name) ||
		                 StringUtil::CIEquals(filtered.sum_col, rename.old_name))) {
			return true;
		}
		if (filtered.source_group_expr.empty()) {
			filtered.source_group_expr = filtered.group_col;
		}
		if (filtered.source_sum_expr.empty()) {
			filtered.source_sum_expr = filtered.sum_col;
		}
		if (rename.RewriteExpressions(filtered.source,
		                              {&filtered.source_group_expr, &filtered.source_sum_expr, &filtered.filter})) {
			if (!updates) {
				return true;
			}
			updated = true;
			updates->emplace_back("aggregate_decomposition_json", RefreshMetadata::ToJson(filtered));
		}
	}
	RefreshMetadata::SemiAntiAuxMeta semi;
	if (metadata.GetSemiAntiAuxMeta(view, semi)) {
		bool changed = false;
		if (rename.Matches(semi.left_table)) {
			const auto &left = semi.left_alias.empty() ? semi.left_table : semi.left_alias;
			changed = rename.RewriteExpressions(left, {&semi.post_filter}, &semi.left_exprs);
			// The predicate reads stable left-side state names. Only check them during a dependency probe.
			if (!updates && rename.RewriteExpressions(left, {&semi.predicate})) {
				return true;
			}
		}
		if (rename.Matches(semi.right_table)) {
			changed |= rename.RewriteExpressions(semi.right_alias.empty() ? semi.right_table : semi.right_alias,
			                                     {&semi.predicate, &semi.right_filter, &semi.null_aware_right_expr});
		}
		if (changed) {
			if (!updates) {
				return true;
			}
			updated = true;
			updates->emplace_back("semi_anti_aux_meta_json", RefreshMetadata::ToJson(semi));
		}
	}

	vector<string> entries;
	bool changed = false;
	RefreshMetadata::WindowPartitionLineage window;
	if (metadata.GetWindowPartitionLineage(view, window)) {
		for (auto &op : window.ops) {
			changed |= rename.RenameFields(op.source, {&op.source_col, &op.order_col});
			if (op.kind == WindowLineageKind::LOOKUP) {
				changed |= rename.RenameFields(op.lookup, {&op.lookup_col, &op.lookup_out});
			}
		}
		if (!updates && changed) {
			return true;
		}
		if (updates) {
			entries.push_back(RefreshMetadata::WindowPartitionLineageToJson(window));
		}
	}
	RefreshMetadata::ProjectionKeyLineage projection;
	if (metadata.GetProjectionKeyLineage(view, projection)) {
		changed |= rename.RenameFields(projection.key_source, {&projection.key_col});
		for (auto &arm : projection.arms) {
			changed |= rename.RenameFields(arm.source, {&arm.source_col});
			for (auto &step : arm.steps) {
				changed |= rename.RenameFields(step.table, {&step.lookup_col, &step.lookup_out});
			}
		}
		if (updates) {
			entries.push_back(RefreshMetadata::ProjectionKeyLineageToJson(projection));
		}
	}
	if (updates && changed) {
		updates->emplace_back("lineage_json", BuildRefreshLineageJson(entries));
	}
	return updated || changed;
}

static void RewriteWindowGroupColumnSources(RefreshMetadata &metadata, const string &view_name, const string &old_name,
                                            const string &new_name, MetadataUpdates &updates) {
	optional<bool> requires_result_diff;
	bool recovered = false;
	auto group_columns = metadata.GetWindowPartitionColumns(view_name, &requires_result_diff, &recovered);
	bool changed = false;
	for (auto &token : group_columns) {
		auto spec = RefreshMetadata::ParseWindowColumn(token);
		if (StringUtil::CIEquals(spec.second, old_name)) {
			changed = true;
			bool tagged = RefreshMetadata::IsTaggedWindowColumn(token) || spec.second.find('=') != string::npos;
			token = RefreshMetadata::SerializeWindowColumn(spec.first, new_name, tagged);
		}
	}
	if (changed) {
		auto creation_collation = metadata.GetWindowCreationCollation(view_name);
		updates.emplace_back("group_columns", RefreshMetadata::SerializeWindowColumns(
		                                          group_columns, requires_result_diff, recovered, creation_collation));
	}
}

// Reads each dependent view's metadata, in its own location, through the caller's transaction.
static void
ForEachDependentView(ClientContext &context, const string &source_catalog, const string &source_schema,
                     const string &table_name,
                     const std::function<bool(RefreshMetadata &, const MetadataLocation &, const string &)> &visit) {
	Connection con(*context.db);
	TransactionalMVLockState::ShareMutationOwner(context, *con.context);
	RefreshMetadata::ReadThroughTransaction(context, con);
	RefreshMetadata metadata(con);
	for (auto &view : metadata.FindDependents({SqlUtils::DeltaName(table_name)}, source_catalog, source_schema)) {
		RefreshMetadata::UseLocation(con, view.first);
		if (!visit(metadata, view.first, view.second)) {
			return;
		}
	}
}

string FirstMVReferencingColumn(ClientContext &context, const string &source_catalog, const string &source_schema,
                                const string &table_name, const string &col_name) {
	auto qualified_source = SqlUtils::FullName(source_catalog, source_schema, table_name);
	ColumnRename probe {qualified_source, col_name, col_name};
	string referencing;
	ForEachDependentView(
	    context, source_catalog, source_schema, table_name,
	    [&](RefreshMetadata &metadata, const MetadataLocation &, const string &view) {
		    if (!RewriteStoredViewQuery(context, metadata, view, probe) && !VisitAuxMetadata(metadata, view, probe)) {
			    return true;
		    }
		    // Report the name the user created, not the internal storage key.
		    auto schema = metadata.GetStoredViewLocation(view).schema_name;
		    referencing = (schema.empty() ? string("main") : schema) + "." + metadata.GetViewSQLName(view);
		    return false;
	    });
	return referencing;
}

// These metadata fields are unindexed, nullable strings. Update them through
// the caller's storage transaction, including rows/tables created earlier in BEGIN.
// Running SQL on a helper would neither see those rows nor roll back with ALTER.
static void UpdateCallerViewMetadata(ClientContext &context, const MetadataLocation &location, const string &view_name,
                                     const MetadataUpdates &updates) {
	auto &entry = SqlUtils::GetTable(context, location.catalog, location.schema, openivm::VIEWS_TABLE);
	MetaTransaction::Get(context).ModifyDatabase(entry.catalog.GetAttached(), DatabaseModificationType::UPDATE_DATA);
	vector<PhysicalIndex> columns;
	vector<LogicalType> types;
	for (auto &update : updates) {
		auto &column = entry.GetColumn(Identifier(update.first));
		D_ASSERT(column.Type() == LogicalType::VARCHAR && update.first != "view_name");
		columns.push_back(column.Physical());
		types.push_back(column.Type());
	}
	auto &storage = entry.GetStorage();
	auto &transaction = DuckTransaction::Get(context, entry.catalog);
	TableScanState scan;
	storage.InitializeScan(
	    context, transaction, scan,
	    {StorageIndex(entry.GetColumn("view_name").StorageOid()), StorageIndex(COLUMN_IDENTIFIER_ROW_ID)});
	DataChunk rows;
	rows.Initialize(Allocator::Get(context), {LogicalType::VARCHAR, LogicalType::ROW_TYPE});
	while (true) {
		rows.Reset();
		storage.Scan(transaction, rows, scan);
		if (rows.size() == 0) {
			throw CatalogException("Cannot update caller-visible metadata for materialized view '%s'", view_name);
		}
		for (idx_t row = 0; row < rows.size(); row++) {
			if (rows.GetValue(0, row).ToString() != view_name) {
				continue;
			}
			Vector row_ids(LogicalType::ROW_TYPE);
			row_ids.SetValue(0, rows.GetValue(1, row));
			DataChunk values;
			values.Initialize(Allocator::Get(context), types);
			values.SetCardinalityUnsafe(1);
			for (idx_t col = 0; col < updates.size(); col++) {
				values.data[col].SetValue(0, updates[col].second);
			}
			vector<unique_ptr<BoundConstraint>> constraints;
			auto state = storage.InitializeUpdate(entry, context, constraints);
			storage.Update(*state, context, entry.Cast<DuckTableEntry>(), row_ids, columns, values);
			return;
		}
	}
}

static string UpdateViewSQL(const MetadataLocation &location, const string &view_name, const MetadataUpdates &updates) {
	return "UPDATE " + location.Table(openivm::VIEWS_TABLE) + " SET " +
	       StringUtil::Join(updates, updates.size(), ", ",
	                        [](const pair<string, Value> &update) {
		                        return SqlUtils::QuoteIdentifier(update.first) + " = " + update.second.ToSQLString();
	                        }) +
	       " WHERE " + RefreshMetadata::ViewKeyPredicate(view_name);
}

// DuckDB cannot write two databases in one transaction, so an autocommit rename commits the metadata of a view
// registered in another database before the ALTER. This restores it when the ALTER does not commit.
class RenamedMetadataUndo : public ClientContextState {
public:
	static RenamedMetadataUndo &Get(ClientContext &context) {
		auto state = context.registered_state->GetOrCreate<RenamedMetadataUndo>("openivm_renamed_metadata_undo");
		if (!state->mutation_guard) {
			state->mutation_guard = make_uniq<MutationLockGuard>(context);
		}
		return *state;
	}

	void Add(string sql) {
		statements.push_back(std::move(sql));
	}

	void TransactionCommit(MetaTransaction &transaction, ClientContext &context) override {
		Clear();
	}

	void TransactionRollback(MetaTransaction &transaction, ClientContext &context) override {
		OPENIVM_DEBUG_PRINT("[SCHEMA EVOLUTION] Restoring metadata of %zu views\n", statements.size());
		// Transaction callbacks must always release the mutation gate.
		try {
			Connection con(*context.db);
			TransactionalMVLockState::ShareMutationOwner(context, *con.context);
			for (auto &sql : statements) {
				SqlUtils::QueryOrThrow(con, sql, "%s");
			}
		} catch (std::exception &ex) {
			Printer::Print("OpenIVM could not restore materialized view metadata after a rolled-back DDL statement: " +
			               ErrorData(ex).Message());
		}
		Clear();
	}

private:
	void Clear() {
		statements.clear();
		mutation_guard.reset();
	}

	vector<string> statements;
	unique_ptr<MutationLockGuard> mutation_guard;
};

void RenameColumnInDependentViews(ClientContext &context, const string &source_catalog, const string &source_schema,
                                  const string &table_name, const string &old_name, const string &new_name) {
	struct RenamedView {
		MetadataLocation location;
		string view_name;
		MetadataUpdates updates;
	};
	auto qualified_source = SqlUtils::FullName(source_catalog, source_schema, table_name);
	ColumnRename rename {qualified_source, old_name, new_name};
	vector<RenamedView> renamed;
	ForEachDependentView(context, source_catalog, source_schema, table_name,
	                     [&](RefreshMetadata &metadata, const MetadataLocation &location, const string &view) {
		                     MetadataLocator::RequireWritable(location, "rename source column");
		                     MetadataLocator::RejectExplicitTransaction(context, location, source_catalog,
		                                                                "ALTER TABLE RENAME COLUMN");
		                     if (!OwnsTransaction(context) && !StringUtil::CIEquals(location.catalog, source_catalog)) {
			                     throw CatalogException(
			                         "Cannot run ALTER TABLE RENAME COLUMN inside an explicit transaction: dependent "
			                         "materialized view '%s' is registered in database '%s'; a single transaction can "
			                         "only write to a single attached database. Run it in autocommit mode",
			                         RefreshMetadata::KeyDisplayName(view), location.catalog);
		                     }
		                     MetadataUpdates updates;
		                     RewriteStoredViewQuery(context, metadata, view, rename, updates);
		                     VisitAuxMetadata(metadata, view, rename, updates);
		                     if (metadata.GetViewType(view) == RefreshType::WINDOW_PARTITION) {
			                     RewriteWindowGroupColumnSources(metadata, view, old_name, new_name, updates);
		                     }
		                     if (!updates.empty()) {
			                     renamed.push_back({location, view, std::move(updates)});
		                     }
		                     return true;
	                     });
	Connection con(*context.db);
	TransactionalMVLockState::ShareMutationOwner(context, *con.context);
	for (auto &view : renamed) {
		if (StringUtil::CIEquals(view.location.catalog, source_catalog)) {
			UpdateCallerViewMetadata(context, view.location, view.view_name, view.updates);
			continue;
		}
		MetadataRead read {openivm::VIEWS_TABLE, {}, {{"view_name", view.view_name}}, "", view.location};
		for (auto &update : view.updates) {
			read.columns.push_back(update.first);
		}
		auto before = ReadMetadata(con, read);
		if (before.error.HasError() || before.rows.empty()) {
			throw CatalogException("Cannot read the metadata of materialized view '%s' before a column rename",
			                       RefreshMetadata::KeyDisplayName(view.view_name));
		}
		MetadataUpdates restored;
		for (idx_t i = 0; i < view.updates.size(); i++) {
			restored.emplace_back(view.updates[i].first, before.rows[0][i]);
		}
		RenamedMetadataUndo::Get(context).Add(UpdateViewSQL(view.location, view.view_name, restored));
		SqlUtils::QueryOrThrow(con, UpdateViewSQL(view.location, view.view_name, view.updates),
		                       "Cannot persist renamed materialized view metadata: %s");
	}
}

} // namespace duckdb
