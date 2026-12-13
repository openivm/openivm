#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "rules/schema_evolution.hpp"

#include "core/openivm_constants.hpp"
#include "core/openivm_debug.hpp"
#include "core/parser_plan_helpers.hpp"
#include "core/parser_ddl.hpp"
#include "core/published_view.hpp"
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

struct DependentView {
	string name;
	string catalog_name;
	string schema_name;
};

static vector<DependentView> GetDependentViews(Connection &con, const string &delta_name, const string &source_catalog,
                                               const string &source_schema) {
	vector<DependentView> views;
	auto result =
	    con.Query("SELECT DISTINCT view_name FROM " + string(openivm::DELTA_TABLES_TABLE) + " WHERE " +
	              RefreshMetadata::SourcePredicate(delta_name, source_catalog, source_schema) + " ORDER BY 1");
	if (result->HasError()) {
		return views;
	}
	RefreshMetadata metadata(con);
	for (idx_t i = 0; i < result->RowCount(); i++) {
		auto name = result->Collection().GetValue(0, i).ToString();
		auto location = metadata.GetStoredViewLocation(name);
		views.push_back({std::move(name), std::move(location.catalog_name), std::move(location.schema_name)});
	}
	return views;
}

static void UpdateViewMetadataValue(Connection &con, const string &view_name, const string &column_name,
                                    const string &value) {
	auto result =
	    con.Query("UPDATE " + string(openivm::VIEWS_TABLE) + " SET " + column_name + " = '" +
	              SqlUtils::EscapeValue(value) + "' WHERE view_name = '" + SqlUtils::EscapeValue(view_name) + "'");
	if (result->HasError()) {
		throw CatalogException("Cannot update metadata for materialized view '" + view_name +
		                       "': " + result->GetError());
	}
}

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
	auto source_name = SqlUtils::QuoteIdentifier(base.Table().GetIdentifierName());
	if (!base.GetQualifiedName().Schema().GetIdentifierName().empty()) {
		source_name =
		    SqlUtils::QuoteIdentifier(base.GetQualifiedName().Schema().GetIdentifierName()) + "." + source_name;
	}
	if (!base.GetQualifiedName().Catalog().GetIdentifierName().empty()) {
		source_name =
		    SqlUtils::QuoteIdentifier(base.GetQualifiedName().Catalog().GetIdentifierName()) + "." + source_name;
	}
	if (!NamesMatch(source_name, table_name)) {
		return;
	}
	AddAlias(target_aliases, base.Table().GetIdentifierName());
	AddAlias(target_aliases, ref.alias.GetIdentifierName());
}

static unordered_set<string> ApplyLocalAliases(const unordered_set<string> &inherited_target_aliases,
                                               const unordered_set<string> &local_aliases,
                                               const unordered_set<string> &local_target_aliases) {
	auto visible = inherited_target_aliases;
	for (auto &alias : local_aliases) {
		if (!local_target_aliases.count(alias)) {
			visible.erase(alias);
		}
	}
	for (auto &alias : local_target_aliases) {
		visible.insert(alias);
	}
	return visible;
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
};

static bool RewriteQueryNodeScoped(QueryNode &node, const ColumnRename &rename,
                                   const unordered_set<string> &inherited_target_aliases);

static bool RewriteExpressionScoped(unique_ptr<ParsedExpression> &expr, const ColumnRename &rename,
                                    const unordered_set<string> &target_aliases, bool allow_unqualified) {
	if (!expr) {
		return false;
	}
	bool changed = false;
	ParsedExpressionIterator::VisitExpressionMutable<SubqueryExpression>(*expr, [&](SubqueryExpression &subquery) {
		if (subquery.Subquery() && subquery.Subquery()->node) {
			changed |= RewriteQueryNodeScoped(*subquery.Subquery()->node, rename, target_aliases);
		}
	});
	ParsedExpressionIterator::VisitExpressionMutable<ColumnRefExpression>(*expr, [&](ColumnRefExpression &ref) {
		if (!ref.ColumnNames().empty() &&
		    StringUtil::CIEquals(ref.ColumnNames().back().GetIdentifierName(), rename.old_name) &&
		    ColumnRefTargetsTable(ref, target_aliases, allow_unqualified)) {
			ref.ColumnNamesMutable().back() = Identifier(rename.new_name);
			changed = true;
		}
	});
	return changed;
}

static bool RewriteTableRefScoped(TableRef &ref, const ColumnRename &rename,
                                  const unordered_set<string> &target_aliases, bool allow_unqualified) {
	bool changed = false;
	auto rewrite_expression = [&](unique_ptr<ParsedExpression> &expr) {
		changed |= RewriteExpressionScoped(expr, rename, target_aliases, allow_unqualified);
	};
	switch (ref.type) {
	case TableReferenceType::EXPRESSION_LIST: {
		auto &el_ref = ref.Cast<ExpressionListRef>();
		for (auto &row : el_ref.values) {
			for (auto &expr : row) {
				rewrite_expression(expr);
			}
		}
		break;
	}
	case TableReferenceType::JOIN: {
		auto &join = ref.Cast<JoinRef>();
		changed |= RewriteTableRefScoped(*join.left, rename, target_aliases, allow_unqualified);
		changed |= RewriteTableRefScoped(*join.right, rename, target_aliases, allow_unqualified);
		rewrite_expression(join.condition);
		break;
	}
	case TableReferenceType::PIVOT: {
		auto &pivot = ref.Cast<PivotRef>();
		changed |= RewriteTableRefScoped(*pivot.source, rename, target_aliases, allow_unqualified);
		for (auto &aggr : pivot.aggregates) {
			rewrite_expression(aggr);
		}
		for (auto &pivot_col : pivot.pivots) {
			for (auto &expr : pivot_col.pivot_expressions) {
				rewrite_expression(expr);
			}
			for (auto &entry : pivot_col.entries) {
				rewrite_expression(entry.expr);
			}
		}
		break;
	}
	case TableReferenceType::SUBQUERY: {
		auto &subquery = ref.Cast<SubqueryRef>();
		if (subquery.subquery && subquery.subquery->node) {
			changed |= RewriteQueryNodeScoped(*subquery.subquery->node, rename, target_aliases);
		}
		break;
	}
	case TableReferenceType::TABLE_FUNCTION: {
		auto &tf_ref = ref.Cast<TableFunctionRef>();
		rewrite_expression(tf_ref.function);
		if (tf_ref.subquery && tf_ref.subquery->node) {
			changed |= RewriteQueryNodeScoped(*tf_ref.subquery->node, rename, target_aliases);
		}
		break;
	}
	case TableReferenceType::SHOW_REF: {
		auto &show = ref.Cast<ShowRef>();
		if (show.query) {
			changed |= RewriteQueryNodeScoped(*show.query, rename, target_aliases);
		}
		break;
	}
	case TableReferenceType::BASE_TABLE:
	case TableReferenceType::EMPTY_FROM:
	case TableReferenceType::COLUMN_DATA:
	case TableReferenceType::DELIM_GET:
	case TableReferenceType::CTE:
	case TableReferenceType::BOUND_TABLE_REF:
		break;
	case TableReferenceType::INVALID:
		throw InternalException("Invalid table reference while rewriting materialized view schema metadata");
	}
	return changed;
}

static bool RewriteQueryModifiersScoped(QueryNode &node, const ColumnRename &rename,
                                        const unordered_set<string> &target_aliases, bool allow_unqualified) {
	bool changed = false;
	ParsedExpressionIterator::EnumerateQueryNodeModifiers(node, [&](unique_ptr<ParsedExpression> &expr) {
		changed |= RewriteExpressionScoped(expr, rename, target_aliases, allow_unqualified);
	});
	return changed;
}

static bool RewriteQueryNodeScoped(QueryNode &node, const ColumnRename &rename,
                                   const unordered_set<string> &inherited_target_aliases) {
	bool changed = false;
	for (auto &kv : node.cte_map.map) {
		changed |= RewriteQueryNodeScoped(*kv.second->query_node, rename, inherited_target_aliases);
	}
	switch (node.type) {
	case QueryNodeType::SELECT_NODE: {
		auto &select = node.Cast<SelectNode>();
		unordered_set<string> local_aliases;
		unordered_set<string> local_target_aliases;
		AddLocalTableAliases(*select.from_table, rename.table_name, local_aliases, local_target_aliases);
		auto target_aliases = ApplyLocalAliases(inherited_target_aliases, local_aliases, local_target_aliases);
		bool allow_unqualified = !local_target_aliases.empty();
		auto rewrite_expression = [&](unique_ptr<ParsedExpression> &expr) {
			changed |= RewriteExpressionScoped(expr, rename, target_aliases, allow_unqualified);
		};
		for (auto &expr : select.select_list) {
			rewrite_expression(expr);
		}
		for (auto &expr : select.groups.group_expressions) {
			rewrite_expression(expr);
		}
		rewrite_expression(select.where_clause);
		rewrite_expression(select.having);
		rewrite_expression(select.qualify);
		changed |= RewriteTableRefScoped(*select.from_table, rename, target_aliases, allow_unqualified);
		changed |= RewriteQueryModifiersScoped(node, rename, target_aliases, allow_unqualified);
		break;
	}
	case QueryNodeType::SET_OPERATION_NODE: {
		auto &setop = node.Cast<SetOperationNode>();
		for (auto &child : setop.children) {
			changed |= RewriteQueryNodeScoped(*child, rename, inherited_target_aliases);
		}
		changed |= RewriteQueryModifiersScoped(node, rename, inherited_target_aliases, false);
		break;
	}
	default:
		throw NotImplementedException("Query node type not implemented for schema metadata rewrite");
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

static bool RewriteStoredViewQuery(ClientContext &context, Connection &con, RefreshMetadata &metadata,
                                   const string &view_name, const string &table_name, const string &old_name,
                                   const string &new_name, bool persist) {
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
		bool changed =
		    RewriteQueryNodeScoped(*stmt.node, ColumnRename {table_name, old_name, new_name}, unordered_set<string>());
		if (!changed) {
			return false;
		}
		if (!persist) {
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
		string rewritten = stmt.ToString();
		UpdateViewMetadataValue(con, view_name, column, rewritten);
		return true;
	};
	bool changed = rewrite("sql_string", metadata.GetViewQuery(view_name));
	return rewrite("group_recompute_affected_query", metadata.GetGroupRecomputeAffectedQuery(view_name)) || changed;
}

static bool AuxSourceMatches(const string &source, const string &table_name) {
	return !source.empty() && NamesMatch(source, table_name);
}

static unordered_set<string> SingleQualifier(const string &qualifier) {
	unordered_set<string> qualifiers;
	AddAlias(qualifiers, qualifier);
	return qualifiers;
}

static bool RewriteDistinctAuxMetaFields(RefreshMetadata::DistinctAuxMeta &meta, const string &table_name,
                                         const string &old_name, const string &new_name) {
	if (!AuxSourceMatches(meta.source, table_name)) {
		return false;
	}
	bool changed = false;
	if (meta.source_exprs.size() != meta.cols.size()) {
		meta.source_exprs = meta.cols;
	}
	auto qualifiers = SingleQualifier(meta.source);
	for (auto &expr : meta.source_exprs) {
		changed |= SqlUtils::RewriteColumnReferences(expr, old_name, new_name, qualifiers, true);
	}
	changed |= SqlUtils::RewriteColumnReferences(meta.filter, old_name, new_name, qualifiers, true);
	return changed;
}

static bool RewriteFilteredGroupCountMetaFields(RefreshMetadata::FilteredGroupCountAuxMeta &meta,
                                                const string &table_name, const string &old_name,
                                                const string &new_name) {
	if (!AuxSourceMatches(meta.source, table_name)) {
		return false;
	}
	bool changed = false;
	if (meta.source_group_expr.empty()) {
		meta.source_group_expr = meta.group_col;
	}
	if (meta.source_sum_expr.empty()) {
		meta.source_sum_expr = meta.sum_col;
	}
	auto qualifiers = SingleQualifier(meta.source);
	changed |= SqlUtils::RewriteColumnReferences(meta.source_group_expr, old_name, new_name, qualifiers, true);
	changed |= SqlUtils::RewriteColumnReferences(meta.source_sum_expr, old_name, new_name, qualifiers, true);
	changed |= SqlUtils::RewriteColumnReferences(meta.filter, old_name, new_name, qualifiers, true);
	return changed;
}

static bool RewriteSemiAntiAuxMetaFields(RefreshMetadata::SemiAntiAuxMeta &meta, const string &table_name,
                                         const string &old_name, const string &new_name,
                                         bool include_stable_left_predicate) {
	bool changed = false;
	if (AuxSourceMatches(meta.left_table, table_name)) {
		auto qualifiers = SingleQualifier(meta.left_alias.empty() ? meta.left_table : meta.left_alias);
		for (auto &expr : meta.left_exprs) {
			changed |= SqlUtils::RewriteColumnReferences(expr, old_name, new_name, qualifiers, true);
		}
		changed |= SqlUtils::RewriteColumnReferences(meta.post_filter, old_name, new_name, qualifiers, true);
		// The left side of predicate is evaluated against stable aux-state columns;
		// left_exprs above maps renamed source columns back to those stable names.
		if (include_stable_left_predicate) {
			changed |= SqlUtils::RewriteColumnReferences(meta.predicate, old_name, new_name, qualifiers, true);
		}
	}
	if (AuxSourceMatches(meta.right_table, table_name)) {
		auto qualifiers = SingleQualifier(meta.right_alias.empty() ? meta.right_table : meta.right_alias);
		changed |= SqlUtils::RewriteColumnReferences(meta.predicate, old_name, new_name, qualifiers, true);
		changed |= SqlUtils::RewriteColumnReferences(meta.right_filter, old_name, new_name, qualifiers, true);
		changed |= SqlUtils::RewriteColumnReferences(meta.null_aware_right_expr, old_name, new_name, qualifiers, true);
	}
	return changed;
}

// Rename a source column inside each aux-state metadata entry that reads table_name.
static void RewriteAuxMetas(Connection &con, RefreshMetadata &metadata, const string &view_name,
                            const string &table_name, const string &old_name, const string &new_name) {
	RefreshMetadata::DistinctAuxMeta distinct;
	if (metadata.GetDistinctAuxMeta(view_name, distinct) &&
	    RewriteDistinctAuxMetaFields(distinct, table_name, old_name, new_name)) {
		UpdateViewMetadataValue(con, view_name, "distinct_aux_meta_json",
		                        RefreshMetadata::DistinctAuxMetaToJson(distinct));
	}
	RefreshMetadata::FilteredGroupCountAuxMeta filtered;
	if (metadata.GetFilteredGroupCountAuxMeta(view_name, filtered) &&
	    RewriteFilteredGroupCountMetaFields(filtered, table_name, old_name, new_name)) {
		UpdateViewMetadataValue(con, view_name, "aggregate_decomposition_json", RefreshMetadata::ToJson(filtered));
	}
	RefreshMetadata::SemiAntiAuxMeta semi_anti;
	if (metadata.GetSemiAntiAuxMeta(view_name, semi_anti) &&
	    RewriteSemiAntiAuxMetaFields(semi_anti, table_name, old_name, new_name,
	                                 /*include_stable_left_predicate=*/false)) {
		UpdateViewMetadataValue(con, view_name, "semi_anti_aux_meta_json", RefreshMetadata::ToJson(semi_anti));
	}
}

// Renames `field` when it names old_name; returns whether it did.
static bool RenameIfMatches(string &field, const string &old_name, const string &new_name) {
	if (!StringUtil::CIEquals(field, old_name)) {
		return false;
	}
	field = new_name;
	return true;
}

static bool RewriteWindowLineageFields(vector<RefreshMetadata::WindowPartitionLineageOp> &ops, const string &table_name,
                                       const string &old_name, const string &new_name) {
	bool changed = false;
	for (auto &op : ops) {
		if (AuxSourceMatches(op.source, table_name)) {
			changed |= RenameIfMatches(op.source_col, old_name, new_name);
			changed |= RenameIfMatches(op.order_col, old_name, new_name);
		}
		if (op.kind == WindowLineageKind::LOOKUP && AuxSourceMatches(op.lookup, table_name)) {
			changed |= RenameIfMatches(op.lookup_col, old_name, new_name);
			changed |= RenameIfMatches(op.lookup_out, old_name, new_name);
		}
	}
	return changed;
}

static bool RewriteProjectionLineageFields(RefreshMetadata::ProjectionKeyLineage &lineage, const string &table_name,
                                           const string &old_name, const string &new_name) {
	bool changed =
	    AuxSourceMatches(lineage.key_source, table_name) && RenameIfMatches(lineage.key_col, old_name, new_name);
	for (auto &arm : lineage.arms) {
		if (AuxSourceMatches(arm.source, table_name)) {
			changed |= RenameIfMatches(arm.source_col, old_name, new_name);
		}
		for (auto &step : arm.steps) {
			if (AuxSourceMatches(step.table, table_name)) {
				changed |= RenameIfMatches(step.lookup_col, old_name, new_name);
				changed |= RenameIfMatches(step.lookup_out, old_name, new_name);
			}
		}
	}
	return changed;
}

static bool RewriteLineageMeta(Connection &con, RefreshMetadata &metadata, const string &view_name,
                               const string &table_name, const string &old_name, const string &new_name) {
	vector<string> entries;
	bool changed = false;
	RefreshMetadata::WindowPartitionLineage window_lineage;
	if (metadata.GetWindowPartitionLineage(view_name, window_lineage)) {
		changed |= RewriteWindowLineageFields(window_lineage.ops, table_name, old_name, new_name);
		entries.push_back(RefreshMetadata::WindowPartitionLineageToJson(window_lineage));
	}
	RefreshMetadata::ProjectionKeyLineage projection;
	if (metadata.GetProjectionKeyLineage(view_name, projection)) {
		changed |= RewriteProjectionLineageFields(projection, table_name, old_name, new_name);
		entries.push_back(RefreshMetadata::ProjectionKeyLineageToJson(projection));
	}
	if (changed) {
		UpdateViewMetadataValue(con, view_name, "lineage_json", BuildRefreshLineageJson(entries));
	}
	return changed;
}

static bool RewriteWindowGroupColumnSources(Connection &con, RefreshMetadata &metadata, const string &view_name,
                                            const string &old_name, const string &new_name) {
	optional<bool> requires_result_diff;
	bool recovered = false;
	auto group_columns = metadata.GetWindowPartitionColumns(view_name, &requires_result_diff, &recovered);
	if (group_columns.empty()) {
		return false;
	}
	vector<string> rewritten;
	bool changed = false;
	for (auto &token : group_columns) {
		auto spec = RefreshMetadata::ParseWindowColumn(token);
		if (StringUtil::CIEquals(spec.second, old_name)) {
			changed = true;
			bool tagged = RefreshMetadata::IsTaggedWindowColumn(token) || spec.second.find('=') != string::npos;
			rewritten.push_back(RefreshMetadata::SerializeWindowColumn(spec.first, new_name, tagged));
		} else {
			rewritten.push_back(token);
		}
	}
	if (changed) {
		auto creation_collation = metadata.GetWindowCreationCollation(view_name);
		UpdateViewMetadataValue(
		    con, view_name, "group_columns",
		    RefreshMetadata::SerializeWindowColumns(rewritten, requires_result_diff, recovered, creation_collation));
	}
	return changed;
}

static bool AuxMetadataReferencesColumn(RefreshMetadata &metadata, const string &view_name, const string &table_name,
                                        const string &col_name) {
	RefreshMetadata::DistinctAuxMeta distinct;
	if (metadata.GetDistinctAuxMeta(view_name, distinct) &&
	    RewriteDistinctAuxMetaFields(distinct, table_name, col_name, col_name)) {
		return true;
	}
	RefreshMetadata::FilteredGroupCountAuxMeta filtered;
	if (metadata.GetFilteredGroupCountAuxMeta(view_name, filtered) && AuxSourceMatches(filtered.source, table_name)) {
		if (StringUtil::CIEquals(filtered.group_col, col_name) || StringUtil::CIEquals(filtered.sum_col, col_name) ||
		    RewriteFilteredGroupCountMetaFields(filtered, table_name, col_name, col_name)) {
			return true;
		}
	}
	RefreshMetadata::SemiAntiAuxMeta semi;
	if (metadata.GetSemiAntiAuxMeta(view_name, semi) &&
	    RewriteSemiAntiAuxMetaFields(semi, table_name, col_name, col_name, /*include_stable_left_predicate=*/true)) {
		return true;
	}
	RefreshMetadata::WindowPartitionLineage window_lineage;
	if (metadata.GetWindowPartitionLineage(view_name, window_lineage) &&
	    RewriteWindowLineageFields(window_lineage.ops, table_name, col_name, col_name)) {
		return true;
	}
	RefreshMetadata::ProjectionKeyLineage projection;
	if (metadata.GetProjectionKeyLineage(view_name, projection) &&
	    RewriteProjectionLineageFields(projection, table_name, col_name, col_name)) {
		return true;
	}
	return false;
}

string FirstMVReferencingColumn(ClientContext &context, Connection &con, const string &delta_name,
                                const string &source_catalog, const string &source_schema, const string &table_name,
                                const string &col_name) {
	RefreshMetadata metadata(con);
	auto qualified_source = SqlUtils::FullName(source_catalog, source_schema, table_name);
	for (auto &view : GetDependentViews(con, delta_name, source_catalog, source_schema)) {
		if (RewriteStoredViewQuery(context, con, metadata, view.name, qualified_source, col_name, col_name,
		                           /*persist=*/false) ||
		    AuxMetadataReferencesColumn(metadata, view.name, qualified_source, col_name)) {
			// Report the name the user created, not the internal storage key.
			auto sql_name = metadata.GetViewSQLName(view.name);
			return (view.schema_name.empty() ? string("main") : view.schema_name) + "." + sql_name;
		}
	}
	return "";
}

// These metadata fields are unindexed, nullable strings. Update them through
// the caller's storage transaction, including rows/tables created earlier in BEGIN.
// Running SQL on a helper would neither see those rows nor roll back with ALTER.
static void UpdateCallerViewMetadata(ClientContext &context, const MetadataLocation &location, const string &view_name,
                                     const vector<string> &names, const vector<Value> &values) {
	auto &entry = SqlUtils::GetTable(context, location.catalog, location.schema, openivm::VIEWS_TABLE);
	MetaTransaction::Get(context).ModifyDatabase(entry.catalog.GetAttached(), DatabaseModificationType::UPDATE_DATA);
	vector<PhysicalIndex> columns;
	vector<LogicalType> types;
	for (auto &name : names) {
		auto &column = entry.GetColumn(Identifier(name));
		D_ASSERT(column.Type() == LogicalType::VARCHAR && name != "view_name");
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
			DataChunk updates;
			updates.Initialize(Allocator::Get(context), types);
			updates.SetCardinalityUnsafe(1);
			for (idx_t col = 0; col < values.size(); col++) {
				updates.data[col].SetValue(0, values[col]);
			}
			vector<unique_ptr<BoundConstraint>> constraints;
			auto state = storage.InitializeUpdate(entry, context, constraints);
			storage.Update(*state, context, entry.Cast<DuckTableEntry>(), row_ids, columns, updates);
			return;
		}
	}
}

static void PersistRenamedViewMetadata(ClientContext &context, Connection &con, const string &source_catalog,
                                       QueryResult &before, QueryResult &after) {
	D_ASSERT(before.RowCount() == after.RowCount());
	auto location = RefreshMetadata::CurrentLocation(con);
	auto target = RefreshMetadata::MetadataTable(con, openivm::VIEWS_TABLE);
	idx_t key_column = 0;
	while (before.GetNames()[key_column] != "view_name") {
		key_column++;
	}
	for (idx_t row = 0; row < before.RowCount(); row++) {
		vector<string> names;
		vector<Value> values;
		vector<string> assignments;
		auto key = before.Collection().GetValue(key_column, row);
		D_ASSERT(Value::NotDistinctFrom(key, after.Collection().GetValue(key_column, row)));
		for (idx_t col = 0; col < before.ColumnCount(); col++) {
			auto value = after.Collection().GetValue(col, row);
			if (!Value::NotDistinctFrom(before.Collection().GetValue(col, row), value)) {
				names.push_back(before.GetNames()[col].GetIdentifierName());
				values.push_back(value);
				assignments.push_back(SqlUtils::QuoteIdentifier(before.GetNames()[col]) + " = " + value.ToSQLString());
			}
		}
		if (names.empty()) {
			continue;
		}
		auto sql = "UPDATE " + target + " SET " + StringUtil::Join(assignments, ", ") +
		           " WHERE view_name = " + key.ToSQLString();
		if (StringUtil::CIEquals(location.catalog, source_catalog)) {
			UpdateCallerViewMetadata(context, location, key.ToString(), names, values);
		} else {
			// A different native catalog cannot join the caller's ALTER transaction.
			// Its durable preimage is retained by TransactionalHelperUndoState.
			SqlUtils::QueryOrThrow(con, sql, "Cannot persist renamed materialized view metadata: %s");
		}
		TransactionalMVMetadataState::Get(context).RegisterSQL(sql, key.ToString());
		OPENIVM_DEBUG_PRINT("[SCHEMA EVOLUTION] Rewrote metadata for '%s' in %s.%s\n", key.ToString().c_str(),
		                    location.catalog.c_str(), location.schema.c_str());
	}
}

void RewriteDependentViewMetadataForRename(ClientContext &context, Connection &con, const string &delta_name,
                                           const string &source_catalog, const string &source_schema,
                                           const string &table_name, const string &old_name, const string &new_name) {
	RefreshMetadata metadata(con);
	auto qualified_source = SqlUtils::FullName(source_catalog, source_schema, table_name);
	auto views = GetDependentViews(con, delta_name, source_catalog, source_schema);
	bool tx_open = false;
	try {
		con.BeginTransaction();
		tx_open = true;
		auto before = SqlUtils::QueryOrThrow(con, "SELECT * FROM openivm_views ORDER BY view_name",
		                                     "Cannot snapshot materialized view rename metadata: %s");
		for (auto &view : views) {
			RewriteStoredViewQuery(context, con, metadata, view.name, qualified_source, old_name, new_name,
			                       /*persist=*/true);
			RewriteAuxMetas(con, metadata, view.name, qualified_source, old_name, new_name);
			RewriteLineageMeta(con, metadata, view.name, qualified_source, old_name, new_name);
			if (metadata.GetViewType(view.name) == RefreshType::WINDOW_PARTITION) {
				RewriteWindowGroupColumnSources(con, metadata, view.name, old_name, new_name);
			}
		}
		auto after = SqlUtils::QueryOrThrow(con, "SELECT * FROM openivm_views ORDER BY view_name",
		                                    "Cannot read materialized view rename metadata: %s");
		PersistRenamedViewMetadata(context, con, source_catalog, *before, *after);
		con.Commit();
		tx_open = false;
	} catch (std::exception &) {
		if (tx_open) {
			try {
				con.Rollback();
			} catch (std::exception &) {
			}
		}
		throw;
	}
}

} // namespace duckdb
