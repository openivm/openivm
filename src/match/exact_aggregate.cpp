#include "match/exact_aggregate.hpp"

#include "core/openivm_constants.hpp"
#include "core/sql_utils.hpp"
#include "core/published_view.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/operator/logical_delete.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/planner/operator/logical_merge_into.hpp"
#include "duckdb/planner/operator/logical_update.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "rules/column_hider.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/transaction/duck_transaction.hpp"

namespace duckdb {
namespace openivm {

using Op = LogicalOperatorType;

static optional_idx SourceColumn(const Expression &expression, LogicalGet &scan) {
	if (expression.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
	    expression.GetReturnType() != LogicalType::INTEGER) {
		return {};
	}
	auto &ref = expression.Cast<BoundColumnRefExpression>();
	auto &binding = ref.Binding();
	auto index = binding.column_index.GetIndex();
	if (ref.Depth() || binding.table_index != scan.table_index || index >= scan.GetColumnIds().size()) {
		return {};
	}
	auto &id = scan.GetColumnIds()[index];
	if (!id.HasPrimaryIndex() || id.HasChildren() || id.GetPrimaryIndex() >= scan.returned_types.size()) {
		return {};
	}
	return optional_idx(id.GetPrimaryIndex());
}

// The key is an exact, versioned encoding of this restricted tree, never a hash-only comparison.
// Only statement-local binding numbers and output aliases are normalized away.
string ExactAggregateKey(LogicalOperator &plan, const string &catalog) {
	if (plan.type != Op::LOGICAL_PROJECTION || plan.children.size() != 1 ||
	    plan.children[0]->type != Op::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		return {};
	}
	auto &agg = plan.children[0]->Cast<LogicalAggregate>();
	if (agg.children.size() != 1 || agg.children[0]->type != Op::LOGICAL_GET || agg.groups.empty() ||
	    agg.expressions.empty() || !agg.grouping_functions.empty() || agg.grouping_sets.size() > 1 ||
	    (!agg.grouping_sets.empty() && agg.grouping_sets[0].size() != agg.groups.size())) {
		return {};
	}
	auto &scan = agg.children[0]->Cast<LogicalGet>();
	auto table = scan.GetTable();
	if (!table || table->ParentCatalog().GetCatalogType() != "duckdb" || !table->ParentCatalog().InMemory() ||
	    table->ParentCatalog().GetName().GetIdentifierName() != catalog ||
	    table->ParentSchema().name != DEFAULT_SCHEMA || table->temporary || table->internal ||
	    IncrementalTableNames::IsMaintenanceTable(table->name.GetIdentifierName()) || scan.at_clause ||
	    scan.table_filters.HasFilters() || scan.dynamic_filters || scan.extra_info.sample_options ||
	    !scan.projection_ids.empty() || !scan.scan_partition_indices.empty() || !scan.children.empty() ||
	    scan.has_pushed_projection || scan.ordinality_idx.IsValid()) {
		return {};
	}
	string key = "ivm1/t" + to_string(table->oid);
	for (auto &group : agg.groups) {
		auto id = SourceColumn(*group, scan);
		if (!id.IsValid()) {
			return {};
		}
		key += "/g" + to_string(id.GetIndex());
	}
	for (auto &expr : agg.expressions) {
		if (expr->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
			return {};
		}
		auto &call = expr->Cast<BoundAggregateExpression>();
		auto &fn = call.Function();
		auto &args = call.GetChildren();
		if (call.IsDistinct() || call.GetFilter() || call.GetOrderBys() ||
		    call.StateExportMode() != AggregateStateExportMode::NONE ||
		    (!fn.GetCatalogName().empty() && fn.GetCatalogName() != "system")) {
			return {};
		}
		if (fn.GetName() == "count_star" && args.empty()) {
			key += "/count_star";
			continue;
		}
		if (args.size() != 1 || (fn.GetName() != "sum" && fn.GetName() != "count")) {
			return {};
		}
		auto id = SourceColumn(*args[0], scan);
		if (!id.IsValid()) {
			return {};
		}
		key += "/" + fn.GetName().GetIdentifierName() + ":" + to_string(id.GetIndex());
	}
	auto bindings = agg.GetColumnBindings();
	if (plan.expressions.size() != bindings.size()) {
		return {};
	}
	for (idx_t i = 0; i < bindings.size(); i++) {
		auto &expr = *plan.expressions[i];
		if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			return {};
		}
		auto &ref = expr.Cast<BoundColumnRefExpression>();
		if (ref.Depth() || ref.Binding() != bindings[i]) {
			return {};
		}
		key += "/" + ref.GetReturnType().ToString();
	}
	return key;
}

// Scan native metadata in the caller's snapshot. A helper connection can see a different commit.
// The callback may stop early, in particular on the first pending delta.
template <class VISITOR>
static void ScanLocal(ClientContext &context, const string &catalog, const string &name, const vector<string> &columns,
                      VISITOR visit) {
	auto &table = SqlUtils::GetTable(context, catalog, DEFAULT_SCHEMA, name);
	auto &storage = table.GetStorage();
	auto &transaction = DuckTransaction::Get(context, table.ParentCatalog());
	vector<StorageIndex> indexes;
	vector<LogicalType> types;
	for (auto &column : columns) {
		auto &def = table.GetColumn(Identifier(column));
		indexes.emplace_back(def.StorageOid());
		types.push_back(def.Type());
	}
	TableScanState scan;
	storage.InitializeScan(context, transaction, scan, indexes);
	DataChunk chunk;
	chunk.Initialize(Allocator::Get(context), types);
	while (true) {
		chunk.Reset();
		storage.Scan(transaction, chunk, scan);
		if (!chunk.size()) {
			return;
		}
		for (idx_t row = 0; row < chunk.size(); row++) {
			if (!visit(chunk, row)) {
				return;
			}
		}
	}
}

static bool CleanSource(ClientContext &context, const string &catalog, const string &source, const string &key) {
	idx_t sources = 0;
	string delta;
	ScanLocal(context, catalog, DELTA_TABLES_TABLE,
	          {"view_name", "catalog_type", "source_catalog", "source_schema", "delta_schema", "delta_table_name",
	           "table_name"},
	          [&](DataChunk &chunk, idx_t row) {
		          auto get = [&](idx_t i) {
			          return chunk.GetValue(i, row);
		          };
		          if (get(0).ToString() != key) {
			          return true;
		          }
		          sources++;
		          if (get(1).ToString() == "duckdb" && get(2).ToString() == catalog &&
		              get(3).ToString() == DEFAULT_SCHEMA && (get(4).IsNull() || get(4).ToString() == DEFAULT_SCHEMA) &&
		              get(6).ToString() == SqlUtils::DeltaName(source)) {
			          delta = get(5).IsNull() ? get(6).ToString() : get(5).ToString();
		          }
		          return sources == 1;
	          });
	if (sources != 1 || delta.empty()) {
		return false;
	}
	bool clean = true;
	ScanLocal(context, catalog, delta, {MULTIPLICITY_COL}, [&](DataChunk &, idx_t) {
		clean = false;
		return false;
	});
	return clean;
}

// A same-named relation with the same output types is not sufficient. Follow only
// direct column references to the expected physical publication, in visible order.
static bool IsPublication(LogicalOperator &root, const string &catalog, const string &key) {
	auto op = &root;
	auto columns = root.GetColumnBindings();
	while (op->type == Op::LOGICAL_PROJECTION && op->children.size() == 1) {
		auto &projection = op->Cast<LogicalProjection>();
		for (auto &binding : columns) {
			auto index = binding.column_index.GetIndex();
			if (binding.table_index != projection.table_index || index >= projection.expressions.size()) {
				return false;
			}
			auto &expr = *projection.expressions[index];
			if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
			    expr.Cast<BoundColumnRefExpression>().Depth()) {
				return false;
			}
			binding = expr.Cast<BoundColumnRefExpression>().Binding();
		}
		op = op->children[0].get();
	}
	if (op->type != Op::LOGICAL_GET) {
		return false;
	}
	auto &scan = op->Cast<LogicalGet>();
	auto table = scan.GetTable();
	if (!table || table->name.GetIdentifierName() != PublishedViewName(key) ||
	    table->ParentCatalog().GetName().GetIdentifierName() != catalog ||
	    table->ParentSchema().name != DEFAULT_SCHEMA || scan.at_clause || scan.table_filters.HasFilters() ||
	    scan.extra_info.sample_options) {
		return false;
	}
	for (idx_t i = 0; i < columns.size(); ++i) {
		auto index = columns[i].column_index.GetIndex();
		if (columns[i].table_index != scan.table_index || index >= scan.GetColumnIds().size() ||
		    !scan.GetColumnIds()[index].HasPrimaryIndex() || scan.GetColumnIds()[index].GetPrimaryIndex() != i) {
			return false;
		}
	}
	return true;
}

// RefreshInsertRule captures a top-level mutation. A disabled optimizer or a nested
// mutation (e.g. a trigger body) can change a source without leaving any delta.
// Record uncertain targets before execution, even when the writer has matching off.
// Rollback or a later incremental refresh cannot prove that all changes were captured.
// Losing a match is safe. Returning a stale result is not.
struct MatchState : public PlannerExtensionInfo {
	mutex lock;
	unordered_set<idx_t> unsafe_sources;
	static constexpr idx_t MAX_UNSAFE_SOURCES = 1024;

	void ObserveWrites(LogicalOperator &op, bool direct) {
		optional_ptr<TableCatalogEntry> table;
		switch (op.type) {
		case Op::LOGICAL_INSERT:
			table = &op.Cast<LogicalInsert>().table;
			break;
		case Op::LOGICAL_UPDATE:
			table = &op.Cast<LogicalUpdate>().table;
			break;
		case Op::LOGICAL_DELETE:
			table = &op.Cast<LogicalDelete>().table;
			break;
		case Op::LOGICAL_MERGE_INTO:
			table = &op.Cast<LogicalMergeInto>().table;
			break;
		default:
			break;
		}
		if (table && !direct && table->ParentCatalog().IsDuckCatalog() && table->ParentCatalog().InMemory() &&
		    !table->temporary && !IncrementalTableNames::IsMaintenanceTable(table->name.GetIdentifierName())) {
			lock_guard<mutex> guard(lock);
			if (unsafe_sources.size() < MAX_UNSAFE_SOURCES) {
				unsafe_sources.insert(table->oid);
			}
		}
		for (auto &child : op.children) {
			// Only the first write on an unbranched path is known to be covered.
			ObserveWrites(*child, direct && !table && op.children.size() == 1);
		}
	}

	bool Unsafe(idx_t oid) {
		lock_guard<mutex> guard(lock);
		return unsafe_sources.size() >= MAX_UNSAFE_SOURCES || unsafe_sources.count(oid) != 0;
	}
};

static bool Substitute(PlannerExtensionInput &input, LogicalOperator &plan, const string &catalog, const string &key) {
	auto &context = input.context;
	auto table = plan.children[0]->children[0]->Cast<LogicalGet>().GetTable();
	if (!table || static_cast<MatchState &>(*input.info).Unsafe(table->oid)) {
		return false;
	}
	auto &source = table->name.GetIdentifierName();
	string view_key, name;
	ScanLocal(
	    context, catalog, VIEWS_TABLE,
	    {"view_name", "view_sql_name", "view_catalog", "view_schema", "canonical_plan_blob", "refresh_in_progress"},
	    [&](DataChunk &chunk, idx_t row) {
		    auto blob = chunk.GetValue(4, row);
		    auto busy = chunk.GetValue(5, row);
		    if (blob.IsNull() || StringValue::Get(blob) != key || busy.IsNull() || busy.GetValue<bool>() ||
		        chunk.GetValue(2, row).ToString() != catalog || chunk.GetValue(3, row).ToString() != DEFAULT_SCHEMA) {
			    return true;
		    }
		    view_key = chunk.GetValue(0, row).ToString();
		    name = chunk.GetValue(1, row).ToString();
		    return false;
	    });
	if (name.empty() || !CleanSource(context, catalog, source, view_key)) {
		return false;
	}
	// Bind the published view, not its maintenance columns. Keep the original projection's
	// table index and alias bindings intact for any consumer further up the tree.
	auto ref = make_uniq<BaseTableRef>();
	ref->SetQualifiedName(Identifier(catalog), Identifier(DEFAULT_SCHEMA), Identifier(name));
	SelectNode select;
	select.from_table = std::move(ref);
	select.select_list.push_back(make_uniq<StarExpression>());
	auto binder = Binder::CreateBinder(context, &input.binder);
	auto view = binder->Bind(select);
	auto bindings = view.plan->GetColumnBindings();
	if (bindings.size() != plan.expressions.size() || view.types.size() != bindings.size() ||
	    !IsPublication(*view.plan, catalog, view_key)) {
		return false;
	}
	vector<unique_ptr<Expression>> expressions;
	for (idx_t i = 0; i < bindings.size(); i++) {
		auto &expr = *plan.expressions[i];
		if (expr.GetReturnType() != view.types[i]) {
			return false;
		}
		expressions.push_back(make_uniq<BoundColumnRefExpression>(expr.GetAlias(), view.types[i], bindings[i]));
	}
	// A freshness decision made at bind time cannot be reused across executions.
	input.binder.SetAlwaysRequireRebind();
	plan.children[0] = std::move(view.plan);
	plan.expressions = std::move(expressions);
	return true;
}

// A CREATE MV also binds a SELECT internally. Never substitute its definition.
// The bound plan determines eligibility. Tokens only distinguish the outer command.
static bool UserRead(const string &sql) {
	for (auto &token : Parser::Tokenize(sql)) {
		if (token.type == SimplifiedTokenType::SIMPLIFIED_TOKEN_COMMENT) {
			continue;
		}
		if (token.type != SimplifiedTokenType::SIMPLIFIED_TOKEN_KEYWORD) {
			return false;
		}
		const auto start = token.start;
		const auto end = sql.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_", start);
		const auto command = StringUtil::Lower(sql.substr(start, end - start));
		return command == "select" || command == "from" || command == "explain";
	}
	return false;
}

static void MatchExactAggregate(PlannerExtensionInput &input, BoundStatement &statement) {
	auto &context = input.context;
	if (!statement.plan || !input.info) {
		return;
	}
	const auto disabled = Optimizer::OptimizerDisabled(context, OptimizerType::EXTENSION) ||
	                      Settings::Get<DebugDisableOptimizerSetting>(context);
	if (disabled || !input.binder.GetStatementProperties().IsReadOnly() ||
	    statement.plan->type == Op::LOGICAL_PREPARE) {
		static_cast<MatchState &>(*input.info).ObserveWrites(*statement.plan, !disabled);
		return;
	}
	if (context.GetConnectionType() != ConnectionType::USER || !context.transaction.IsAutoCommit() ||
	    !SqlUtils::GetBoolSetting(context, "openivm_enable_view_matching", false)) {
		return;
	}
	auto strategies = "," + SqlUtils::GetStringSetting(context, "openivm_match_strategies", "all") + ",";
	if (strategies.find(",all,") == string::npos && strategies.find(",tier1,") == string::npos) {
		return;
	}
	auto catalog = DatabaseManager::GetDefaultDatabase(context).GetIdentifierName();
	auto op = statement.plan.get();
	while (op->children.size() == 1) {
		switch (op->type) {
		case Op::LOGICAL_PROJECTION: {
			auto key = ExactAggregateKey(*op, catalog);
			if (!key.empty() && UserRead(context.GetCurrentQuery())) {
				try {
					Substitute(input, *op, catalog, key);
				} catch (const Exception &ex) {
					auto type = ErrorData(ex).Type();
					if (type != ExceptionType::CATALOG && type != ExceptionType::BINDER) {
						throw;
					}
				}
				return;
			}
			break;
		}
		case Op::LOGICAL_EXPLAIN:
		case Op::LOGICAL_FILTER:
		case Op::LOGICAL_ORDER_BY:
		case Op::LOGICAL_LIMIT:
			break;
		default:
			return;
		}
		op = op->children[0].get();
	}
}

PlannerExtension ExactAggregateMatcher() {
	PlannerExtension matching;
	matching.post_bind_function = MatchExactAggregate;
	matching.planner_info = make_shared_ptr<MatchState>();
	return matching;
}

} // namespace openivm
} // namespace duckdb
