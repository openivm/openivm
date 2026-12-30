#include "delta/delta_operator.hpp"
#include "compile_facts.hpp"
#include "core/openivm_debug.hpp"
#include "core/parser_plan_helpers.hpp"
#include "delta/delta_helpers.hpp"
#include "delta/operators/join.hpp"
#include "upsert/refresh_index_regen.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_unnest_expression.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cte.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"
#include "duckdb/planner/operator/logical_unnest.hpp"
#include "storage/ducklake_scan.hpp"

#include <functional>

namespace duckdb {

namespace {

// A selection whose output depends on which rows rank first: TOP_N, or LIMIT (normally over ORDER BY).
static bool IsTopKSelection(const LogicalOperator &op) {
	return op.type == LogicalOperatorType::LOGICAL_TOP_N || op.type == LogicalOperatorType::LOGICAL_LIMIT;
}

// The scan's delta (its columns in order, multiplicity last), compiled over a fresh copy.
static DeltaPlanFragment CompileScanDeltaCopy(const DeltaOperatorInput &input, ClientContext &context, Binder &binder,
                                              LogicalOperator &scan, DeltaSourceCache &source_cache) {
	auto delta_source = renumber_and_rebind_subtree(scan.Copy(context), binder).op;
	LogicalOperator *delta_root = delta_source.get();
	return CompileRegularLeafDelta(input, context, binder, delta_source, delta_root, source_cache);
}

// current - delta, consolidated per tuple (by value identity) and repeated by its weight. A negative weight
// (impossible for a consistent delta) yields no rows.
static unique_ptr<LogicalOperator> SubtractDeltaAsBag(const DeltaOperatorInput &input, ClientContext &context,
                                                      Binder &binder, unique_ptr<LogicalOperator> current,
                                                      DeltaPlanFragment delta) {
	auto old_state = CreateRegularOldNode(binder, std::move(current), std::move(delta), input.mul_type);
	auto compact =
	    CompactDeltaNode(context, binder, std::move(old_state.op), binder.GenerateTableIndex(), old_state.mul_binding);
	auto compact_bindings = compact.op->GetColumnBindings();
	auto compact_types = compact.op->types;
	Optimizer optimizer(binder, context);
	auto weight = BoundCastExpression::AddCastToType(
	    context, make_uniq<BoundColumnRefExpression>(input.mul_type, compact.mul_binding), LogicalType::BIGINT);
	auto unnest_expression = make_uniq<BoundUnnestExpression>(LogicalType::BIGINT);
	unnest_expression->ChildMutable() = optimizer.BindScalarFunction(Identifier("range"), std::move(weight));
	auto unnest = make_uniq<LogicalUnnest>(binder.GenerateTableIndex());
	unnest->expressions.push_back(std::move(unnest_expression));
	unnest->children.push_back(std::move(compact.op));
	unnest->ResolveOperatorTypes();

	vector<unique_ptr<Expression>> columns;
	for (idx_t i = 0; i + 1 < compact_bindings.size(); i++) {
		columns.push_back(make_uniq<BoundColumnRefExpression>(compact_types[i], compact_bindings[i]));
	}
	auto bag = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(columns));
	bag->children.push_back(std::move(unnest));
	bag->ResolveOperatorTypes();
	return std::move(bag);
}

// Scan outputs that match current rows to delta rows. Any subset gives a correct split, only a coarser one: rowid
// (the multiplicity in a delta) and nested values are left out.
static vector<idx_t> DeltaMatchColumns(LogicalGet &get) {
	vector<idx_t> columns;
	auto &column_ids = get.GetColumnIds();
	for (idx_t i = 0; i < get.types.size(); i++) {
		auto physical = get.projection_ids.empty() ? i : get.projection_ids[i].GetIndex();
		if (physical >= column_ids.size() || column_ids[physical].IsVirtualColumn() || get.types[i].IsNested() ||
		    get.types[i].id() == LogicalTypeId::VARIANT) {
			continue;
		}
		columns.push_back(i);
	}
	return columns;
}

// `scan` joined (SEMI or ANTI) with `delta` on IS NOT DISTINCT FROM over `columns`.
static unique_ptr<LogicalOperator> JoinScanWithDelta(JoinType join_type, unique_ptr<LogicalOperator> scan,
                                                     unique_ptr<LogicalOperator> delta, const vector<idx_t> &columns) {
	scan->ResolveOperatorTypes();
	delta->ResolveOperatorTypes();
	auto scan_bindings = scan->GetColumnBindings();
	auto delta_bindings = delta->GetColumnBindings();
	vector<JoinCondition> conditions;
	for (auto column : columns) {
		conditions.emplace_back(make_uniq<BoundColumnRefExpression>(scan->types[column], scan_bindings[column]),
		                        make_uniq<BoundColumnRefExpression>(delta->types[column], delta_bindings[column]),
		                        ExpressionType::COMPARE_NOT_DISTINCT_FROM);
	}
	auto join = LogicalComparisonJoin::CreateJoin(join_type, JoinRefType::REGULAR, std::move(scan), std::move(delta),
	                                              std::move(conditions));
	join->ResolveOperatorTypes();
	return join;
}

// The pre-delta bag of a catalog scan, with the scan's columns in order. DuckLake reads the snapshot the view last
// applied. Natively, rows of tuples no delta row names stream through an ANTI join unchanged and only the changed
// tuples are consolidated, so no full-table aggregate is needed; elsewhere every row is consolidated.
static unique_ptr<LogicalOperator> BuildOldScanBag(const DeltaOperatorInput &input, ClientContext &context,
                                                   Binder &binder, unique_ptr<LogicalOperator> scan,
                                                   DeltaSourceCache &source_cache) {
	auto &get = scan->Cast<LogicalGet>();
	auto table = get.GetTable();
	if (table->ParentCatalog().GetCatalogType() == "ducklake" &&
	    get.function.GetName().GetIdentifierName() == "ducklake_scan" && get.function.function_info) {
		auto &info = get.function.function_info->Cast<DuckLakeFunctionInfo>();
		// An explicit AT clause pins this scan on both sides of the selection.
		if (!info.include_local_changes) {
			return scan;
		}
		auto old_snapshot =
		    LoadDuckLakeLastSnapshot(input.context.metadata_con, input.context.view, *table, source_cache[table.get()]);
		OPENIVM_DEBUG_PRINT("[DeltaTopK] DuckLake scan pinned to snapshot %lld\n",
		                    static_cast<long long>(old_snapshot));
		info.snapshot.snapshot_id = static_cast<idx_t>(old_snapshot);
		info.include_local_changes = false;
		return scan;
	}

	auto match_columns = DeltaMatchColumns(get);
	bool native = openivm::CompileFactsContextSlot::Get(context).target_dialect == SqlDialect::DUCKDB;
	if (!native || match_columns.empty()) {
		auto delta = CompileScanDeltaCopy(input, context, binder, *scan, source_cache);
		return SubtractDeltaAsBag(input, context, binder, std::move(scan), std::move(delta));
	}

	OPENIVM_DEBUG_PRINT("[DeltaTopK] Pre-delta bag of '%s' split on %zu columns\n",
	                    table->name.GetIdentifierName().c_str(), match_columns.size());
	// IS NOT DISTINCT FROM is reflexive, so every row of a changed tuple lands on the SEMI side; a coarser match
	// (collations, signed zeros) moves more rows there, where they are consolidated by identity.
	auto affected_scan = renumber_and_rebind_subtree(scan->Copy(context), binder).op;
	auto affected =
	    JoinScanWithDelta(JoinType::SEMI, std::move(affected_scan),
	                      CompileScanDeltaCopy(input, context, binder, *scan, source_cache).op, match_columns);
	auto changed = SubtractDeltaAsBag(input, context, binder, std::move(affected),
	                                  CompileScanDeltaCopy(input, context, binder, *scan, source_cache));
	auto delta_keys = CompileScanDeltaCopy(input, context, binder, *scan, source_cache).op;
	auto unchanged = JoinScanWithDelta(JoinType::ANTI, std::move(scan), std::move(delta_keys), match_columns);

	auto types = unchanged->types;
	auto bag = make_uniq<LogicalSetOperation>(binder.GenerateTableIndex(), types.size(), std::move(unchanged),
	                                          std::move(changed), LogicalOperatorType::LOGICAL_UNION, true);
	bag->types = std::move(types);
	bag->ResolveOperatorTypes();
	return std::move(bag);
}

// Replace every catalog scan below `node` with its pre-delta bag, so the subtree (aggregates, joins, nested top-k,
// ...) evaluates over the old state. References above a scan are rebound up to `root`. Table functions, constant
// relations and sources the compile facts prove unchanged do not change between refreshes and stay as they are.
static void ReplaceScansWithOldState(const DeltaOperatorInput &input, ClientContext &context, Binder &binder,
                                     unique_ptr<LogicalOperator> &node, LogicalOperator &root,
                                     DeltaSourceCache &source_cache, unordered_set<idx_t> &ctes_in_subtree) {
	if (node->type == LogicalOperatorType::LOGICAL_GET && node->Cast<LogicalGet>().GetTable().get()) {
		auto &table = *node->Cast<LogicalGet>().GetTable();
		if (FactsProveSourceUnchanged(openivm::CompileFactsContextSlot::Get(context), table)) {
			return;
		}
		node->ResolveOperatorTypes();
		const auto scan_bindings = node->GetColumnBindings();
		node = BuildOldScanBag(input, context, binder, std::move(node), source_cache);
		const auto bag_bindings = node->GetColumnBindings();
		if (scan_bindings.size() != bag_bindings.size()) {
			throw InternalException("DeltaTopK: pre-delta scan has %llu columns, expected %llu", bag_bindings.size(),
			                        scan_bindings.size());
		}
		// Positions are preserved, so positional join projection maps above the scan stay valid.
		ColumnBindingReplacer replacer;
		for (idx_t i = 0; i < scan_bindings.size(); i++) {
			replacer.replacement_bindings.emplace_back(scan_bindings[i], bag_bindings[i]);
		}
		replacer.stop_operator = node.get();
		replacer.VisitOperator(root);
		return;
	}
	if (node->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
		// Its definition is rewritten below too, so references to it read the old state.
		ctes_in_subtree.insert(node->Cast<LogicalCTE>().table_index.index);
	} else if (node->type == LogicalOperatorType::LOGICAL_CTE_REF &&
	           !ctes_in_subtree.count(node->Cast<LogicalCTERef>().cte_index.index)) {
		// A CTE defined above the top-k would be read in its current state; never pass that off as the old one.
		throw NotImplementedException("Incremental maintenance of a top-k over a CTE defined outside of it");
	}
	for (auto &child : node->children) {
		ReplaceScansWithOldState(input, context, binder, child, root, source_cache, ctes_in_subtree);
	}
}

// The selection's output with a constant multiplicity appended.
static unique_ptr<LogicalOperator> WeightSelection(Binder &binder, unique_ptr<LogicalOperator> selection,
                                                   int32_t weight) {
	selection->ResolveOperatorTypes();
	return AppendConstantMultiplicity(binder, std::move(selection), weight);
}

} // namespace

using RestrictSelection = std::function<void(unique_ptr<LogicalOperator> &)>;

static DeltaPlanFragment CompileSelectionDiff(DeltaOperatorInput input, const RestrictSelection &restrict_selection) {
	ClientContext &context = input.context.input.context;
	Binder &binder = input.context.input.optimizer.binder;
	OPENIVM_DEBUG_PRINT("[DeltaSelection] %s: diffing the selection over current and pre-delta base tables\n",
	                    LogicalOperatorToString(input.plan->type).c_str());
	const bool top_k = IsTopKSelection(*input.plan);
	if (top_k) {
		// Legacy views still need both selections to agree on top-k ties.
		TotalizeTopKOrder(*input.plan);
	}
	input.plan->ResolveOperatorTypes();
	const auto original_bindings = input.plan->GetColumnBindings();
	auto types = input.plan->types;

	auto old_selection = renumber_and_rebind_subtree(input.plan->Copy(context), binder).op;
	DeltaSourceCache source_cache;
	unordered_set<idx_t> ctes_in_subtree;
	for (auto &child : old_selection->children) {
		ReplaceScansWithOldState(input, context, binder, child, *old_selection, source_cache, ctes_in_subtree);
	}

	auto current_selection = renumber_and_rebind_subtree(input.plan->Copy(context), binder).op;
	if (restrict_selection) {
		restrict_selection(old_selection);
		restrict_selection(current_selection);
	}
	vector<unique_ptr<LogicalOperator>> terms;
	terms.push_back(WeightSelection(binder, std::move(current_selection), 1));
	terms.push_back(WeightSelection(binder, std::move(old_selection), -1));
	types.push_back(input.mul_type);
	auto result = AssembleJoinUnionAll(terms, types, binder);
	// Top-k can pass signed rows through; its upsert never assumes inserts only. DISTINCT and aggregate
	// result diffs need compaction before an append upsert. Spark compaction preserves floating payloads.
	bool preserve_payload =
	    top_k && openivm::CompileFactsContextSlot::Get(context).target_dialect == SqlDialect::SPARK &&
	    std::any_of(types.begin(), types.end(), [](const LogicalType &type) {
		    return TypeVisitor::Contains(type, [](const LogicalType &child) { return child.IsFloating(); });
	    });
	if (!preserve_payload) {
		auto mul = result->GetColumnBindings().back();
		result = CompactDeltaNode(context, binder, std::move(result), binder.GenerateTableIndex(), mul).op;
	}

	auto mul_binding =
	    ReplaceJoinOutputBindings(*input.root, *input.plan, original_bindings, result->GetColumnBindings());
	OPENIVM_DEBUG_PRINT("[DeltaSelection] Done, mul_binding: table=%lu col=%lu\n",
	                    (unsigned long)mul_binding.table_index.index,
	                    (unsigned long)mul_binding.column_index.GetIndex());
	return {std::move(result), mul_binding};
}

// A non-linear selection produces a row delta by evaluating it over current and pre-delta base tables.
DeltaPlanFragment CompileSelectionDiff(DeltaOperatorInput input) {
	return CompileSelectionDiff(std::move(input), nullptr);
}

namespace {

struct LookupKey {
	ColumnBinding fact;
	idx_t fact_child;
	LogicalGet *dimension;
	idx_t dimension_key;
};

static LogicalGet *LookupScan(LogicalOperator &node) {
	if (node.type != LogicalOperatorType::LOGICAL_GET) {
		return nullptr;
	}
	auto &scan = node.Cast<LogicalGet>();
	return scan.GetTable() && scan.function.GetName().GetIdentifierName() == "seq_scan" ? &scan : nullptr;
}

static optional_idx FindLookupColumn(LogicalGet &scan, const ColumnBinding &binding) {
	const auto bindings = scan.GetColumnBindings();
	for (auto position : DeltaMatchColumns(scan)) {
		if (bindings[position] == binding) {
			return position;
		}
	}
	return optional_idx();
}

static bool ReadLookupKey(LogicalComparisonJoin &join, vector<LookupKey> &keys) {
	if ((join.join_type != JoinType::LEFT && join.join_type != JoinType::RIGHT) || join.conditions.size() != 1) {
		return false;
	}
	const idx_t fact_child = join.join_type == JoinType::LEFT ? 0 : 1;
	auto &dimension_child = *join.children[1 - fact_child];
	if (dimension_child.type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		return false;
	}
	auto &set = dimension_child.Cast<LogicalAggregate>();
	if (set.children.size() != 1 || set.groups.size() != 1 || !set.expressions.empty() ||
	    set.GetColumnBindings().size() != 1 || set.grouping_sets.size() != 1 || set.grouping_sets[0].size() != 1 ||
	    set.groups[0]->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		return false;
	}
	auto dimension = LookupScan(*set.children[0]);
	auto &condition = join.conditions[0];
	if (!dimension || !condition.IsComparison() || condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL ||
	    condition.GetLHS().GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
	    condition.GetRHS().GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		return false;
	}
	auto &left = condition.GetLHS().Cast<BoundColumnRefExpression>();
	auto &right = condition.GetRHS().Cast<BoundColumnRefExpression>();
	auto &fact_key = fact_child == 0 ? left : right;
	auto &dimension_key = fact_child == 0 ? right : left;
	auto &group = set.groups[0]->Cast<BoundColumnRefExpression>();
	const auto &type = fact_key.GetReturnType();
	if (dimension_key.Binding() != set.GetColumnBindings()[0] || dimension_key.GetReturnType() != type ||
	    group.GetReturnType() != type ||
	    (!type.IsIntegral() && (type.id() != LogicalTypeId::VARCHAR || !StringType::GetCollation(type).empty()))) {
		return false;
	}
	auto position = FindLookupColumn(*dimension, group.Binding());
	if (!position.IsValid()) {
		return false;
	}
	keys.push_back({fact_key.Binding(), fact_child, dimension, position.GetIndex()});
	return true;
}

static unique_ptr<LogicalOperator> MatchKey(unique_ptr<LogicalOperator> rows, idx_t row_key,
                                            unique_ptr<LogicalOperator> keys, idx_t lookup_key,
                                            ExpressionType comparison) {
	rows->ResolveOperatorTypes();
	keys->ResolveOperatorTypes();
	vector<JoinCondition> conditions;
	conditions.emplace_back(
	    make_uniq<BoundColumnRefExpression>(rows->types[row_key], rows->GetColumnBindings()[row_key]),
	    make_uniq<BoundColumnRefExpression>(keys->types[lookup_key], keys->GetColumnBindings()[lookup_key]),
	    comparison);
	auto join = LogicalComparisonJoin::CreateJoin(JoinType::SEMI, JoinRefType::REGULAR, std::move(rows),
	                                              std::move(keys), std::move(conditions));
	join->ResolveOperatorTypes();
	return join;
}

static unique_ptr<LogicalOperator> ProjectKey(Binder &binder, unique_ptr<LogicalOperator> rows, idx_t key) {
	rows->ResolveOperatorTypes();
	vector<unique_ptr<Expression>> columns;
	columns.push_back(make_uniq<BoundColumnRefExpression>(rows->types[key], rows->GetColumnBindings()[key]));
	auto projection = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(columns));
	projection->children.push_back(std::move(rows));
	projection->ResolveOperatorTypes();
	return std::move(projection);
}

} // namespace

std::optional<DeltaPlanFragment> TryCompileAffectedLookupDelta(DeltaOperatorInput input) {
	auto &context = input.context.input.context;
	const auto compile_facts = openivm::CompileFactsContextSlot::Get(context);
	if (input.context.storage_type != RefreshType::SIMPLE_PROJECTION || !compile_facts.compile_only ||
	    compile_facts.target_dialect != SqlDialect::SPARK) {
		return {};
	}
	vector<LookupKey> keys;
	auto *node = input.plan.get();
	while (node->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		if (!ReadLookupKey(node->Cast<LogicalComparisonJoin>(), keys)) {
			return {};
		}
		node = node->children[keys.back().fact_child].get();
	}
	// AddScopeIdentity projects the fact columns alongside a row hash. Restrict the scan
	// below that projection so both the old and current selections keep the hash.
	const bool projected = node->type == LogicalOperatorType::LOGICAL_PROJECTION;
	auto fact = LookupScan(projected ? *node->children[0] : *node);
	if (!fact || keys.empty()) {
		return {};
	}
	vector<idx_t> fact_keys;
	for (auto &key : keys) {
		if (TraceKeyInput(node, key.fact) != fact) {
			return {};
		}
		auto position = FindLookupColumn(*fact, key.fact);
		if (!position.IsValid()) {
			return {};
		}
		fact_keys.push_back(position.GetIndex());
	}

	auto &binder = input.context.input.optimizer.binder;
	const auto anchor = fact_keys[0];
	DeltaSourceCache source_cache;
	// Every changed fact names its anchor in the raw delta, even if it was deleted. Dimension changes only name
	// current facts; any formerly matching fact absent from the current input is already named by its own delta.
	vector<unique_ptr<LogicalOperator>> arms;
	if (!FactsProveSourceUnchanged(compile_facts, *fact->GetTable())) {
		arms.push_back(
		    ProjectKey(binder, CompileScanDeltaCopy(input, context, binder, *fact, source_cache).op, anchor));
	}
	for (idx_t i = 0; i < keys.size(); i++) {
		auto &key = keys[i];
		if (FactsProveSourceUnchanged(compile_facts, *key.dimension->GetTable())) {
			continue;
		}
		auto delta = CompileScanDeltaCopy(input, context, binder, *key.dimension, source_cache).op;
		auto current_fact = renumber_and_rebind_subtree(fact->Copy(context), binder).op;
		arms.push_back(ProjectKey(binder,
		                          MatchKey(std::move(current_fact), fact_keys[i], std::move(delta), key.dimension_key,
		                                   ExpressionType::COMPARE_EQUAL),
		                          anchor));
	}
	if (arms.empty()) {
		auto types = input.plan->types;
		types.push_back(input.mul_type);
		auto empty = EmptyDeltaResult(binder, types);
		ReplaceJoinOutputBindings(*input.root, *input.plan, input.plan->GetColumnBindings(),
		                          empty.op->GetColumnBindings());
		return empty;
	}
	auto affected = AssembleJoinUnionAll(arms, {fact->types[anchor]}, binder);
	OPENIVM_DEBUG_PRINT("[DeltaJoin] Restricting %zu set lookups to affected fact anchors\n", keys.size());
	return CompileSelectionDiff(input, [&](unique_ptr<LogicalOperator> &selection) {
		auto *scan = &selection;
		for (auto &key : keys) {
			scan = &(*scan)->children[key.fact_child];
		}
		if (projected) {
			scan = &(*scan)->children[0];
		}
		auto candidates = renumber_and_rebind_subtree(affected->Copy(context), binder).op;
		*scan = MatchKey(std::move(*scan), anchor, std::move(candidates), 0, ExpressionType::COMPARE_NOT_DISTINCT_FROM);
	});
}

DeltaPlanFragment CompileTopKDelta(DeltaOperatorInput input) {
	// A top-k is not linear: ΔTopK(R) != TopK(ΔR). CREATE moves the view's outermost ORDER BY/LIMIT to the
	// user-facing view, so any TOP_N/LIMIT still in the stored query selects rows for an enclosing operator (or for
	// a nested top-k), and its selection must be maintained exactly.
	if (IsTopKSelection(*input.plan)) {
		LogDeltaOperatorStrategy(input, DeltaOperatorStrategy::TOPK_DIFF);
		return CompileSelectionDiff(std::move(input));
	}
	LogDeltaOperatorStrategy(input, DeltaOperatorStrategy::TOPK_STRIP);
	// A standalone ORDER BY is stripped: a materialized view is a table, and tables have no inherent order. We
	// recurse into the only child, take its rewritten plan + multiplicity binding, and return them directly.
	OPENIVM_DEBUG_PRINT("[DeltaTopK] Stripping %s -- order is not maintained state\n",
	                    LogicalOperatorToString(input.plan->type).c_str());
	return input.CompileChild(input.plan->children[0], input.root);
}

} // namespace duckdb
