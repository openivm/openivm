#include "delta/delta_operator.hpp"
#include "core/openivm_constants.hpp"
#include "core/openivm_debug.hpp"
#include "core/plan_rewrite_internal.hpp"
#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_distinct.hpp"

namespace duckdb {

DeltaPlanFragment CompileDistinctDelta(DeltaOperatorInput input) {
	if (input.context.storage_type == RefreshType::SIMPLE_PROJECTION) {
		// Projection upserts (including UNION ALL) consume set membership changes, without DISTINCT count state.
		return CompileSelectionDiff(input);
	}
	auto &distinct_node = input.plan->Cast<LogicalDistinct>();
	LogDeltaOperatorStrategy(input, DeltaOperatorStrategy::DISTINCT_COUNT_AGGREGATE);
	OPENIVM_DEBUG_PRINT("[DeltaDistinct] Rewriting DISTINCT node, %zu targets\n",
	                    distinct_node.distinct_targets.size());

	// Save the DISTINCT's output bindings before rewrite — these are what parent operators
	// currently reference via BoundColumnRefExpression. After we replace DISTINCT with
	// AGGREGATE, the aggregate uses fresh group_index/aggregate_index, so we must remap.
	const vector<ColumnBinding> original_bindings = input.plan->GetColumnBindings();

	auto child_mul = input.CompileChild(input.plan->children[0], input.root);
	auto rewritten_child = std::move(child_mul.op);
	ColumnBinding input_mul_binding = child_mul.mul_binding;

	Binder &binder = input.context.input.optimizer.binder;
	auto child_bindings = rewritten_child->GetColumnBindings();
	auto child_types = rewritten_child->types;
	// DuckDB plans expose one type per binding; this guard documents and diagnoses a broken internal plan.
	if (child_bindings.size() != child_types.size()) { // mull-ignore: cxx_ne_to_eq
		throw InternalException("DeltaDistinct: rewritten child binding/type count mismatch");
	}
	// CompileChild's contract adds exactly one multiplicity output to the original DISTINCT columns.
	if (child_bindings.size() != original_bindings.size() + 1) { // mull-ignore: cxx_ne_to_eq,cxx_add_to_sub
		throw InternalException("DeltaDistinct: expected one multiplicity column in rewritten child");
	}

	// Group-by keys = all child columns EXCEPT multiplicity
	// Aggregate = COUNT(*) as openivm_distinct_count
	// Multiplicity is added as a group-by key (same pattern as aggregate delta)
	vector<unique_ptr<Expression>> aggregates;
	aggregates.push_back(MakeCountStar(openivm::DISTINCT_COUNT_COL));
	vector<unique_ptr<Expression>> groups;
	const idx_t child_output_count = child_bindings.size();
	// The validated binding/type vectors define this exact traversal; changing the bound is invalid planner state.
	for (idx_t i = 0; i < child_output_count; // mull-ignore: cxx_lt_to_ge,cxx_lt_to_le
	     i++) {
		if (child_bindings[i] == input_mul_binding) {
			continue; // skip multiplicity — added separately below
		}
		groups.push_back(make_uniq<BoundColumnRefExpression>(child_types[i], child_bindings[i]));
	}
	groups.push_back(make_uniq<BoundColumnRefExpression>(openivm::MULTIPLICITY_COL, input.mul_type, input_mul_binding));
	auto agg_node = MakeGroupedAggregate(binder, std::move(groups), std::move(aggregates), std::move(rewritten_child));
	const TableIndex group_index = agg_node->group_index;
	ColumnBinding mod_mul_binding {group_index, ProjectionIndex(agg_node->groups.size() - 1)};

	// Remap parent references: each original DISTINCT output binding (child's i-th binding)
	// is replaced with the new aggregate's group output binding (group_index, group_position).
	// Parent projections/filters holding BCRs to the old bindings will now resolve to the
	// aggregate's new group columns.
	//
	// Stop the walk at the old DISTINCT node itself (still in the tree — the caller will
	// swap it out for our new aggregate after we return). This prevents the replacer from
	// descending into the already-rewritten UNION subtree below, where the same bindings
	// are still valid (they are the UNION's genuine output bindings).
	//
	// Every non-multiplicity child output, in order, is a group and corresponds to one original DISTINCT output.
	// The cardinality contract above guarantees this; retain the check to diagnose future compiler regressions.
	if (agg_node->groups.size() != original_bindings.size() + 1) { // mull-ignore: cxx_ne_to_eq
		throw InternalException("DeltaDistinct: rewritten child did not expose every original output binding");
	}
	ColumnBindingReplacer replacer;
	for (idx_t i = 0; i < original_bindings.size(); i++) {
		replacer.replacement_bindings.emplace_back(original_bindings[i],
		                                           ColumnBinding(group_index, ProjectionIndex(i)));
	}
	replacer.stop_operator = input.plan.get();
	replacer.VisitOperator(*input.root);

	OPENIVM_DEBUG_PRINT("[DeltaDistinct] Done, replaced with AGGREGATE (%zu groups + 1 count), mul_binding: "
	                    "table=%lu col=%lu\n",
	                    agg_node->groups.size() - 1, (unsigned long)mod_mul_binding.table_index.index,
	                    (unsigned long)mod_mul_binding.column_index.GetIndex());

	return {std::move(agg_node), mod_mul_binding};
}

} // namespace duckdb
