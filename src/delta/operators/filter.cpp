#include "delta/delta_operator.hpp"
#include "delta/delta_helpers.hpp"

#include <algorithm>
#include "core/openivm_debug.hpp"
#include "delta/operators/join.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_unnest.hpp"

namespace duckdb {

namespace {

bool ReferencesAny(const Expression &expr, const column_binding_set_t &bindings) {
	bool found = false;
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
	    expr, [&](const BoundColumnRefExpression &colref) { found = found || bindings.count(colref.Binding()); });
	return found;
}

// Follow nullable-side bindings through expressions that read them.
void CollectNullPaddedBindings(LogicalOperator &op, column_binding_set_t &bindings) {
	for (auto &child : op.children) {
		CollectNullPaddedBindings(*child, bindings);
	}
	if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN || op.type == LogicalOperatorType::LOGICAL_ANY_JOIN) {
		auto join_type = op.Cast<LogicalJoin>().join_type;
		for (idx_t side = 0; side < 2; side++) {
			if ((join_type == JoinType::OUTER || join_type == (side == 0 ? JoinType::RIGHT : JoinType::LEFT))) {
				for (auto &binding : op.children[side]->GetColumnBindings()) {
					bindings.insert(binding);
				}
			}
		}
	} else if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
		auto &projection = op.Cast<LogicalProjection>();
		for (idx_t i = 0; i < projection.expressions.size(); i++) {
			if (ReferencesAny(*projection.expressions[i], bindings)) {
				bindings.insert(ColumnBinding(projection.table_index, ProjectionIndex(i)));
			}
		}
	} else if (op.type == LogicalOperatorType::LOGICAL_UNNEST) {
		auto &unnest = op.Cast<LogicalUnnest>();
		// Side-by-side lists are NULL-padded to the longest list, so one input can affect every output.
		if (std::any_of(unnest.expressions.begin(), unnest.expressions.end(),
		                [&](const unique_ptr<Expression> &expr) { return ReferencesAny(*expr, bindings); })) {
			for (auto index : ProjectionIndex::GetIndexes(unnest.expressions.size())) {
				bindings.insert(ColumnBinding(unnest.unnest_index, index));
			}
		}
	}
}

// Preserved-side join keys of the outer joins below `op`, followed through projections that pass them on unchanged.
// The key-recompute refresh reads only these from a delta row.
void CollectOuterJoinKeyBindings(LogicalOperator &op, column_binding_set_t &bindings) {
	for (auto &child : op.children) {
		CollectOuterJoinKeyBindings(*child, bindings);
	}
	if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		auto &join = op.Cast<LogicalComparisonJoin>();
		bool left_preserved = join.join_type == JoinType::LEFT || join.join_type == JoinType::OUTER;
		bool right_preserved = join.join_type == JoinType::RIGHT || join.join_type == JoinType::OUTER;
		auto add = [&](const Expression &side) {
			if (side.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
				bindings.insert(side.Cast<BoundColumnRefExpression>().Binding());
			}
		};
		for (auto &condition : join.conditions) {
			if (!condition.IsComparison()) {
				continue;
			}
			if (left_preserved) {
				add(condition.GetLHS());
			}
			if (right_preserved) {
				add(condition.GetRHS());
			}
		}
	} else if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
		auto &projection = op.Cast<LogicalProjection>();
		for (idx_t i = 0; i < projection.expressions.size(); i++) {
			auto &expr = *projection.expressions[i];
			if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
			    bindings.count(expr.Cast<BoundColumnRefExpression>().Binding())) {
				bindings.insert(ColumnBinding(projection.table_index, ProjectionIndex(i)));
			}
		}
	}
}

} // namespace

void RelaxNullPaddedFilters(LogicalOperator &op) {
	for (auto &child : op.children) {
		RelaxNullPaddedFilters(*child);
	}
	if (op.type != LogicalOperatorType::LOGICAL_FILTER) {
		return;
	}
	column_binding_set_t null_padded;
	CollectNullPaddedBindings(*op.children[0], null_padded);
	for (auto &expr : op.expressions) {
		if (ReferencesAny(*expr, null_padded)) {
			expr = make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
		}
	}
}

DeltaPlanFragment CompileFilterDelta(DeltaOperatorInput input) {
	OPENIVM_DEBUG_PRINT("[DeltaFilter] Rewriting FILTER node, %zu filter expressions\n",
	                    input.plan->expressions.size());

	// HAVING clause: FILTER above AGGREGATE (possibly with intermediate PROJECTIONs).
	// Strip the filter from the delta plan — the delta only needs to identify affected
	// groups, not evaluate the HAVING condition. Group-recompute re-evaluates HAVING.
	if (!input.plan->expressions.empty()) {
		auto *walk = input.plan->children[0].get();
		// CREATE-time normalization usually removes HAVING. This remains for copied/internal plans whose exact
		// PROJECTION chain is a planner-shape contract rather than independently observable SQL behavior.
		while (walk->type == LogicalOperatorType::LOGICAL_PROJECTION && // mull-ignore: cxx_eq_to_ne
		       !walk->children.empty()) {                               // mull-ignore: cxx_remove_negation
			walk = walk->children[0].get();
		}
		if (walk->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) { // mull-ignore: cxx_eq_to_ne
			LogDeltaOperatorStrategy(input, DeltaOperatorStrategy::FILTER_HAVING_STRIP);
			OPENIVM_DEBUG_PRINT("[DeltaFilter] HAVING filter above AGGREGATE -- stripping from delta\n");
			return input.CompileChild(input.plan->children[0], input.root);
		}
	}

	// A key-recompute projection over an outer join (BuildLeftJoinProjectionRefresh) reads its delta rows to find
	// the preserved-side keys whose output may change. A predicate on NULL-padded columns is not linear in the
	// NULL-supplying input: a match it rejects can still retract the key's NULL-padded row (#334). Rows the
	// predicate rejects therefore stay in the delta with weight 0, which names their key without adding rows.
	bool keep_rejected_keys = false;
	if (!input.context.scope_key_positions.empty()) {
		// A scope-key refresh reads no join key from a rejected row, so such a predicate only goes. This also holds
		// in a join term, where the filter is a leaf of the join group.
		RelaxNullPaddedFilters(*input.plan);
	}
	// Output positions of the outer-join keys, read before the child becomes a delta plan without outer joins.
	vector<bool> key_positions;
	if (!input.copied_subtree && input.context.model.type == RefreshType::SIMPLE_PROJECTION) {
		column_binding_set_t null_padded;
		CollectNullPaddedBindings(*input.plan->children[0], null_padded);
		keep_rejected_keys =
		    std::any_of(input.plan->expressions.begin(), input.plan->expressions.end(),
		                [&](const unique_ptr<Expression> &expr) { return ReferencesAny(*expr, null_padded); });
		if (keep_rejected_keys) {
			column_binding_set_t keys;
			CollectOuterJoinKeyBindings(*input.plan->children[0], keys);
			for (auto &binding : input.plan->GetColumnBindings()) {
				key_positions.push_back(keys.count(binding) > 0);
			}
		}
	}
	LogDeltaOperatorStrategy(input, keep_rejected_keys ? DeltaOperatorStrategy::FILTER_OUTER_JOIN_KEY_MARKER
	                                                   : DeltaOperatorStrategy::FILTER_LINEAR);

	auto &child = input.plan->children[0];
	auto child_mul = [&] {
		if (input.copied_subtree && child->type == LogicalOperatorType::LOGICAL_GET) {
			auto &get = child->Cast<LogicalGet>();
			if (!get.projection_ids.empty() && get.GetTable()) {
				// Positional maps in the join term expect the scan's visible layout through the filter.
				OPENIVM_DEBUG_PRINT("[DeltaFilter] Preserving projected scan bindings in join term\n");
				DeltaSourceCache source_cache;
				return CompileRegularLeafDelta(input, input.context.input.context, input.context.input.optimizer.binder,
				                               child, input.root, source_cache);
			}
		}
		return input.CompileChild(child, input.root);
	}();
	child = std::move(child_mul.op);
	ColumnBinding child_mul_binding = child_mul.mul_binding;

	if (input.plan->expressions.empty()) {
		OPENIVM_DEBUG_PRINT("[DeltaFilter] Empty filter, passing through child directly\n");
		input.plan->children[0]->Verify(input.context.input.context);
		return {std::move(input.plan->children[0]), child_mul_binding};
	}

	if (keep_rejected_keys) {
		// child -> (child columns, predicate) -> (keys, CASE WHEN predicate THEN column END, weight or 0).
		// A rejected row reaches the projections above with only its outer-join keys set: the original query never
		// evaluates them on such a row, so its other values (e.g. an uncastable string) must not reach them.
		auto &filter = input.plan->Cast<LogicalFilter>();
		auto original_bindings = input.plan->GetColumnBindings();
		auto &binder = input.context.input.optimizer.binder;
		auto child_plan = std::move(input.plan->children[0]);
		child_plan->ResolveOperatorTypes();
		unique_ptr<Expression> predicate = std::move(filter.expressions[0]);
		for (idx_t i = 1; i < filter.expressions.size(); i++) {
			predicate = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(predicate),
			                                                  std::move(filter.expressions[i]));
		}
		if (input.GuardsZeroWeightMarkers()) {
			// A marker row from a filter below stays a marker without evaluating this predicate.
			auto marker = CompareWeightToZero(ExpressionType::COMPARE_EQUAL, input.mul_type, child_mul_binding);
			predicate = make_uniq<BoundCaseExpression>(
			    std::move(marker), make_uniq<BoundConstantExpression>(Value::BOOLEAN(false)), std::move(predicate));
		}
		auto child_bindings = child_plan->GetColumnBindings();
		auto child_types = child_plan->types;
		vector<unique_ptr<Expression>> evaluated;
		for (idx_t i = 0; i < child_bindings.size(); i++) {
			evaluated.push_back(make_uniq<BoundColumnRefExpression>(child_types[i], child_bindings[i]));
		}
		evaluated.push_back(std::move(predicate));
		auto evaluated_index = binder.GenerateTableIndex();
		auto passes = make_uniq<LogicalProjection>(evaluated_index, std::move(evaluated));
		passes->children.push_back(std::move(child_plan));
		passes->ResolveOperatorTypes();
		auto passed = [&]() {
			return make_uniq<BoundColumnRefExpression>(
			    LogicalType::BOOLEAN, ColumnBinding(evaluated_index, ProjectionIndex(child_bindings.size())));
		};
		auto column = [&](const ColumnBinding &binding) {
			auto position = FindBindingPosition(*passes->children[0], binding, "DeltaFilter");
			return make_uniq<BoundColumnRefExpression>(child_types[position],
			                                           ColumnBinding(evaluated_index, ProjectionIndex(position)));
		};
		vector<unique_ptr<Expression>> expressions;
		vector<ColumnBinding> kept;
		for (auto &binding : original_bindings) {
			if (binding == child_mul_binding) {
				continue;
			}
			if (kept.size() >= key_positions.size()) {
				throw InternalException("OpenIVM filter delta exposes more columns than its base filter");
			}
			unique_ptr<Expression> value = column(binding);
			if (!key_positions[kept.size()]) {
				auto type = value->GetReturnType();
				value = make_uniq<BoundCaseExpression>(passed(), std::move(value),
				                                       make_uniq<BoundConstantExpression>(Value(type)));
			}
			expressions.push_back(std::move(value));
			kept.push_back(binding);
		}
		expressions.push_back(make_uniq<BoundCaseExpression>(passed(), column(child_mul_binding),
		                                                     make_uniq<BoundConstantExpression>(Value::INTEGER(0))));
		auto projection = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(expressions));
		projection->children.push_back(std::move(passes));
		projection->ResolveOperatorTypes();
		auto projection_bindings = projection->GetColumnBindings();
		input.plan = std::move(projection);
		auto mul_binding = ReplaceJoinOutputBindings(*input.root, *input.plan, kept, projection_bindings);
		OPENIVM_DEBUG_PRINT("[DeltaFilter] Kept outer-join keys rejected by the predicate with weight 0\n");
		input.context.zero_weight_markers = true;
		return {std::move(input.plan), mul_binding};
	}

	auto plan_as_filter = unique_ptr_cast<LogicalOperator, LogicalFilter>(std::move(input.plan));
	if (input.GuardsZeroWeightMarkers()) {
		// Marker rows pass unevaluated: they carry keys, not output rows.
		for (auto &expr : plan_as_filter->expressions) {
			auto marker = CompareWeightToZero(ExpressionType::COMPARE_EQUAL, input.mul_type, child_mul_binding);
			expr = make_uniq<BoundCaseExpression>(
			    std::move(marker), make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)), std::move(expr));
		}
	}
	plan_as_filter->ResolveOperatorTypes();
	if (!plan_as_filter->projection_map.empty()) {
		OPENIVM_DEBUG_PRINT("[DeltaFilter] Filter has projection_map, adding mul column index\n");
		plan_as_filter->projection_map.emplace_back(
		    FindBindingPosition(*plan_as_filter->children[0], child_mul_binding, "DeltaFilter"));
	}
	OPENIVM_DEBUG_PRINT("[DeltaFilter] Done, mul_binding: table=%lu col=%lu\n",
	                    (unsigned long)child_mul_binding.table_index.index,
	                    (unsigned long)child_mul_binding.column_index.GetIndex());
	return {std::move(plan_as_filter), child_mul_binding};
}

} // namespace duckdb
