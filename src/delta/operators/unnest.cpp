#include "delta/delta_operator.hpp"

#include "core/openivm_constants.hpp"
#include "core/openivm_debug.hpp"
#include "delta/operators/join.hpp"
#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_unnest_expression.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

namespace duckdb {

namespace {

unique_ptr<Expression> PreserveEmptyUnnestKeys(DeltaOperatorInput &input, ColumnBinding &weight_binding,
                                               column_binding_set_t &list_bindings) {
	auto &child = input.plan->children[0];
	auto bindings = child->GetColumnBindings();
	auto weight_position = FindBindingPosition(*child, weight_binding, "DeltaUnnest");
	auto list_index = input.context.input.optimizer.binder.GenerateTableIndex();
	vector<unique_ptr<Expression>> columns;
	for (idx_t i = 0; i < bindings.size(); i++) {
		columns.push_back(make_uniq<BoundColumnRefExpression>(child->types[i], bindings[i]));
	}

	vector<unique_ptr<Expression>> nonempty;
	for (auto &expr : input.plan->expressions) {
		auto &list = expr->Cast<BoundUnnestExpression>().ChildMutable();
		auto type = list->GetReturnType();
		// The binder casts fixed arrays to lists. An UNNEST of untyped NULL always emits nothing.
		if (type.id() != LogicalTypeId::LIST) {
			continue;
		}
		if (input.GuardsZeroWeightMarkers()) {
			auto weighted = CompareWeightToZero(ExpressionType::COMPARE_NOTEQUAL, input.mul_type, weight_binding);
			list = make_uniq<BoundCaseExpression>(std::move(weighted), std::move(list),
			                                      make_uniq<BoundConstantExpression>(Value(type)));
		}
		auto binding = ColumnBinding(list_index, ProjectionIndex(columns.size()));
		list_bindings.insert(binding);
		columns.push_back(std::move(list));
		list = make_uniq<BoundColumnRefExpression>(type, binding);
		auto &element_type = ListType::GetChildType(type);
		nonempty.push_back(
		    BoundComparisonExpression::Create(ExpressionType::COMPARE_NOTEQUAL, list->Copy(),
		                                      make_uniq<BoundConstantExpression>(Value::LIST(element_type, {}))));
		if (nonempty.size() == 1) {
			// A singleton pads an empty first list exactly as UNNEST pads it when another list has rows.
			list = make_uniq<BoundCaseExpression>(
			    nonempty.back()->Copy(), std::move(list),
			    make_uniq<BoundConstantExpression>(Value::LIST(element_type, {Value(element_type)})));
		}
	}
	if (nonempty.empty()) {
		return nullptr;
	}

	auto lists = make_uniq<LogicalProjection>(list_index, std::move(columns));
	lists->children.push_back(std::move(child));
	lists->ResolveOperatorTypes();
	child = std::move(lists);
	weight_binding = ColumnBinding(list_index, ProjectionIndex(weight_position));
	input.context.zero_weight_markers = true;
	OPENIVM_DEBUG_PRINT("[DeltaUnnest] Preserving keys of empty outer-join expansions\n");
	return make_uniq<BoundCaseExpression>(
	    BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_OR, std::move(nonempty)),
	    make_uniq<BoundColumnRefExpression>(input.mul_type, weight_binding),
	    make_uniq<BoundConstantExpression>(Value::INTEGER(0)));
}

} // namespace

DeltaPlanFragment CompileUnnestDelta(DeltaOperatorInput input) {
	LogDeltaOperatorStrategy(input, DeltaOperatorStrategy::UNNEST_LINEAR);
	if (input.plan->children.size() != 1) {
		throw InternalException("DeltaUnnest: expected exactly one child");
	}

	auto original_bindings = input.plan->GetColumnBindings();
	auto *original_unnest = input.plan.get();
	auto child_mul = input.CompileChild(input.plan->children[0], input.root);
	input.plan->children[0] = std::move(child_mul.op);
	AppendBindingsToJoinProjectionMaps(*input.plan, {child_mul.mul_binding});
	column_binding_set_t list_bindings;
	unique_ptr<Expression> weight;
	if (!input.copied_subtree && (input.context.model.has_outer_join_keys || input.GuardsZeroWeightMarkers())) {
		weight = PreserveEmptyUnnestKeys(input, child_mul.mul_binding, list_bindings);
	}
	if (!weight) {
		weight = make_uniq<BoundColumnRefExpression>(input.mul_type, child_mul.mul_binding);
	}
	weight->SetAlias(openivm::MULTIPLICITY_COL);
	input.plan->ResolveOperatorTypes();

	auto output_bindings = input.plan->GetColumnBindings();
	auto output_types = input.plan->types;
	vector<unique_ptr<Expression>> projection_exprs;
	auto projection_index = input.context.input.optimizer.binder.GenerateTableIndex();
	ColumnBindingReplacer replacer;
	idx_t visible_output_idx = 0;
	for (idx_t i = 0; i < output_bindings.size(); i++) {
		if (output_bindings[i] == child_mul.mul_binding || list_bindings.count(output_bindings[i])) {
			continue;
		}
		// Equality is already out of bounds for the original_bindings access below.
		if (visible_output_idx >= original_bindings.size()) { // mull-ignore: cxx_ge_to_gt
			throw InternalException("DeltaUnnest: rewritten plan exposed more than %llu visible output bindings",
			                        (idx_t)original_bindings.size());
		}
		projection_exprs.push_back(make_uniq<BoundColumnRefExpression>(output_types[i], output_bindings[i]));
		replacer.replacement_bindings.emplace_back(
		    original_bindings[visible_output_idx],
		    ColumnBinding(TableIndex(projection_index), ProjectionIndex(visible_output_idx)));
		visible_output_idx++;
	}
	if (visible_output_idx != original_bindings.size()) {
		throw InternalException("DeltaUnnest: expected %llu visible output bindings, found %llu",
		                        (idx_t)original_bindings.size(), visible_output_idx);
	}
	projection_exprs.push_back(std::move(weight));

	replacer.stop_operator = original_unnest;
	replacer.VisitOperator(*input.root);

	auto projection = make_uniq<LogicalProjection>(projection_index, std::move(projection_exprs));
	projection->children.push_back(std::move(input.plan));
	projection->ResolveOperatorTypes();

	auto mul_binding = projection->GetColumnBindings().back();
	OPENIVM_DEBUG_PRINT("[DeltaUnnest] Done, mul_binding: table=%lu col=%lu\n",
	                    (unsigned long)mul_binding.table_index.index,
	                    (unsigned long)mul_binding.column_index.GetIndex());
	return {std::move(projection), mul_binding};
}

} // namespace duckdb
