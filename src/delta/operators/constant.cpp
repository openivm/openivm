#include "delta/delta_operator.hpp"

#include "core/openivm_constants.hpp"
#include "core/openivm_debug.hpp"
#include "delta/delta_helpers.hpp"

namespace duckdb {

DeltaPlanFragment CompileConstantZeroDelta(DeltaOperatorInput input) {
	LogDeltaOperatorStrategy(input, DeltaOperatorStrategy::CONSTANT_ZERO_DELTA);
	vector<LogicalType> output_types = input.plan->types;
	output_types.push_back(input.mul_type);

	OPENIVM_DEBUG_PRINT("[Delta Operator] %s constant leaf -- returning empty delta\n",
	                    LogicalOperatorToString(input.plan->type).c_str());
	return EmptyDeltaResult(input.context.input.optimizer.binder, output_types);
}

DeltaPlanFragment CompileStaticConstantLeaf(DeltaOperatorInput input) {
	LogDeltaOperatorStrategy(input, DeltaOperatorStrategy::CONSTANT_STATIC);
	auto bindings = input.plan->GetColumnBindings();
	// Logical operators expose exactly one type per output binding.
	if (bindings.size() != input.plan->types.size()) { // mull-ignore: cxx_ne_to_eq
		throw InternalException("DeltaConstant: static leaf binding/type count mismatch");
	}
	auto projection = AppendConstantMultiplicity(input.context.input.optimizer.binder, std::move(input.plan), 1);
	projection->expressions.back()->SetAlias(Identifier(openivm::MULTIPLICITY_COL));
	auto mul_binding = projection->GetColumnBindings().back();

	OPENIVM_DEBUG_PRINT("[Delta Operator] %s constant leaf -- appended static multiplicity for copied subtree\n",
	                    LogicalOperatorToString(projection->children[0]->type).c_str());
	return {std::move(projection), mul_binding};
}

} // namespace duckdb
