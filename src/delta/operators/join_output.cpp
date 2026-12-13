#include "delta/operators/join.hpp"

#include "core/openivm_debug.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/operator/logical_empty_result.hpp"
#include "duckdb/planner/operator/logical_join.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"

#include <algorithm>

namespace duckdb {

unique_ptr<Expression> BindBinaryOperator(Binder &binder, const string &op, unique_ptr<Expression> lhs,
                                          unique_ptr<Expression> rhs) {
	vector<unique_ptr<Expression>> args;
	args.push_back(std::move(lhs));
	args.push_back(std::move(rhs));
	ErrorData error;
	FunctionBinder function_binder(binder);
	auto result = function_binder.BindScalarFunction(DEFAULT_SCHEMA, Identifier(op), std::move(args), error, true);
	if (!result) {
		throw InternalException("DeltaJoin: failed to bind '%s': %s", op, error.RawMessage());
	}
	return result;
}

// Combined multiplicity: (-1)^(k-1) * ∏ w_i where k = |mask|.
// Z-set bilinear product times a Möbius inclusion-exclusion sign.
//
// The IE sign is required because OpenIVM's "current base" scan reads
// R_now = R_old + ΔR (deltas have already been applied to the source by
// the RefreshInsertRule at DML time). Expanding
//   Δ(R⋈S) = (R_old+ΔR)⋈(S_old+ΔS) − R_old⋈S_old
// gives an inclusion-exclusion sum: terms with k delta-side leaves carry
// sign (-1)^(k-1) so the overcounting from "current includes pending"
// cancels exactly. This is NOT the textbook DBSP delta-join formula
// (which uses old bases and gives all-positive terms) — it is the
// algebraically equivalent Möbius form for OpenIVM's data layout.
// Telescoping N-term deltas read disjoint states and therefore omit the sign.
unique_ptr<Expression> BuildJoinMultiplicityProduct(Binder &binder, const LogicalType &mul_type,
                                                    const vector<ColumnBinding> &mul_bindings, bool mobius_sign) {
	if (mul_bindings.empty()) {
		throw InternalException("DeltaJoin: cannot build an empty multiplicity product");
	}
	unique_ptr<Expression> product = make_uniq<BoundColumnRefExpression>(mul_type, mul_bindings[0]);
	for (size_t i = 1; i < mul_bindings.size(); i++) {
		product = BindBinaryOperator(binder, "*", std::move(product),
		                             make_uniq<BoundColumnRefExpression>(mul_type, mul_bindings[i]));
	}
	// Apply Möbius sign: (-1)^(k-1). Only flip when k is even.
	if (mobius_sign && mul_bindings.size() % 2 == 0) {
		product =
		    BindBinaryOperator(binder, "*", make_uniq<BoundConstantExpression>(Value::INTEGER(-1)), std::move(product));
	}
	return product;
}

unique_ptr<LogicalOperator> FinalizeJoinTerm(Binder &binder, unique_ptr<LogicalOperator> term,
                                             column_binding_set_t hidden, const vector<ColumnBinding> &mul_bindings,
                                             const LogicalType &mul_type, bool mobius_sign) {
	term->ResolveOperatorTypes();
	hidden.insert(mul_bindings.begin(), mul_bindings.end());
	auto term_bindings = term->GetColumnBindings();
	vector<unique_ptr<Expression>> exprs;
	for (idx_t i = 0; i < term_bindings.size(); i++) {
		if (!hidden.count(term_bindings[i])) {
			exprs.push_back(make_uniq<BoundColumnRefExpression>(term->types[i], term_bindings[i]));
		}
	}
	exprs.push_back(BuildJoinMultiplicityProduct(binder, mul_type, mul_bindings, mobius_sign));
	auto projection = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(exprs));
	projection->children.push_back(std::move(term));
	projection->ResolveOperatorTypes();
	return std::move(projection);
}

unique_ptr<LogicalOperator> AssembleJoinUnionAll(vector<unique_ptr<LogicalOperator>> &terms,
                                                 const vector<LogicalType> &types, Binder &binder) {
	if (terms.empty()) {
		return EmptyDeltaResult(binder, types).op;
	}
	// One n-ary UNION ALL keeps the plan and the emitted SQL flat. Nested binary unions over 2^N - 1 terms emit one
	// CTE per union, and DuckDB plans every CTE of a WITH list as another nested node, overflowing a 1 MB stack.
	unique_ptr<LogicalOperator> result;
	if (terms.size() == 1) {
		result = std::move(terms[0]);
	} else {
		result = make_uniq<LogicalSetOperation>(binder.GenerateTableIndex(), types.size(), std::move(terms),
		                                        LogicalOperatorType::LOGICAL_UNION, true);
		result->types = types;
	}

	auto union_bindings = result->GetColumnBindings();
	vector<unique_ptr<Expression>> clean_exprs;
	for (idx_t i = 0; i < union_bindings.size(); i++) {
		clean_exprs.push_back(make_uniq<BoundColumnRefExpression>(types[i], union_bindings[i]));
	}
	auto clean_proj = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(clean_exprs));
	clean_proj->children.push_back(std::move(result));
	clean_proj->ResolveOperatorTypes();
	return std::move(clean_proj);
}

ColumnBinding ReplaceJoinOutputBindings(LogicalOperator &root, LogicalOperator &replaced,
                                        const vector<ColumnBinding> &original_bindings,
                                        const vector<ColumnBinding> &replacement_bindings) {
	if (replacement_bindings.size() != original_bindings.size() + 1) {
		throw InternalException("Join rewrite produced %zu bindings for %zu original columns and multiplicity",
		                        replacement_bindings.size(), original_bindings.size());
	}
	OPENIVM_DEBUG_PRINT("[DeltaJoin] Binding replacement: %zu mappings\n", original_bindings.size());
	ColumnBindingReplacer replacer;
	for (idx_t i = 0; i < original_bindings.size(); ++i) {
		replacer.replacement_bindings.emplace_back(original_bindings[i], replacement_bindings[i]);
	}
	replacer.stop_operator = &replaced;
	replacer.VisitOperator(root);
	return replacement_bindings.back();
}

idx_t FindBindingPosition(LogicalOperator &op, const ColumnBinding &binding, const char *context_label) {
	auto bindings = op.GetColumnBindings();
	// The <= mutant indexes one past bindings.
	for (idx_t binding_idx = 0; binding_idx < bindings.size(); binding_idx++) { // mull-ignore: cxx_lt_to_le
		if (bindings[binding_idx] == binding) {
			return binding_idx;
		}
	}
	throw InternalException("%s: multiplicity binding %s is not exposed by %s", context_label,
	                        binding.ToString().c_str(), op.GetName().c_str());
}

void AppendBindingsToJoinProjectionMaps(LogicalOperator &op, const column_binding_set_t &bindings) {
	// Children first: a join's child bindings already reflect the child's own projection maps.
	for (auto &child : op.children) {
		if (child) {
			AppendBindingsToJoinProjectionMaps(*child, bindings);
		}
	}
	// Every LogicalJoin (comparison, ANY, DELIM) applies its projection maps in GetColumnBindings the same way.
	// The UNNEST walker already covered all of them; the DELIM_JOIN walker saw only comparison joins.
	auto *join = dynamic_cast<LogicalJoin *>(&op);
	if (!join) {
		return;
	}
	bool changed = false;
	for (idx_t child_idx = 0; child_idx < MinValue<idx_t>(op.children.size(), 2); child_idx++) {
		auto &proj_map = child_idx == 0 ? join->left_projection_map : join->right_projection_map;
		if (proj_map.empty()) {
			continue;
		}
		auto child_bindings = op.children[child_idx]->GetColumnBindings();
		for (auto projected_idx : proj_map) {
			// Equality is valid: the largest valid index is size - 1.
			if (projected_idx >= child_bindings.size()) { // mull-ignore: cxx_ge_to_gt
				throw InternalException(
				    "Join projection map index %llu out of bounds for child %llu with %llu bindings",
				    (idx_t)projected_idx, child_idx, (idx_t)child_bindings.size());
			}
		}
		for (idx_t binding_idx = 0; binding_idx < child_bindings.size(); binding_idx++) {
			if (bindings.count(child_bindings[binding_idx]) &&
			    std::find(proj_map.begin(), proj_map.end(), binding_idx) == proj_map.end()) {
				proj_map.push_back(ProjectionIndex(binding_idx));
				changed = true;
			}
		}
	}
	if (changed) {
		join->ResolveOperatorTypes();
	}
}

} // namespace duckdb
