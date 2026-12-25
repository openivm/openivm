#include "core/ivm_view_classifier.hpp"

#include "core/ivm_delta_model.hpp"
#include "core/incremental_checker.hpp"
#include "core/openivm_debug.hpp"
#include "core/plan_rewrite.hpp"
#include "core/sql_utils.hpp"
#include "core/spark_expression_marker.hpp"
#include "core/vector_utils.hpp"
#include "rules/column_hider.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_distinct.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"

#include <algorithm>
#include <unordered_set>

namespace duckdb {

namespace {

static void AddVisibleGroupNames(vector<string> &group_columns, const vector<string> &names) {
	for (auto &name : names) {
		if (!IncrementalTableNames::IsInternalColumn(name)) {
			group_columns.push_back(name);
		}
	}
}

static bool ResolvesToAggregateValueBinding(TableIndex table_index, ProjectionIndex column_index,
                                            const CreateMVPlanFacts &facts) {
	for (auto *aggregate : facts.aggregates) {
		if (aggregate && aggregate->group_index == facts.analysis.group_index &&
		    ResolvesToOutputBinding(table_index, column_index, aggregate->aggregate_index,
		                            aggregate->expressions.size(), facts, true)) {
			return true;
		}
	}
	return false;
}

// A scalar expression over aggregate values and constants changes the payload, not the group key.
static bool CollectAggregateExpressionInputs(const Expression &expr, const CreateMVPlanFacts &facts,
                                             bool &has_aggregate, idx_t depth = 0) {
	if (depth > 16 || expr.IsVolatile() || expr.RequiresRebind()) {
		return false;
	}
	if (expr.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
		auto binding = expr.Cast<BoundColumnRefExpression>().Binding();
		if (ResolvesToAggregateValueBinding(binding.table_index, binding.column_index, facts)) {
			has_aggregate = true;
			return true;
		}
		auto projection = facts.projections_by_index.find(binding.table_index);
		return projection != facts.projections_by_index.end() &&
		       binding.column_index < projection->second->expressions.size() &&
		       CollectAggregateExpressionInputs(*projection->second->expressions[binding.column_index], facts,
		                                        has_aggregate, depth + 1);
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
		return true;
	}
	// The binding check already unwraps COALESCE(x, NULL). A real default changes
	// unmatched rows and must keep the current-diff path (#367).
	if (expr.GetExpressionType() == ExpressionType::OPERATOR_COALESCE) {
		return false;
	}
	bool valid = true;
	bool has_child = false;
	ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) {
		has_child = true;
		valid = valid && CollectAggregateExpressionInputs(child, facts, has_aggregate, depth + 1);
	});
	return has_child && valid;
}

static bool VisibleOutputIsDerivedAggregate(const CreateMVPlanFacts &facts, const ColumnBinding &binding) {
	auto projection = facts.projections_by_index.find(binding.table_index);
	if (projection == facts.projections_by_index.end() ||
	    binding.column_index >= projection->second->expressions.size()) {
		return false;
	}
	bool has_aggregate = false;
	return CollectAggregateExpressionInputs(*projection->second->expressions[binding.column_index], facts,
	                                        has_aggregate) &&
	       has_aggregate;
}

static void AddVisibleNonAggregateOutputNames(vector<string> &group_columns, const CreateMVPlanFacts &facts,
                                              const vector<string> &output_names, idx_t visible_output_count,
                                              bool allow_derived_aggregates = false) {
	auto *root = facts.root;
	if (allow_derived_aggregates && root && root->type == LogicalOperatorType::LOGICAL_CREATE_TABLE &&
	    root->children.size() == 1) {
		root = root->children[0].get();
	}
	auto bindings = root ? root->GetColumnBindings() : vector<ColumnBinding>();
	auto is_aggregate = [&](idx_t i) {
		if (i < bindings.size()) {
			return ResolvesToAggregateValueBinding(bindings[i].table_index, bindings[i].column_index, facts) ||
			       (allow_derived_aggregates && VisibleOutputIsDerivedAggregate(facts, bindings[i]));
		}
		if (facts.first_projection && i < facts.first_projection->expressions.size()) {
			auto *ref = GetColumnRefThroughCasts(facts.first_projection->expressions[i].get());
			return ref &&
			       ResolvesToAggregateValueBinding(ref->Binding().table_index, ref->Binding().column_index, facts);
		}
		return ContainsCI(facts.analysis.aggregate_columns, output_names[i]);
	};
	for (idx_t i = 0; i < MinValue<idx_t>(output_names.size(), visible_output_count); i++) {
		if (!IncrementalTableNames::IsInternalColumn(output_names[i]) && !is_aggregate(i)) {
			group_columns.push_back(output_names[i]);
		}
	}
}

static bool HasVisibleNonGroupNonAggregateOutput(const DeltaViewModel &model, const CreateMVPlanFacts &facts,
                                                 const vector<string> &output_names, idx_t visible_output_count) {
	vector<string> names;
	AddVisibleNonAggregateOutputNames(names, facts, output_names, visible_output_count);
	return std::any_of(names.begin(), names.end(),
	                   [&](const string &name) { return !ContainsCI(model.group_columns, name); });
}

static bool GroupColumnsAreVisibleOutputs(const vector<string> &group_columns, const vector<string> &output_names,
                                          idx_t visible_output_count) {
	auto end =
	    output_names.begin() + NumericCast<ptrdiff_t>(MinValue<idx_t>(output_names.size(), visible_output_count));
	case_insensitive_set_t visible(output_names.begin(), end);
	return !group_columns.empty() && std::all_of(group_columns.begin(), group_columns.end(),
	                                             [&](const string &name) { return visible.count(name); });
}

static void AddJoinKeyGroupColumns(const CreateMVPlanFacts &facts, const vector<string> &output_names,
                                   vector<string> &aggregate_columns, vector<DeltaStrategyReason> &strategy_reasons) {
	auto *top_proj_ptr = facts.first_projection;
	auto *cjoin = facts.comparison_joins.empty() ? nullptr : facts.comparison_joins.front();
	if (!top_proj_ptr || !cjoin) {
		return;
	}

	column_binding_set_t keys;
	for (auto &cond : cjoin->conditions) {
		if (!cond.IsComparison()) {
			continue;
		}
		// In a latest-row join, a.g = max(g) compares a payload that can change
		// without changing the group. Neither side supplies a stable group key.
		auto sides = {cond.LeftReference().get(), cond.RightReference().get()};
		if (std::any_of(sides.begin(), sides.end(), [&](auto *side) {
			    auto *ref = GetColumnRefThroughCasts(side);
			    return ref &&
			           ResolvesToAggregateValueBinding(ref->Binding().table_index, ref->Binding().column_index, facts);
		    })) {
			continue;
		}
		for (auto *side : sides) {
			if (side->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
				keys.insert(side->Cast<BoundColumnRefExpression>().Binding());
			}
		}
	}
	auto &expressions = top_proj_ptr->expressions;
	for (idx_t i = 0; i < expressions.size(); i++) {
		auto &expr = *expressions[i];
		if (expr.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
			continue;
		}
		// A projection over the join that passes the key through unchanged (SELECT * over a view or a
		// subquery) is still the join key (#376). Follow bare column references down to it.
		auto binding = expr.Cast<BoundColumnRefExpression>().Binding();
		for (int depth = 0; depth < 16 && !keys.count(binding); depth++) {
			auto projection_it = facts.projections_by_index.find(binding.table_index);
			if (projection_it == facts.projections_by_index.end() ||
			    binding.column_index >= projection_it->second->expressions.size()) {
				break;
			}
			auto &inner = *projection_it->second->expressions[binding.column_index];
			if (inner.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
				break;
			}
			binding = inner.Cast<BoundColumnRefExpression>().Binding();
		}
		if (!keys.count(binding)) {
			continue;
		}
		auto col_name = expr.GetAlias().GetIdentifierName();
		if (col_name.empty()) {
			col_name = i < output_names.size() && !output_names[i].empty() &&
			                   !IncrementalTableNames::IsInternalColumn(output_names[i])
			               ? output_names[i]
			               : expr.GetName().GetIdentifierName();
		}
		if (IncrementalTableNames::IsInternalColumn(col_name)) {
			continue;
		}

		if (!ContainsCI(aggregate_columns, col_name)) {
			aggregate_columns.push_back(col_name);
			AddUnique(strategy_reasons, DeltaStrategyReason::JOIN_KEY_GROUP_FALLBACK);
		}
	}
}

static string UnsupportedSetOperationReason(const CreateMVPlanFacts &facts) {
	if (facts.has_unsupported_set_operation) {
		return "INTERSECT or EXCEPT";
	}
	if (facts.has_pivot) {
		return "PIVOT";
	}
	// The EXISTS rewrite only falls back to the stored SQL. When the plan has its own reason for full refresh
	// (a non-deterministic expression, an unsupported operator), that reason is the one to report (#366).
	if (!facts.analysis.incremental_compatible && !facts.analysis.incompatible_reason.empty()) {
		return facts.analysis.incompatible_reason;
	}
	return "an EXISTS subquery whose rewritten plan could not be stored as SQL";
}

// The construct that keeps the view from incremental maintenance, or empty.
static string UnsupportedConstructReason(const DeltaViewModel &model, const CreateMVPlanFacts &facts,
                                         const DeltaViewModelInput &input) {
	const auto &analysis = facts.analysis;
	const bool no_group_keys = model.group_columns.empty();
	if (facts.has_unsupported_set_operation || facts.has_pivot) {
		return UnsupportedSetOperationReason(facts);
	}
	if (analysis.found_grouping_sets && no_group_keys) {
		return "GROUPING SETS, ROLLUP or CUBE without group keys";
	}
	if (analysis.found_retained_aggregate_filter && no_group_keys && !analysis.found_minmax) {
		return "an aggregate FILTER on an ungrouped aggregate";
	}
	if (analysis.found_semi_anti_join && analysis.found_aggregation && no_group_keys) {
		return "a semi/anti join (EXISTS, IN, NOT EXISTS) under an ungrouped aggregate";
	}
	if (analysis.found_semi_anti_join && !analysis.found_aggregation && !input.semi_anti_aux_candidate) {
		return "a semi/anti join (EXISTS, IN, NOT EXISTS) in a shape semi/anti maintenance does not cover";
	}
	// Every unsupported operator, aggregate, join type, ORDER BY or volatile expression clears incremental_compatible.
	if (!analysis.incremental_compatible) {
		return analysis.incompatible_reason.empty() ? "an unsupported construct" : analysis.incompatible_reason;
	}
	return "";
}

// Output path through projections and the wrappers that keep a DISTINCT/aggregate at the top of the view.
static OutputSpine DistinctSpine(const CreateMVPlanFacts &facts) {
	return FindOutputSpine(facts.root, [](const LogicalOperator &op) {
		return op.type == LogicalOperatorType::LOGICAL_CREATE_TABLE || op.type == LogicalOperatorType::LOGICAL_FILTER ||
		       op.type == LogicalOperatorType::LOGICAL_ORDER_BY || op.type == LogicalOperatorType::LOGICAL_LIMIT ||
		       op.type == LogicalOperatorType::LOGICAL_TOP_N;
	});
}

// DISTINCT ON partitions by its targets; payload columns choose a winner within each key.
static vector<string> DistinctOnGroupColumns(const CreateMVPlanFacts &facts, const vector<string> &output_names) {
	auto spine = DistinctSpine(facts);
	if (!spine.bottom || spine.bottom->type != LogicalOperatorType::LOGICAL_DISTINCT) {
		return {};
	}
	auto &distinct = spine.bottom->Cast<LogicalDistinct>();
	if (distinct.distinct_type != DistinctType::DISTINCT_ON) {
		return {};
	}
	auto outputs =
	    spine.projections.empty() ? distinct.GetColumnBindings() : spine.projections.front()->GetColumnBindings();
	vector<string> keys;
	for (auto &target : distinct.distinct_targets) {
		auto binding = target->Cast<BoundColumnRefExpression>().Binding();
		for (auto projection = spine.projections.rbegin(); projection != spine.projections.rend(); ++projection) {
			auto &expressions = (*projection)->expressions;
			auto match = std::find_if(expressions.begin(), expressions.end(), [&](const unique_ptr<Expression> &e) {
				return e->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
				       e->Cast<BoundColumnRefExpression>().Binding() == binding;
			});
			if (match == expressions.end()) {
				return {};
			}
			binding = ColumnBinding((*projection)->table_index, ProjectionIndex(match - expressions.begin()));
		}
		auto output = std::find(outputs.begin(), outputs.end(), binding);
		if (output == outputs.end() || idx_t(output - outputs.begin()) >= output_names.size()) {
			return {};
		}
		keys.push_back(output_names[output - outputs.begin()]);
	}
	return keys;
}

static bool HasOuterProjectionOverDistinct(const CreateMVPlanFacts &facts) {
	auto spine = DistinctSpine(facts);
	return !spine.projections.empty() && spine.bottom && spine.bottom->type == LogicalOperatorType::LOGICAL_DISTINCT;
}

// One ungrouped aggregate above a tree of inner joins, e.g. SELECT SUM(a.v) FROM a JOIN b ON ...: the join delta
// is bilinear and the scalar aggregate is maintained like one over a single table. Its outputs are aggregate
// values, never keys of a join over an aggregate.
static bool IsUngroupedAggregateOverInnerJoins(const CreateMVPlanFacts &facts) {
	const auto &analysis = facts.analysis;
	if (!analysis.found_aggregation || !analysis.found_join || analysis.group_count > 0 ||
	    facts.aggregates.size() != 1 || facts.has_union_before_aggregate || analysis.found_left_join ||
	    analysis.found_semi_anti_join || analysis.found_delim_join || analysis.found_single_join ||
	    analysis.found_asof_join || analysis.found_positional_join || analysis.found_nested_aggregate ||
	    analysis.found_window || analysis.found_distinct || analysis.found_grouping_sets) {
		return false;
	}
	// The aggregate must sit above every join: only single-input operators lead to it from the root. A filter on
	// that path filters the aggregate's result, which can drop the scalar row, and the scalar UPDATE path never
	// inserts a missing row.
	for (auto *op = facts.root; op;) {
		if (op->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
			return op == facts.aggregates[0];
		}
		if (op->type == LogicalOperatorType::LOGICAL_FILTER || op->children.size() != 1) {
			return false;
		}
		op = op->children[0].get();
	}
	return false;
}

static void BuildGroupColumns(DeltaViewModel &model, const CreateMVPlanFacts &facts, const vector<string> &output_names,
                              idx_t visible_output_count) {
	const auto &analysis = facts.analysis;
	const auto group_count = analysis.group_count;
	const auto group_index = analysis.group_index;
	const bool has_union_over_agg = analysis.found_aggregation && facts.has_union_before_aggregate;
	model.union_distinct_over_agg =
	    has_union_over_agg && (analysis.found_union_distinct || (analysis.found_distinct && model.distinct_at_top));
	// Fallback group columns for GROUP_RECOMPUTE, with the reason recorded when any are found.
	auto add_fallback = [&](const vector<string> &names, DeltaStrategyReason reason, const char *label) {
		AddVisibleGroupNames(model.group_columns, names);
		if (!model.group_columns.empty()) {
			AddUnique(model.strategy_reasons, reason);
			OPENIVM_DEBUG_PRINT("[CREATE MV] %s: using %zu group columns for GROUP_RECOMPUTE\n", label,
			                    model.group_columns.size());
		}
	};

	if (analysis.found_distinct_on) {
		model.group_columns = DistinctOnGroupColumns(facts, output_names);
	} else if (model.union_distinct_over_agg) {
		model.group_columns = DeriveGroupColumnNames(facts, group_index, group_count, output_names);
	} else if (analysis.found_union_distinct && !analysis.found_aggregation) {
		add_fallback(output_names, DeltaStrategyReason::UNION_DISTINCT_GROUP_RECOMPUTE, "UNION DISTINCT");
	} else if (model.distinct_at_top) {
		AddVisibleGroupNames(model.group_columns, output_names);
	} else if (analysis.found_distinct && !analysis.found_aggregation && HasOuterProjectionOverDistinct(facts)) {
		add_fallback(output_names, DeltaStrategyReason::INNER_DISTINCT_PROJECTION_RECOMPUTE,
		             "Inner DISTINCT below an outer projection");
	} else if (group_count > 0 && group_index.IsValid()) {
		model.group_columns = DeriveGroupColumnNames(facts, group_index, group_count, output_names);
	}

	idx_t actual_visible_outputs = MinValue<idx_t>(output_names.size(), visible_output_count);
	if (analysis.found_delim_join && analysis.found_aggregation && model.group_columns.empty() &&
	    actual_visible_outputs > analysis.aggregate_types.size()) {
		idx_t key_count = actual_visible_outputs - analysis.aggregate_types.size();
		for (idx_t i = 0; i < key_count; i++) {
			if (!output_names[i].empty() && !IncrementalTableNames::IsInternalColumn(output_names[i])) {
				model.group_columns.push_back(output_names[i]);
			}
		}
		if (!model.group_columns.empty()) {
			AddUnique(model.strategy_reasons, DeltaStrategyReason::DELIM_AGGREGATE_GROUP_FALLBACK);
			OPENIVM_DEBUG_PRINT("[CREATE MV] DELIM/DEPENDENT aggregate: using %zu visible key columns for "
			                    "GROUP_RECOMPUTE\n",
			                    model.group_columns.size());
		}
	}

	if (analysis.found_delim_join && analysis.found_single_join && !analysis.found_aggregation &&
	    model.group_columns.empty()) {
		add_fallback(DeriveScalarDelimKeyColumnNames(facts, output_names),
		             DeltaStrategyReason::SCALAR_DELIM_PROJECTION_GROUP_FALLBACK, "Scalar DELIM/DEPENDENT projection");
	}

	if (analysis.found_nested_aggregate && model.group_columns.empty()) {
		add_fallback(DeriveAggregateGroupColumnNames(facts, output_names, false),
		             DeltaStrategyReason::NESTED_AGGREGATE_GROUP_FALLBACK, "Nested aggregate");
	}

	if (analysis.found_aggregation && model.group_columns.empty()) {
		add_fallback(DeriveAggregateGroupColumnNames(facts, output_names, true),
		             DeltaStrategyReason::REPEATED_CTE_AGGREGATE_GROUP_FALLBACK, "Repeated CTE aggregate under join");
	}

	DeduplicateOutputNames(model.group_columns, true);

	if (!analysis.found_asof_join && analysis.found_join && group_count > 0 && !has_union_over_agg) {
		AddJoinKeyGroupColumns(facts, output_names, model.group_columns, model.strategy_reasons);
	}
	if (!analysis.found_asof_join && analysis.found_join && analysis.found_aggregation &&
	    !model.group_columns.empty()) {
		ResolveAggregateGroupColumnsThroughJoinKeys(facts, model.group_columns, output_names);
	}

	if (analysis.found_join && analysis.found_aggregation && !IsUngroupedAggregateOverInnerJoins(facts) &&
	    !GroupColumnsAreVisibleOutputs(model.group_columns, output_names, visible_output_count)) {
		model.group_columns.clear();
		AddVisibleNonAggregateOutputNames(model.group_columns, facts, output_names, visible_output_count);
		if (!model.group_columns.empty()) {
			AddUnique(model.strategy_reasons, DeltaStrategyReason::JOIN_AGGREGATE_PROJECTION_FALLBACK);
			OPENIVM_DEBUG_PRINT("[CREATE MV] Join-over-aggregate projection: using %zu visible non-aggregate "
			                    "output columns for GROUP_RECOMPUTE\n",
			                    model.group_columns.size());
		}
		DeduplicateOutputNames(model.group_columns, true);
	}

	if (analysis.found_single_join && analysis.found_aggregation && !model.group_columns.empty()) {
		AddUnique(model.strategy_reasons, DeltaStrategyReason::JOIN_AGGREGATE_PROJECTION_FALLBACK);
		OPENIVM_DEBUG_PRINT("[CREATE MV] Scalar subquery over grouped aggregate -- using GROUP_RECOMPUTE\n");
	}

	if ((analysis.found_join || analysis.found_delim_join) && analysis.found_aggregation &&
	    !model.group_columns.empty() &&
	    HasVisibleNonGroupNonAggregateOutput(model, facts, output_names, visible_output_count)) {
		AddUnique(model.strategy_reasons, DeltaStrategyReason::JOIN_AGGREGATE_PROJECTION_FALLBACK);
		OPENIVM_DEBUG_PRINT("[CREATE MV] Join/delim aggregate exposes non-group, non-aggregate output -- "
		                    "using GROUP_RECOMPUTE\n");
	}

	if (analysis.found_join && analysis.found_aggregation && !model.group_columns.empty()) {
		idx_t expected_linear_outputs = model.group_columns.size() + model.aggregate_types.size();
		if (actual_visible_outputs > expected_linear_outputs) {
			AddUnique(model.strategy_reasons, DeltaStrategyReason::JOIN_AGGREGATE_PROJECTION_FALLBACK);
			OPENIVM_DEBUG_PRINT("[CREATE MV] Join-over-aggregate exposes %zu columns but only %zu are "
			                    "group/aggregate outputs -- using GROUP_RECOMPUTE\n",
			                    actual_visible_outputs, expected_linear_outputs);
		}
	}

	if (has_union_over_agg) {
		AddUnique(model.strategy_reasons, DeltaStrategyReason::UNION_OVER_AGGREGATE);
	}
	if (analysis.found_nested_aggregate) {
		AddUnique(model.strategy_reasons, DeltaStrategyReason::NESTED_AGGREGATE_GROUP_FALLBACK);
	}
	if (analysis.found_semi_anti_join && analysis.found_aggregation && !model.group_columns.empty()) {
		AddUnique(model.strategy_reasons, DeltaStrategyReason::SEMI_ANTI_AGGREGATE_GROUP_FALLBACK);
	}
}

static void SelectRefreshType(DeltaViewModel &model, const PlanAnalysis &analysis, const DeltaViewModelInput &input,
                              bool has_nonredundant_distinct, bool distinct_stateful, bool semi_anti_stateful) {
	auto has_argminmax =
	    std::any_of(analysis.aggregate_types.begin(), analysis.aggregate_types.end(), IsRecomputeOnlyAggregate);
	if (input.has_unsupported_incremental_construct) {
		model.type = RefreshType::FULL_REFRESH;
		model.full_refresh_reason = UnsupportedSetOperationReason(*input.facts);
	} else if (!analysis.incremental_compatible) {
		model.type = RefreshType::FULL_REFRESH;
		model.full_refresh_reason =
		    analysis.incompatible_reason.empty() ? "an unsupported construct" : analysis.incompatible_reason;
	} else if (analysis.found_sample || analysis.found_positional_join) {
		model.type = RefreshType::FULL_REFRESH;
		model.full_refresh_reason = analysis.found_sample ? "SAMPLE" : "POSITIONAL JOIN";
	} else if (analysis.found_asof_join && analysis.found_window && !model.window_partition_columns.empty()) {
		model.type = RefreshType::WINDOW_PARTITION;
	} else if (analysis.found_asof_join && analysis.found_aggregation && !model.group_columns.empty()) {
		model.type = RefreshType::GROUP_RECOMPUTE;
	} else if (analysis.found_asof_join) {
		model.type = RefreshType::FULL_REFRESH;
		model.full_refresh_reason = "an ASOF join outside a grouped aggregate or partitioned window";
	} else if (analysis.found_window) {
		model.type = RefreshType::WINDOW_PARTITION;
	} else if (analysis.found_distinct_on && !model.group_columns.empty()) {
		model.type = RefreshType::GROUP_RECOMPUTE;
	} else if (analysis.found_grouping_sets || (analysis.found_semi_anti_join && analysis.found_aggregation)) {
		model.type = model.group_columns.empty() ? RefreshType::FULL_REFRESH : RefreshType::GROUP_RECOMPUTE;
		model.full_refresh_reason = analysis.found_grouping_sets
		                                ? "GROUPING SETS, ROLLUP or CUBE without group keys"
		                                : "a semi/anti join (EXISTS, IN, NOT EXISTS) under an ungrouped aggregate";
	} else if (analysis.found_semi_anti_join && !analysis.found_aggregation) {
		model.type = semi_anti_stateful ? RefreshType::SEMI_ANTI_RECOMPUTE : RefreshType::FULL_REFRESH;
		model.full_refresh_reason =
		    "a semi/anti join (EXISTS, IN, NOT EXISTS) in a shape semi/anti maintenance does not cover";
	} else if (analysis.found_distinct && !analysis.found_union_distinct && model.distinct_at_top &&
	           analysis.found_aggregation) {
		// A retained HAVING/filter changes membership, not the partition. Never discover
		// affected keys by evaluating its aggregate on the source delta alone.
		model.type = RefreshType::FULL_REFRESH;
		model.full_refresh_reason = "SELECT DISTINCT over an aggregate without a provable group partition";
		if (!input.stored_query_has_top_k) {
			auto partition = DeriveGroupedDistinctPartition(*input.facts, *input.output_names);
			if (!partition.first.empty()) {
				model.type = RefreshType::GROUP_RECOMPUTE;
				model.group_columns = {partition.first};
				model.group_recompute_source_key = partition.second;
			}
		}
	} else if ((analysis.found_retained_aggregate_filter ||
	            (input.stored_query_retains_aggregate_filter && analysis.found_aggregation)) &&
	           !model.group_columns.empty()) {
		// A FILTER separated from its aggregate by a projection cannot be exposed on
		// the user-facing view by StripHavingFilter. Applying that retained predicate
		// to SUM(delta) is incorrect: a negative delta does not imply a negative new
		// group total. Recompute only the affected groups from current base state.
		model.type = RefreshType::GROUP_RECOMPUTE;
	} else if (analysis.found_retained_aggregate_filter) {
		// Scalar MIN/MAX and ARG_MIN/ARG_MAX already have a native recompute path
		// in CompileSimpleAggregates; retaining FILTER does not change that path.
		model.type = analysis.found_minmax ? RefreshType::SIMPLE_AGGREGATE : RefreshType::FULL_REFRESH;
		model.full_refresh_reason = "an aggregate FILTER on an ungrouped aggregate";
	} else if (input.has_computed_sum_aggregate_projection) {
		model.type = model.group_columns.empty() ? RefreshType::FULL_REFRESH : RefreshType::GROUP_RECOMPUTE;
		model.full_refresh_reason = "an expression over an ungrouped aggregate";
	} else if (analysis.found_count_distinct && !model.group_columns.empty()) {
		model.type =
		    input.count_distinct_aux_candidate ? RefreshType::COUNT_DISTINCT_INCREMENTAL : RefreshType::GROUP_RECOMPUTE;
	} else if (has_nonredundant_distinct && !model.distinct_at_top && analysis.found_aggregation) {
		model.type = distinct_stateful ? RefreshType::DISTINCT_INCREMENTAL : RefreshType::GROUP_RECOMPUTE;
	} else if (model.union_distinct_over_agg && !model.group_columns.empty()) {
		model.type = RefreshType::GROUP_RECOMPUTE;
	} else if (analysis.found_union_distinct && !analysis.found_aggregation && !model.group_columns.empty()) {
		// A descendant UNION DISTINCT does not aggregate the outer projection.
		// FULL JOIN projections need both hidden key scopes to recover old and
		// new NULL-padding keys; source-group recompute loses those transitions.
		model.type = analysis.found_full_outer && !model.distinct_at_top ? RefreshType::SIMPLE_PROJECTION
		                                                                 : RefreshType::GROUP_RECOMPUTE;
	} else if (analysis.found_distinct && model.distinct_at_top && !model.group_columns.empty()) {
		model.type = RefreshType::AGGREGATE_GROUP;
	} else if (!model.strategy_reasons.empty() && !model.group_columns.empty()) {
		model.type = RefreshType::GROUP_RECOMPUTE;
	} else if (analysis.found_having && analysis.found_aggregation &&
	           (input.has_hidden_minmax_having || input.has_computed_minmax_aggregate_projection || has_argminmax) &&
	           !model.group_columns.empty()) {
		model.type = RefreshType::GROUP_RECOMPUTE;
	} else if (analysis.found_having && analysis.found_aggregation && !model.group_columns.empty()) {
		model.type = RefreshType::AGGREGATE_HAVING;
	} else if (analysis.found_aggregation && !model.group_columns.empty()) {
		model.type = RefreshType::AGGREGATE_GROUP;
	} else if (analysis.found_aggregation && model.group_columns.empty()) {
		model.type = RefreshType::SIMPLE_AGGREGATE;
	} else if (analysis.found_projection && !analysis.found_aggregation) {
		model.type = RefreshType::SIMPLE_PROJECTION;
	} else {
		model.type = RefreshType::FULL_REFRESH;
		model.warn_unrecognized_pattern = true;
		model.full_refresh_reason = "an unrecognized query pattern";
	}
}

// UNION repair needs the same expression result across refresh statements.
static bool IsStableAcrossUnionRefreshes(const Expression &expr) {
	return expr.IsConsistent() && !expr.RequiresRebind();
}

// Abstract only explicitly proven row-local Spark placeholders on the proof copy.
// The executable tree keeps its original marker volatility and arguments.
static void AbstractRowLocalSparkMarkers(unique_ptr<Expression> &expr) {
	ExpressionIterator::EnumerateChildren(*expr, AbstractRowLocalSparkMarkers);
	if (expr->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return;
	}
	auto &function = expr->Cast<BoundFunctionExpression>();
	const auto &arguments = function.GetChildren();
	if (!IsSparkExpressionMarker(function) || arguments.empty() ||
	    arguments[0]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
		return;
	}
	auto &id = arguments[0]->Cast<BoundConstantExpression>().GetValue();
	if (id.IsNull() || !StringUtil::StartsWith(id.GetValue<string>(), "__openivm_row_local_expr_")) {
		return;
	}
	if (std::all_of(arguments.begin(), arguments.end(),
	                [](const auto &arg) { return IsStableAcrossUnionRefreshes(*arg); })) {
		expr = make_uniq<BoundConstantExpression>(Value(expr->GetReturnType()));
	}
}

static bool UnionEqualityCanHideIdentity(const LogicalType &type) {
	return SqlUtils::EqualityCanHideValueIdentity(type) || TypeVisitor::Contains(type, [](const LogicalType &child) {
		       return child.id() == LogicalTypeId::VARCHAR && !StringType::GetCollation(child).empty();
	       });
}

static bool IsRowLocalUnionTree(const LogicalOperator &op, bool spark_expression_markers,
                                bool check_whole_tuple = true) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
		if (op.Cast<LogicalGet>().GetTable().get() == nullptr || !op.children.empty()) {
			return false;
		}
		break;
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_FILTER:
		break;
	case LogicalOperatorType::LOGICAL_DISTINCT:
	case LogicalOperatorType::LOGICAL_UNION:
		if (op.type == LogicalOperatorType::LOGICAL_UNION && op.Cast<LogicalSetOperation>().setop_all) {
			break;
		}
		// If equal rows can have different representations, deleting a representative can
		// produce a key from an unchanged arm that the deleted row alone cannot discover.
		if (op.types.empty() ||
		    (check_whole_tuple && std::any_of(op.types.begin(), op.types.end(), UnionEqualityCanHideIdentity))) {
			return false;
		}
		break;
	default:
		return false;
	}
	for (auto &expr : op.expressions) {
		if (expr->HasSubquery()) {
			return false;
		}
		if (!IsStableAcrossUnionRefreshes(*expr)) {
			if (!spark_expression_markers) {
				return false;
			}
			auto proof = expr->Copy();
			AbstractRowLocalSparkMarkers(proof);
			if (!IsStableAcrossUnionRefreshes(*proof)) {
				return false;
			}
		}
	}
	return std::all_of(op.children.begin(), op.children.end(), [&](const auto &child) {
		return IsRowLocalUnionTree(*child, spark_expression_markers, check_whole_tuple);
	});
}

static bool CollectUnionKeyInputs(const Expression &expr, const vector<ColumnBinding> &bindings,
                                  unordered_set<idx_t> &inputs) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		auto &column = expr.Cast<BoundColumnRefExpression>();
		auto match = std::find(bindings.begin(), bindings.end(), column.Binding());
		if (column.Depth() != 0 || match == bindings.end()) {
			return false;
		}
		inputs.insert(match - bindings.begin());
		return true;
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_REF) {
		return false;
	}
	bool valid = true;
	ExpressionIterator::EnumerateChildren(
	    expr, [&](const Expression &child) { valid = valid && CollectUnionKeyInputs(child, bindings, inputs); });
	return valid;
}

// A change of UNION representative can affect the payload without changing a key
// derived from representation-insensitive columns. Replace the entire key group.
static bool IsRepresentationSafeUnionKey(LogicalOperator &op, const unordered_set<idx_t> &keys) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		return true;
	}
	if (op.type == LogicalOperatorType::LOGICAL_PROJECTION && op.children.size() == 1) {
		auto bindings = op.children[0]->GetColumnBindings();
		unordered_set<idx_t> inputs;
		for (auto key : keys) {
			if (key >= op.expressions.size() || !CollectUnionKeyInputs(*op.expressions[key], bindings, inputs)) {
				return false;
			}
		}
		return IsRepresentationSafeUnionKey(*op.children[0], inputs);
	}
	// A filter on a payload below the final projection could distinguish two
	// SQL-equal representations and hide a changed row from discovery.
	if (op.type != LogicalOperatorType::LOGICAL_UNION && op.type != LogicalOperatorType::LOGICAL_DISTINCT) {
		return false;
	}
	if (op.type == LogicalOperatorType::LOGICAL_DISTINCT || !op.Cast<LogicalSetOperation>().setop_all) {
		for (auto key : keys) {
			if (key >= op.types.size() || UnionEqualityCanHideIdentity(op.types[key])) {
				return false;
			}
		}
	}
	return std::all_of(op.children.begin(), op.children.end(),
	                   [&](auto &child) { return IsRepresentationSafeUnionKey(*child, keys); });
}

// SOURCE_DELTA on a DISTINCT ON view discovers displaced winners when the output group keys are
// the top-level DISTINCT ON targets and nothing below it aggregates, ranks, limits, or unnests.
static bool DistinctOnKeysAreDirect(const CreateMVPlanFacts &facts, const DeltaViewModel &model,
                                    const vector<string> &output_names) {
	auto spine = DistinctSpine(facts);
	if (!spine.bottom || spine.bottom->type != LogicalOperatorType::LOGICAL_DISTINCT ||
	    spine.bottom->Cast<LogicalDistinct>().distinct_type != DistinctType::DISTINCT_ON) {
		return false;
	}
	auto on_keys = DistinctOnGroupColumns(facts, output_names);
	if (on_keys.empty() || on_keys.size() != model.group_columns.size() ||
	    !std::equal(on_keys.begin(), on_keys.end(), model.group_columns.begin(),
	                [](const string &a, const string &b) { return StringUtil::CIEquals(a, b); })) {
		return false;
	}
	for (const auto *node : facts.plan_nodes_post_order) {
		if (node == spine.bottom) {
			continue;
		}
		for (const auto &expr : node->expressions) {
			if (expr && expr->HasSubquery()) {
				return false;
			}
		}
		switch (node->type) {
		case LogicalOperatorType::LOGICAL_CREATE_TABLE:
		case LogicalOperatorType::LOGICAL_GET:
		case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
		case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
		case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
		case LogicalOperatorType::LOGICAL_CHUNK_GET:
		case LogicalOperatorType::LOGICAL_PROJECTION:
		case LogicalOperatorType::LOGICAL_FILTER:
		case LogicalOperatorType::LOGICAL_ORDER_BY:
		case LogicalOperatorType::LOGICAL_UNION:
		case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
		case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
		case LogicalOperatorType::LOGICAL_ANY_JOIN:
		case LogicalOperatorType::LOGICAL_DELIM_JOIN:
		case LogicalOperatorType::LOGICAL_DEPENDENT_JOIN:
		case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
		case LogicalOperatorType::LOGICAL_CTE_REF:
			break;
		case LogicalOperatorType::LOGICAL_DISTINCT:
			if (node->Cast<LogicalDistinct>().distinct_type == DistinctType::DISTINCT_ON) {
				return false;
			}
			break;
		case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
			const auto &agg = node->Cast<LogicalAggregate>();
			if (!agg.expressions.empty() &&
			    !(agg.expressions.size() == 1 &&
			      agg.expressions[0]->GetAlias().GetIdentifierName() == openivm::DISTINCT_COUNT_COL)) {
				return false;
			}
			break;
		}
		default:
			return false;
		}
	}
	return true;
}

static void SelectGroupRecomputeAffectedMode(DeltaViewModel &model, const DeltaViewModelInput &input) {
	// An ungrouped result has one global aggregate state. A value obtained by
	// aggregating source deltas cannot identify the old or the new output row.
	if (model.type == RefreshType::GROUP_RECOMPUTE) {
		auto *aggregate = FindViewOutputAggregate(input.facts->root);
		if (aggregate && aggregate->groups.empty()) {
			model.group_recompute_affected_mode = GroupRecomputeAffectedMode::CURRENT_DIFF;
			return;
		}
	}
	if (!model.group_recompute_source_key.empty()) {
		model.group_recompute_affected_mode = GroupRecomputeAffectedMode::DIRECT_SOURCE_KEYS;
		return;
	}
	if (model.type != RefreshType::GROUP_RECOMPUTE) {
		model.group_recompute_affected_mode = GroupRecomputeAffectedMode::SOURCE_DELTA;
		return;
	}
	auto &facts = *input.facts;
	if (facts.analysis.found_distinct_on) {
		const bool direct_distinct_on = !input.stored_query_has_top_k && !facts.analysis.found_asof_join &&
		                                DistinctOnKeysAreDirect(facts, model, *input.output_names);
		model.group_recompute_affected_mode =
		    direct_distinct_on ? GroupRecomputeAffectedMode::SOURCE_DELTA : GroupRecomputeAffectedMode::CURRENT_DIFF;
		return;
	}
	auto *root = facts.root;
	if (root && root->type == LogicalOperatorType::LOGICAL_CREATE_TABLE && root->children.size() == 1) {
		root = root->children[0].get();
	}
	if (facts.analysis.found_union_distinct && !facts.analysis.found_aggregation && !input.stored_query_has_top_k &&
	    !input.has_ducklake_source && root) {
		root->ResolveOperatorTypes();
		if (input.spark_expression_markers && model.group_columns.size() > 1 && !root->types.empty() &&
		    root->types[0].id() == LogicalTypeId::VARCHAR && !UnionEqualityCanHideIdentity(root->types[0]) &&
		    model.group_columns.front() == input.output_names->front() &&
		    IsRowLocalUnionTree(*root, true, /*check_whole_tuple=*/false) && IsRepresentationSafeUnionKey(*root, {0})) {
			model.group_columns.resize(1);
			model.group_recompute_affected_mode = GroupRecomputeAffectedMode::UNION_DELTA_KEYS;
			return;
		}
		if (IsRowLocalUnionTree(*root, input.spark_expression_markers)) {
			model.group_recompute_affected_mode = GroupRecomputeAffectedMode::UNION_DELTA_KEYS;
			return;
		}
	}

	bool aggregate_filter_join = input.stored_query_has_aggregate_filter && input.facts->analysis.found_join;
	// With one source, delta rows cannot identify the previous or current inner aggregate value.
	// Join variants already check which inputs need their full aggregate state.
	bool inner_aggregate_key = facts.source_occurrences.size() == 1 && facts.has_group_key_from_aggregate;
	bool projection_needs_diff =
	    VectorContains(model.strategy_reasons, DeltaStrategyReason::JOIN_AGGREGATE_PROJECTION_FALLBACK);
	if (projection_needs_diff && facts.analysis.found_left_join && !facts.analysis.found_full_outer &&
	    !facts.analysis.found_single_join && root &&
	    GroupColumnsAreVisibleOutputs(model.group_columns, *input.output_names, input.visible_output_count)) {
		auto bindings = root->GetColumnBindings();
		auto visible_count = MinValue<idx_t>(input.output_names->size(), input.visible_output_count);
		bool has_derived_payload = false;
		for (idx_t i = 0; i < MinValue<idx_t>(bindings.size(), visible_count); i++) {
			if (!ContainsCI(model.group_columns, (*input.output_names)[i]) &&
			    VisibleOutputIsDerivedAggregate(facts, bindings[i])) {
				has_derived_payload = true;
				break;
			}
		}
		if (has_derived_payload) {
			vector<string> names;
			AddVisibleNonAggregateOutputNames(names, facts, *input.output_names, input.visible_output_count,
			                                  /*allow_derived_aggregates=*/true);
			projection_needs_diff = std::any_of(
			    names.begin(), names.end(), [&](const string &name) { return !ContainsCI(model.group_columns, name); });
		}
	}
	if (inner_aggregate_key || facts.analysis.found_asof_join || input.stored_query_has_top_k ||
	    aggregate_filter_join || (input.stored_query_has_aggregate_filter && input.has_ducklake_source) ||
	    projection_needs_diff ||
	    VectorContains(model.strategy_reasons, DeltaStrategyReason::OUTER_JOIN_PRESERVED_TABLE_FUNCTION_RECOMPUTE)) {
		model.group_recompute_affected_mode = GroupRecomputeAffectedMode::CURRENT_DIFF;
	} else if (input.stored_query_has_aggregate_filter) {
		model.group_recompute_affected_mode = GroupRecomputeAffectedMode::SOURCE_DELTA_RELAX_AGGREGATE_FILTER;
	} else {
		model.group_recompute_affected_mode = GroupRecomputeAffectedMode::SOURCE_DELTA;
	}
	if (model.group_recompute_affected_mode == GroupRecomputeAffectedMode::CURRENT_DIFF &&
	    !input.stored_query_has_top_k) {
		auto key = DeriveDirectSourceGroupKey(*input.facts, *input.output_names);
		if (!key.first.empty()) {
			model.group_columns = {key.first};
			if (!key.second.empty()) {
				model.group_recompute_source_key = key.second;
			}
			model.group_recompute_affected_mode = GroupRecomputeAffectedMode::DIRECT_SOURCE_KEYS;
			OPENIVM_DEBUG_PRINT("[CREATE MV] Proven source-key-local GROUP_RECOMPUTE on '%s'\n", key.first.c_str());
		}
	}
}

static void AttachAuxRequirements(DeltaViewModel &model, const DeltaViewModelInput &input) {
	if (model.type == RefreshType::DISTINCT_INCREMENTAL) {
		D_ASSERT(input.distinct_aux_candidate);
		model.distinct_aux = *input.distinct_aux_candidate;
		// The aux metadata describes the parent aggregate exactly. Join/group
		// fallbacks elsewhere may refer to keys inside its DISTINCT input.
		model.group_columns.clear();
		for (auto &group : model.distinct_aux.group_inputs) {
			model.group_columns.push_back(group.output_column);
		}
	}
	if (model.type == RefreshType::COUNT_DISTINCT_INCREMENTAL) {
		D_ASSERT(input.count_distinct_aux_candidate);
		model.count_distinct_aux = *input.count_distinct_aux_candidate;
	}
	if (model.type == RefreshType::SIMPLE_AGGREGATE && input.filtered_group_count_aux_candidate) {
		model.filtered_group_count_aux = *input.filtered_group_count_aux_candidate;
	}
	if (model.type == RefreshType::SEMI_ANTI_RECOMPUTE) {
		D_ASSERT(input.semi_anti_aux_candidate);
		model.semi_anti_aux = *input.semi_anti_aux_candidate;
	}
}

} // namespace

#define OPENIVM_ENUM_NAME_CASE(enum_type, name)                                                                        \
	case enum_type::name:                                                                                              \
		return #name;

const char *DeltaStrategyReasonName(DeltaStrategyReason reason) {
#define OPENIVM_STRATEGY_REASON_CASE(name) OPENIVM_ENUM_NAME_CASE(DeltaStrategyReason, name)
	switch (reason) { OPENIVM_DELTA_STRATEGY_REASONS(OPENIVM_STRATEGY_REASON_CASE) }
#undef OPENIVM_STRATEGY_REASON_CASE
	return "UNKNOWN";
}

const char *DeltaModelNodeKindName(DeltaModelNodeKind kind) {
#define OPENIVM_NODE_KIND_CASE(name) OPENIVM_ENUM_NAME_CASE(DeltaModelNodeKind, name)
	switch (kind) { OPENIVM_DELTA_MODEL_NODE_KINDS(OPENIVM_NODE_KIND_CASE) }
#undef OPENIVM_NODE_KIND_CASE
	return "OTHER";
}

#undef OPENIVM_ENUM_NAME_CASE

bool IsDistinctAtTop(const CreateMVPlanFacts &facts, const vector<string> &output_names) {
	if (!facts.analysis.found_distinct) {
		return false;
	}

	auto spine = DistinctSpine(facts);
	auto *node = spine.bottom;
	if (!spine.projections.empty() || !node) {
		return false;
	}
	// A rewritten DISTINCT is an aggregate that carries the DISTINCT support count.
	return node->type == LogicalOperatorType::LOGICAL_DISTINCT ||
	       (node->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY &&
	        VectorContains(output_names, openivm::DISTINCT_COUNT_COL));
}

DeltaViewModel BuildDeltaViewModel(const DeltaViewModelInput &input) {
	D_ASSERT(input.facts);
	D_ASSERT(input.output_names);
	auto &facts = *input.facts;
	auto &analysis = facts.analysis;
	auto &output_names = *input.output_names;

	DeltaViewModel model;
	model.aggregate_types = analysis.aggregate_types;
	model.window_partition_columns = analysis.window_partition_columns;
	ResolveWindowOutputNames(facts, model.window_partition_columns, output_names, false);
	if (analysis.window_row_key_compatible) {
		model.window_order_columns = analysis.window_order_columns;
		ResolveWindowOutputNames(facts, model.window_order_columns, output_names, true);
	}

	model.has_minmax_metadata = analysis.found_minmax || analysis.found_count_distinct || analysis.found_list;
	model.distinct_at_top = IsDistinctAtTop(facts, output_names);
	if (input.has_top_level_redundant_distinct) {
		model.distinct_at_top = false;
	}
	BuildGroupColumns(model, facts, output_names, input.visible_output_count);

	// Without the hidden match count (#205, #210) the outer-join MERGE cannot tell a
	// NULL-padded group from a matched one; HAVING views never carry it.
	const bool lacks_match_count = !analysis.found_having && !VectorContains(output_names, openivm::MATCH_COUNT_COL);
	if ((analysis.found_left_join || analysis.found_full_outer) && analysis.found_aggregation &&
	    (lacks_match_count || OuterJoinAggregateNeedsRecompute(facts, analysis.group_index))) {
		model.has_minmax_metadata = true;
		AddUnique(model.strategy_reasons, DeltaStrategyReason::OUTER_JOIN_AGGREGATE_RECOMPUTE);
		OPENIVM_DEBUG_PRINT("[CREATE MV] LEFT/OUTER JOIN aggregate with computed aggregate or projection wrapper -- "
		                    "using group-recompute metadata\n");
	}
	if (analysis.found_aggregation && OuterJoinPreservedSideHasTableFunction(facts)) {
		model.has_minmax_metadata = true;
		AddUnique(model.strategy_reasons, DeltaStrategyReason::OUTER_JOIN_PRESERVED_TABLE_FUNCTION_RECOMPUTE);
		OPENIVM_DEBUG_PRINT("[CREATE MV] LEFT/RIGHT JOIN aggregate with a table function on the preserved side -- "
		                    "using current-diff group recompute\n");
	}

	if (analysis.found_full_outer) {
		model.full_outer_join_cols = ExtractFullOuterJoinMetadata(facts);
	}

	const bool has_unsupported_construct = !UnsupportedConstructReason(model, facts, input).empty();
	const bool has_nonredundant_distinct =
	    analysis.found_distinct && (!input.has_top_level_redundant_distinct || facts.has_descendant_distinct);
	const bool distinct_stateful =
	    !has_unsupported_construct && input.distinct_aux_candidate && has_nonredundant_distinct;
	const bool semi_anti_stateful = !has_unsupported_construct && input.semi_anti_aux_candidate;
	SelectRefreshType(model, analysis, input, has_nonredundant_distinct, distinct_stateful, semi_anti_stateful);
	model.has_outer_join_keys = model.type == RefreshType::SIMPLE_PROJECTION &&
	                            (analysis.found_left_join || analysis.found_full_outer) &&
	                            VectorContains(output_names, openivm::LEFT_KEY_COL);
	if (model.type != RefreshType::FULL_REFRESH) {
		model.full_refresh_reason.clear();
	} else if (model.full_refresh_reason.empty()) {
		model.full_refresh_reason = UnsupportedConstructReason(model, facts, input);
	}
	SelectGroupRecomputeAffectedMode(model, input);
	AttachAuxRequirements(model, input);
	BuildDeltaModelNodes(model, facts, has_unsupported_construct || model.warn_unrecognized_pattern);
	return model;
}

} // namespace duckdb
