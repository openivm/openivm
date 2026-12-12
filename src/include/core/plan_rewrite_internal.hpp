#ifndef OPENIVM_PLAN_REWRITE_INTERNAL_HPP
#define OPENIVM_PLAN_REWRITE_INTERNAL_HPP

#include "duckdb.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"

namespace duckdb {

class LogicalProjection;
class BoundColumnRefExpression;
using ColumnRefRewrite = std::function<unique_ptr<Expression>(BoundColumnRefExpression &)>;
void ForEachPlanOperator(LogicalOperator &root, const std::function<void(LogicalOperator &)> &visit);
void VisitPlanColumnRefs(LogicalOperator &root, const ColumnRefRewrite &rewrite);

using DerivedOutputProjectionMap = unordered_map<TableIndex, const LogicalProjection *>;
// Follow projected column references. Only cross casts when the caller tracks them for raw SUM state.
const Expression *ResolveDerivedOutputPassThrough(const Expression &expr, const DerivedOutputProjectionMap &projections,
                                                  vector<ColumnBinding> *binding_path = nullptr,
                                                  bool *has_cast = nullptr);

unique_ptr<BoundAggregateExpression> MakeAggregate(ClientContext &context, const string &name,
                                                   unique_ptr<Expression> child, const string &alias);
unique_ptr<BoundAggregateExpression> MakeCountStar(const string &alias);
// GROUP BY `groups` (one grouping set over all of them) computing `aggregates` over `child`, with fresh group and
// aggregate table indexes (generated in that order) and resolved types.
unique_ptr<LogicalAggregate> MakeGroupedAggregate(Binder &binder, vector<unique_ptr<Expression>> groups,
                                                  vector<unique_ptr<Expression>> aggregates,
                                                  unique_ptr<LogicalOperator> child);
// Reuse or append a pass-through expression, refreshing the projection types on append.
ColumnBinding ExposeBindingInProjection(LogicalProjection &projection, const ColumnBinding &binding,
                                        const LogicalType &type, const string &alias, bool reuse_existing,
                                        bool &appended);
// Expose `binding` through `projection_path` (root first, extended bottom-up) under `alias`. With `reuse_existing`, a
// projection that already passes the binding through is reused. Returns whether any column was appended.
bool PropagateHiddenBindingThroughProjectionPath(vector<LogicalProjection *> &projection_path, ColumnBinding binding,
                                                 LogicalType type, const string &alias, bool reuse_existing = false);
void RewriteDerivedAggregates(ClientContext &context, unique_ptr<LogicalOperator> &plan, Optimizer &opt,
                              bool is_top = true);
void RewriteNonFiniteSumInputs(ClientContext &context, Binder &binder, unique_ptr<LogicalOperator> &plan);
unique_ptr<Expression> MakeNegativeZeroExpression(ClientContext &context, Optimizer &optimizer,
                                                  unique_ptr<Expression> argument);
void InjectGroupSignCounts(ClientContext &context, Binder &binder, unique_ptr<LogicalOperator> &plan);
void InjectSumNonNullCounts(ClientContext &context, unique_ptr<LogicalOperator> &plan);
void InjectDerivedAggregateInputs(unique_ptr<LogicalOperator> &plan, bool spark_expression_markers);
bool RewriteSafeSemiAntiDelimGets(ClientContext &context, unique_ptr<LogicalOperator> &plan);

} // namespace duckdb

#endif // OPENIVM_PLAN_REWRITE_INTERNAL_HPP
