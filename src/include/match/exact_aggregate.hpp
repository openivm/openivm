#pragma once

#include "duckdb/planner/planner_extension.hpp"

namespace duckdb {
namespace openivm {

// An empty key means this plan has no supported exact representation.
string ExactAggregateKey(LogicalOperator &plan, const string &catalog);
PlannerExtension ExactAggregateMatcher();

} // namespace openivm
} // namespace duckdb
