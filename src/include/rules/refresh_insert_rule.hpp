#ifndef REFRESH_INSERT_RULE_HPP
#define REFRESH_INSERT_RULE_HPP

#include "duckdb.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/planner/planner_extension.hpp"

namespace duckdb {

class RefreshInsertRule : public OptimizerExtension {
public:
	RefreshInsertRule() {
		optimize_function = RefreshInsertRuleFunction;
	}

	// Attach source DDL here and capture DML here too if DuckDB skips the optimizer extension.
	static void PostBind(PlannerExtensionInput &input, BoundStatement &statement);
	static void RefreshInsertRuleFunction(OptimizerExtensionInput &input, duckdb::unique_ptr<LogicalOperator> &plan);
};

} // namespace duckdb

#endif // REFRESH_INSERT_RULE_HPP
