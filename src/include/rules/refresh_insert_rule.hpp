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

	// The table that an INSERT, UPDATE, DELETE or MERGE writes.
	static optional_ptr<TableCatalogEntry> GetDMLTarget(LogicalOperator &dml);
	// Applies the rule to a statement that DuckDB will not optimize, because the user disabled the optimizer or its
	// extensions: the changes of a source must be captured all the same.
	static void PostBind(PlannerExtensionInput &input, BoundStatement &statement);
	static void RefreshInsertRuleFunction(OptimizerExtensionInput &input, duckdb::unique_ptr<LogicalOperator> &plan);
};

} // namespace duckdb

#endif // REFRESH_INSERT_RULE_HPP
