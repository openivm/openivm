#ifndef WRITE_EVIDENCE_RULE_HPP
#define WRITE_EVIDENCE_RULE_HPP

#include "core/lake_transaction.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/planner/binder.hpp"

namespace duckdb {

// Changes no plan. Tells LakeTransaction what is left of a statement of the user.
class WriteEvidenceRule : public OptimizerExtension {
public:
	WriteEvidenceRule() {
		optimize_function = [](OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
			LakeTransaction::RecordOptimized(input.context, *plan, input.optimizer.binder.GetStatementProperties());
		};
	}
};

} // namespace duckdb

#endif // WRITE_EVIDENCE_RULE_HPP
