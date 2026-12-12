#ifndef DERIVED_AGGREGATE_OUTPUT_HPP
#define DERIVED_AGGREGATE_OUTPUT_HPP

#include "core/openivm_constants.hpp"

namespace duckdb {

// The planner writes the square prefix into the stored schema. Refresh uses the same
// mapping in reverse to select the denominator and final square root.
struct VarianceHelper {
	const char *name;
	const char *alias;
	const char *prefix;
	bool needs_sqrt;
	bool is_population;
};

inline constexpr VarianceHelper VARIANCE_HELPERS[] = {
    {"stddev_pop", nullptr, openivm::SUM_SQP_COL_PREFIX, true, true},
    {"var_pop", nullptr, openivm::VAR_SQP_COL_PREFIX, false, true},
    {"stddev_samp", "stddev", openivm::SUM_SQ_COL_PREFIX, true, false},
    {"var_samp", "variance", openivm::VAR_SQ_COL_PREFIX, false, false}};

inline const VarianceHelper *FindVarianceHelper(const string &name) {
	for (auto &helper : VARIANCE_HELPERS) {
		if (name == helper.name || (helper.alias && name == helper.alias)) {
			return &helper;
		}
	}
	return nullptr;
}

inline bool IsDerivedAggregate(const string &name) {
	return name == "avg" || FindVarianceHelper(name);
}

struct DerivedAggregateOutput {
	string output_column;
	string expression_sql;
};

struct AggregateInput {
	string output_column;
	string aggregate_type;
};

struct DerivedAggregateOutputInfo {
	bool complete = false;
	vector<DerivedAggregateOutput> outputs;
	vector<AggregateInput> inputs;
};

} // namespace duckdb

#endif // DERIVED_AGGREGATE_OUTPUT_HPP
