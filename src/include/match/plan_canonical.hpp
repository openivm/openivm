#pragma once

#include "duckdb/planner/logical_operator.hpp"

namespace duckdb {
class TableCatalogEntry;

namespace openivm {

struct CanonicalPlanResult {
	hash_t signature_hash = 0;
	string canonical_blob;
	// Bound source for registry lookup in this snapshot. Only the hash and blob are persisted.
	optional_ptr<TableCatalogEntry> source;
};

class PlanCanonicalizer {
public:
	// Only the exact native grouped aggregate has an encoding. An empty blob is ineligible.
	static CanonicalPlanResult Canonicalize(LogicalOperator &plan, const string &catalog);
};

} // namespace openivm
} // namespace duckdb
