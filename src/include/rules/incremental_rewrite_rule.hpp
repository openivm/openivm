#ifndef INCREMENTAL_REWRITE_RULE_HPP
#define INCREMENTAL_REWRITE_RULE_HPP

#include "core/refresh_metadata.hpp"
#include "duckdb/planner/binder.hpp"

namespace duckdb {

class IncrementalRewriteRule {
public:
	// The plan that inserts a view's delta into its delta table, or with `window_partition_keys` the plan that reads
	// the partition keys of the rows its window's input gained or lost. A refresh depends on it, so OpenIVM calls it
	// directly: DuckDB runs no optimizer extension once the user disables the optimizer. It reads the registry of the
	// view at `location` in the transaction of `context`.
	static unique_ptr<LogicalOperator> PlanDelta(ClientContext &context, Binder &binder,
	                                             const MetadataLocation &location,
	                                             shared_ptr<const RefreshMetadata::ViewRecord> record,
	                                             const string &view_catalog, const string &view_schema,
	                                             const string &view, bool window_partition_keys);
};

} // namespace duckdb

#endif // INCREMENTAL_REWRITE_RULE_HPP
