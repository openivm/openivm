#ifndef INCREMENTAL_CHECKER_HPP
#define INCREMENTAL_CHECKER_HPP

#include "duckdb.hpp"
#include "duckdb/planner/logical_operator.hpp"

namespace duckdb {

class CatalogEntry;

// pinned_timezone: the expression is evaluated under the view's recorded TimeZone, so a cast whose only session
// input is TimeZone (TIMESTAMP/DATE <-> TIMESTAMPTZ, or a timestamp literal without an offset) is stable.
bool IsVolatileExpression(const Expression &expr, bool pinned_timezone = false);

// Aggregates whose stored value cannot be patched from a delta, even an insert-only one: ARG_MIN/ARG_MAX
// ties and ANY_VALUE's choice depend on the base table's scan order. Affected groups are always recomputed.
inline bool IsRecomputeOnlyAggregate(const string &name) {
	return name == "arg_min" || name == "arg_max" || name == "any_value";
}

// A binding proof for repeatable SELECTs reading only the given native scan identities.
string FullRefreshPlanSignature(ClientContext &context, const string &query,
                                const case_insensitive_set_t &tracked_sources, bool pinned_timezone);

class Binder;
class QueryNode;

/// Result of a single-pass plan analysis: IVM compatibility check + metadata extraction.
struct PlanAnalysis {
	bool incremental_compatible = true;
	// The first construct that cleared incremental_compatible, reported when the view falls back to full refresh.
	string incompatible_reason;
	void MarkIncompatible(const string &reason) {
		if (incremental_compatible) {
			incremental_compatible = false;
			incompatible_reason = reason;
		}
	}
	// Merge another analysis' compatibility, keeping the first reason.
	void MergeCompatibility(const PlanAnalysis &other) {
		if (!other.incremental_compatible) {
			MarkIncompatible(other.incompatible_reason);
		}
	}
	bool found_aggregation = false;
	bool found_projection = false;
	bool found_having = false;
	bool found_distinct = false;
	bool found_distinct_on = false;
	bool found_union_distinct = false;
	bool found_minmax = false;
	bool found_list = false;
	bool found_retained_aggregate_filter = false; // Native aggregate FILTER needs affected-group recompute
	bool found_left_join = false;
	bool found_full_outer = false;
	bool found_semi_anti_join = false;
	bool found_join = false;
	bool found_delim_join = false;
	bool found_single_join = false;
	bool found_asof_join = false;
	bool found_positional_join = false;
	bool found_sample = false;
	bool found_window = false;
	bool found_count_distinct = false;   // COUNT(DISTINCT x) — handled via group-recompute
	bool found_grouping_sets = false;    // ROLLUP/CUBE/GROUPING SETS — handled via RECOMPUTE
	bool found_nested_aggregate = false; // outer aggregate over inner aggregate (CTE re-agg); COUNT(*) in outer is
	                                     // non-linear over source deltas → group-recompute
	vector<string> aggregate_columns;
	vector<string> aggregate_types;          // per-column: "min", "max", "sum", "count_star", "count", "avg", "list"
	vector<string> window_partition_columns; // PARTITION BY source columns from window functions
	vector<string> window_order_columns;     // Common simple ORDER BY columns for all window expressions
	bool window_row_key_compatible = true;   // False when window expressions use different/non-column keys
	size_t group_count = 0;                  // number of GROUP BY expressions
	TableIndex group_index;                  // aggregate's group_index for binding lookup
};

/// Add one operator's compatibility and classification metadata to the plan analysis.
/// Tree traversal is owned by BuildCreateMVPlanFacts so analysis and lineage are collected together.
void AnalyzePlanOperator(LogicalOperator &op, PlanAnalysis &analysis, bool pinned_timezone);

/// Merge an already-analyzed materialized CTE body after its outer consumer has been analyzed.
/// The body supplies the query shape only for a pass-through consumer; otherwise only safety facts propagate.
void MergeMaterializedCteBodyAnalysis(PlanAnalysis &analysis, PlanAnalysis body_analysis);
// A TOP_N/LIMIT input's facts that reach the operators above it; its shape does not.
void MergeTopKInputAnalysis(PlanAnalysis &analysis, const PlanAnalysis &input_analysis);

/// Return whether DuckDB's rebind requirement comes from a query-dependent value rather than a source scan.
/// The parsed query is needed because DuckDB can fold SQL value functions such as CURRENT_TIMESTAMP before
/// logical-plan analysis. The bound plan distinguishes those values from same-named source columns.
/// `bound_entries` are the catalog entries the binder looked up, whose view and table macro bodies the query hides.
bool HasQueryDependentBinding(QueryNode &query, LogicalOperator &plan, Binder &binder, bool always_require_rebind,
                              const vector<reference<CatalogEntry>> &bound_entries);

} // namespace duckdb

#endif // INCREMENTAL_CHECKER_HPP
