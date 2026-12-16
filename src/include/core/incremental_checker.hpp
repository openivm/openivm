#ifndef INCREMENTAL_CHECKER_HPP
#define INCREMENTAL_CHECKER_HPP

#include "duckdb.hpp"
#include "duckdb/planner/logical_operator.hpp"

namespace duckdb {

bool IsVolatileExpression(const Expression &expr);
// ICU's timezone(zone, value) with a constant zone and a date or timestamp value (also AT TIME ZONE). Its result
// depends on the zone's rules and the session Calendar, which views record as a zone rules token (#383).
bool IsConstantZoneTimezoneExpression(const Expression &expr);
// The zone rules token: ICU's rules (they ship with DuckDB's ICU extension) and the session Calendar. Loads ICU if
// needed and throws if it cannot.
// The session's Calendar, read after ICU is loaded; throws when ICU is missing or the setting reads empty.
string CurrentCalendar(ClientContext &context);
string CurrentZoneRulesVersion(ClientContext &context, const string &calendar = "");
// A statement (without a terminator) that fails unless the token where it runs equals `expected`. It returns no
// rows and leaves no session variable behind. With `stored_lookup_sql` (a scalar subquery reading the view's stored
// token) it also fails when that token is no longer `stored_expected`, which means the view was rebuilt under other
// rules. With `in_progress_lookup_sql` (a scalar subquery reading the view's refresh_in_progress marker) it also
// fails while an earlier refresh is marked interrupted, so a program that applies a delta cannot run before recovery.
string ZoneRulesGuardSQL(const string &expected, const string &stored_lookup_sql = "",
                         const string &stored_expected = "", const string &in_progress_lookup_sql = "");

// Aggregates whose stored value cannot be patched from a delta, even an insert-only one: ARG_MIN/ARG_MAX
// ties and ANY_VALUE's choice depend on the base table's scan order. Affected groups are always recomputed.
inline bool IsRecomputeOnlyAggregate(const string &name) {
	return name == "arg_min" || name == "arg_max" || name == "any_value";
}

// A binding proof for repeatable SELECTs reading only the given native scan identities.
string FullRefreshPlanSignature(ClientContext &context, const string &query,
                                const case_insensitive_set_t &tracked_sources);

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
	// #383: a constant-zone timezone(); the view records the zone rules token.
	bool found_constant_zone_timezone = false;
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
void AnalyzePlanOperator(LogicalOperator &op, PlanAnalysis &analysis);

/// Merge an already-analyzed materialized CTE body after its outer consumer has been analyzed.
/// The body supplies the query shape only for a pass-through consumer; otherwise only safety facts propagate.
void MergeMaterializedCteBodyAnalysis(PlanAnalysis &analysis, PlanAnalysis body_analysis);
// A TOP_N/LIMIT input's facts that reach the operators above it; its shape does not.
void MergeTopKInputAnalysis(PlanAnalysis &analysis, const PlanAnalysis &input_analysis);

/// Return whether DuckDB's rebind requirement comes from a query-dependent value rather than a source scan.
/// The parsed query is needed because DuckDB can fold SQL value functions such as CURRENT_TIMESTAMP before
/// logical-plan analysis. The bound plan distinguishes those values from same-named source columns.
bool HasQueryDependentBinding(QueryNode &query, LogicalOperator &plan, Binder &binder, bool always_require_rebind);

} // namespace duckdb

#endif // INCREMENTAL_CHECKER_HPP
