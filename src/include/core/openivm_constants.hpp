#ifndef OPENIVM_CONSTANTS_HPP
#define OPENIVM_CONSTANTS_HPP

#include "duckdb.hpp"

namespace duckdb {
namespace openivm {
static constexpr const char *SOURCE_DELTA_MAP_TABLE = "openivm_source_deltas";
constexpr const char *RUNNING_INPUT_PREFIX = "openivm_running_";
constexpr const char *ROWS_POSITION_PREFIX = "openivm_rows_position_";
// Hidden partition key of a window over a nested top-k whose partition no visible output identifies.
constexpr const char *WINDOW_KEY_PREFIX = "openivm_window_key_";

// Schema for control metadata. Unset keeps each catalog's existing metadata schema (main for new metadata).
constexpr const char *METADATA_SCHEMA_SETTING = "openivm_metadata_schema";
// Schema for internal maintenance tables within each data catalog. Unset keeps them beside
// the materialized view and its sources. Applies to objects created while it is set.
constexpr const char *INTERNAL_SCHEMA_SETTING = "openivm_internal_schema";

// System table names
constexpr const char *VIEWS_TABLE = "openivm_views";
constexpr const char *DELTA_TABLES_TABLE = "openivm_delta_tables";
constexpr const char *HISTORY_TABLE = "openivm_refresh_history";
constexpr const char *PROFILE_TABLE = "openivm_refresh_profile";
// Compiled CREATE/REFRESH SQL archive: one row per distinct program version, and
// that version's statements in execution order.
constexpr const char *COMPILED_PROGRAMS_TABLE = "openivm_compiled_programs";
constexpr const char *COMPILED_STATEMENTS_TABLE = "openivm_compiled_statements";

constexpr const char *REFRESH_HOOKS_TABLE = "openivm_refresh_hooks";

// View-matching system tables.
constexpr const char *MV_DEPS_TABLE = "openivm_mv_dependencies";
constexpr const char *MATCH_LOG_TABLE = "openivm_match_log";

// IVM metadata column names
constexpr const char *MULTIPLICITY_COL = "openivm_multiplicity";
constexpr const char *TIMESTAMP_COL = "openivm_timestamp";

// Prefixes
constexpr const char *DELTA_PREFIX = "openivm_delta_";
constexpr const char *DATA_TABLE_PREFIX = "openivm_data_";
constexpr const char *VISIBLE_TABLE_PREFIX = "openivm_visible_";

// Internal column names (added by IVM plan rewrites, hidden from users via VIEW)
constexpr const char *LEFT_KEY_COL = "openivm_left_key";
//! Hidden outputs holding the join keys of a LEFT JOIN chain's lookups.
constexpr const char *LOOKUP_KEY_PREFIX = "openivm_lookup_key_";
constexpr const char *RIGHT_KEY_COL = "openivm_right_key";
constexpr const char *FULL_SCOPE_PREFIX = "openivm_full_scope_";
constexpr const char *PUBLISHED_ORDINAL_COL = "openivm_ordinal";
constexpr const char *SORT_VALUE_PREFIX = "openivm_sort_value_";
constexpr const char *DISTINCT_COUNT_COL = "openivm_distinct_count";

// Internal column prefixes (for AVG and STDDEV/VARIANCE decomposition)
constexpr const char *SUM_COL_PREFIX = "openivm_sum_";
constexpr const char *SUM_SQ_COL_PREFIX = "openivm_sum_sq_";   // STDDEV: apply sqrt in upsert
constexpr const char *VAR_SQ_COL_PREFIX = "openivm_var_sq_";   // VARIANCE: no sqrt in upsert
constexpr const char *SUM_SQP_COL_PREFIX = "openivm_sum_sqp_"; // STDDEV_POP: sqrt + population denominator
constexpr const char *VAR_SQP_COL_PREFIX = "openivm_var_sqp_"; // VAR_POP: no sqrt + population denominator
constexpr const char *COUNT_COL_PREFIX = "openivm_count_";
// COUNT(sum_argument) companions for user-visible SUM outputs. The suffix is
// the visible projection index, which associates the state with the exact
// bound output without inspecting SQL text or aliases.
constexpr const char *SUM_COUNT_COL_PREFIX = "openivm_nonnull_sum_count_";
constexpr const char *FINITE_SUM_COL_PREFIX = "openivm_finite_sum_";
constexpr const char *LARGE_SUM_COL_PREFIX = "openivm_large_sum_";
// Two finite lanes leave 64 exponent bits for accumulating up to BIGINT_MAX input rows.
constexpr double FINITE_SUM_THRESHOLD = 0x1p960;
constexpr double FINITE_SUM_SCALE = 0x1p64;
constexpr const char *NAN_COUNT_COL_PREFIX = "openivm_nan_count_";
constexpr const char *GROUP_SIGN_COUNT_COL_PREFIX = "openivm_group_sign_count_";
// A nested group key can hold zeros of both signs, so it counts the rows holding any -0.0 and any +0.0 leaf.
constexpr const char *GROUP_NEGATIVE_ZERO_COUNT_COL_PREFIX = "openivm_group_neg_zero_count_";
// Reserved scalar function openivm_neg_sign(DOUBLE) -> BOOLEAN: the IEEE 754 sign bit, the zero-sign witness. DuckDB
// evaluates it natively and its optimizer leaves it alone; other targets get an equivalent expression in its place
// (LowerNegativeSignWitness) once their plan is final.
constexpr const char *NEGATIVE_SIGN_FUNCTION = "openivm_neg_sign";
constexpr const char *GROUP_POSITIVE_ZERO_COUNT_COL_PREFIX = "openivm_group_pos_zero_count_";
constexpr const char *POS_INF_COUNT_COL_PREFIX = "openivm_pos_inf_count_";
constexpr const char *NEG_INF_COUNT_COL_PREFIX = "openivm_neg_inf_count_";

// Hidden COUNT(*) injected into AGGREGATE_GROUP MVs that don't already have a
// count aggregate. Tracks per-group cardinality so the cleanup can delete rows
// whose group reaches 0 remaining tuples (without confusing legitimate SUM=0).
constexpr const char *COUNT_STAR_COL = "openivm_count_star";

// Match count columns for outer join incremental MERGE (Larson & Zhou / Zhang & Larson)
constexpr const char *MATCH_COUNT_COL = "openivm_match_count";
constexpr const char *RIGHT_MATCH_COUNT_COL = "openivm_right_match_count";

// Index suffix for GROUP BY unique index on MV data tables
constexpr const char *INDEX_SUFFIX = "openivm_index";

// Placeholders in the stored LEFT JOIN secondary-delta SQL, substituted at refresh time with a
// subquery yielding (__k, __m) = (join key, signed multiplicity) for that side's pending changes.
// They exist because the row source depends on the storage backend: a regular table reads
// openivm_delta_<table> filtered by timestamp, while a DuckLake table has no delta table at all and
// must read ducklake_table_insertions/deletions between two snapshot IDs -- and those IDs are only
// known at refresh, whereas this SQL is generated once at CREATE.
// Indexed because a chain of N tables has N-1 LEFT JOIN levels and EVERY level whose preserved side
// is itself a join needs its own secondary delta. Handling only the outermost level left deeper
// preserved-side counts undercounted for 4+ table chains.
constexpr const char *LJSEC_INNER_DELTA_PREFIX = "__OPENIVM_LJSEC_INNER_DELTA_";
constexpr const char *LJSEC_PLACEHOLDER_SUFFIX = "__";
// Quoted relation placeholder followed by the qualified source identity.
constexpr const char *LJSEC_OLD_SOURCE_PREFIX = "__OPENIVM_LJSEC_OLD_SOURCE_";
constexpr const char *LJSEC_OLD_NATIVE_DELTA_PREFIX = "__OPENIVM_LJSEC_OLD_NATIVE_DELTA_";

// Temporary table prefix for companion row snapshots
constexpr const char *TEMP_TABLE_PREFIX = "openivm_old_";

// Limits
static constexpr idx_t MAX_JOIN_TABLES = 16;
// Changed join leaves from which a native projection refresh telescopes (one term per changed leaf) instead of
// expanding inclusion-exclusion (one term per non-empty subset of them).
static constexpr idx_t REGULAR_NTERM_NATIVE_MIN_CHANGED = 3;

// Data-dependent optimizers disabled when planning a view query into a delta-maintenance template.
// column_lifetime is structural/data-independent and stays enabled.
// Partial aggregate pushdown introduces opaque EXPORT_STATE aggregates below joins.
// Rewrite the original aggregates first; native final-plan optimization can still push them down.
// Late materialization turns a top-k into a rowid self-SEMI-join that CREATE-time classification never
// saw and that delta tables (which have no rowid) cannot answer.
constexpr const char *TEMPLATE_DATA_DEPENDENT_OPTIMIZERS =
    "statistics_propagation,partial_aggregate_pushdown,late_materialization";

// Also disabled while planning the stored view query into the template, which keeps the operators that CREATE
// classified: outer-join simplification turns LEFT JOIN ... WHERE <right key> IS NULL into an ANTI join, which a
// view classified as an outer-join projection has no delta rule for (#334).
constexpr const char *TEMPLATE_DISABLED_OPTIMIZERS =
    "statistics_propagation,partial_aggregate_pushdown,late_materialization,outer_join_simplification";

// Disabled wherever the deeply-nested generated refresh SQL is planned/executed. deliminator
// recurses through OpenIVM's chained CTE/subquery expansions (N-term telescoping over many tables)
// and overflows the optimizer; the generated plan is already explicitly decorrelated so it has no
// DELIM joins to eliminate. Pure robustness guard — not flag-gated.
// DuckDB 2.0's join-filter pushdown can install a Bloom filter whose selected
// row indexes exceed the compact hash-vector capacity during generated
// maintenance joins (notably Top-K publication diffs). Keep it out of refresh
// execution until the native selection/capacity mismatch is fixed upstream.
// top_n_window_elimination turns a `ROW_NUMBER() ... = 1` dedup into an arg_min over a STRUCT of the row, and
// DuckDB's aggregates over nested values return 0.0 for a stored -0.0.
constexpr const char *REFRESH_DISABLED_OPTIMIZERS = "deliminator,join_filter_pushdown,top_n_window_elimination";

// ComputeDelta mode: the partition keys of the rows a window's input gained or lost.
constexpr const char *COMPUTE_DELTA_WINDOW_PARTITION_KEYS = "window_partition_keys";

// Timestamp::GetCurrentTimestamp() (used by transactional delta capture) is UTC. Casting now()
// from TIMESTAMPTZ to TIMESTAMP applies the session time zone, so use an epoch round-trip for all
// watermark timestamps that are compared with captured delta timestamps.
constexpr const char *UTC_NOW_SQL = "make_timestamp(epoch_us(now()))";

} // namespace openivm

enum class RefreshType : uint8_t {
	// Ordinals are persisted in openivm_views.type; never renumber. Ordinal 10 is unused.
	AGGREGATE_GROUP = 0,
	SIMPLE_AGGREGATE = 1,
	SIMPLE_PROJECTION = 2,
	FULL_REFRESH = 3,
	AGGREGATE_HAVING = 4,
	WINDOW_PARTITION = 5, // window functions — partition-level recompute
	GROUP_RECOMPUTE =
	    6,     // inner-DISTINCT-under-AGG fallback: DELETE+INSERT only the GROUP BY keys touched by source deltas
	TOP_K = 7, // Legacy enum value; current top-k support strips ORDER BY/LIMIT into the user-facing view
	DISTINCT_INCREMENTAL = 8, // inner-DISTINCT-under-AGG with aux state (openivm_distinct_aux_state=true): DBSP-correct
	                          // distinct(R)=sgn(R[t]); per-tuple count table emits ±1 only on count transitions
	SEMI_ANTI_RECOMPUTE = 9,  // SEMI/ANTI join aux state: per-left-tuple match counts, transition-scoped MV updates
	COUNT_DISTINCT_INCREMENTAL = 11 // COUNT(DISTINCT x) with per-(group,x) multiplicity aux state
};

// Persisted by name (index into the *_NAMES arrays) in openivm_views JSON metadata.
enum class SemiAntiJoinType : uint8_t { SEMI, ANTI };
constexpr const char *SEMI_ANTI_JOIN_TYPE_NAMES[] = {"semi", "anti"};
// A window partition key read directly from a source, through a lookup join, or (DELTA) from the window input's
// compiled delta.
enum class WindowLineageKind : uint8_t { DIRECT, LOOKUP, LINEAR, DELTA, ALL_PARTITIONS };
constexpr const char *WINDOW_LINEAGE_KIND_NAMES[] = {"direct", "lookup", "linear", "delta", "all_partitions"};

// Indexed by the persisted ordinals above. Keep the retired slot invalid.
inline constexpr const char *REFRESH_TYPE_NAMES[] = {"AGGREGATE_GROUP",
                                                     "SIMPLE_AGGREGATE",
                                                     "SIMPLE_PROJECTION",
                                                     "FULL_REFRESH",
                                                     "AGGREGATE_HAVING",
                                                     "WINDOW_PARTITION",
                                                     "GROUP_RECOMPUTE",
                                                     "TOP_K",
                                                     "DISTINCT_INCREMENTAL",
                                                     "SEMI_ANTI_RECOMPUTE",
                                                     nullptr,
                                                     "COUNT_DISTINCT_INCREMENTAL"};

inline bool IsValidRefreshTypeOrdinal(int64_t raw) {
	return raw >= 0 && static_cast<idx_t>(raw) < std::size(REFRESH_TYPE_NAMES) && REFRESH_TYPE_NAMES[raw];
}

inline const char *RefreshTypeName(RefreshType type) {
	auto index = static_cast<uint8_t>(type);
	return IsValidRefreshTypeOrdinal(index) ? REFRESH_TYPE_NAMES[index] : "UNKNOWN";
}

enum class GroupRecomputeAffectedMode : uint8_t {
	SOURCE_DELTA,
	SOURCE_DELTA_RELAX_AGGREGATE_FILTER,
	CURRENT_DIFF,
	DIRECT_SOURCE_KEYS,
	UNION_DELTA_KEYS
};

inline constexpr const char *GROUP_RECOMPUTE_MODE_NAMES[] = {"source_delta", "source_delta_relax_aggregate_filter",
                                                             "current_diff", "direct_source_keys", "union_delta_keys"};

inline const char *GroupRecomputeAffectedModeName(GroupRecomputeAffectedMode mode) {
	auto index = static_cast<uint8_t>(mode);
	return index < std::size(GROUP_RECOMPUTE_MODE_NAMES) ? GROUP_RECOMPUTE_MODE_NAMES[index] : "current_diff";
}

} // namespace duckdb

#endif // OPENIVM_CONSTANTS_HPP
