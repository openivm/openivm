#ifndef REFRESH_COMPILER_HPP
#define REFRESH_COMPILER_HPP

#include "core/derived_aggregate_output.hpp"
#include "core/refresh_metadata.hpp"
#include "core/openivm_constants.hpp"
#include "core/sql_utils.hpp"
#include "core/stored_query.hpp"
#include "sql_dialect.hpp"
#include "duckdb.hpp"
#include "duckdb/execution/index/art/art.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/planner.hpp"
#include <functional>
#include <unordered_map>

namespace duckdb {

struct RefreshPublicationScope;

using DerivedAggregateOutputRenderer = std::function<string(const string &, const unordered_map<string, string> &)>;

struct GroupRecomputeDeltaSpec {
	string base_table;
	string source_sql;
	string delta_table_sql;
	string last_update;
	idx_t source_occurrences = 1;
	bool is_ducklake = false;
	string ducklake_catalog;
	string ducklake_schema;
	int64_t last_snapshot_id = -1;
	int64_t current_snapshot_id = -1;
	string source_key;
	// The query publishing this source from its maintenance table; empty when the view reads the table itself.
	string published_query;
	// Only for a verified insert-only range of this physical source.
	string ducklake_insertions = {};
};

using GroupRecomputeQueryRenderer = std::function<string(const string &, const vector<string> &)>;

// Restricts every scan of one source (its parsed path, matched by suffix) to the affected keys: `predicate` receives
// the qualifier naming the scanned table and returns the scan's extra condition.
struct GroupRecomputeScanGuard {
	vector<string> source_path;
	std::function<string(const string &)> predicate;
};
// Renders a stored DuckDB query for the target dialect with its source scans guarded at the AST level, for affected
// modes whose restriction cannot be bound (the affected-key table exists only while the program runs).
using GroupRecomputeGuardedRenderer =
    std::function<string(const string &, const vector<string> &, const vector<GroupRecomputeScanGuard> &)>;

struct GroupRecomputeOutputOptions {
	// Read value-identity types from the existing storage when the data table is created in this refresh.
	string identity_source;
	vector<string> data_columns;
	vector<LogicalType> data_column_types;
	bool indexed = false;
	RefreshPublicationScope *publication_scope = nullptr;
	GroupRecomputeQueryRenderer render_query;
	// DIRECT_SOURCE_KEYS only: renders the recompute query with its source scans guarded.
	GroupRecomputeGuardedRenderer render_guarded_query;
	// Bind current publications only for direct UNION key repair. Variant substitution needs the original references.
	string union_source_query;
	// The caller's parse of the view query, which the compiler copies. It parses the query itself without one.
	optional_ptr<const StoredQuery> view_query;
};

struct WindowPartitionDeltaSpec {
	string delta_table;
	string delta_table_sql;
	string output_column;
	string source_column;
	// The view's watermark on this source. Only later change rows belong to the refresh.
	string last_update;
};

enum class NonFiniteRepairGuard { NONE, RETURNING, PROBE };
using AggregateRepairQueryRenderer = std::function<string(const string &, const string &)>;

struct AggregateGroupsOptions {
	//! The data table's unique group-key index; without it (DuckLake) keys come from group_column_names.
	optional_ptr<CatalogEntry> unique_index;
	string view_query_sql;
	bool has_minmax = false;
	string delta_ts_filter;
	vector<string> group_column_names;
	string catalog_prefix;
	bool insert_only = false;
	bool spark_merge_actions = false;
	bool use_ducklake_rowid_upsert = false;
	//! The target accepts a MERGE with several WHEN MATCHED actions (native DuckDB; DuckLake does not).
	bool multi_action_merge = false;
	vector<string> aggregate_types;
	vector<AggregateInput> aggregate_inputs;
	vector<LogicalType> column_types;
	bool use_current_diff_affected_keys = false;
	//! Non-null requests a cascade delta from the group-recompute fallback.
	const vector<GroupRecomputeDeltaSpec> *cascade_delta_specs = nullptr;
	ClientContext *cascade_context = nullptr;
	//! Replace the compact inline companion with an exact affected-group multiset.
	bool inline_cascade_delta = false;
	unordered_map<string, string> derived_output_expressions;
	DerivedAggregateOutputRenderer render_derived_output;
	bool derived_output_expressions_complete = false;
	vector<string> preserved_side_cols;
	bool force_group_recompute = false;
	NonFiniteRepairGuard nonfinite_repair_guard = NonFiniteRepairGuard::NONE;
	AggregateRepairQueryRenderer render_repair_query;
	GroupRecomputeQueryRenderer render_recompute_query;
	SqlDialect dialect = SqlDialect::DUCKDB;
	RowIdentity row_identity;
};

struct AggregateGroupsOutcome {
	bool handled_cascade_delta = false;
	bool used_group_recompute = false;
};

string CompileAggregateGroups(const string &view_name, const vector<string> &column_names,
                              const AggregateGroupsOptions &options, AggregateGroupsOutcome *outcome = nullptr);
bool ScalarAggregateNeedsOutputBindings(const vector<string> &column_names,
                                        const DerivedAggregateOutputInfo &derived_outputs);

constexpr const char *NONFINITE_REPAIR_FLAG = "openivm_nonfinite_aggregate";
constexpr const char *NONFINITE_REPAIR_MARKER = "/* openivm_nonfinite_aggregate_repair */";

string CompileSimpleAggregates(const string &view_name, const vector<string> &column_names,
                               const string &view_query_sql = "", bool has_minmax = false,
                               const string &delta_ts_filter = "", const string &catalog_prefix = "",
                               const vector<LogicalType> &column_types = {},
                               const DerivedAggregateOutputInfo &derived_outputs = {},
                               const DerivedAggregateOutputRenderer &render_derived_output = {},
                               SqlDialect dialect = SqlDialect::DUCKDB,
                               NonFiniteRepairGuard repair_guard = NonFiniteRepairGuard::NONE,
                               const AggregateRepairQueryRenderer &render_repair_query = {});
string CompileProjectionDelta(const string &data_table, const string &delta_view, const vector<string> &column_names,
                              const vector<LogicalType> &column_types, const string &delta_ts_filter = "",
                              bool insert_only = false, string *appended_rows = nullptr,
                              const RowIdentity &identity = {}, bool name_insert_columns = false,
                              const string &net_table = "", const string &net_limit = "",
                              const string &after_net_sql = "");
vector<string> PartitionOutputColumns(const vector<string> &partition_columns);

/// The view query with source scans narrowed to the keys in the given affected-partitions table.
using AffectedScopedQuery = std::function<string(const string &affected_table)>;
string CompileWindowRecompute(const string &view_name, const string &view_query_sql, const string &catalog_prefix = "",
                              const vector<string> &partition_columns = {},
                              const vector<WindowPartitionDeltaSpec> &partition_delta_specs = {},
                              bool emit_cascade_delta = false, const string &affected_keys_sql = "",
                              const vector<string> &column_names = {}, bool running_window_incremental = false,
                              bool *uses_running_suffix = nullptr, bool use_data_modifying_ctes = true,
                              bool isolate_affected_table = false, const AffectedScopedQuery &scoped_query = nullptr,
                              RefreshPublicationScope *key_scope = nullptr);
/// Full recompute, optionally emitting new_bag - old_bag into the view's delta table.
/// Unscopable group/window refreshes must preserve the requested cascade delta for downstream MVs.
/// Supply the data table's unique keys to avoid deleting and reinserting surviving indexed keys.
string CompileFullRecompute(const string &view_name, const string &view_query_sql, const string &catalog_prefix = "",
                            bool emit_cascade_delta = false, const vector<string> &unique_keys = {},
                            const vector<string> &columns = {}, const vector<LogicalType> &column_types = {});

/// Group-level partial recompute, used by `RefreshType::GROUP_RECOMPUTE`
/// (inner-DISTINCT under aggregate). For each base table T_i with a non-empty
/// delta, builds a "view query with T_i restricted to its delta" variant by
/// substituting `<catalog><schema>.<T_i>` in `view_query_sql` with the
/// delta-filtered subquery. The resulting affected-keys set drives a DELETE +
/// INSERT scoped to only the GROUP BY tuples touched by deltas — strictly
/// cheaper than full RECOMPUTE when the affected key set is small.
///
/// `delta_table_specs` carries one entry per source table, including whether
/// the source is a standard DuckDB delta table or a DuckLake snapshot-diff
/// source. `catalog_prefix` is the SQL prefix used for the MV's data table —
/// empty for the default catalog, "<cat>.<schema>." otherwise.
string CompileGroupRecompute(ClientContext &context, const string &view_name, const string &view_query_sql,
                             const vector<string> &group_columns,
                             const vector<GroupRecomputeDeltaSpec> &delta_table_specs,
                             const string &catalog_prefix = "", bool emit_cascade_delta = false,
                             GroupRecomputeAffectedMode affected_mode = GroupRecomputeAffectedMode::CURRENT_DIFF,
                             const string &affected_query_sql = "", bool has_source_deletes = true,
                             const RowIdentity &identity = {}, const GroupRecomputeOutputOptions &output = {});

//! Whether an inner join reads a grouped, deduplicated, windowed, or LEFT/RIGHT JOIN input.
//! ORDER BY/LIMIT inputs already provide signed row changes through CompileTopKDelta.
//! `parsed` is the parse of `sql`, from a caller that has one.
bool HasDerivedProjectionJoinInput(const string &sql, bool has_outer_join, optional_ptr<StoredQuery> parsed = nullptr);

/// Aux-state DBSP-correct DISTINCT pipeline. v0: single-source view, single SUM
/// aggregate. Generates a multi-statement SQL batch:
///   1. Materialise Δinput per `distinct_cols` from the source delta
///   (timestamp-filtered,
///      WHERE-filter applied) into a temp table.
///   2. MERGE Δagg into the data table — Δdistinct (LEFT JOIN aux + CASE → ±1)
///   drives a
///      per-`group_cols` SUM(<sum_arg> * dd) update, plus matching
///      `openivm_count_star` deltas.
///   3. DELETE rows from the data table whose `openivm_count_star` fell to ≤ 0.
///   4. MERGE Δinput into the aux table (count = count + dmult); DELETE rows
///   with count ≤ 0.
///
/// `aux_table`, `distinct_cols`, `delta_source` (the `delta_<source>` table
/// name), and `last_update` come from `openivm_views.distinct_aux_meta_json`.
/// `filter_sql` is the WHERE predicate of the DISTINCT body (empty if none) —
/// applied to both Δinput (filters delta rows that wouldn't have entered the
/// DISTINCT) and the aux MERGE source. Signed tuple transitions are projected
/// onto raw SUM/COUNT inputs and integrated by the shared aggregate compilers.
/// `sum_out` identifies the raw SUM output when metadata has no input lineage.
string CompileDistinctIncremental(const string &view_name, const RefreshMetadata::DistinctAuxMeta &meta,
                                  const string &delta_source, const string &last_update,
                                  const vector<string> &column_names, AggregateGroupsOptions options,
                                  const DerivedAggregateOutputInfo &derived_outputs,
                                  const std::function<string(const string &)> &render_input_expression,
                                  const string &selected_input_relation);
string DistinctSelectionInputSQL(const RefreshMetadata::DistinctAuxMeta &meta, const string &candidate_table);
string BuildDistinctSelectionCreateSQL(const string &target_table, const RefreshMetadata::DistinctAuxMeta &meta,
                                       const string &candidate_table);
string BuildDistinctAuxStateCreateSQL(const string &target_table, const RefreshMetadata::DistinctAuxMeta &meta,
                                      const string &source_relation, bool replace);
struct TrackedSourceInput {
	string table_sql;
	string delta_sql;
	string last_update;
};

string CompileCountDistinctIncremental(const string &view_name, const RefreshMetadata::CountDistinctAuxMeta &meta,
                                       const TrackedSourceInput &source, const string &count_star_col,
                                       const vector<string> &column_names, const vector<LogicalType> &column_types,
                                       SqlDialect dialect, const string &catalog_prefix);
string BuildCountDistinctAuxStateCreateSQL(const string &target_table,
                                           const RefreshMetadata::CountDistinctAuxMeta &meta,
                                           const string &source_relation, bool replace);

// The names and types of the columns of a query, as the transaction of `context` sees them.
pair<vector<string>, vector<LogicalType>> BindQueryColumns(ClientContext &context, const string &query);
RowIdentity BindRefreshRowIdentity(ClientContext &context, SqlDialect dialect, const string &relation,
                                   const string &alias, const vector<string> &columns,
                                   const vector<string> &expressions = {});
string CompileSemiAntiRecompute(const string &view_name, const RefreshMetadata::SemiAntiAuxMeta &meta,
                                const TrackedSourceInput &left, const TrackedSourceInput &right,
                                const string &catalog_prefix, bool single_action_merge, bool has_right_delta,
                                bool drop_temp_tables, const RowIdentity &identity);
string BuildSemiAntiAuxStateCreateSQL(const string &target_table, const RefreshMetadata::SemiAntiAuxMeta &meta,
                                      const string &left_source, const string &right_source, bool replace,
                                      const RowIdentity &identity);
// A derived semi/anti input (SemiAntiAuxMeta::derived_left / derived_right) is stored as
// "(SELECT <cols> FROM ... [WHERE ...])" over tracked relations, its leaves.
enum class SemiAntiInputShape : uint8_t { UNSUPPORTED, NONLINEAR, LINEAR };
// LINEAR: inner joins, filters, projections and UNION ALL, maintained by delta terms; NONLINEAR:
// also DISTINCT, LIMIT, outer joins and subqueries over relations, maintained by diffing.
SemiAntiInputShape ClassifySemiAntiInput(const string &input);
// One leaf of a derived input, resolved for refresh. An empty last_update means no delta to apply.
struct SemiAntiInputSource {
	string table_sql;
	string delta_sql;
	string last_update;
	RowIdentity identity;
};
// Leaf relation names of a derived input in a fixed order, as written in the view.
vector<string> SemiAntiInputSourceNames(const string &input);
// The columns a derived input projects.
vector<string> SemiAntiInputColumns(const string &input);
// The derived input reading each leaf from its resolved current relation.
string RenderSemiAntiInput(const string &input, const vector<SemiAntiInputSource> &sources);
// A semi/anti input as a relation: resolve(input) for a plain one, a derived one reading each leaf
// as resolve(leaf).
string SemiAntiInputRelation(const string &input, bool derived, const std::function<string(const string &)> &resolve);
// Restricts a non-linear input to the rows whose key is among values (a SQL list), and NULL keys
// when with_null: each leaf with a column equated to the key keeps only rows with that column in it.
struct SemiAntiInputScope {
	vector<string> leaf_cols;
	string values;
	bool with_null = false;
	// Compares keys as the equality joining them does.
	string collation;
};
// Per leaf, the column equated with the input's column key_col, or empty; all empty when the input's
// rows can change across keys (see SemiAntiScopeAnalysis).
vector<string> SemiAntiInputScopeColumns(const string &input, const string &key_col);
// The signed delta of a derived input (cols, multiplicity, timestamp = last_update), empty when no leaf
// changed: one telescoping term per changed leaf when linear; otherwise its current rows diffed against
// old_rows (SELECT <cols>, -<count>) or, without them, against the leaves' states before their deltas.
string BuildSemiAntiInputDelta(const string &input, const vector<string> &cols,
                               const vector<SemiAntiInputSource> &sources, const string &last_update, bool linear,
                               const string &old_rows = "", const string &catalog_prefix = "",
                               const SemiAntiInputScope *scope = nullptr, const RowIdentity &identity = {});
// The right side's row and NULL-key counts of an uncorrelated NOT IN (SemiAntiRightStatsTable).
string BuildSemiAntiRightStatsCreateSQL(const string &target_table, const RefreshMetadata::SemiAntiAuxMeta &meta,
                                        const string &right_source, bool replace);
// The data rows of the visible aux tuples (a full refresh recomputes them from the rebuilt aux state).
string BuildSemiAntiDataRowsSQL(const string &aux_table, const RefreshMetadata::SemiAntiAuxMeta &meta);
string CompileFilteredGroupCount(const string &view_name, const RefreshMetadata::FilteredGroupCountAuxMeta &meta,
                                 const TrackedSourceInput &source, const string &catalog_prefix);
string BuildFilteredGroupCountAuxStateCreateSQL(const string &target_table,
                                                const RefreshMetadata::FilteredGroupCountAuxMeta &meta,
                                                const string &source_table, bool replace);

} // namespace duckdb

#endif // REFRESH_COMPILER_HPP
