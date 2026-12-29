#ifndef OPENIVM_REFRESH_INTERNAL_HPP
#define OPENIVM_REFRESH_INTERNAL_HPP

#include "compile_facts.hpp"
#include "core/refresh_metadata.hpp"
#include "core/time_travel_pins.hpp"
#include "duckdb.hpp"
#include "core/mv_profiler.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "upsert/refresh_compiler.hpp"

#include <chrono>

#include <functional>

namespace duckdb {

// Hidden indexed state companions use a published projection position as their suffix.
const string &IndexedStateColumn(const vector<string> &columns, const string &state_column, const string &prefix);
// Maps each output column to its hidden `prefix<index>` state companion, by raw name.
unordered_map<string, string> IndexedStateColumnMap(const vector<string> &columns, const string &prefix);
// Maps each quoted output column to its quoted hidden `prefix<index>` state companion.
unordered_map<string, string> DetectIndexedStateColumns(const vector<string> &columns, const string &prefix,
                                                        SqlDialect dialect);
struct GroupSignCounts {
	const vector<string> &columns;
	const vector<LogicalType> &types;
	unordered_map<string, string> scalar = IndexedStateColumnMap(columns, openivm::GROUP_SIGN_COUNT_COL_PREFIX);
	unordered_map<string, string> negative =
	    IndexedStateColumnMap(columns, openivm::GROUP_NEGATIVE_ZERO_COUNT_COL_PREFIX);
	unordered_map<string, string> positive =
	    IndexedStateColumnMap(columns, openivm::GROUP_POSITIVE_ZERO_COUNT_COL_PREFIX);

	const LogicalType &KeyType(const string &key) const;
};

// The value of a quoted output column derived from the group keys, given an expression for each key; "" if it is
// not derived.
using DerivedKeyOutput = std::function<string(const string &, const unordered_map<string, string> &)>;
// UPDATE that repairs the zero sign of the floating group keys whose hidden sign counts lost support; "" if none.
// The count maps go from a raw key name to its raw count column (IndexedStateColumnMap); quoted when emitted.
// `aggregates` are the other quoted columns, assigned to themselves so the update rewrites the complete row.
string BuildGroupSignFixupSQL(const string &data_table, const vector<string> &keys, const vector<string> &aggregates,
                              const GroupSignCounts &counts, const string &group_count_column, const string &delta_rows,
                              SqlDialect dialect, const DerivedKeyOutput &derive = nullptr);

constexpr const char *DUCKLAKE_SNAPSHOT_PLACEHOLDER = "__OPENIVM_DUCKLAKE_SNAPSHOT_ID__";
// Precedes the synthetic timestamp of DuckLake signed delta rows, so every row in the range counts.
constexpr const char *DUCKLAKE_SYNTHETIC_LAST_UPDATE = "1970-01-01 00:00:00";

// A LEFT JOIN lookup with pending changes that holds one row per changed key, before and after them.
struct LeftJoinLookupPatch {
	RefreshMetadata::LeftJoinKeySource::LookupPatch patch;
	//! Qualified name of the lookup table.
	string source;
	//! Its pending delta rows: a table and a WHERE clause.
	string changes;
};

// A maintenance compiler may retain its affected rows until publication finishes.
struct RefreshPublicationScope {
	vector<string> columns;
	string rows;
	string cleanup_sql;
	string signed_rows;
	//! In: the table that holds the view's rows where its data relation is a view of that table. A refresh that
	//! names its changed rows only by `rows` then also names them, signed, in `signed_rows`.
	string stored_table;
	// Nothing but publication reads the view's delta: a window recompute hands over its affected keys.
	bool keys_replace_delta = false;
	//! In: the lookups a LEFT JOIN projection refresh may patch. Out: the signed rows its patch changed, in the
	//! shape of `signed_rows` and already applied to the data table.
	vector<LeftJoinLookupPatch> lookup_patches;
	string patched_signed_rows;
};

//! Resolves the (catalog, schema, cross_system) tuple for `view_name` by
//! consulting the active ClientContext's default catalog/schema, falling
//! back to information_schema if the entry isn't present in that default.
//! Setting `throw_if_not_found = true` raises a CatalogException when no
//! view of the given short name exists in any attached catalog — used by
//! the `openivm_compile_with_facts` bind to fail fast with a useful
//! message.
struct RefreshTarget {
	string view_name;
	string view_catalog_name;
	string view_schema_name;
	bool cross_system = false;
	string attached_db_catalog_name;
	string attached_db_schema_name;

	const string &SourceCatalog() const {
		return attached_db_catalog_name.empty() ? view_catalog_name : attached_db_catalog_name;
	}
	const string &SourceSchema() const {
		return attached_db_schema_name.empty() ? view_schema_name : attached_db_schema_name;
	}
	RefreshTarget ForView(Connection &con, const string &node) const;
};
RefreshTarget ResolveViewCatalogFromContext(ClientContext &context, Connection &con, const string &view_name);

struct DuckLakeSourceLocation {
	string catalog_name;
	string schema_name;
	string table_name;
};

// Signed (+1 insert / -1 delete) rows of the snapshots after `last_snapshot_id` through the current one.
string BuildDuckLakeSignedDeltaRelation(const DuckLakeSourceLocation &loc, int64_t last_snapshot_id,
                                        int64_t current_snapshot_id);
RefreshMetadata::DeltaChangeStats GetDuckLakeDeltaChangeStats(RefreshMetadata &metadata,
                                                              const DuckLakeSourceLocation &loc,
                                                              int64_t last_snapshot_id, int64_t current_snapshot_id);

struct DuckLakeSourceSpec {
	string metadata_key;
	DuckLakeSourceLocation loc;
	int64_t old_snap = -1;
	int64_t current_snap = -1;
	// Either a verified insertion feed or a shared relation of changed key columns.
	string key_feed = {};
};

string StripOpenIVMDataPrefix(const string &name);
const DuckLakeSourceSpec *FindDuckLakeSourceSpec(const vector<DuckLakeSourceSpec> &specs, const string &table_name);
bool BuildDuckLakeSourceSpecs(RefreshMetadata &metadata, const RefreshTarget &target,
                              const vector<string> &delta_table_names, vector<DuckLakeSourceSpec> &specs);
bool CanRepairDuckLakeGroups(Connection &con, const DuckLakeSourceSpec &source, const string &exact_sum_input,
                             string check = "true");
string BuildDuckLakeChangedValuesSQL(const DuckLakeSourceSpec &spec, const string &source_col,
                                     const string &source_cast, const string &output_col);

struct DeltaFastPathFlags {
	bool insert_only = false;
	// Set when insert-only sources can still retract view rows (a top-k evicts them); clears insert_only.
	bool retracts_on_insert = false;
	bool skip_agg_delete = false;
	bool skip_proj_delete = false;
	bool minmax_incremental = false;
	vector<string> active_delta_table_names;
};

struct DuckLakeSnapshotAdvance {
	DuckLakeSnapshotAdvance() {
	}

	DuckLakeSnapshotAdvance(string table_name_p, int64_t snapshot_id_p, int64_t source_table_id_p)
	    : table_name(std::move(table_name_p)), snapshot_id(snapshot_id_p), source_table_id(source_table_id_p) {
	}

	string table_name;
	int64_t snapshot_id = -1;
	int64_t source_table_id = -1;
};

struct DeltaActivityResult {
	// Attempt-local equivalent of the stored query, after proving the publication pins are current.
	string current_source_query;
	bool published_preserved_input = false;
	bool has_join = false;
	idx_t tables_with_changes = 0;
	bool any_has_deletes = false;
	bool all_ducklake = true;
	bool requires_full_refresh = false;
	vector<string> active_delta_table_names;
	vector<DuckLakeSnapshotAdvance> ducklake_snapshot_advances;
	struct Source {
		string delta_table_name;
		string source_table_name;
		string catalog_name;
		string schema_name;
		bool ducklake = false;
		bool ok = false;
		bool has_changes = false;
		bool has_deletes = false;
		bool requires_full_refresh = false;
		int64_t pending_rows = -1;
		int64_t delete_rows = -1;
		// Native sources: the qualified physical delta and the view's watermark the counts used.
		string delta_table_sql;
		Value last_update;
		int64_t last_snapshot_id = -1;
		int64_t current_snapshot_id = -1;
		bool backfill_source_table_id = false;
		// Identity of a published parent with exactly one pending data commit.
		string single_change;
		// Publication verified current through current_snapshot_id, even for an unchanged input.
		string current_publication;
		// Signed changes cancel on all columns read by the current window query.
		bool unchanged_projection = false;
		// Counted entity and non-nullable inputs for additive winner repairs.
		vector<string> ranked_sum_inputs;
	};
	vector<Source> sources;
};

const DeltaActivityResult::Source *DuckLakeSourceActivity(optional_ptr<const DeltaActivityResult> activity,
                                                          const DuckLakeSourceSpec &spec);
string DuckLakeInsertions(optional_ptr<const DeltaActivityResult> activity, const DuckLakeSourceSpec &spec,
                          bool keys_covered = false);

// The same physical table in the same immutable publication.
string DuckLakePublicationKey(idx_t catalog_id, const string &table, int64_t snapshot);
optional<bool> LookupDuckLakeProjection(ClientContext &context, const string &key, const string &change);
void RememberDuckLakeProjection(ClientContext &context, const string &key, bool empty);

struct DuckLakeTableActivity {
	bool ok = false;
	bool has_changes = false;
	bool has_deletes = false;
	bool requires_full_refresh = false;
	int64_t source_table_id_to_backfill = -1;
	string single_change;
};

struct RefreshCostEstimate;

// A nonempty write by this statement preserves the exact (key, rank) bag.
struct StableRankWrite {
	string statement;
	string key;
	string rank;
};

struct DuckLakeColumnCheck {
	vector<string> columns;
	string query;
};

struct DuckLakeRefreshHints {
	StableRankWrite stable_rank;
	DuckLakeColumnCheck rank_check;
	bool transient_left_keys = false;
	// In the compact window diff, a matched pair shares this exact key.
	string paired_key;
	bool entire_partition = false;
	string pair_stage;
	string advanced_order;
	// Tie a normalized key check to the verified source watermark.
	string normalized_catalog;
	string normalized_proof;
	bool normalized = false;
	// Binary text columns whose changed rows may already witness both sides of a DISTINCT.
	DuckLakeColumnCheck set_check;
};

struct RefreshCompileProfile {
	vector<MVProfileStep> steps;

	void AddStep(const string &step_name, std::chrono::steady_clock::time_point start,
	             const string &detail = string()) {
		auto duration_ms =
		    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start).count();
		steps.push_back({step_name, duration_ms, detail});
	}
};

// Native DuckLake refreshes can try an exhaustive tuple delete first and retry
// with ranked rowid deletion when the changed-row count proves that the target
// contained more copies than the delta removes.
struct ProjectionDeleteRetryPlan {
	string expected_count_statement;
	string delete_statement;
	//! The complete refresh program that runs the ranked deletion instead.
	string fallback_program;

	bool IsActive() const {
		return !expected_count_statement.empty() && !delete_statement.empty();
	}
};

// Mirrors the caller's session-scoped OpenIVM planning settings onto a fresh connection.
void PropagateRefreshPlanningSettings(ClientContext &from, ClientContext &to);
// Rewrites DuckDB-only casts, now() and IS NOT DISTINCT FROM into Spark-portable SQL.
string SparkPortableRefreshSQL(string sql);
string BuildDeltaTimestampFilter(Connection &con, const string &view_name, bool has_ts_col,
                                 const RefreshMetadata::ViewRecord *record);
bool IsEmptyDeltaPlan(LogicalOperator *op);
string BuildEmptyDeltaInsert(const string &insert_target, const vector<string> &column_names,
                             const vector<LogicalType> &column_types, SqlDialect dialect = SqlDialect::DUCKDB);
string BuildCompactDeltaViewSQL(const string &view_name, const string &delta_view_name,
                                const vector<string> &column_names, const string &delta_ts_filter,
                                const RowIdentity &identity = {});
string QualifySparkRefreshStage(const string &stage, const string &data_table, SqlDialect dialect);
string BuildRefreshStageSQL(const string &table, const string &query, SqlDialect dialect);
// The caller names the affected stage because the recompute query can reference it.
// When `upsert_keys`, `recompute_temp_table` and the data table's `upsert_columns` are supplied, emits
// a keyed MERGE upsert that never deletes and re-inserts the same key inside one transaction. Required
// when the data table carries a UNIQUE index: DuckDB's on-disk unique index keeps deleted keys for
// constraint checking within the same transaction, so DELETE-then-INSERT of a surviving group raises a
// spurious "Duplicate key ... violates unique constraint". Pass them empty to keep the plain
// DELETE+INSERT form.
string BuildAffectedKeyRefreshSQL(
    const string &data_table, const string &view_query_sql, const string &affected_subquery, const string &target_alias,
    const string &recompute_alias, const string &affected_alias, const string &target_match,
    const string &recompute_match, const string &affected_temp_table = "", const vector<string> &upsert_keys = {},
    const string &recompute_temp_table = "", RefreshPublicationScope *publication_scope = nullptr,
    const vector<string> &upsert_columns = {}, SqlDialect dialect = SqlDialect::DUCKDB,
    bool replace_affected_table = true, const vector<LogicalType> &upsert_column_types = {});
string BuildSignedMultisetDeltaInsertSQL(const string &delta_table, const string &old_source, const string &new_source,
                                         const string &statement_prefix = "");
// Insert column list plus the select lists that project a row as a retraction (-1) or an insertion (+1).
struct SignedRowLists {
	string columns;
	string old_rows;
	string new_rows;
};
SignedRowLists BuildSignedRowLists(const vector<string> &columns, const string &old_alias = "",
                                   const string &new_alias = "", SqlDialect dialect = SqlDialect::DUCKDB);
// Clears the current refresh's rows from a view delta before it is rewritten.
string BuildDeltaResetSQL(const string &delta_table, const string &delta_ts_filter);
// `snapshot` keeps the affected groups' rows before an in-place update; `publish` then replaces the
// view delta with their exact retraction and the updated rows.
struct AffectedGroupSignedDelta {
	string snapshot;
	string publish;
};
AffectedGroupSignedDelta BuildAffectedGroupSignedDelta(const string &data_table, const string &delta_table,
                                                       const vector<string> &keys, const vector<string> &columns,
                                                       const string &delta_ts_filter, const string &scratch_name,
                                                       bool persistent_scratch, SqlDialect dialect);
string BuildSnapshotDeltaRefreshSQL(const string &data_table, const string &query, const string &delta_table,
                                    const string &old_table, const string &new_table, const string &filter,
                                    bool use_data_modifying_ctes = false, SqlDialect dialect = SqlDialect::DUCKDB);
// Resolve a logical source to its metadata key using catalog and schema as well as its name.
/// The view's patchable lookups that changed and hold one row per changed key, before and after the changes.
vector<LeftJoinLookupPatch> VerifiedLeftJoinLookupPatches(RefreshMetadata &metadata, Connection &con,
                                                          const string &view_name,
                                                          const vector<string> &delta_table_names,
                                                          const DeltaActivityResult &activity);
/// Statements that give `table` the patched lookups' current outputs in every row their changed keys reach.
/// `column` names the table's column for a view column.
string BuildLookupPatchUpdateSQL(const vector<LeftJoinLookupPatch> &lookups, const string &view_name,
                                 const string &table, const std::function<string(const string &)> &column);
string ResolveDeltaMetadataKey(RefreshMetadata &metadata, const string &view_name, const string &table_name,
                               const vector<string> &delta_table_names);
string BaseTableNameFromDeltaKey(const string &delta_key);
// A tracked delta's rows (both images) without the multiplicity and timestamp columns.
string BuildStandardDeltaRowsSQL(const string &delta_table_sql, const string &last_update,
                                 const string &extra_predicate = "");
string BuildGroupRecomputeDeltaRowsSQL(const GroupRecomputeDeltaSpec &spec, bool deleted_only = false);
string SnapshotDeltaWatermarkSQL(const string &delta_table_sql);

// `upsert_columns` and `upsert_types` describe the data table when it carries a unique key index.
string BuildRecomputeQuery(RefreshMetadata &metadata, const string &view_name, const string &view_query_sql,
                           const string &ducklake_checkpoints, const vector<string> &upsert_columns,
                           const vector<LogicalType> &upsert_types, bool cross_system, bool caller_transaction,
                           SqlDialect dialect, const string &attached_catalog = "", const string &attached_schema = "",
                           const string &catalog_prefix = "", const string &metadata_prefix = "",
                           string *out_post_meta = nullptr, vector<string> *deferred_cleanup = nullptr,
                           const vector<string> &delta_metadata_tables = {}, const string &data_catalog = "",
                           const string &shared_data_table = "");

// True when no active delta touches a LEFT/FULL OUTER JOIN null-extended source.
bool LeftJoinDeltaNullableQuiet(RefreshMetadata &metadata, const string &view_name,
                                const vector<string> &active_delta_table_names);
string BuildFullOuterAffectedGroupRefresh(RefreshMetadata &metadata, const string &view_name,
                                          const vector<string> &delta_table_names, const vector<string> &group_cols,
                                          const string &data_table, const string &view_query_sql,
                                          const string &delta_ts_filter, const string &catalog_prefix,
                                          const string &recompute_alias);
string CompileProjectionRefresh(RefreshMetadata &metadata, const string &view_name,
                                const vector<string> &delta_table_names, const string &data_table,
                                const string &view_query_sql, const string &delta_ts_filter,
                                const string &catalog_prefix, bool has_full_outer, bool has_left_join,
                                bool skip_proj_delete, bool insert_only, const vector<string> &active_delta_table_names,
                                bool can_use_runtime_delta_shape, ProjectionDeleteRetryPlan *delete_retry_plan,
                                string *appended_rows, const RowIdentity &identity,
                                RefreshPublicationScope *left_join_signed_scope, bool *scratch_keys_only);
string CombineDuckLakeLookupScans(const string &query);
unique_ptr<SQLStatement> BindSharedDuckLakeLookups(ClientContext &caller, Connection &con, const string &statement,
                                                   const DeltaActivityResult &activity, MVProfiler &profiler);
bool TryBuildDuckLakeProjectionKeyRefresh(RefreshMetadata &metadata, const RefreshTarget &target,
                                          const vector<string> &delta_table_names, const string &data_table,
                                          const string &view_query_sql, string &upsert_query,
                                          optional_ptr<const DeltaActivityResult> activity,
                                          RefreshPublicationScope *publication_scope = nullptr);

DuckLakeSourceLocation ResolveDuckLakeSourceLocation(RefreshMetadata &metadata, const RefreshTarget &target,
                                                     const string &table_name);
// Resolves each active source's delta rows; DuckLake sources read their snapshot range.
vector<GroupRecomputeDeltaSpec> BuildGroupRecomputeDeltaSpecs(RefreshMetadata &metadata, const RefreshTarget &target,
                                                              Connection &con, const vector<string> &delta_table_names,
                                                              optional_ptr<const DeltaActivityResult> activity);
optional<QualifiedName> ResolvePublicRefreshSource(RefreshMetadata &metadata, const string &source_name,
                                                   const string &catalog_name, const string &schema_name);
openivm::TimeTravelPins PrepareViewQuerySources(Connection &con, const RefreshTarget &target, string &view_query_sql,
                                                const vector<RefreshMetadata::DeltaSource> &delta_sources);
string DuckLakeSnapshotPlaceholder(const string &catalog_name);

DeltaFastPathFlags ResolveDeltaFastPathFlags(ClientContext &context, RefreshMetadata &metadata, Connection &con,
                                             const RefreshTarget &target, RefreshType view_type,
                                             const vector<string> &delta_table_names,
                                             const DeltaActivityResult *precomputed_delta_activity = nullptr,
                                             const openivm::CompileFacts *facts = nullptr);
DeltaActivityResult BuildDeltaActivityResult(RefreshMetadata &metadata, Connection &con, const RefreshTarget &target,
                                             const vector<string> &delta_table_names,
                                             bool resolve_publications = false);
DuckLakeTableActivity ProbeDuckLakeSnapshotActivity(RefreshMetadata &metadata, Connection &con, const string &view_name,
                                                    const string &table_name, const string &catalog_name,
                                                    const string &schema_name, int64_t last_snapshot_id,
                                                    int64_t current_snapshot_id);
// Whether any table in this catalog (or just `loc` with id -1) changed in a snapshot
// after `after_snapshot_id` up to `through_snapshot_id`. `ok` is false when unverifiable.
DuckLakeTableActivity ProbeDuckLakeTableChanges(Connection &con, const DuckLakeSourceLocation &loc,
                                                const vector<int64_t> &table_ids, int64_t after_snapshot_id,
                                                int64_t through_snapshot_id);

string BuildWindowPartitionRefresh(
    RefreshMetadata &metadata, Connection &con, const RefreshTarget &target, const string &view_query_sql,
    const vector<string> &delta_table_names, const vector<string> &column_names,
    const vector<LogicalType> &column_types, const string &data_table, const string &delta_ts_filter,
    const string &internal_catalog_prefix, bool has_join, optional_ptr<const DeltaActivityResult> activity,
    bool caller_transaction, bool emit_cascade_delta = false, bool running_window_incremental = false,
    bool *uses_running_suffix = nullptr, RefreshPublicationScope *publication_scope = nullptr,
    const string &views_metadata_table = "", const RowIdentity &identity = {},
    const std::function<string()> &window_input_delta_keys = nullptr, DuckLakeRefreshHints *lake_hints = nullptr);
string GenerateRefreshSQL(ClientContext &context, const RefreshTarget &target, string *out_pre_meta = nullptr,
                          string *out_post_meta = nullptr, RefreshCompileProfile *compile_profile = nullptr,
                          const DeltaActivityResult *precomputed_delta_activity = nullptr,
                          RefreshCostEstimate *out_adaptive_estimate = nullptr,
                          const openivm::CompileFacts *facts = nullptr, Connection *metadata_connection = nullptr,
                          ProjectionDeleteRetryPlan *delete_retry_plan = nullptr, bool write_query_file = true,
                          vector<string> *deferred_cleanup = nullptr,
                          shared_ptr<const RefreshMetadata::ViewRecord> view_record = nullptr,
                          bool guard_nonfinite_repair = false, bool *disable_row_group_pruner = nullptr,
                          bool reuse_execution_connection = false, DuckLakeRefreshHints *lake_hints = nullptr,
                          Connection *pinned_reader = nullptr);

} // namespace duckdb

#endif // OPENIVM_REFRESH_INTERNAL_HPP
