#ifndef REFRESH_METADATA_HPP
#define REFRESH_METADATA_HPP

#include "core/derived_aggregate_output.hpp"
#include "core/metadata_location.hpp"
#include "core/metadata_rows.hpp"
#include "duckdb.hpp"
#include "duckdb/main/connection.hpp"
#include "sql_dialect.hpp"

#include <atomic>
#include "core/openivm_constants.hpp"

namespace duckdb {

struct RefreshCostEstimate;
class TableCatalogEntry;

// Centralized access to IVM metadata stored in system tables.
// Wraps all raw SQL queries to openivm_views and openivm_delta_tables
// behind typed methods. Takes a Connection reference — does NOT create its own.
class RefreshMetadata {
public:
	// One view's openivm_views row (without its canonical plan) and openivm_delta_tables rows, read with a
	// single statement. Refresh compilation reads dozens of these columns, each of which would otherwise be
	// a planned statement. Columns written while a refresh runs (the interruption marker, the after-hook
	// flag, the lease epoch, schedules and pending-row estimates) are always read live. One refresh attempt
	// shares a single record between the attempt, SQL generation and the planning connection: a metadata
	// write through any RefreshMetadata serving it invalidates it for all of them, and their later reads go
	// to SQL. The refresh program's own writes run after the attempt's last metadata read.
	struct ViewRecord {
		string view_name;
		case_insensitive_map_t<Value> view;
		vector<case_insensitive_map_t<Value>> deltas;
		mutable std::atomic<bool> invalidated {false};
	};

private:
	Connection &con;
	// Explicit refreshes plan using a helper but execute at the caller's DuckLake snapshot.
	optional_ptr<ClientContext> snapshot_context;
	shared_ptr<const ViewRecord> view_record;
	// The record serving reads of `view_name`, or null when they go to SQL.
	const ViewRecord *Record(const string &view_name) const;
	// A missing delta row reads as SQL NULL. An absent optional requires a live read.
	optional<Value> CachedValue(const string &view_name, const string &column, const string *delta = nullptr) const;
	static RefreshType ParseViewType(const string &view_name, const Value &type_value);
	// Optional columns may be absent from older metadata. Return NULL if the read fails.
	Value ReadViewValue(const string &view_name, const string &column, bool optional_column = false);
	string ReadViewString(const string &view_name, const string &column);
	bool ReadViewBool(const string &view_name, const string &column);
	// One column of a view's openivm_delta_tables row for `table_name`; NULL when missing.
	Value ReadDeltaValue(const string &view_name, const string &table_name, const string &column);
	vector<string> ReadViewList(const string &view_name, const string &column);
	vector<string> ReadWindowColumns(const string &view_name, const string &column,
	                                 optional<bool> *requires_result_diff = nullptr, bool *recovered = nullptr);

public:
	explicit RefreshMetadata(Connection &con, optional_ptr<ClientContext> snapshot_context = nullptr)
	    : con(con), snapshot_context(snapshot_context) {
	}

	// Reads `view_name`'s record through this connection and serves later reads of that view from it.
	// Returns null (reads keep going to SQL) when the view is not registered; throws when the read fails.
	shared_ptr<const ViewRecord> LoadView(const string &view_name);
	// Serve reads of the record's view from `record` (read earlier in the same refresh); null clears it.
	void UseView(shared_ptr<const ViewRecord> record);
	// Every method that immediately writes openivm_views or openivm_delta_tables columns a record serves
	// (anything but the volatile columns) must call this first. Writes emitted as refresh program text
	// (watermark and DuckLake checkpoint UPDATEs) are exempt: they run after the attempt's last read.
	void InvalidateView();
	// While it lives, the optimizer rules planning ComputeDelta on `context` read the metadata of the refresh that
	// plans it: its view record, and its connection for everything else.
	class PlanningScope {
	public:
		PlanningScope(ClientContext &context, Connection &con, shared_ptr<const ViewRecord> record);
		~PlanningScope();
		PlanningScope(const PlanningScope &) = delete;
		PlanningScope &operator=(const PlanningScope &) = delete;

	private:
		ClientContext &context;
		// Of the refresh this one is nested in.
		shared_ptr<ClientContextState> enclosing;
	};
	static shared_ptr<const ViewRecord> PlanningView(ClientContext &context, const string &view_name);
	// A connection that reads `view_catalog`'s metadata as `context` sees it: the one of the refresh being planned on
	// `context`, else a new one kept in `owned`.
	static Connection &PlanningConnection(ClientContext &context, const string &view_catalog,
	                                      unique_ptr<Connection> &owned);
	// Whether the transaction of `context` can hold metadata changes a fresh helper connection cannot see.
	// A helper connection OpenIVM opened to plan a refresh only reads committed metadata.
	static bool TransactionMayHoldMetadata(ClientContext &context);
	static void MarkPlanningHelper(ClientContext &context);
	// The stored publication query, or NULL when the view has none or it cannot be read.
	Value GetPublishedQuery(const string &view_name);

	// Native view metadata belongs to the view catalog; external catalogs use the native default.
	// Within that catalog, metadata stays in the schema that already holds it. New metadata uses
	// openivm_metadata_schema, or main when it is unset. Explicit transactions retain their
	// recorded or caller-visible registry even if the setting changes before commit/rollback.
	static MetadataLocation ResolveLocation(ClientContext &context, Connection &con, const string &view_catalog = "");
	// The same for MetadataLocator::Owner.
	static MetadataLocation OwnerLocation(ClientContext &context, Connection &con, const string &view_catalog);
	static MetadataLocation UseCatalog(ClientContext &context, Connection &con, const string &view_catalog = "");
	// Select the location already resolved for a helper context; resolve it for any other context.
	static void UseSameLocation(ClientContext &context, Connection &con);
	// Select an already resolved catalog/schema identity without rediscovering it.
	static void UseLocation(Connection &con, const MetadataLocation &location);
	// The metadata location selected for a helper connection.
	static MetadataLocation CurrentLocation(Connection &con);
	static string MetadataTable(Connection &con, const string &table);
	// The explicitly configured metadata schema; empty means keep existing metadata where it is.
	static string ConfiguredMetadataSchema(ClientContext &context);
	// Schemas of a native catalog that contain `table`, in name order.
	static vector<string> FindMetadataSchemas(Connection &con, const string &catalog, const string &table);
	static string ResolveMetadataSchema(Connection &con, const string &catalog, const string &preferred);
	// In autocommit mode, move a catalog's metadata into the configured schema and, for a new
	// materialized view, create that schema. Other metadata objects keep their placement.
	static void PrepareMetadataSchema(ClientContext &context, const string &view_catalog, bool create_schema);
	// Every native metadata location containing `table`; caller-snapshot discovery includes uncommitted schemas and
	// registries.
	static vector<MetadataLocation> MetadataLocations(ClientContext &context, const string &table,
	                                                  bool only_attached = false);
	static vector<string> MetadataTables(Connection &con, const string &table);
	// The statements that delete everything stored about a view.
	static string ForgetViewSQL(const MetadataLocation &location, const string &view_name);

	// From here on, `con` reads native metadata in the transaction of `context`, including its own changes.
	static void ReadThroughTransaction(ClientContext &context, Connection &con);
	static optional_ptr<ClientContext> TransactionRead(Connection &con);
	// The catalog as `con` reads the metadata about it: as the transaction that ReadThroughTransaction named sees it,
	// else as `con` does.
	static ClientContext &CatalogContext(Connection &con);
	static void ReadCatalog(Connection &con, const std::function<void(ClientContext &context)> &read);
	string ResolveViewName(const string &view_name, const string &catalog = "", const string &schema = "");
	// The key of the materialized view named catalog.schema.name, or "" when none. A failed lookup also yields ""
	// unless strict, which then throws unless the selected metadata location has no views table.
	string FindViewKey(const string &catalog, const string &schema, const string &name, bool strict = false);
	string GetViewSQLName(const string &view_key);
	unordered_map<string, QualifiedName> GetPublicViewNames(const vector<string> &view_keys);
	string AllocateViewKey(const string &catalog, const string &schema, const string &name);
	//! "schema.view" decoded from an internal view key, for messages; any other name is returned unchanged.
	//! Keys store lower-cased identifiers.
	static string KeyDisplayName(const string &view_key);

	// Returns true if the given table name is NOT a tracked materialized view.
	// (i.e., it's a base table that should have its deltas captured)
	bool IsBaseTable(const string &table_name);

	// Get the stored SQL query for a materialized view.
	// Returns empty string if not found.
	string GetViewQuery(const string &view_name);
	string GetViewQuery(const string &view_name, Value &search_path);
	Value GetCreationSearchPath(const string &view_name) const;
	// NULL marks ineligible views. Otherwise the proof records its refresh time and the bound plan.
	Value GetFullRefreshPlan(const string &view_name);

	// Get the IVM type for a materialized view.
	RefreshType GetViewType(const string &view_name);

	// Check if the view uses MIN/MAX aggregates (requires group-recompute).
	bool HasMinMax(const string &view_name);
	// Whether a refresh of the view stopped after it may have changed the view's data. Always a live read.
	bool IsRefreshInProgress(const string &view_name);

	// Check if the view involves a LEFT/RIGHT JOIN.
	bool HasLeftJoin(const string &view_name);

	// Check if the view involves any join operator.
	bool HasJoin(const string &view_name);

	// Check if the view involves a FULL OUTER JOIN.
	bool HasFullOuter(const string &view_name);

	// Get the join condition column names for FULL OUTER JOIN ("left_col,right_col").
	string GetFullOuterJoinCols(const string &view_name);

	// Get delta table names associated with a view.
	vector<string> GetDeltaTables(const string &view_name);

	// Get the last_update timestamp for a specific delta table entry.
	string GetLastUpdate(const string &view_name, const string &table_name);
	Value GetLastUpdateValue(const string &view_name, const string &table_name);

	// Every metadata location that may consume delta tables (see MetadataLocator::All).
	static vector<MetadataLocation> MetadataLocations(Connection &con);
	// Accept both legacy short keys and qualified keys for sources with colliding names.
	static string SourceTableName(const string &key, const string &catalog, const string &schema);
	static string SourcePredicate(const string &table, const string &catalog, const string &schema,
	                              SqlDialect dialect = SqlDialect::DUCKDB);
	// Interpret NULL source locations relative to the registry that stores the row.
	static string SourcePredicate(const string &table, const string &catalog, const string &schema,
	                              const string &legacy_catalog, const string &legacy_schema,
	                              SqlDialect dialect = SqlDialect::DUCKDB);

	// A source's delta table lives beside the source unless openivm_internal_schema placed it in
	// an internal schema of the same catalog; there its name encodes the source schema.
	struct SourceLocation {
		string catalog_name;
		string schema_name;
		string table_name;
		string delta_schema_name;
		string delta_table_name;
	};
	struct StoredViewLocation {
		string catalog_name;
		string schema_name;
	};
	struct DeltaSource {
		string table_name;
		string catalog_type;
		string catalog_name;
		string schema_name;
		string delta_schema_name;
		string delta_table_name;
	};
	// A materialized view: the metadata location that registers it, and its key there.
	using RegisteredView = pair<MetadataLocation, string>;
	// Whether a view other than `excluded` reads the source. Call under the mutation gate.
	bool HasSourceDeltaConsumers(const DeltaSource &source, const vector<RegisteredView> &excluded = {});

	// Physical source-delta naming. Internal-schema deltas encode the source schema so that
	// same-named sources of different schemas have different preferred names. CREATE allocates
	// a free name if a legacy colocated delta occupies that name and persists the result.
	static string InternalSourceDeltaName(const string &source_schema, const string &table);
	static string SourceDeltaTableName(const string &source_schema, const string &table, const string &delta_schema);
	// Resolve a source delta through its local catalog mapping, without consulting control metadata.
	// Requires an active transaction on `context`.
	static optional_ptr<TableCatalogEntry> FindSourceDelta(ClientContext &context, const string &catalog,
	                                                       const string &schema, const string &table);
	// CREATE additionally validates control metadata ownership, including legacy physical names.
	static optional_ptr<TableCatalogEntry> FindRegisteredSourceDelta(ClientContext &context, const string &catalog,
	                                                                 const string &schema, const string &table);
	static string SourceDeltaMappingDDL(const string &catalog, const string &schema, const string &table,
	                                    const string &delta_schema, const string &delta_table,
	                                    bool collated_identifiers);
	static void RemoveSourceDeltaMapping(ClientContext &context, const string &catalog, const string &schema,
	                                     const string &name, bool drop_schema);
	// Allocation and native DML admission must also see ownership committed after
	// the caller's snapshot began; an invisible/replaced delta requires a retry.
	// Allocation/ALTER and the final DML lookup require the database mutation gate.
	// The initial DML probe instead holds source admission, which excludes first
	// publication; tracked writers must recheck after acquiring the mutation gate.
	// The highest watermark any view has for one of these physical delta tables, in every attached metadata location;
	// the minimum timestamp without one. Reads committed metadata, and with `own_changes` the caller's transaction as
	// well.
	static timestamp_t MaxWatermark(ClientContext &context, const string &catalog, const string &delta_schema,
	                                const vector<string> &delta_tables, bool own_changes);
	// The timestamp of a refresh or replacement of a view that starts now. It stamps the change rows the view emits, so
	// it is not below a consumer's watermark, and it follows the view's previous refresh even if the clock was set
	// back.
	timestamp_t NextRefreshTimestamp(ClientContext &context, const string &view_name);
	static optional_ptr<TableCatalogEntry> FindSourceDeltaForMutation(ClientContext &context, const string &catalog,
	                                                                  const string &schema, const string &table);

	SourceLocation GetSourceLocation(const string &view_name, const string &table_name,
	                                 const string &fallback_catalog = "", const string &fallback_schema = "");
	StoredViewLocation GetStoredViewLocation(const string &view_name, const string &fallback_catalog = "",
	                                         const string &fallback_schema = "");
	// Schema of a view's backing, publication, auxiliary-state and MV delta tables when
	// openivm_internal_schema placed them apart from the view; empty means the view's schema.
	string GetInternalSchema(const string &view_name);
	// The default_collation the view was created under; NULL for a view created before it was recorded.
	Value GetDefaultCollation(const string &view_name);
	// The collation a refresh plans and runs under: the creation collation, else (older views) the caller's.
	Value GetRefreshCollation(const string &view_name, ClientContext &caller);
	// The TimeZone the view was created under, which its refreshes plan and run under; NULL for a view created
	// before it was recorded, which refreshes under the caller's TimeZone.
	Value GetCreationTimeZone(const string &view_name);
	StoredViewLocation GetInternalLocation(const string &view_name, const string &fallback_catalog = "",
	                                       const string &fallback_schema = "");
	// MV companions remain owned without consumers, across metadata locations.
	bool IsMaterializedViewDelta(const DeltaSource &source);
	vector<DeltaSource> GetDeltaSources(const string &view_name, const string &fallback_catalog = "",
	                                    const string &fallback_schema = "");
	string ResolveDeltaQualifiedName(const string &view_name, const string &delta_table_name,
	                                 const string &fallback_catalog = "", const string &fallback_schema = "");

	struct DeltaChangeStats {
		bool ok = false;
		int64_t total = 0;
		int64_t deletes = 0;
	};

	DeltaChangeStats GetStandardDeltaChangeStats(const string &delta_table_sql, const string &last_update);
	// The stats of several native deltas in one statement, in input order. An empty watermark, or a
	// failure of the combined statement, falls back to GetStandardDeltaChangeStats per delta.
	vector<DeltaChangeStats> GetStandardDeltaChangeStats(const vector<pair<string, string>> &deltas_and_watermarks);

	vector<string> GetTableColumns(const string &catalog_name, const string &schema_name, const string &table_name);
	bool TableColumnsMatch(const string &catalog_name, const string &schema_name, const string &table_name,
	                       const vector<string> &expected);

	// The requested columns of `view_name`'s source rows for the table catalog.schema.table.
	MetadataRows ReadSource(const string &view_name, const string &table, const string &catalog, const string &schema,
	                        vector<string> columns);
	// The views, in any metadata location, that read one of these tables of catalog.schema, ordered by key within a
	// location. `ducklake` restricts them to DuckLake or native sources. When `con` reads through a transaction, this
	// includes views that others committed after its snapshot, after the `visible` ones.
	vector<RegisteredView> FindConsumers(const vector<string> &tables, const string &catalog, const string &schema,
	                                     optional<bool> ducklake = optional<bool>(),
	                                     optional_ptr<idx_t> visible = nullptr);
	// The same, for a caller that must maintain or change these views: throws when the transaction `con` reads through
	// cannot see one of them.
	vector<RegisteredView> FindDependents(const vector<string> &tables, const string &catalog, const string &schema,
	                                      optional<bool> ducklake = optional<bool>());

	// The views that a refresh of `targets` includes under a cascade mode, whichever metadata location registers them,
	// parents first. "both" selects the ancestors and the descendants of the targets, and with `co_parents` also the
	// other ancestors of those descendants.
	vector<RegisteredView> RefreshOrder(const vector<RegisteredView> &targets, const string &cascade_mode,
	                                    bool co_parents);
	bool HasDownstreamViews(const string &view_name, bool include_published = true);

	// Get refresh_interval in seconds for a view. Returns -1 if not set (manual only).
	int64_t GetRefreshInterval(const string &view_name);

	// Get all views with a non-null refresh_interval.
	// Returns the stored relation identity plus its schedule and last refresh watermark.
	struct ScheduledView {
		string metadata_catalog;
		string metadata_schema;
		string view_name;
		//! schema.view as the user names it, for messages.
		string display_name;
		string catalog_name;
		string schema_name;
		int64_t interval_seconds;
		string last_update;
	};
	vector<ScheduledView> GetScheduledViews();

	// Watermarks of every consumer of this physical delta, across metadata locations.
	// Publication and cleanup must use the same qualified source identity and inventory.
	static string BuildDeltaConsumersSQL(const string &target, const string &metadata_key,
	                                     const string &delta_metadata_table = "",
	                                     const vector<string> &delta_metadata_tables = {},
	                                     const string &source_catalog = "", const string &source_schema = "",
	                                     SqlDialect dialect = SqlDialect::DUCKDB);

	// Build SQL to delete old delta rows that all dependent views have already consumed.
	// Execute after advancing the refreshing consumer's watermark, or defer until commit
	// when cleanup writes a different native catalog.
	// target: the (possibly schema-qualified) table to delete from.
	// metadata_key: the name used in openivm_delta_tables (unqualified delta name).
	// delta_metadata_tables: qualified openivm_delta_tables of every native metadata location.
	// source_catalog/source_schema identify the source when the target is an internal-schema
	// delta whose physical location differs from its source.
	// join_consumers reads the consumers once through DELETE ... USING (DuckDB syntax only).
	static string BuildDeltaCleanupSQL(const string &target, const string &metadata_key,
	                                   const string &delta_metadata_table = "",
	                                   vector<string> *deferred_cleanup = nullptr,
	                                   const vector<string> &delta_metadata_tables = {},
	                                   const string &source_catalog = "", const string &source_schema = "",
	                                   const string &data_catalog = "", bool join_consumers = false,
	                                   SqlDialect dialect = SqlDialect::DUCKDB);

	// Get GROUP BY column names for a view. Returns empty vector if not stored.
	static string SerializeViewList(const vector<string> &values);
	vector<string> GetGroupColumns(const string &view_name);

	// Window partition and order specs map a stored output column to its source column.
	static string SerializeWindowColumn(const string &output, const string &source, bool tagged = false);
	static bool IsTaggedWindowColumn(const string &spec);
	static pair<string, string> ParseWindowColumn(const string &spec);
	// recovered marks metadata a refresh rebuilt for a view created before it existed.
	static string SerializeWindowColumns(const vector<string> &columns, optional<bool> requires_result_diff = {},
	                                     bool recovered = false, const Value &creation_collation = Value());
	vector<string> GetWindowPartitionColumns(const string &view_name, optional<bool> *requires_result_diff = nullptr,
	                                         bool *recovered = nullptr);
	Value GetWindowCreationCollation(const string &view_name);

	// Get common window ORDER BY output/source mappings. Empty means the view
	// predates this metadata or its window specifications do not share a simple key.
	vector<string> GetWindowOrderColumns(const string &view_name);

	// Get per-column aggregate function types (min, max, sum, count_star, etc.).
	vector<string> GetAggregateTypes(const string &view_name);

	DerivedAggregateOutputInfo GetDerivedAggregateOutputs(const string &view_name);
	static string DerivedAggregateOutputsToJson(const DerivedAggregateOutputInfo &info);

	// Get the HAVING predicate extracted into the user-facing view. Empty means no
	// predicate was extracted, which can happen when HAVING is nested inside a CTE.
	string GetHavingPredicate(const string &view_name);

	struct GroupRecomputeSourceOccurrence {
		string table_name;
		idx_t count = 0;
		string source_key;
	};

	GroupRecomputeAffectedMode GetGroupRecomputeAffectedMode(const string &view_name);
	string GetGroupRecomputeAffectedQuery(const string &view_name);
	vector<GroupRecomputeSourceOccurrence> GetGroupRecomputeSourceOccurrences(const string &view_name);
	static string GroupRecomputeSourceOccurrencesToJson(const vector<GroupRecomputeSourceOccurrence> &occurrences);

	// --- DuckLake support ---

	// Get the catalog type for a base table entry ('duckdb' or 'ducklake').
	string GetCatalogType(const string &view_name, const string &table_name);

	// Check if a base table entry is backed by DuckLake.
	bool IsDuckLakeTable(const string &view_name, const string &table_name);

	bool IsDuckLakeCatalog(const string &catalog_name);
	bool IsNativeCatalog(const string &catalog_name);

	int64_t GetCurrentDuckLakeSnapshot(const string &catalog_name);

	// Get the DuckLake snapshot ID at last refresh. Returns -1 if not set.
	int64_t GetLastSnapshotId(const string &view_name, const string &table_name);

	struct DuckLakeSourceIdentity {
		int64_t stored_table_id = -1;
		int64_t current_table_id = -1;
		bool resolved = false;
		bool changed = false;
	};

	// Compare a source at the refresh boundaries without changing the recorded identity.
	DuckLakeSourceIdentity ResolveDuckLakeSourceIdentity(const string &view_name, const string &table_name,
	                                                     const string &catalog_name, const string &schema_name,
	                                                     int64_t last_snapshot_id, int64_t current_snapshot_id);
	// The DuckLake table id that `catalog.schema.table` named at `snapshot_id`; -1 if unknown.
	int64_t GetDuckLakeTableIdAt(const string &catalog_name, const string &schema_name, const string &table_name,
	                             int64_t snapshot_id);

	static string BuildDuckLakeTableIdAtSQL(const string &catalog_name, const string &schema_name,
	                                        const string &table_name, const string &snapshot_expr);
	//! The stored keys are already canonical. Application collation must not alias metadata rows.
	static string ViewKeyPredicate(const string &view_name, const string &column = "view_name",
	                               SqlDialect dialect = SqlDialect::DUCKDB);
	static string DeltaSourceKeyPredicate(const string &view_name, const string &table_name,
	                                      SqlDialect dialect = SqlDialect::DUCKDB);
	static string BuildDuckLakeRefreshMetadataSQL(const string &view_name, const string &table_name,
	                                              const string &snapshot_expr, const string &delta_metadata_table = "",
	                                              const string &source_table_id_expr = "",
	                                              SqlDialect dialect = SqlDialect::DUCKDB);
	void UpdateDuckLakeRefreshMetadata(const string &view_name, const string &table_name, int64_t snapshot_id,
	                                   int64_t source_table_id = -1);

	// --- Refresh history (learned cost model) ---

	// The statements that record a refresh execution in the history table: the insert, and the delete that prunes
	// entries beyond the window. `method` names the executed strategy.
	static vector<string> RefreshHistoryStatements(const string &history_table, const string &view_name,
	                                               const string &method, const RefreshCostEstimate &estimate,
	                                               int64_t actual_duration_ms, idx_t max_history = 20);

	// Refresh history entry for regression fitting.
	struct RefreshHistoryEntry {
		double compute_est; // incremental_compute_est or recompute_compute_est (depending on method)
		double upsert_est;  // incremental_upsert_est or recompute_replace_est
		double actual_ms;
	};

	// Get the last N history entries for a given method ('incremental' or 'full').
	vector<RefreshHistoryEntry> GetRefreshHistory(const string &view_name, const string &method, idx_t limit = 20);

	// --- Aux-state DISTINCT (RefreshType::DISTINCT_INCREMENTAL) ---

	// Metadata captured at CREATE-MV time for the aux-state DISTINCT pipeline.
	// `aux_table` is the per-tuple count table (e.g. `openivm_distinct_count_<view>`);
	// `cols` are the columns being deduplicated; `source_exprs` compute them from the
	// base table `source`; `filter` is the WHERE predicate (empty if none);
	// `sum_arg` and `sum_out` describe the parent aggregate's single SUM expression
	// (`SUM(<sum_arg>) AS <sum_out>`); sum_out can name hidden state for a cast output.
	// v0 supports exactly one SUM expression, with shared projected aliases.
	struct DistinctAuxMeta {
		string aux_table;
		vector<string> cols;
		vector<string> source_exprs;
		string source;
		string filter;
		string sum_arg;
		string sum_out;
		vector<DerivedAggregateOutput> group_inputs;
		string sum_input_expr;
		// Complex or limited inputs use cols/source_exprs for candidate counts. The stored selection
		// reads openivm_topk_candidates through stable selected_source_columns aliases.
		string selected_input_sql;
		vector<string> selected_input_columns;
		vector<string> selected_source_columns;
		vector<string> selected_group_collations;
		vector<string> sign_columns;
		vector<string> selected_identity_exprs;
		bool representative_input = false;
		bool repair_representative_collations = false;
		string selected_view_sql;
		// Evaluated on representative transitions, after DISTINCT and before aggregation.
		string post_filter;

		// Stable across creation and refresh; separate from candidate/selection input names.
		string InternalColumn(const string &name) const;
		string RepresentativeKey(idx_t index, const string &alias = {}) const;
		string RepresentativeKeys(const string &alias = {}, bool project = false) const;
		string RepresentativeMatch(const string &left, const string &right) const;

		string SelectionTable() const {
			return selected_input_sql.empty() || representative_input ? "" : aux_table + "_selected";
		}
	};

	// Read the JSON-encoded distinct-aux metadata. Returns false if the column is NULL
	// (view isn't DISTINCT_INCREMENTAL) or parsing fails.
	bool GetDistinctAuxMeta(const string &view_name, DistinctAuxMeta &out);
	static string DistinctAuxMetaToJson(const DistinctAuxMeta &meta);

	struct CountDistinctAuxMeta {
		string aux_table;
		string source;
		vector<string> group_cols;
		vector<string> group_source_exprs;
		string distinct_col;
		string distinct_expr;
		string output_col;
		string filter;
	};

	// JSON encoding of a metadata struct without nested objects (CountDistinctAuxMeta, SemiAntiAuxMeta,
	// LeftJoinKeySource, LeftJoinNullableSources, FilteredGroupCountAuxMeta, LeftJoinSecondaryMeta).
	template <class T>
	static string ToJson(const T &meta);
	bool GetCountDistinctAuxMeta(const string &view_name, CountDistinctAuxMeta &out);

	struct SemiAntiAuxMeta {
		string aux_table;
		SemiAntiJoinType join_type = SemiAntiJoinType::SEMI;
		// A plain relation name, or with derived_left a "(SELECT <left_cols> FROM ... [WHERE ...])"
		// whose leaf relations' deltas refresh reads; left_nonlinear when it is diffed instead of
		// maintained by delta terms (see ClassifySemiAntiInput). Likewise for the right side.
		string left_table;
		bool derived_left = false;
		bool left_nonlinear = false;
		// A non-linear left input whose rows change only per value of left column left_scope_col:
		// per leaf, the column equated with it (SemiAntiInputScopeColumns), or empty.
		string left_scope_col;
		vector<string> left_scope_cols;
		// The collation the key's equality compares with, when its columns have one.
		string left_scope_collation;
		string left_alias;
		string right_table;
		bool derived_right = false;
		bool right_nonlinear = false;
		// SELECT DISTINCT: the data table holds each visible output once with its support count.
		bool distinct_output = false;
		string right_alias;
		string predicate;
		string post_filter;
		string right_filter;
		bool null_aware = false;
		string null_aware_left_col;
		string null_aware_right_expr;
		vector<string> left_cols;
		vector<string> left_exprs;
		vector<string> output_cols;
	};

	bool GetSemiAntiAuxMeta(const string &view_name, SemiAntiAuxMeta &out);

	struct WindowPartitionLineageOp {
		WindowLineageKind kind = WindowLineageKind::DIRECT;
		string output_col;
		string source;
		string source_col;
		// A target type for one CAST, or an encoded expression template for nested/TRY_CAST chains.
		string source_cast;
		string lookup;
		string lookup_col;
		string lookup_cast;
		string lookup_out;
		string lookup_out_cast;
		// Direct arm only: leading DESC rank order column and the backing column that exposes it. When both are set,
		// a key whose changed rows all order strictly after the materialized rank-1 row is not affected.
		string order_col;
		string order_out;
		// Lookup arm only: match changed source values to lookup values with IS NOT DISTINCT FROM.
		bool null_safe = false;
	};

	// A view whose only unpartitioned window numbers its rows by the unique key of the linear window below.
	// Every other output column of a key depends only on source rows of that key.
	struct WindowGlobalRank {
		string rank_col;
		string key_col;
		bool try_cast = false;
		bool descending = false;
		bool nulls_first = false;
	};

	struct WindowPartitionLineage {
		vector<WindowPartitionLineageOp> ops;
		// Absent in older databases and for every other shape.
		optional<WindowGlobalRank> global_rank;
		// Absent in older databases. An empty proof covers no output columns.
		optional<vector<string>> proven_columns;
		// Older DELTA records did not prove that the window input could be replayed.
		bool input_delta_proven = false;
		// Every op scans the key itself, and rows of one output key read only source rows of that key.
		bool keyed_sources = false;
		// Absent in older databases. Outputs that are each a function of one scanned column every window
		// partitions by, over a single linear source: `source_cast` is that function, empty for the column
		// itself. Rows with one tuple of these outputs read only the source rows that map to that tuple.
		vector<WindowPartitionLineageOp> derived_keys;
		vector<string> coalesce_columns;
		string coalesce_preserved_source;

		bool IsProven(const string &column) const;
	};

	bool GetWindowPartitionLineage(const string &view_name, WindowPartitionLineage &out);
	static string WindowPartitionLineageToJson(const WindowPartitionLineage &lineage);

	struct ProjectionKeyLineageStep {
		string table;
		idx_t occurrence = 0;
		string lookup_col;
		string lookup_out;
	};

	struct ProjectionKeyLineageArm {
		string source;
		idx_t occurrence = 0;
		string source_col;
		vector<ProjectionKeyLineageStep> steps;
	};

	struct ProjectionKeyLineage {
		string output_col;
		string key_source;
		idx_t key_occurrence = 0;
		string key_col;
		vector<ProjectionKeyLineageArm> arms;
	};

	bool GetProjectionKeyLineage(const string &view_name, ProjectionKeyLineage &out);
	static string ProjectionKeyLineageToJson(const ProjectionKeyLineage &lineage);

	struct LeftJoinKeySource {
		string table;
		idx_t occurrence = 0;
		string column;
		string cast_type;
		bool cardinality_transition_check_safe = false;
		// When set, the scope key is hash(identity_columns) of the source row and `column` is unused.
		vector<string> identity_columns;
		// A LEFT JOIN lookup whose columns only feed outputs computed from that lookup alone, joined on stored
		// outputs. While it holds one row per key, its changes rewrite those outputs in the stored rows.
		struct LookupPatch {
			string table;
			vector<string> view_keys;
			vector<string> lookup_keys;
			vector<string> columns;
			//! One SQL expression per column, reading the lookup's columns through the alias LOOKUP_ALIAS.
			vector<string> expressions;
		};
		static constexpr const char *LOOKUP_ALIAS = "openivm_lj_lookup";
		vector<LookupPatch> patches;
	};

	bool GetLeftJoinKeySource(const string &view_name, LeftJoinKeySource &out);

	// Nested outer-join inputs used to discover NULL-padding keys of a FULL projection.
	struct FullOuterScopeInput {
		string table;
		idx_t occurrence = 0;
		idx_t presence_index = 0;
	};
	struct FullOuterScopeSource {
		string key_column;
		string presence_column;
		vector<FullOuterScopeInput> inputs;
	};
	struct FullOuterScope {
		FullOuterScopeSource left, right;
	};
	vector<FullOuterScope> GetFullOuterScopes(const string &view_name);
	static string FullOuterScopesToJson(const vector<FullOuterScope> &scopes);

	struct LeftJoinNullableSources {
		vector<string> tables;
		bool complete = false;
	};

	bool GetLeftJoinNullableSources(const string &view_name, LeftJoinNullableSources &out);

	struct FilteredGroupCountAuxMeta {
		string aux_table;
		string source;
		string group_col;
		string sum_col;
		string source_group_expr;
		string source_sum_expr;
		string output_col;
		string comparison_op;
		string threshold_sql;
		string filter;
	};

	bool GetFilteredGroupCountAuxMeta(const string &view_name, FilteredGroupCountAuxMeta &out);

	// LEFT JOIN pipeline secondary-delta maintenance (Larson & Zhou). The secondary-delta SQL is
	// generated once at CREATE time (from the plan) and stored; refresh substitutes the per-source
	// delta timestamps and appends it between the primary-delta INSERT and the MERGE. Zero refresh-time
	// plan walks.
	struct LeftJoinSecondaryMeta {
		string sql; // secondary-delta INSERT (run before the MERGE; carries LJSEC_* placeholders)
		vector<string> preserved_cols;
		// Identities of the two sides whose pending changes the placeholders stand for. Refresh needs
		// them to build the right row source per storage backend (delta table vs DuckLake snapshots).
		vector<string> inner_tables; // qualified base-table names of the inner (null-supplying) sides
		vector<string> inner_keys;   // join key columns on the inner sides
	};

	bool GetLeftJoinSecondaryMeta(const string &view_name, LeftJoinSecondaryMeta &out);

	static vector<string> ExpectedDistinctAuxColumns(const DistinctAuxMeta &meta);
	static vector<pair<string, string>> DistinctSignCountColumns(const DistinctAuxMeta &meta);
	static vector<string> ExpectedCountDistinctAuxColumns(const CountDistinctAuxMeta &meta);
	static vector<string> ExpectedFilteredGroupCountAuxColumns(const FilteredGroupCountAuxMeta &meta);
	static vector<string> ExpectedSemiAntiAuxColumns(const SemiAntiAuxMeta &meta);
	// The one-row table of an uncorrelated NOT IN's exact right row and NULL-key counts, or empty. Aux
	// tuples keep those counts as of their last zero crossing, all their visibility depends on.
	static string SemiAntiRightStatsTable(const SemiAntiAuxMeta &meta);
	// Where a full refresh moves aux state it leaves behind, until the next rebuild drops it.
	static string StaleAuxTableName(const string &aux_table) {
		return aux_table + "_stale";
	}
	bool AuxStateNeedsRepair(const string &view_name, const string &catalog_name, const string &schema_name);
	vector<string> GetAuxiliaryTables(const string &view_name);
};

template <>
string RefreshMetadata::ToJson(const RefreshMetadata::LeftJoinKeySource &meta);

} // namespace duckdb

#endif // REFRESH_METADATA_HPP
