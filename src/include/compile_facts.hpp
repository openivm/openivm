#ifndef OPENIVM_COMPILE_FACTS_HPP
#define OPENIVM_COMPILE_FACTS_HPP

#include "duckdb.hpp"
#include "core/sql_utils.hpp"
#include "duckdb/common/unordered_map.hpp"

namespace duckdb {
class MVProfiler;
namespace openivm {

struct CompileFactsFkRelation {
	string child_table;
	vector<string> child_columns;
	string parent_table;
	vector<string> parent_columns;
	bool rely = true;
};

// Pending changes of one tracked source, as measured by the native refresh that compiles the plan.
// Never parsed from JSON facts: compile-only callers cannot see the deltas their plans will read.
struct SourceDeltaActivity {
	string delta_key;       // the source's openivm_delta_tables table_name
	string delta_table_sql; // qualified physical delta table
	Value last_update;      // the view's watermark for the source
	int64_t pending_rows = 0;
	int64_t delete_rows = 0;
};

// Per-call compile context for `openivm_compile_with_facts`. Field names are
// snake_case to match the JSON wire form 1:1 — `ParseFactsJson` deserialises
// the JSON object directly into these fields, and ignores unknown fields.
// Native PRAGMA-refresh callers which have no JSON facts use a default-constructed
// CompileFacts — every field stays at its conservative default.
class CompileFacts {
public:
	// ParseFactsJson ignores unknown/extra fields (including schema_version), so older writers work.
	SqlDialect target_dialect = SqlDialect::DUCKDB; // required when parsed from JSON
	bool compile_only = false;                      // default false
	bool force_view_delta_cascade = false;

	// Set true ONLY when an external classifier has PROVEN, from the actual change
	// log, that this batch is append-only (every new commit a blind append /
	// AddFile-only, no RemoveFile dataChange). When true under compile_only it
	// re-enables the insert-only fast paths that compile_only otherwise disables.
	// Defaults false — conservative.
	bool assume_insert_only = false;
	bool append_projection_delta = false; // Internal upsert decision, never supplied by the caller.
	// Internal upsert decision: the refresh reads only openivm_left_key from a LEFT JOIN projection's delta, to
	// delete and recompute the rows of those keys.
	bool left_join_scope_keys_only = false;
	// Internal upsert decision: lookups (qualified names) whose changes the refresh applies to the stored rows of
	// a LEFT JOIN projection, so the scope-key delta treats them as unchanged.
	vector<string> left_join_patched_sources;
	bool running_window_incremental = false;
	bool emit_spark_hints = false;

	// Per-source delta shape and RELY FK declarations supplied by the caller.
	// Compile-time facts only; the compile path may not see source catalog
	// constraints (e.g. Spark/Delta tables).
	unordered_map<string, string> delta_shape;
	vector<CompileFactsFkRelation> fk_relations;
	// Keyed by the source's qualified catalog.schema.table name. Lets join compilation reuse the
	// refresh's delta-activity counts and watermarks instead of re-querying every leaf.
	unordered_map<string, SourceDeltaActivity> delta_activity;
	// Native only. Map the exact signed DuckLake scan (including bounds) to its one published change.
	unordered_map<string, string> ducklake_single_changes;
	optional_ptr<MVProfiler> profiler;
	// A single projection source whose change feed was verified insert-only at runtime.
	struct {
		string source;
		int64_t after = -1;
		int64_t through = -1;
	} ducklake_append;
};

// RAII installer for `CompileFacts` on the active ClientContext. The
// optimizer rules in `join.cpp` and `refresh_insert_rule.cpp` cannot
// receive the facts through their function signatures (the DuckDB
// optimizer API gives them only `ClientContext &`), so we stash the facts
// on `ClientContext::registered_state` while the bind/compile is in flight
// and remove them on scope exit. Callers that never construct this slot
// see an empty `registered_state` entry and fall back to a
// default-constructed `CompileFacts`.
class CompileFactsContextSlot {
public:
	// Slot key used in `ClientContext::registered_state`.
	static constexpr const char *SLOT_KEY = "openivm_compile_facts";

	CompileFactsContextSlot(ClientContext &ctx, shared_ptr<CompileFacts> facts);
	~CompileFactsContextSlot();
	CompileFactsContextSlot(const CompileFactsContextSlot &) = delete;
	CompileFactsContextSlot &operator=(const CompileFactsContextSlot &) = delete;

	// Reads the currently installed facts, returning a default-constructed
	// CompileFacts when no slot is present (preserves native-refresh
	// semantics). Safe to call from any optimizer-rule entry point.
	static CompileFacts Get(ClientContext &ctx);
	static bool CanAppendDuckLakeProjection(ClientContext &ctx, TableCatalogEntry &source, int64_t after,
	                                        int64_t through);
	static void MarkStoredResultDelta(ClientContext &ctx);
	bool UsesStoredResultDelta() const;

private:
	ClientContext &ctx;
	bool installed;
};

// Table function entry points for `openivm_compile_with_facts`. The
// function emits one row per top-level SQL statement so consumers don't
// have to split on `;` themselves.
//
// The signatures intentionally use the duckdb:: types directly (no forward
// decls in this namespace — otherwise the C++ name-lookup picks
// `duckdb::openivm::TableFunctionInput` first and shadows the real type).
unique_ptr<duckdb::FunctionData> OpenIvmCompileWithFactsBind(duckdb::ClientContext &context,
                                                             duckdb::TableFunctionBindInput &input,
                                                             duckdb::vector<duckdb::LogicalType> &return_types,
                                                             duckdb::vector<duckdb::Identifier> &names);
unique_ptr<duckdb::GlobalTableFunctionState> OpenIvmCompileWithFactsInit(duckdb::ClientContext &context,
                                                                         duckdb::TableFunctionInitInput &input);
void OpenIvmCompileWithFactsExecute(duckdb::ClientContext &context, duckdb::TableFunctionInput &data_p,
                                    duckdb::DataChunk &output);

} // namespace openivm
} // namespace duckdb

#endif // OPENIVM_COMPILE_FACTS_HPP
