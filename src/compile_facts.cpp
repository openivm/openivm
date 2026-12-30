#include "core/refresh_locks.hpp"
#include "core/metadata_json.hpp"
#include "compile_facts.hpp"

#include "core/openivm_constants.hpp"
#include "core/refresh_metadata.hpp"
#include "core/sql_utils.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "upsert/refresh_internal.hpp"

#include <stdexcept>

namespace duckdb {
namespace openivm {

// Parses a `CompileFacts` from JSON. Throws InvalidInputException on
// malformed JSON, missing required `target_dialect`, or wrong types.
// Unknown top-level fields are silently ignored for forward compatibility.
static CompileFacts ParseFactsJson(const string &json) {
	CompileFacts out;

	string dialect_str;
	if (!MetadataJson::ExtractJsonString(json, "target_dialect", dialect_str)) {
		throw InvalidInputException(
		    "openivm_compile_with_facts: required field 'target_dialect' missing or not a string");
	}
	// Reuse the lpts helper so dialect names stay in lockstep with the LPTS pipeline.
	try {
		out.target_dialect = ParseSqlDialect(dialect_str);
	} catch (const std::exception &) {
		throw InvalidInputException("openivm_compile_with_facts: target_dialect='%s' is not a recognised SQL dialect "
		                            "(expected 'spark' | 'duckdb' | 'ducklake')",
		                            dialect_str.c_str());
	}

	MetadataJson::ExtractJsonBool(json, "compile_only", out.compile_only);
	MetadataJson::ExtractJsonBool(json, "force_view_delta_cascade", out.force_view_delta_cascade);
	MetadataJson::ExtractJsonBool(json, "assume_insert_only", out.assume_insert_only);
	MetadataJson::ExtractJsonStringMap(json, "delta_shape", out.delta_shape);
	MetadataJson::ExtractJsonBool(json, "running_window_incremental", out.running_window_incremental);
	MetadataJson::ExtractJsonBool(json, "emit_spark_hints", out.emit_spark_hints);

	for (auto &object : MetadataJson::ExtractJsonObjectsFromArray(json, "fk_relations")) {
		CompileFactsFkRelation fk;
		MetadataJson::ExtractJsonString(object, "child_table", fk.child_table);
		MetadataJson::ExtractJsonStringArray(object, "child_columns", fk.child_columns);
		MetadataJson::ExtractJsonString(object, "parent_table", fk.parent_table);
		MetadataJson::ExtractJsonStringArray(object, "parent_columns", fk.parent_columns);
		// Also accept the roadmap draft spelling; Spark emits child_/parent_.
		if (fk.child_table.empty()) {
			MetadataJson::ExtractJsonString(object, "fk_table", fk.child_table);
		}
		if (fk.child_columns.empty()) {
			MetadataJson::ExtractJsonStringArray(object, "fk_cols", fk.child_columns);
		}
		if (fk.parent_table.empty()) {
			MetadataJson::ExtractJsonString(object, "pk_table", fk.parent_table);
		}
		if (fk.parent_columns.empty()) {
			MetadataJson::ExtractJsonStringArray(object, "pk_cols", fk.parent_columns);
		}
		MetadataJson::ExtractJsonBool(object, "rely", fk.rely);
		if (fk.rely && !fk.child_table.empty() && !fk.parent_table.empty() && !fk.child_columns.empty() &&
		    fk.child_columns.size() == fk.parent_columns.size()) {
			out.fk_relations.push_back(std::move(fk));
		}
	}

	return out;
}

//------------------------------------------------------------------------------
// CompileFactsContextSlot
//
// The slot is stored in `ClientContext::registered_state` via a
// `ClientContextState` subclass that simply owns a `shared_ptr<CompileFacts>`.
// The RAII helper inserts the slot in its ctor and removes it in its dtor,
// even on exception paths from `GenerateRefreshSQL`. This guarantees that
// downstream PRAGMA-refresh calls in the same connection never see leaked
// facts.
//------------------------------------------------------------------------------

namespace {

class CompileFactsState : public ClientContextState {
public:
	explicit CompileFactsState(shared_ptr<CompileFacts> facts_p) : facts(std::move(facts_p)) {
	}
	shared_ptr<CompileFacts> facts;
	bool uses_stored_result_delta = false;
};

} // namespace

CompileFactsContextSlot::CompileFactsContextSlot(ClientContext &ctx_p, shared_ptr<CompileFacts> facts)
    : ctx(ctx_p), installed(false) {
	if (!facts) {
		return;
	}
	auto state = make_shared_ptr<CompileFactsState>(std::move(facts));
	ctx.registered_state->Insert(SLOT_KEY, std::move(state));
	installed = true;
}

CompileFactsContextSlot::~CompileFactsContextSlot() {
	if (!installed) {
		return;
	}
	try {
		ctx.registered_state->Remove(SLOT_KEY);
	} catch (...) {
		// swallow — destructor must not throw
	}
}

CompileFacts CompileFactsContextSlot::Get(ClientContext &ctx) {
	auto state = ctx.registered_state->Get<CompileFactsState>(SLOT_KEY);
	if (!state || !state->facts) {
		return CompileFacts();
	}
	return *state->facts;
}

bool CompileFactsContextSlot::CanAppendDuckLakeProjection(ClientContext &ctx, TableCatalogEntry &source, int64_t after,
                                                          int64_t through) {
	auto state = ctx.registered_state->Get<CompileFactsState>(SLOT_KEY);
	if (!state || !state->facts) {
		return false;
	}
	const auto &range = state->facts->ducklake_append;
	return range.after == after && range.through == through && !range.source.empty() &&
	       range.source == SqlUtils::FullName(source.ParentCatalog().GetName().GetIdentifierName(),
	                                          source.schema.name.GetIdentifierName(), source.name.GetIdentifierName());
}

void CompileFactsContextSlot::MarkStoredResultDelta(ClientContext &ctx) {
	if (auto state = ctx.registered_state->Get<CompileFactsState>(SLOT_KEY)) {
		state->uses_stored_result_delta = true;
	}
}

bool CompileFactsContextSlot::UsesStoredResultDelta() const {
	auto state = ctx.registered_state->Get<CompileFactsState>(SLOT_KEY);
	return state && state->uses_stored_result_delta;
}

//------------------------------------------------------------------------------
// openivm_compile_with_facts(view_name VARCHAR, facts_json VARCHAR) table function
//
// Schema: (refresh_type INTEGER, refresh_type_name VARCHAR,
//          stmt_order INTEGER, stmt_kind VARCHAR, sql VARCHAR, default_collation VARCHAR)
// `default_collation`: the view's creation collation the program must execute under (NULL for older views).
//
// The bind step parses the JSON into a `CompileFacts`, installs it onto
// `ClientContext::registered_state` via `CompileFactsContextSlot`, then
// invokes `GenerateRefreshSQL`. The resulting SQL is split into logical buckets
// (meta_pre / data / meta_post) and each top-level statement becomes its own
// output row. The slot is removed before bind returns so optimizer rules in
// later refresh calls don't see stale facts.
//------------------------------------------------------------------------------

namespace {

struct CompileWithFactsBindData : public TableFunctionData {
	int32_t refresh_type_int = 0;
	string refresh_type_name;
	vector<string> stmt_kinds;
	vector<string> stmt_sqls;
	Value default_collation;
};

struct CompileWithFactsGlobalState : public GlobalTableFunctionState {
	idx_t offset = 0;
};

// Pushes each top-level statement of a SQL fragment, tagged with `kind`, into the bind result.
static void PushBucket(CompileWithFactsBindData &bd, const string &kind, const string &sql_block, SqlDialect dialect) {
	for (auto &statement : SqlUtils::SplitSQLStatements(sql_block, dialect)) {
		bd.stmt_kinds.push_back(kind);
		bd.stmt_sqls.push_back(statement + ";");
	}
}

} // namespace

unique_ptr<FunctionData> OpenIvmCompileWithFactsBind(ClientContext &context, TableFunctionBindInput &input,
                                                     vector<LogicalType> &return_types, vector<Identifier> &names) {
	if (input.inputs.size() < 2) {
		throw InvalidInputException("openivm_compile_with_facts(view_name, facts_json) requires exactly two arguments");
	}
	string view_name = StringValue::Get(input.inputs[0]);
	auto facts_owned = make_shared_ptr<CompileFacts>(ParseFactsJson(StringValue::Get(input.inputs[1])));

	HelperConnection con(context);
	auto resolved = ResolveViewCatalogFromContext(context, con, view_name);
	view_name = resolved.view_name;
	RefreshMetadata metadata(con);
	auto view_record = metadata.LoadView(view_name);
	RefreshType type = metadata.GetViewType(view_name);
	auto default_collation = metadata.GetDefaultCollation(view_name);

	string sql;
	string out_pre_meta;
	string out_post_meta;
	{
		CompileFactsContextSlot slot(context, facts_owned);
		sql = GenerateRefreshSQL(context, resolved, *facts_owned, openivm::UTC_NOW_SQL, /*compile_profile=*/nullptr,
		                         /*precomputed_delta_activity=*/nullptr,
		                         /*out_adaptive_estimate=*/nullptr,
		                         /*metadata_connection=*/nullptr, /*write_query_file=*/true,
		                         /*deferred_cleanup=*/nullptr, view_record, /*guard_nonfinite_repair=*/false,
		                         /*disable_row_group_pruner=*/nullptr, &out_pre_meta, &out_post_meta);
	}

	auto result = make_uniq<CompileWithFactsBindData>();
	result->refresh_type_int = static_cast<int32_t>(type);
	result->refresh_type_name = string(RefreshTypeName(type));
	result->default_collation = default_collation;

	const auto dialect = facts_owned->target_dialect;
	PushBucket(*result, "meta_pre", out_pre_meta, dialect);
	PushBucket(*result, "data", sql, dialect);
	PushBucket(*result, "meta_post", out_post_meta, dialect);

	return_types = {LogicalType::INTEGER, LogicalType::VARCHAR, LogicalType::INTEGER,
	                LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR};
	names = {"refresh_type", "refresh_type_name", "stmt_order", "stmt_kind", "sql", "default_collation"};

	return std::move(result);
}

unique_ptr<GlobalTableFunctionState> OpenIvmCompileWithFactsInit(ClientContext &context,
                                                                 TableFunctionInitInput &input) {
	return make_uniq<CompileWithFactsGlobalState>();
}

void OpenIvmCompileWithFactsExecute(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &bd = data_p.bind_data->Cast<CompileWithFactsBindData>();
	auto &state = data_p.global_state->Cast<CompileWithFactsGlobalState>();

	idx_t total = bd.stmt_sqls.size();
	idx_t emitted = 0;
	while (state.offset < total && emitted < STANDARD_VECTOR_SIZE) {
		output.data[0].SetValue(emitted, Value::INTEGER(bd.refresh_type_int));
		output.data[1].SetValue(emitted, Value(bd.refresh_type_name));
		output.data[2].SetValue(emitted, Value::INTEGER(static_cast<int32_t>(state.offset)));
		output.data[3].SetValue(emitted, Value(bd.stmt_kinds[state.offset]));
		output.data[4].SetValue(emitted, Value(bd.stmt_sqls[state.offset]));
		output.data[5].SetValue(emitted, bd.default_collation);
		state.offset++;
		emitted++;
	}
	output.SetCardinalityUnsafe(emitted);
}

} // namespace openivm
} // namespace duckdb
