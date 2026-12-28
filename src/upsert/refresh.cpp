#include "upsert/refresh.hpp"
#include "core/lake_transaction.hpp"
#include "core/metadata_writes.hpp"
#include "core/mv_profiler.hpp"

#include "core/compiled_sql_archive.hpp"
#include "core/incremental_checker.hpp"
#include "core/openivm_constants.hpp"
#include "core/openivm_debug.hpp"
#include "core/openivm_extension.hpp"
#include "core/parser.hpp"
#include "core/parser_ddl.hpp"
#include "core/metadata_rows.hpp"
#include "core/refresh_metadata.hpp"
#include "core/separate_metadata.hpp"
#include "core/published_view.hpp"
#include "rules/column_hider.hpp"
#include "core/refresh_locks.hpp"
#include "core/sql_utils.hpp"
#include "core/transaction_program.hpp"
#include "core/scoped_optimizer_settings.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/prepared_statement_data.hpp"
#include "upsert/refresh_compiler.hpp"
#include "upsert/refresh_cost_model.hpp"
#include "upsert/refresh_internal.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/enums/catalog_type.hpp"
#include "duckdb/common/printer.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/prepared_statement.hpp"
#include "duckdb/main/query_result.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parser/query_node/insert_query_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_error_context.hpp"
#include "duckdb/parser/statement/call_statement.hpp"
#include "duckdb/parser/statement/execute_statement.hpp"
#include "duckdb/parser/statement/explain_statement.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/statement/set_statement.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/statement/extension_statement.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/planner/statement_preprocessor.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include <chrono>

namespace duckdb {

// User-facing "schema.name" for error messages; view_key is the internal storage key.
static string DisplayViewName(RefreshMetadata &metadata, const string &view_schema_name, const string &view_key) {
	return (view_schema_name.empty() ? string("main") : view_schema_name) + "." + metadata.GetViewSQLName(view_key);
}

// The statements of a hook that runs on a helper connection. Checked before any of them, or of the refresh, runs.
static vector<unique_ptr<SQLStatement>> ParseHook(Connection &con, const string &sql) {
	auto statements = con.ExtractStatements(sql);
	for (auto &statement : statements) {
		RejectTransactionControl(*statement);
	}
	return statements;
}

// Runs a hook in the open transaction of `con`, one statement after the other, and throws at the first error.
static void RunHook(Connection &con, vector<unique_ptr<SQLStatement>> statements) {
	for (auto &statement : statements) {
		auto result = con.Query(std::move(statement));
		if (result->HasError()) {
			result->ThrowError();
		}
	}
}

// Gives every change row and watermark a refresh statement writes the refresh's own timestamp instead of now(), which
// is fixed when the transaction starts and follows the wall clock when that is set back.
static void StampRefreshStatement(ClientContext &context, const ParserOptions &options, const string &view_name,
                                  const string &timestamp, unique_ptr<SQLStatement> &statement, string &sql) {
	if (statement->type == StatementType::INSERT_STATEMENT) {
		auto &insert = *statement->Cast<InsertStatement>().node;
		if (StringUtil::CIEquals(insert.qualified_name.Name().GetIdentifierName(), SqlUtils::DeltaName(view_name)) &&
		    std::find(insert.columns.begin(), insert.columns.end(), openivm::TIMESTAMP_COL) == insert.columns.end()) {
			string projection = "openivm_rows.*";
			string aliases;
			if (insert.columns.empty()) {
				// Signed snapshot deltas already include a positional timestamp. Replace
				// that value rather than adding a seventh value to a six-column target.
				auto &delta = Catalog::GetEntry<TableCatalogEntry>(context, insert.qualified_name);
				auto columns = delta.GetColumns().GetColumnNames();
				insert.columns = StringsToIdentifiers(columns);
				aliases = "(" + SqlUtils::JoinQuotedColumns(columns) + ")";
				projection += " EXCLUDE (" + string(openivm::TIMESTAMP_COL) + ")";
			} else {
				insert.columns.push_back(openivm::TIMESTAMP_COL);
			}
			Parser select_parser(options);
			select_parser.ParseQuery("SELECT " + projection + ", " + timestamp + " FROM (SELECT 1) openivm_rows" +
			                         aliases);
			auto stamped = unique_ptr_cast<SQLStatement, SelectStatement>(std::move(select_parser.statements[0]));
			stamped->node->Cast<SelectNode>().from_table->Cast<SubqueryRef>().subquery =
			    std::move(insert.select_statement);
			insert.select_statement = std::move(stamped);
			sql = statement->ToString();
		}
	}
	if (statement->type == StatementType::UPDATE_STATEMENT ||
	    (statement->type == StatementType::INSERT_STATEMENT &&
	     StringUtil::CIEquals(statement->Cast<InsertStatement>().node->qualified_name.Name().GetIdentifierName(),
	                          SqlUtils::DeltaName(PublishedViewName(view_name))))) {
		auto stamped = SqlUtils::ReplaceAllOccurrences(sql, openivm::UTC_NOW_SQL, timestamp);
		if (stamped != sql) {
			sql = std::move(stamped);
			Parser stamped_parser(options);
			stamped_parser.ParseQuery(sql);
			statement = std::move(stamped_parser.statements[0]);
		}
	}
}

// Test-only: whether a refresh statement inserts into the view's own delta table (delta_<mv>).
// Parse qualified identifiers so whitespace inside quoted namespaces is preserved.
static bool WritesViewDelta(const string &statement, const string &view_name) {
	const string insert = "INSERT INTO ";
	auto delta_name = SqlUtils::DeltaName(view_name);
	for (auto pos = statement.find(insert); pos != string::npos; pos = statement.find(insert, pos + 1)) {
		idx_t end = 0;
		auto target = SqlUtils::ReadQualifiedIdentifier(statement, pos + insert.size(), end);
		if (!target.empty() && StringUtil::CIEquals(target.back(), delta_name)) {
			return true;
		}
	}
	return false;
}

// A CREATE OR REPLACE that lets this version maintain a view incrementally that an older one could only recompute.
struct ViewUpgrade {
	string view_name;
	string target;
	shared_ptr<SQLStatement> statement;
	Value collation;
	// NULL for a view without a recorded TimeZone: it is recreated under, and then records, the caller's.
	Value time_zone;
	Value search_path;
	// Why the view stays as it is; the version is still recorded, so that later refreshes do not try again.
	ErrorData failure;
};

static string RecordViewVersionSQL(const MetadataLocation &location, const string &view_name) {
	return MetadataUpdate::View(view_name)
	    .Set("classification_version", Value(OpenivmExtension().Version()))
	    .ToSQL(location);
}

static optional<ViewUpgrade> PlanViewUpgrade(ClientContext &context, RefreshMetadata &metadata,
                                             const MetadataLocation &location, const string &view_name,
                                             const string &catalog, const string &schema) {
	auto record = metadata.LoadView(view_name);
	// Native upgrades need a single transaction for the backing data and metadata.
	if (!record || (!StringUtil::CIEquals(location.catalog, catalog) && !metadata.IsDuckLakeCatalog(catalog))) {
		return {};
	}
	ViewUpgrade upgrade;
	upgrade.view_name = view_name;
	upgrade.target = SqlUtils::FullName(catalog, schema, metadata.GetViewSQLName(view_name));
	upgrade.collation = metadata.GetRefreshCollation(view_name, context);
	upgrade.time_zone = metadata.GetCreationTimeZone(view_name);
	upgrade.search_path = metadata.GetCreationSearchPath(view_name);
	auto query = record->view.find("reclassification_query");
	auto original = query == record->view.end() || query->second.IsNull() ? metadata.GetViewQuery(view_name)
	                                                                      : query->second.GetValue<string>();
	try {
		Parser parser(SqlUtils::BuiltinParserOptions(context));
		parser.ParseQuery("CREATE TABLE IF NOT EXISTS " + upgrade.target + " AS " + original);
		if (parser.statements.size() != 1 || parser.statements.front()->type != StatementType::CREATE_STATEMENT) {
			throw InvalidInputException("Invalid stored definition for reclassifying materialized view %s",
			                            upgrade.target);
		}
		auto data = make_uniq<MaterializedViewParseData>(std::move(parser.statements.front()),
		                                                 metadata.GetRefreshInterval(view_name));
		data->target_name = upgrade.target;
		data->is_replace = true;
		data->reclassify = true;
		data->view_query = std::move(original);
		data->original_query = "CREATE OR REPLACE MATERIALIZED VIEW " + upgrade.target + " AS " + data->view_query;
		upgrade.statement = make_shared_ptr<ExtensionStatement>(
		    MaterializedViewParserExtension(MaterializedViewParserExtension::ParseCreateFunction,
		                                    MaterializedViewParserExtension::PlanCreateFunction),
		    std::move(data));
	} catch (const Exception &error) {
		upgrade.failure = ErrorData(error);
	}
	return upgrade;
}

// Runs the upgrade in a transaction of its own and keeps or undoes it. An error that is not about the upgrade is
// thrown; any other one is recorded in `failure`.
static void RunViewUpgrade(ClientContext &context, ViewUpgrade &upgrade, bool keep) {
	if (upgrade.failure.HasError()) {
		return;
	}
	HelperConnection replacement(context);
	CopySession(context, *replacement.context);
	Settings::Set<DefaultCollationSetting>(*replacement.context, SetScope::SESSION, upgrade.collation);
	ScopedTimeZone creation_timezone(*replacement.context, upgrade.time_zone);
	try {
		ScopedViewSearchPath search_path(*replacement.context, upgrade.search_path);
		if (!keep) {
			// A simulated crash is meant for the refresh, not for the trial before it.
			replacement.Query("RESET " + string(openivm::TEST_FAIL_POINT_SETTING));
			replacement.BeginTransaction();
		}
		auto result = replacement.Query(upgrade.statement->Copy());
		if (result->HasError()) {
			upgrade.failure = result->GetErrorObject();
		}
	} catch (const Exception &error) {
		upgrade.failure = ErrorData(error);
	}
	if (replacement.HasActiveTransaction()) {
		replacement.Rollback();
	}
	if (!upgrade.failure.HasError()) {
		return;
	}
	const auto type = upgrade.failure.Type();
	if (Exception::InvalidatesDatabase(type) || type == ExceptionType::INTERRUPT ||
	    type == ExceptionType::OUT_OF_MEMORY || type == ExceptionType::PERMISSION ||
	    type == ExceptionType::DATA_CORRUPTION) {
		upgrade.failure.Throw("Could not reclassify materialized view " + upgrade.target + ": ");
	}
}

static void WarnFailedUpgrade(const ViewUpgrade &upgrade) {
	Printer::Print(
	    "Warning: could not upgrade materialized view " + upgrade.target +
	    ". OpenIVM will run a full refresh. Please report this error to OpenIVM: " + upgrade.failure.RawMessage());
}

// A binding proof cannot cover a source whose writes this native program does not track.
static string ReadFullRefreshPlanSignature(ClientContext &context, RefreshMetadata &metadata, const string &view_name,
                                           const string &catalog_name) {
	case_insensitive_set_t tracked_sources;
	for (auto &source : metadata.GetDeltaSources(view_name)) {
		if (!StringUtil::CIEquals(source.catalog_name, catalog_name) ||
		    !StringUtil::CIEquals(source.catalog_type, "duckdb")) {
			return "";
		}
		auto name = BaseTableNameFromDeltaKey(
		    RefreshMetadata::SourceTableName(source.table_name, source.catalog_name, source.schema_name));
		tracked_sources.insert(SqlUtils::FullName(source.catalog_name, source.schema_name, name));
	}
	return FullRefreshPlanSignature(context, metadata.GetViewQuery(view_name), tracked_sources,
	                                !metadata.GetCreationTimeZone(view_name).IsNull());
}

// The binding a full-refresh view was last computed with, when its data still belongs to it: a refresh without pending
// changes that binds the same plan can be skipped. Empty when it must recompute and can store a new proof; no value for
// a view that cannot prove its binding.
static optional<string> ReadSkippablePlan(RefreshMetadata &metadata, const RefreshMetadata::ViewRecord &record) {
	if (metadata.GetViewType(record.view_name) != RefreshType::FULL_REFRESH) {
		return {};
	}
	auto stored = metadata.GetFullRefreshPlan(record.view_name);
	if (stored.IsNull()) {
		return {};
	}
	if (record.deltas.empty()) {
		return string();
	}
	// Native views can inherit a recovery marker, or have been rebuilt by a replayed program that advanced their
	// watermarks without attesting its binding.
	auto marker = record.view.find("refresh_in_progress");
	auto &first_source = record.deltas.front();
	auto refreshed_at = first_source.find("last_refresh_ts");
	if (marker == record.view.end() || marker->second.IsNull() || marker->second.GetValue<bool>() ||
	    refreshed_at == first_source.end() || refreshed_at->second.IsNull()) {
		return string();
	}
	auto prefix = to_string(refreshed_at->second.GetValue<timestamp_t>().value) + "/";
	auto &proof = StringValue::Get(stored);
	return StringUtil::StartsWith(proof, prefix) ? proof.substr(prefix.size()) : string();
}

// The strategy the refresh history records: "full" when openivm_refresh_mode = 'full' or the adaptive cost model picked
// full recompute, otherwise the label of the selected strategy.
static string ExecutedStrategy(ClientContext &context, const RefreshCostEstimate &estimate) {
	if (estimate.ShouldRecompute() ||
	    StringUtil::CIEquals(SqlUtils::GetStringSetting(context, "openivm_refresh_mode"), "full")) {
		return "full";
	}
	return estimate.strategy_label;
}

static string RefreshErrorMessage(string error, const string &display_name, const string &view_name,
                                  const string &view_sql_name) {
	// Native query excerpts describe the generated program, not the user's SQL,
	// and can truncate storage keys before SQL-name substitution is possible.
	auto excerpt = error.find("\n\nLINE ");
	if (excerpt != string::npos) {
		error.resize(excerpt);
	}
	return "IVM refresh of '" + display_name +
	       "' failed: " + SqlUtils::ReplaceAllOccurrences(error, view_name, view_sql_name);
}

struct AuxCatalogTarget {
	string catalog_name;
	string schema_name;
};

static AuxCatalogTarget ResolveAuxCatalogTarget(RefreshMetadata &metadata, Connection &con, const string &view_name,
                                                const string &view_catalog_name, const string &view_schema_name) {
	// Auxiliary state follows the MV, never the configured metadata schema.
	string default_db = RefreshMetadata::CurrentLocation(con).catalog;
	AuxCatalogTarget target;
	target.catalog_name = view_catalog_name.empty() ? default_db : view_catalog_name;
	target.schema_name = view_schema_name.empty() ? string(DEFAULT_SCHEMA) : view_schema_name;
	bool target_is_ducklake = metadata.IsDuckLakeCatalog(view_catalog_name);
	// Native view catalogs keep their aux state even when metadata lives elsewhere; other
	// external catalogs use the physical default database, never the metadata location.
	auto physical_default_db = MetadataLocator::PhysicalDefaultCatalog(*con.context->db);
	if (!target_is_ducklake && !physical_default_db.empty() && physical_default_db != "memory" &&
	    !view_catalog_name.empty() && view_catalog_name != physical_default_db &&
	    !metadata.IsNativeCatalog(view_catalog_name)) {
		target.catalog_name = physical_default_db;
		target.schema_name = DEFAULT_SCHEMA;
	}
	auto internal_schema = metadata.GetInternalSchema(view_name);
	if (!internal_schema.empty() && StringUtil::CIEquals(target.catalog_name, view_catalog_name)) {
		target.schema_name = internal_schema;
	}
	return target;
}

static bool TrySkipEmptyRefresh(ClientContext &context, RefreshMetadata &metadata, Connection &con,
                                const RefreshTarget &target) {
	const auto &view_name = target.view_name;
	// An explicit recompute is also a repair path when no source deltas were captured.
	if (!SqlUtils::GetBoolSetting(context, "openivm_skip_empty_deltas", true) ||
	    StringUtil::CIEquals(SqlUtils::GetStringSetting(context, "openivm_refresh_mode"), "full")) {
		return false;
	}
	if (metadata.GetViewType(view_name) == RefreshType::FULL_REFRESH) {
		return false;
	}
	auto aux_target =
	    ResolveAuxCatalogTarget(metadata, con, view_name, target.view_catalog_name, target.view_schema_name);
	if (metadata.AuxStateNeedsRepair(view_name, aux_target.catalog_name, aux_target.schema_name)) {
		return false;
	}
	auto delta_tables = metadata.GetDeltaTables(view_name);
	auto activity = BuildDeltaActivityResult(metadata, con, target, delta_tables);
	if (!activity.active_delta_table_names.empty() || activity.requires_full_refresh) {
		return false;
	}
	for (auto &advance : activity.ducklake_snapshot_advances) {
		if (advance.snapshot_id >= 0) {
			metadata.UpdateDuckLakeRefreshMetadata(view_name, advance.table_name, advance.snapshot_id,
			                                       advance.source_table_id);
		}
	}
	OPENIVM_DEBUG_PRINT("[UPSERT] All delta tables empty — skipping refresh for '%s'\n", view_name.c_str());
	return true;
}

// Custom SQL to run before/after/instead of IVM.
struct RefreshHook {
	string sql;
	string mode;

	bool Exists() const {
		return !sql.empty();
	}
	bool Is(const char *expected) const {
		return Exists() && mode == expected;
	}
};

// The hooks of the given views. A registry that exists but cannot be read is an error: a refresh that leaves out its
// hook would report success for incomplete work. Hooks of other views do not matter to this refresh, valid or not.
static unordered_map<string, RefreshHook> ReadRefreshHooks(Connection &con, const unordered_set<string> &views) {
	MetadataRead read {"openivm_refresh_hooks", {"view_name", "hook_sql", "mode"}, {}};
	if (views.size() == 1) {
		read.keys.emplace_back("view_name", *views.begin());
	}
	auto stored = ReadMetadata(con, read);
	// Metadata from before hooks has no such table.
	if (stored.error.HasError() && stored.error.Type() != ExceptionType::CATALOG) {
		throw InvalidInputException("Could not read the refresh hooks in openivm_refresh_hooks: %s",
		                            stored.error.RawMessage());
	}
	unordered_map<string, RefreshHook> hooks;
	for (auto &row : stored.rows) {
		if (!views.count(row[0].ToString())) {
			continue;
		}
		RefreshHook hook {row[1].ToString(), StringUtil::Lower(row[2].ToString())};
		if (hook.Exists() && hook.mode != "before" && hook.mode != "after" && hook.mode != "replace") {
			throw InvalidInputException("The refresh hook of '%s' has mode '%s'; expected 'before', 'after' or "
			                            "'replace'",
			                            RefreshMetadata::KeyDisplayName(row[0].ToString()), row[2].ToString());
		}
		hooks[row[0].ToString()] = std::move(hook);
	}
	return hooks;
}

static RefreshHook ReadRefreshHook(Connection &con, const string &view_name) {
	return ReadRefreshHooks(con, {view_name})[view_name];
}

// Whether an earlier staged refresh committed but still owes its after-hook.
static bool OwesAfterHook(const RefreshHook &hook, const RefreshMetadata::ViewRecord &record) {
	auto pending = record.view.find("pending_after_hook");
	return hook.Is("after") && pending != record.view.end() && !pending->second.IsNull() &&
	       pending->second.GetValue<bool>();
}

static string MarkAfterHookSQL(const string &views_table, const string &view_name, bool pending) {
	return MetadataUpdate::View(view_name).Set("pending_after_hook", Value::BOOLEAN(pending)).ToSQL(views_table);
}

// PRAGMA refresh arguments: (view), (catalog, schema, view), or (catalog, schema, attached catalog,
// attached schema, view). A pipeline resolves its first target.
static RefreshTarget ParseRefreshTarget(ClientContext &context, Connection &con, const vector<Value> &values,
                                        bool pipeline) {
	RefreshTarget target;
	if (!pipeline && (values.size() == 3 || values.size() == 5)) {
		target.view_catalog_name = StringValue::Get(values[0]);
		target.view_schema_name = StringValue::Get(values[1]);
		target.view_name = StringValue::Get(values.back());
		if (values.size() == 5) {
			target.attached_db_catalog_name = StringValue::Get(values[2]);
			target.attached_db_schema_name = StringValue::Get(values[3]);
		}
		return target;
	}
	return ResolveViewCatalogFromContext(context, con, StringValue::Get(values[0]));
}

static vector<string> PipelineTargets(const vector<Value> &arguments) {
	vector<string> targets;
	for (auto &value : arguments) {
		if (value.IsNull() || StringValue::Get(value).empty()) {
			throw InvalidInputException("refresh_pipeline requires non-empty materialized view names");
		}
		targets.push_back(StringValue::Get(value));
	}
	return targets;
}

// The views of a refresh in the order in which they run. `con` keeps the metadata location of `target`.
static vector<RefreshTarget> RefreshOrder(ClientContext &context, Connection &con, const vector<Value> &arguments,
                                          bool pipeline, const RefreshTarget &target) {
	vector<RefreshMetadata::RegisteredView> targets;
	if (pipeline) {
		for (auto &name : PipelineTargets(arguments)) {
			auto resolved = ResolveViewCatalogFromContext(context, con, name);
			targets.emplace_back(std::move(resolved.location), std::move(resolved.view_name));
		}
	} else {
		targets.emplace_back(target.location, target.view_name);
	}
	auto mode = StringUtil::Lower(SqlUtils::GetStringSetting(context, "openivm_cascade_refresh", "downstream"));
	vector<RefreshTarget> nodes;
	for (auto &node : RefreshMetadata(con).RefreshOrder(targets, mode, pipeline)) {
		const bool is_target = node.second == target.view_name && node.first.Matches(target.location);
		nodes.push_back(is_target ? target : target.ForView(con, node));
	}
	RefreshMetadata::UseLocation(con, target.location);
	return nodes;
}

// Calls `run` for each metadata location with the views it registers, while `con` has it selected.
static void ForEachLocation(Connection &con, const vector<RefreshTarget> &nodes,
                            const std::function<void(const MetadataLocation &, const vector<RefreshTarget> &)> &run) {
	vector<RefreshTarget> rest = nodes;
	while (!rest.empty()) {
		auto location = rest[0].location;
		auto others = std::stable_partition(rest.begin(), rest.end(),
		                                    [&](const RefreshTarget &node) { return node.location.Matches(location); });
		RefreshMetadata::UseLocation(con, location);
		run(location, vector<RefreshTarget>(rest.begin(), others));
		rest.erase(rest.begin(), others);
	}
}

// What the statements of hooks can have changed about the session before another one runs: what a name refers to, or
// anything, such as a variable.
struct SessionChanges {
	bool names = false;
	bool any = false;

	void Add(bool changes_names) {
		names |= changes_names;
		any = true;
	}
	bool operator==(const SessionChanges &other) const {
		return names == other.names && any == other.any;
	}
};

// Adds what a statement can change about the session for the rest of its hook, and for the hooks after that. In
// autocommit those get the caller's settings, variables and search path again. `bound` is null for a statement that
// does not bind yet.
static void AddSessionChanges(ClientContext &context, const SQLStatement &statement,
                              optional_ptr<const StatementProperties> bound, SessionChanges &hook,
                              SessionChanges &later_hooks) {
	switch (statement.type) {
	case StatementType::EXPLAIN_STATEMENT: {
		auto &explain = statement.Cast<ExplainStatement>();
		if (explain.explain_type == ExplainType::EXPLAIN_ANALYZE) {
			AddSessionChanges(context, *explain.stmt, bound, hook, later_hooks);
		}
		return;
	}
	case StatementType::EXECUTE_STATEMENT: {
		auto &prepared = ClientData::Get(context).prepared_statements;
		auto entry = prepared.find(statement.Cast<ExecuteStatement>().name);
		if (hook.any || entry == prepared.end()) {
			break; // An earlier statement can have prepared another one.
		}
		AddSessionChanges(context, *entry->second->unbound_statement, bound, hook, later_hooks);
		return;
	}
	case StatementType::SELECT_STATEMENT:
	case StatementType::INSERT_STATEMENT:
	case StatementType::UPDATE_STATEMENT:
	case StatementType::DELETE_STATEMENT:
	case StatementType::MERGE_INTO_STATEMENT:
	case StatementType::COPY_STATEMENT:
	case StatementType::CALL_STATEMENT:
		// A function can create tables.
		if (bound && std::none_of(bound->modified_databases.begin(), bound->modified_databases.end(),
		                          [](const pair<const Identifier, StatementProperties::ModificationInfo> &modified) {
			                          auto &changes = modified.second.modifications;
			                          return changes.CreateCatalogEntry() || changes.DropCatalogEntry();
		                          })) {
			return;
		}
		break;
	case StatementType::SET_STATEMENT: {
		auto &set = statement.Cast<SetStatement>();
		// USE sets "schema".
		hook.Add(set.scope != SetScope::VARIABLE &&
		         (set.name == Identifier("schema") || set.name == Identifier("search_path")));
		if (set.scope != SetScope::GLOBAL) {
			return;
		}
		break;
	}
	case StatementType::PREPARE_STATEMENT:
		hook.Add(false);
		later_hooks.Add(false);
		return;
	default:
		break;
	}
	hook.Add(true);
	later_hooks.Add(true);
}

// The database that a statement itself names as the one it writes, or "". `names_changed` says whether a name without a
// database can by now refer to something else than in the transaction of `context`.
static string NamedDatabase(ClientContext &context, const SQLStatement &statement, bool names_changed) {
	auto database_of = [&](const QualifiedName &name) {
		auto &catalog = name.Catalog().GetIdentifierName();
		auto &schema = name.Schema().GetIdentifierName();
		// database.table: DuckDB refuses it when there is also a schema of that name.
		return catalog.empty() && DatabaseManager::Get(context).GetDatabase(context, name.Schema()) ? schema : catalog;
	};
	auto target = LakeTransaction::WrittenObject(statement);
	if (!target.Name().empty()) {
		auto database = database_of(target);
		if (database.empty() && !names_changed) {
			auto table = Catalog::GetEntry<TableCatalogEntry>(context, target, OnEntryNotFound::RETURN_NULL);
			database = table ? table->ParentCatalog().GetName().GetIdentifierName() : "";
		}
		return database;
	}
	// A function of a lake: ducklake_name('database', ...) or database.name(...).
	optional_ptr<const ParsedExpression> call;
	if (statement.type == StatementType::CALL_STATEMENT) {
		call = statement.Cast<CallStatement>().function.get();
	} else if (statement.type == StatementType::SELECT_STATEMENT &&
	           statement.Cast<SelectStatement>().node->type == QueryNodeType::SELECT_NODE) {
		auto &from = *statement.Cast<SelectStatement>().node->Cast<SelectNode>().from_table;
		if (from.type == TableReferenceType::TABLE_FUNCTION) {
			call = from.Cast<TableFunctionRef>().function.get();
		}
	}
	if (!call || call->GetExpressionClass() != ExpressionClass::FUNCTION) {
		return "";
	}
	auto &function = call->Cast<FunctionExpression>();
	auto entry =
	    Catalog::GetEntry(context, EntryLookupInfo(CatalogType::TABLE_FUNCTION_ENTRY, function.GetQualifiedName()),
	                      OnEntryNotFound::RETURN_NULL);
	if (!entry || !entry->internal) {
		return ""; // Only the user's macro knows.
	}
	auto database = database_of(function.GetQualifiedName());
	if (names_changed &&
	    !StringUtil::CIEquals(function.GetQualifiedName().Catalog().GetIdentifierName(), SYSTEM_CATALOG)) {
		return ""; // By now it can be a macro. Nobody can create one in the system database.
	}
	if (!database.empty() && !StringUtil::CIEquals(database, SYSTEM_CATALOG)) {
		return database;
	}
	auto &arguments = function.GetArguments();
	if (arguments.empty() || arguments[0].GetExpression().GetExpressionClass() != ExpressionClass::CONSTANT) {
		return "";
	}
	return arguments[0].GetExpression().Cast<ConstantExpression>().GetLiteral().ToValue().ToString();
}

// What is known of a hook before the refresh starts.
struct HookPreview {
	// It certainly writes to another database than the view, so that it must commit apart from the refresh.
	bool writes_other_database = false;
	// It may write rows or change definitions that a later view of the refresh depends on.
	bool may_change_sources = false;
	// What the hooks up to this one can have changed about the session for the next one.
	SessionChanges changes;
};

// Only a statement that binds before the refresh and certainly writes to another database proves that a hook does. Any
// other one, for example over a table an earlier statement creates, runs when its turn comes; if it then may write to
// another database, DuckDB refuses and the refresh rolls back. Before the refresh a statement binds in the caller's
// session. Once an earlier statement can have changed that session, it proves something only by naming the database
// itself. `changes` has what the hooks before this one can have changed.
static HookPreview PreviewHook(ClientContext &context, const string &hook_sql, const string &view_catalog,
                               const SessionChanges &changes) {
	SessionConnection con(context);
	auto catalog = view_catalog;
	if (catalog.empty()) {
		catalog = SqlUtils::RequireCurrentDatabase(con, "Cannot resolve after-hook catalog: %s");
	}
	HookPreview hook;
	hook.changes = changes;
	auto hook_changes = changes;
	for (auto &statement : con.ExtractStatements(hook_sql)) {
		// Planning a CREATE MATERIALIZED VIEW in autocommit commits its source delta. A transaction of its own for each
		// statement leaves nothing behind, and an error in one does not affect the next.
		con.BeginTransaction();
		auto next_changes = hook_changes;
		bool harmless = true;
		try {
			auto &session = *con.context;
			session.RunFunctionInTransaction([&]() {
				auto expanded = StatementPreprocessor(session).ExpandStatement(statement->Copy());
				for (auto &part : expanded.statements) {
					PlannedStatement planned(session, std::move(part), true);
					for (auto &written : LakeTransaction::CertainWrites(session)) {
						hook.writes_other_database |=
						    !StringUtil::CIEquals(written, catalog) &&
						    (!hook_changes.any ||
						     StringUtil::CIEquals(written, NamedDatabase(session, *statement, hook_changes.names)));
					}
					harmless &= !LakeTransaction::MayWrite(session);
					AddSessionChanges(session, *statement, planned.planner.properties, next_changes, hook.changes);
				}
			});
		} catch (const std::exception &ex) {
			OPENIVM_DEBUG_PRINT("[HOOK] A statement does not bind before the refresh: %s\n", ex.what());
			AddSessionChanges(*con.context, *statement, nullptr, next_changes, hook.changes);
			harmless = false;
		}
		con.Rollback();
		hook_changes = next_changes;
		// With other names, what this statement or a later one writes is not known.
		hook.may_change_sources |= !harmless || hook_changes.names;
		if (hook.writes_other_database) {
			break;
		}
	}
	return hook;
}

// Refreshes one view as a program in a transaction of its own.
static void RefreshInOwnTransaction(ClientContext &context, const RefreshTarget &target, bool with_hook) {
	SessionConnection con(context);
	auto separate = target.cross_system
	                    ? SeparateMetadata::Attach(*con.context, target.view_catalog_name, target.view_name)
	                    : nullptr;
	SeparateMetadata::Run(con, separate,
	                      "SELECT * FROM system.main." + string(EXECUTE_REFRESH_FUNCTION) + "(false, " +
	                          Value(target.view_catalog_name).ToSQLString() + ", " +
	                          Value(target.view_schema_name).ToSQLString() + ", " +
	                          Value(target.view_name).ToSQLString() +
	                          ", cascade := false, hook := " + (with_hook ? "true" : "false") + ")");
}

static void RefreshNodeWithHooks(ClientContext &context, Connection &con, const RefreshTarget &target) {
	const auto &view_name = target.view_name;
	RefreshMetadata::UseLocation(con, target.location);
	RefreshMetadata metadata(con);
	// Only hook paths and their errors name the view; plain refreshes skip the metadata read.
	auto display_name = [&]() {
		return DisplayViewName(metadata, target.view_schema_name, view_name);
	};
	// Hooks and the refresh they wrap share one lease on remote metadata.
	HelperConnection lease_con(context);
	RefreshLease lease(context, MetadataLocator::Resolve(context, lease_con, target.view_catalog_name), view_name);
	const auto hook = ReadRefreshHook(con, view_name);
	// A failing hook fails the refresh: before/replace hooks leave the view unchanged, and a staged after-hook stays
	// pending so the next refresh retries it.
	// Each hook gets a connection of its own, so its SET reaches no other one.
	SessionConnection hook_con(context);
	auto hook_statements = ParseHook(hook_con, hook.sql);
	auto run_hook = [&]() {
		// One transaction for the whole hook, so a retry repeats nothing that a failed attempt already wrote.
		hook_con.BeginTransaction();
		LakeTransaction::DeclareWrites(*hook_con.context);
		try {
			RunHook(hook_con, std::move(hook_statements));
			hook_con.Commit();
			hook_con.ReturnPrepared();
		} catch (const std::exception &ex) {
			throw InvalidInputException("%s-hook for '%s' failed: %s", hook.mode, display_name(),
			                            ErrorData(ex).Message());
		}
	};
	auto view_record = metadata.LoadView(view_name);
	const bool pending_after_hook = view_record && OwesAfterHook(hook, *view_record);
	// A repaired hook can change its target catalog while a committed
	// refresh still needs delivery. Preserve that already-staged boundary.
	const bool staged_hook =
	    hook.Exists() && (pending_after_hook || target.cross_system ||
	                      PreviewHook(context, hook.sql, target.view_catalog_name, {}).writes_other_database);
	if (!staged_hook) {
		RefreshInOwnTransaction(context, target, true);
		return;
	}
	auto mark_after_hook = [&](bool pending) {
		SqlUtils::QueryOrThrow(con, MarkAfterHookSQL(openivm::VIEWS_TABLE, view_name, pending),
		                       "Cannot record after-hook state for '%s': %s", display_name());
	};
	OPENIVM_DEBUG_PRINT("[REFRESH] Staged %s-hook for %s: pending=%d\n", hook.mode.c_str(), view_name.c_str(),
	                    pending_after_hook);
	if (!pending_after_hook) {
		lease.Require(display_name());
		// An interrupted view must recompute even without pending deltas, or its marker stays set.
		if (!metadata.IsRefreshInProgress(view_name) && TrySkipEmptyRefresh(context, metadata, con, target)) {
			return;
		}
	}
	if (hook.Is("before")) {
		run_hook();
	}
	if (hook.Is("after")) {
		mark_after_hook(true);
	}
	if (!hook.Is("replace")) {
		RefreshInOwnTransaction(context, target, false);
	}
	if (!hook.Is("before")) {
		run_hook();
	}
	if (hook.Is("after")) {
		mark_after_hook(false);
	}
}

// Bind query on con's context without optimizing it or planning its execution, and throw
// "refresh_pipeline: cannot bind materialized view" with the binder's error when it fails.
static void BindQueryOrThrow(Connection &con, const string &query, const string &display_name) {
	auto &context = *con.context;
	try {
		context.RunFunctionInTransaction([&]() {
			Parser parser(SqlUtils::BuiltinParserOptions(context));
			parser.ParseQuery(query);
			if (parser.statements.size() != 1) {
				throw ParserException("expected one statement, found %llu", parser.statements.size());
			}
			PreparedStatement::VerifyParameters(identifier_map_t<BoundParameterData> {},
			                                    parser.statements[0]->named_param_map, &context);
			Planner planner(context);
			planner.CreatePlan(std::move(parser.statements[0]));
			if (!planner.plan || !planner.properties.bound_all_parameters) {
				throw BinderException("could not bind all query parameters");
			}
		});
	} catch (std::exception &ex) {
		ErrorData error(ex);
		throw CatalogException("refresh_pipeline: cannot bind materialized view '%s': %s", display_name,
		                       error.Message());
	}
}

struct PipelineDelta {
	string schema;
	string table;
	Value watermark;
};

using PipelineSkipCandidates = unordered_map<string, vector<PipelineDelta>>;

// Read candidate metadata in one pass. Each native delta is checked after its upstream nodes run.
static PipelineSkipCandidates ReadPipelineSkipCandidates(ClientContext &context, Connection &con,
                                                         const vector<RefreshTarget> &nodes) {
	PipelineSkipCandidates candidates;
	auto &location = nodes[0].location;
	if (std::any_of(nodes.begin(), nodes.end(),
	                [&](const RefreshTarget &node) { return node.cross_system || !node.location.Matches(location); }) ||
	    !location.IsNative() || location.read_only || location.explicit_placement ||
	    !context.transaction.IsAutoCommit() || !SqlUtils::GetBoolSetting(context, "openivm_skip_empty_deltas", true) ||
	    StringUtil::CIEquals(SqlUtils::GetStringSetting(context, "openivm_refresh_mode"), "full")) {
		return candidates;
	}
	auto catalog = Value(location.catalog).ToSQLString();
	auto snapshot = con.Query(
	    "SELECT v.view_name, v.type, COALESCE(d.delta_schema, d.source_schema), d.delta_table_name, d.last_update, "
	    "(d.catalog_type = 'duckdb' AND " +
	    SqlUtils::IdentifierEqualsSQL("d.source_catalog", catalog) + ") IS TRUE FROM " +
	    location.Table(openivm::VIEWS_TABLE) + " v JOIN " + location.Table(openivm::DELTA_TABLES_TABLE) +
	    " d USING (view_name) WHERE " + SqlUtils::IdentifierEqualsSQL("v.view_catalog", catalog) +
	    " AND v.refresh_in_progress IS FALSE AND v.pending_after_hook IS NOT TRUE"
	    " AND v.distinct_aux_meta_json IS NULL AND v.count_distinct_aux_meta_json IS NULL"
	    " AND v.aggregate_decomposition_json IS NULL AND v.semi_anti_aux_meta_json IS NULL"
	    // Hooks can run arbitrary SQL and alter another node's refresh metadata mid-pipeline.
	    " AND NOT EXISTS (SELECT 1 FROM " +
	    location.Table(openivm::REFRESH_HOOKS_TABLE) + ")");
	if (snapshot->HasError()) {
		return candidates;
	}
	unordered_set<string> ineligible;
	for (auto &row : snapshot->Collection().Rows()) {
		auto view = row.GetValue(0).ToString();
		auto type = row.GetValue(1);
		if (type.IsNull() || !IsValidRefreshTypeOrdinal(type.GetValue<int64_t>()) ||
		    type.GetValue<int64_t>() == static_cast<int64_t>(RefreshType::FULL_REFRESH)) {
			continue;
		}
		auto schema = row.GetValue(2);
		auto table = row.GetValue(3);
		auto watermark = row.GetValue(4);
		if (!row.GetValue(5).GetValue<bool>() || schema.IsNull() || table.IsNull() || watermark.IsNull() ||
		    StringValue::Get(schema).empty() || StringValue::Get(table).empty()) {
			ineligible.insert(view);
			continue;
		}
		candidates[view].push_back({StringValue::Get(schema), StringValue::Get(table), std::move(watermark)});
	}
	for (auto &view : ineligible) {
		candidates.erase(view);
	}
	return candidates;
}

static bool PipelineDeltaHasNoPendingRows(ClientContext &context, const string &catalog, const PipelineDelta &source) {
	auto table = SqlUtils::TryGetTable(context, catalog, source.schema, source.table);
	if (!table || !table->IsDuckTable() || !table->ColumnExists(Identifier(openivm::TIMESTAMP_COL)) ||
	    !table->ColumnExists(Identifier(openivm::MULTIPLICITY_COL))) {
		return false;
	}
	auto &timestamp = table->GetColumn(Identifier(openivm::TIMESTAMP_COL));
	if (timestamp.Type().id() != LogicalTypeId::TIMESTAMP ||
	    table->GetColumn(Identifier(openivm::MULTIPLICITY_COL)).Type().id() != LogicalTypeId::INTEGER) {
		return false;
	}
	if (SqlUtils::StorageRowCount(*table).GetIndex() == 0) {
		return true;
	}
	// The catalog transaction has no local writes. Native storage statistics bound
	// committed timestamps, including rows retained for a lagging consumer.
	auto stats = table->GetStorage().GetStatistics(context, StorageIndex(timestamp.StorageOid()));
	return stats && NumericStats::CheckZonemap(*stats, ExpressionType::COMPARE_GREATERTHANOREQUALTO,
	                                           array_ptr<const Value>(source.watermark)) ==
	                    FilterPropagateResult::FILTER_ALWAYS_FALSE;
}

static bool PipelineDeltasAreEmpty(Connection &con, const string &catalog, const vector<PipelineDelta> &sources) {
	bool empty = false;
	con.context->RunFunctionInTransaction([&] {
		empty = std::all_of(sources.begin(), sources.end(), [&](const PipelineDelta &source) {
			return PipelineDeltaHasNoPendingRows(*con.context, catalog, source);
		});
	});
	return empty;
}

struct PipelineBinding {
	string catalog;
	string schema;
	string sql_name;
	string query;
	Value search_path;
	Value time_zone;
};

// Binds each view on `session`, which has the caller's settings and variables.
static void BindPipelineViews(Connection &con, Connection &session, const MetadataLocation &metadata_location,
                              const vector<RefreshTarget> &order) {
	RefreshMetadata metadata(con);
	vector<Value> keys;
	keys.reserve(order.size());
	for (const auto &node : order) {
		keys.emplace_back(node.view_name);
	}
	auto rows =
	    con.Query("SELECT view_name, view_catalog, view_schema, view_sql_name, sql_string, creation_search_path, "
	              "creation_timezone FROM " +
	                  metadata_location.Table(openivm::VIEWS_TABLE) +
	                  " WHERE view_name COLLATE \"binary\" IN (SELECT unnest($1::VARCHAR[]))",
	              Value::LIST(LogicalType::VARCHAR, std::move(keys)));
	unordered_map<string, PipelineBinding> bindings;
	if (!rows->HasError()) {
		for (auto &row : rows->Collection().Rows()) {
			auto catalog = row.GetValue(1);
			auto schema = row.GetValue(2);
			auto name = row.GetValue(3);
			auto query = row.GetValue(4);
			if (catalog.IsNull() || schema.IsNull() || name.IsNull() || query.IsNull() ||
			    StringValue::Get(catalog).empty() || StringValue::Get(schema).empty() ||
			    StringValue::Get(name).empty()) {
				continue;
			}
			bindings.emplace(row.GetValue(0).ToString(),
			                 PipelineBinding {StringValue::Get(catalog), StringValue::Get(schema),
			                                  StringValue::Get(name), StringValue::Get(query), row.GetValue(5),
			                                  row.GetValue(6)});
		}
	}
	rows.reset();
	for (const auto &node : order) {
		PipelineBinding binding;
		auto entry = bindings.find(node.view_name);
		if (entry != bindings.end()) {
			binding = std::move(entry->second);
		} else {
			// Older rows can lack the stored location or name.
			binding.catalog = node.view_catalog_name;
			binding.schema = node.view_schema_name;
			binding.sql_name = metadata.GetViewSQLName(node.view_name);
			binding.query = metadata.GetViewQuery(node.view_name, binding.search_path);
			binding.time_zone = metadata.GetCreationTimeZone(node.view_name);
		}
		auto display_name = binding.schema + "." + binding.sql_name;
		{
			// A stored definition binds as its refresh will: under the view's search path and TimeZone.
			ScopedViewSearchPath binding_path(*session.context, binding.search_path);
			ScopedTimeZone binding_timezone(*session.context, binding.time_zone);
			BindQueryOrThrow(session, binding.query, display_name);
		}
		BindQueryOrThrow(session,
		                 "SELECT * FROM " + SqlUtils::FullName(binding.catalog, binding.schema, binding.sql_name),
		                 display_name);
	}
}

static void RefreshViewsLocked(ClientContext &context, const vector<Value> &arguments, bool pipeline) {
	OPENIVM_DEBUG_PRINT("[UPSERT] RefreshViewsLocked START\n");
	HelperConnection con(context);
	auto target = ParseRefreshTarget(context, con, arguments, pipeline);

	// A newly configured openivm_metadata_schema takes effect for this refresh.
	RefreshMetadata::PrepareMetadataSchema(context, target.view_catalog_name, false);
	target.location = RefreshMetadata::UseCatalog(context, con, target.view_catalog_name);
	// Only external data catalogs need a separate native metadata transaction.
	target.cross_system = MetadataLocator::SpansDatabases(target.location, target.view_catalog_name);

	RefreshMetadata metadata(con);
	if (!pipeline && arguments.size() > 1) {
		target.view_name = metadata.FindViewKey(target.view_catalog_name, target.view_schema_name,
		                                        metadata.GetViewSQLName(target.view_name));
	}
	// Check cascade mode
	auto order = RefreshOrder(context, con, arguments, pipeline, target);
	if (pipeline) {
		if (SqlUtils::GetBoolSetting(context, "openivm_pipeline_preflight", true)) {
			// Rebind every selected definition before any refresh. A dropped source or an
			// incompatible schema must not be discovered after earlier nodes have committed.
			// Binding finds those errors, so the check stops there: optimizing and building a
			// physical plan, as EXPLAIN does, can cost far more on large generated SQL (#358).
			HelperConnection session(context);
			CopySession(context, *session.context);
			ForEachLocation(con, order, [&](const MetadataLocation &location, const vector<RefreshTarget> &nodes) {
				BindPipelineViews(con, session, location, nodes);
			});
		}
		auto candidates = ReadPipelineSkipCandidates(context, con, order);
		vector<MVProfiler> skipped_profiles;
		auto flush_skipped_profiles = [&]() {
			if (!skipped_profiles.empty()) {
				MVProfiler::FlushBatch(skipped_profiles, target.location.Table(openivm::PROFILE_TABLE));
			}
		};
		const bool profile_skips = SqlUtils::GetBoolSetting(context, "openivm_profile_refresh", false);
		for (auto &node : order) {
			auto probe_start = std::chrono::steady_clock::now();
			auto candidate = candidates.find(node.view_name);
			if (candidate != candidates.end() &&
			    PipelineDeltasAreEmpty(con, target.location.catalog, candidate->second)) {
				if (profile_skips) {
					skipped_profiles.emplace_back(context, "total_refresh", node.view_name, target.location.catalog);
					auto &profiler = skipped_profiles.back();
					profiler.AddStep("pipeline_empty_delta", probe_start, "native inputs have no pending rows");
					profiler.AddStep("total_refresh", probe_start);
					if (skipped_profiles.size() == 256) {
						flush_skipped_profiles();
					}
				}
				continue;
			}
			flush_skipped_profiles();
			RefreshNodeWithHooks(context, con, node);
		}
		flush_skipped_profiles();
		return;
	}

	// Ancestors refresh first (this may populate our delta tables), dependents after.
	// Cascaded nodes run their hooks exactly like the named view.
	for (auto &node : order) {
		OPENIVM_DEBUG_PRINT("[CASCADE] Refreshing '%s'\n", node.view_name.c_str());
		RefreshNodeWithHooks(context, con, node);
	}
}

// Counts a native source's rows at or after `watermark`, as the caller's transaction sees them including its
// uncommitted rows; not ok when unreadable.
static RefreshMetadata::DeltaChangeStats CallerTransactionDeltaStats(ClientContext &context,
                                                                     const RefreshMetadata::DeltaSource &source,
                                                                     const Value &watermark) {
	RefreshMetadata::DeltaChangeStats stats;
	if (watermark.IsNull()) {
		return stats;
	}
	auto since = watermark.DefaultCastAs(LogicalType::TIMESTAMP).GetValue<timestamp_t>();
	auto delta = SqlUtils::TryGetTable(context, source.catalog_name, source.delta_schema_name, source.delta_table_name);
	if (!delta || !delta->IsDuckTable() || !delta->ColumnExists(Identifier(openivm::TIMESTAMP_COL)) ||
	    !delta->ColumnExists(Identifier(openivm::MULTIPLICITY_COL))) {
		return stats;
	}
	auto &timestamp_column = delta->GetColumn(Identifier(openivm::TIMESTAMP_COL));
	auto &multiplicity_column = delta->GetColumn(Identifier(openivm::MULTIPLICITY_COL));
	if (timestamp_column.Type().id() != LogicalTypeId::TIMESTAMP ||
	    multiplicity_column.Type().id() != LogicalTypeId::INTEGER) {
		return stats;
	}
	vector<StorageIndex> column_ids = {StorageIndex(timestamp_column.StorageOid()),
	                                   StorageIndex(multiplicity_column.StorageOid())};
	TableFilterSet filters; // zone maps skip rows kept only for lagging views
	filters.PushFilter(ProjectionIndex(0), ExpressionFilter::CreateComparisonFilter(
	                                           ExpressionType::COMPARE_GREATERTHANOREQUALTO, Value::TIMESTAMP(since)));
	auto &transaction = DuckTransaction::Get(context, delta->catalog);
	auto &storage = delta->GetStorage();
	TableScanState scan;
	storage.InitializeScan(context, transaction, scan, column_ids, &filters);
	DataChunk rows;
	rows.Initialize(Allocator::Get(context), {LogicalType::TIMESTAMP, LogicalType::INTEGER});
	while (true) {
		rows.Reset();
		storage.Scan(transaction, rows, scan);
		if (rows.size() == 0) {
			break;
		}
		UnifiedVectorFormat timestamps, multiplicities;
		rows.data[0].ToUnifiedFormat(timestamps);
		rows.data[1].ToUnifiedFormat(multiplicities);
		auto timestamp_data = UnifiedVectorFormat::GetData<timestamp_t>(timestamps);
		auto multiplicity_data = UnifiedVectorFormat::GetData<int32_t>(multiplicities);
		for (idx_t row = 0; row < rows.size(); row++) {
			auto ts = timestamps.sel->get_index(row);
			auto mul = multiplicities.sel->get_index(row);
			if (!timestamps.validity.RowIsValid(ts) || timestamp_data[ts] < since) {
				continue;
			}
			stats.total++;
			if (!multiplicities.validity.RowIsValid(mul) || multiplicity_data[mul] < 0) {
				stats.deletes++;
			}
		}
	}
	stats.ok = true;
	return stats;
}

// CallerTransactionDeltaStats of each native source. DuckLake sources have no delta table and are left out.
static DeltaStatsBySource CallerTransactionDeltaStats(ClientContext &context,
                                                      const vector<RefreshMetadata::DeltaSource> &sources,
                                                      const RefreshMetadata::ViewRecord &record) {
	// Like SourcePredicate, a delta row without a source catalog or schema matches the source's.
	auto watermark = [&](const RefreshMetadata::DeltaSource &source) {
		for (auto &row : record.deltas) {
			auto field = [&](const char *name) {
				auto entry = row.find(name);
				return entry == row.end() ? Value() : entry->second;
			};
			auto catalog = field("source_catalog");
			auto schema = field("source_schema");
			if (field("table_name").ToString() == source.table_name &&
			    (catalog.IsNull() || StringUtil::CIEquals(catalog.ToString(), source.catalog_name)) &&
			    (schema.IsNull() || StringUtil::CIEquals(schema.ToString(), source.schema_name))) {
				return field("last_update");
			}
		}
		return Value();
	};
	DeltaStatsBySource stats;
	for (auto &source : sources) {
		if (!StringUtil::CIEquals(source.catalog_type, "ducklake")) {
			stats[source.table_name] = CallerTransactionDeltaStats(context, source, watermark(source));
		}
	}
	return stats;
}

// The pending changes of a view's sources as the caller's transaction sees them. A lake's change feed lacks what the
// transaction itself wrote, so a source that it may have written requires a full refresh.
static DeltaActivityResult CallerTransactionActivity(ClientContext &context, RefreshMetadata &metadata, Connection &con,
                                                     const RefreshTarget &target, const DeltaStatsBySource &stats) {
	const auto &view_name = target.view_name;
	auto activity = BuildDeltaActivityResult(metadata, con, target, metadata.GetDeltaTables(view_name), &stats);
	for (auto &source : activity.sources) {
		if (!source.ducklake) {
			continue;
		}
		if (source.current_snapshot_id < source.last_snapshot_id) {
			throw TransactionException("DuckLake snapshot for '%s' predates the refresh watermark of '%s'",
			                           source.delta_table_name,
			                           DisplayViewName(metadata, target.view_schema_name, view_name));
		}
		activity.requires_full_refresh |=
		    LakeTransaction::MayHaveChanged(context, source.catalog_name, RefreshMetadata::CurrentLocation(con),
		                                    PublishedSourceViewName(source.delta_table_name));
	}
	return activity;
}

static bool HasNoPendingChanges(const vector<RefreshMetadata::DeltaSource> &sources, const DeltaStatsBySource &stats) {
	return !sources.empty() &&
	       std::all_of(sources.begin(), sources.end(), [&](const RefreshMetadata::DeltaSource &source) {
		       auto entry = stats.find(source.table_name);
		       return entry != stats.end() && entry->second.ok && entry->second.total == 0;
	       });
}

// The full-refresh binding of a view in the caller's transaction, under the settings its refresh runs with.
static string ReadTransactionalPlanSignature(ClientContext &context, RefreshMetadata &metadata,
                                             const RefreshTarget &target) {
	ScopedDefaultCollation collation(context, metadata.GetRefreshCollation(target.view_name, context));
	ScopedTimeZone time_zone(context, metadata.GetCreationTimeZone(target.view_name));
	ScopedViewSearchPath search_path(context, metadata.GetCreationSearchPath(target.view_name));
	return ReadFullRefreshPlanSignature(context, metadata, target.view_name, target.view_catalog_name);
}

// Whether the caller's transaction sees no pending change for a view, so its refresh and its hooks do not run. The
// counterpart of TrySkipEmptyRefresh. `activity` receives what the skip is based on.
static bool CanSkipTransactionalRefresh(ClientContext &context, RefreshMetadata &metadata, Connection &metadata_con,
                                        const RefreshTarget &target, const RefreshMetadata::ViewRecord &record,
                                        const RefreshHook &hook, DeltaActivityResult &activity) {
	const auto &view_name = target.view_name;
	if (!SqlUtils::GetBoolSetting(context, "openivm_skip_empty_deltas", true) ||
	    StringUtil::CIEquals(SqlUtils::GetStringSetting(context, "openivm_refresh_mode"), "full")) {
		return false;
	}
	const bool full_refresh = metadata.GetViewType(view_name) == RefreshType::FULL_REFRESH;
	auto plan = ReadSkippablePlan(metadata, record);
	if (full_refresh && (hook.Exists() || !plan || plan->empty())) {
		return false;
	}
	auto interrupted = record.view.find("refresh_in_progress");
	if (OwesAfterHook(hook, record) ||
	    (interrupted != record.view.end() && !interrupted->second.IsNull() && interrupted->second.GetValue<bool>())) {
		return false;
	}
	auto sources = metadata.GetDeltaSources(view_name, target.attached_db_catalog_name, target.attached_db_schema_name);
	activity = CallerTransactionActivity(context, metadata, metadata_con, target,
	                                     CallerTransactionDeltaStats(context, sources, record));
	if (sources.empty() || !activity.active_delta_table_names.empty() || activity.requires_full_refresh) {
		return false;
	}
	if (full_refresh) {
		return ReadTransactionalPlanSignature(context, metadata, target) == *plan;
	}
	auto aux_target =
	    ResolveAuxCatalogTarget(metadata, metadata_con, view_name, target.view_catalog_name, target.view_schema_name);
	return !metadata.AuxStateNeedsRepair(view_name, aux_target.catalog_name, aux_target.schema_name);
}

// Finds out before a refresh starts which of its views it will skip, so that their hooks do not run.
class SkippedNodes {
public:
	SkippedNodes(ClientContext &context, Connection &metadata_con, const vector<RefreshTarget> &nodes,
	             unordered_map<string, RefreshHook> &hooks)
	    : context(context), metadata_con(metadata_con), nodes(nodes), hooks(hooks), skipped(nodes.size()),
	      may_change_sources(nodes.size()) {
	}

	// Must have been called for the hooks of all earlier views before asking about a view.
	void AddHook(idx_t index, const HookPreview &hook) {
		may_change_sources[index] = hook.may_change_sources;
	}

	// False when it is not certain: only what runs before a view can give it changes, so none of its sources may
	// refresh before it, and no hook may run that can change one.
	bool Contains(idx_t index) {
		auto &known = skipped[index];
		if (known) {
			return *known;
		}
		const bool skip = IsSkipped(index);
		known = skip;
		return skip;
	}

private:
	bool IsSkipped(idx_t index) {
		auto &node = nodes[index];
		RefreshMetadata metadata(metadata_con, &context);
		auto record = metadata.LoadView(node.view_name);
		DeltaActivityResult activity;
		if (!record || !CanSkipTransactionalRefresh(context, metadata, metadata_con, node, *record,
		                                            hooks[node.view_name], activity)) {
			return false;
		}
		for (idx_t earlier = 0; earlier < index; earlier++) {
			auto &view_name = nodes[earlier].view_name;
			const bool matters =
			    may_change_sources[earlier] ||
			    std::any_of(activity.sources.begin(), activity.sources.end(), [&](const auto &source) {
				    return StringUtil::CIEquals(PublishedSourceViewName(source.delta_table_name), view_name);
			    });
			if (matters && !Contains(earlier)) {
				return false;
			}
		}
		return true;
	}

	ClientContext &context;
	Connection &metadata_con;
	const vector<RefreshTarget> &nodes;
	unordered_map<string, RefreshHook> &hooks;
	vector<optional<bool>> skipped;
	vector<bool> may_change_sources;
};

// What the steps of one view's refresh share to record its profile and history.
struct TransactionalRefreshRun {
	TransactionalRefreshRun(ClientContext &context, const RefreshTarget &target)
	    : profiler(context, "total_refresh", target.view_name, target.view_catalog_name) {
		profiler.AddMeasuredStep("acquire_locks", 0, "database mutation gate pre-acquired");
	}

	MVProfiler profiler;
	RefreshCostEstimate estimate = {};
	std::chrono::steady_clock::time_point execution_start;
	idx_t statement_count = 0;
	bool has_hook = false;
};

// Names the view in an error of its refresh. It looks the names up only then.
static std::function<string(const string &)> DescribeRefreshError(const shared_ptr<Connection> &session,
                                                                  const RefreshTarget &target) {
	return [session, target](const string &error) {
		RefreshMetadata metadata(*session);
		return RefreshErrorMessage(error, DisplayViewName(metadata, target.view_schema_name, target.view_name),
		                           target.view_name, metadata.GetViewSQLName(target.view_name));
	};
}

static vector<ProgramStep> BuildTransactionalRefreshSteps(ClientContext &context, const shared_ptr<Connection> &session,
                                                          const RefreshTarget &target,
                                                          const shared_ptr<TransactionalRefreshRun> &run) {
	const auto &view_schema_name = target.view_schema_name;
	const auto &view_name = target.view_name;
	auto &metadata_con = *session;
	RefreshMetadata metadata(metadata_con, &context);
	// The same single read GenerateRefreshSQL would make, shared with it and serving the collation.
	auto view_record = metadata.LoadView(view_name);
	ProgramStep step;
	step.collation = metadata.GetRefreshCollation(view_name, context);
	step.search_path = metadata.GetCreationSearchPath(view_name);
	step.time_zone = metadata.GetCreationTimeZone(view_name);
	auto sources = metadata.GetDeltaSources(view_name, target.attached_db_catalog_name, target.attached_db_schema_name);
	auto &lock_state = TransactionalMVLockState::Get(context);
	for (auto &source : sources) {
		if (!StringUtil::CIEquals(source.catalog_type, "ducklake")) {
			const auto &catalog = source.catalog_name.empty() ? target.SourceCatalog() : source.catalog_name;
			const auto &schema = source.schema_name.empty() ? target.SourceSchema() : source.schema_name;
			lock_state.VerifyRefreshSourceSnapshot(
			    catalog, schema,
			    BaseTableNameFromDeltaKey(RefreshMetadata::SourceTableName(source.table_name, catalog, schema)));
		}
	}
	const auto metadata_location = RefreshMetadata::CurrentLocation(metadata_con);
	LakeTransaction::RecordRefresh(context, metadata_location, view_name);

	// Every earlier step has finished and this one runs right away, so the pending changes the caller's transaction
	// sees now are exact, and the plan may depend on them. The planning connection does not see them: when a source
	// cannot be read here, the program is compiled like a template (compile_only) that assumes nothing about it. A
	// full refresh does not need them.
	openivm::CompileFacts facts;
	DeltaStatsBySource stats;
	const bool reads_deltas =
	    view_record && metadata.GetViewType(view_name) != RefreshType::FULL_REFRESH &&
	    !StringUtil::CIEquals(SqlUtils::GetStringSetting(context, "openivm_refresh_mode", ""), "full");
	if (reads_deltas) {
		stats = CallerTransactionDeltaStats(context, sources, *view_record);
		for (auto &source : sources) {
			auto entry = stats.find(source.table_name);
			if (entry == stats.end() || !entry->second.ok) {
				continue;
			}
			auto key = RefreshMetadata::SourceTableName(source.table_name, source.catalog_name, source.schema_name);
			auto table = StringUtil::CIStartsWith(key, openivm::DELTA_PREFIX)
			                 ? key.substr(string(openivm::DELTA_PREFIX).size())
			                 : key;
			if (!StringUtil::CIStartsWith(table, "openivm_")) {
				auto shape = !entry->second.total ? "UNCHANGED" : entry->second.deletes ? "MIXED" : "INSERT_ONLY";
				facts.delta_shape[SqlUtils::FullName(source.catalog_name, source.schema_name, table)] = shape;
			}
		}
		OPENIVM_DEBUG_PRINT("[REFRESH] Read %zu caller-transaction delta shapes for %s\n", facts.delta_shape.size(),
		                    view_name.c_str());
	}
	auto delta_activity = CallerTransactionActivity(context, metadata, metadata_con, target, stats);
	facts.compile_only = !reads_deltas || delta_activity.requires_full_refresh ||
	                     std::any_of(delta_activity.sources.begin(), delta_activity.sources.end(),
	                                 [](const DeltaActivityResult::Source &source) { return !source.ok; });
	ScopedDisabledOptimizers disabled_optimizers(context, openivm::TEMPLATE_DATA_DEPENDENT_OPTIMIZERS);
	vector<string> deferred_cleanup;
	bool disable_row_group_pruner = false;
	RefreshCompileProfile compile_profile;
	auto generate_start = std::chrono::steady_clock::now();
	auto program = GenerateRefreshSQL(context, target, run->profiler.Enabled() ? &compile_profile : nullptr,
	                                  &delta_activity, &run->estimate, &facts, &metadata_con,
	                                  /*write_query_file=*/false, &deferred_cleanup, view_record,
	                                  /*guard_nonfinite_repair=*/true, &disable_row_group_pruner);
	for (const auto &entry : compile_profile.steps) {
		run->profiler.AddMeasuredStep(entry.step_name, entry.duration_ms, entry.detail);
	}
	run->profiler.AddStep("generate_refresh_sql", generate_start, "sql_bytes=" + to_string(program.size()));
	step.disabled_optimizers = RefreshExecutionDisabledOptimizers(disable_row_group_pruner);
	step.describe_error = DescribeRefreshError(session, target);
	auto separate = SeparateMetadata::TryGet(context);
	const bool test_view_delta = MetadataLocator::TestPoint(context, "after_view_delta");
	const bool test_data_error = MetadataLocator::TestPoint(context, "concurrent_commit_then_data_error");
	if (run->profiler.Enabled() || test_view_delta || test_data_error || separate) {
		step.statement_finished = [&context, run, separate, view_name, test_view_delta,
		                           test_data_error](const string &sql, std::chrono::steady_clock::time_point start) {
			if (run->profiler.Enabled()) {
				run->profiler.AddStep("execute_refresh_sql_stmt", start,
				                      "statement=" + to_string(++run->statement_count) + ", bytes=" +
				                          to_string(sql.size()) + ", sql=" + SqlUtils::SQLStatementPreview(sql));
			}
			if (test_view_delta && WritesViewDelta(sql, view_name)) {
				MetadataLocator::FailPoint(context, "after_view_delta");
			}
			if (separate) {
				separate->RequireLease(context);
			}
			if (test_data_error) {
				throw IOException(
				    "openivm_test_fail_point 'concurrent_commit_then_data_error' failed a data statement");
			}
		};
	}
	if (separate) {
		separate->Announce(context);
		separate->DeferDeltaCleanup(std::move(deferred_cleanup));
	} else {
		lock_state.DeferDeltaCleanup(std::move(deferred_cleanup));
	}
	// DEFAULT now() is transaction-stable. Stamp this invocation's emitted MV deltas
	// explicitly, and use the same boundary for its metadata, so subsequent refreshes
	// can distinguish them from deltas retained for other consumers.
	const auto refresh_time = metadata.NextRefreshTimestamp(context, view_name);
	auto timestamp = Value::TIMESTAMP(refresh_time).ToSQLString() + "::TIMESTAMP";
	if (view_record && !run->has_hook && ReadSkippablePlan(metadata, *view_record) &&
	    HasNoPendingChanges(sources, CallerTransactionDeltaStats(context, sources, *view_record))) {
		// Only establish the proof when a later empty refresh can reuse it: pending changes will need a recompute
		// anyway.
		auto signature = ReadTransactionalPlanSignature(context, metadata, target);
		auto proof = signature.empty() ? "" : to_string(refresh_time.value) + "/" + signature;
		if (proof != StringValue::Get(metadata.GetFullRefreshPlan(view_name))) {
			program += "\n" +
			           MetadataUpdate::View(view_name).Set("full_refresh_plan", Value(proof)).ToSQL(metadata_location) +
			           ";\n";
		}
	}
	ParserOptions options = SqlUtils::BuiltinParserOptions(context);
	options.extensions = nullptr;
	auto archived = make_shared_ptr<CompiledProgram>();
	const bool archive_enabled = CompiledSQLArchiveEnabled(context);
	if (archive_enabled) {
		auto location = metadata.GetStoredViewLocation(view_name, target.view_catalog_name, view_schema_name);
		archived->view_name = view_name;
		archived->view_catalog = location.catalog_name;
		archived->view_schema = location.schema_name;
		archived->view_sql_name = metadata.GetViewSQLName(view_name);
		archived->operation = "refresh";
		archived->compilation_id = NewCompilationId(view_name);
	}
	if (archive_enabled && context.transaction.IsAutoCommit()) {
		// The refresh rolls back with everything it wrote, so its failure is recorded in a transaction of its own.
		step.failed = [archived, catalog = target.view_catalog_name](ClientContext &client) {
			auto error = RecordCompiledProgram(client, catalog, *archived, CompiledProgramOutcome::ATTEMPTED);
			return error.empty()
			           ? error
			           : " (OpenIVM could not record this failed refresh in the compiled-SQL archive: " + error + ")";
		};
	}
	vector<ProgramStep> steps;
	// Whether the aggregate step left non-finite values that the marked repair statement must recompute.
	auto needs_repair = make_shared_ptr<bool>(true);
	step.flag_column = NONFINITE_REPAIR_FLAG;
	step.flag = needs_repair;
	optional_idx archived_repair;
	string query_file;
	for (auto &statement_sql : SqlUtils::SplitSQLStatements(program)) {
		Parser parser(options);
		parser.ParseQuery(statement_sql);
		if (parser.statements.empty()) {
			continue;
		}
		D_ASSERT(parser.statements.size() == 1);
		auto &statement = parser.statements[0];
		auto sql = statement_sql;
		StampRefreshStatement(context, options, view_name, timestamp, statement, sql);
		shared_ptr<SQLStatement> parsed = std::move(statement);
		if (StringUtil::StartsWith(statement_sql, NONFINITE_REPAIR_MARKER)) {
			auto repair = step;
			repair.statements = {std::move(parsed)};
			steps.push_back(std::move(step));
			step = repair;
			step.statements.clear();
			ProgramStep repair_if_needed;
			repair_if_needed.expand = [repair, needs_repair](ClientContext &) {
				return *needs_repair ? vector<ProgramStep> {repair} : vector<ProgramStep>();
			};
			steps.push_back(std::move(repair_if_needed));
			archived_repair = archived->statements.size();
		} else {
			step.statements.push_back(std::move(parsed));
		}
		query_file += sql + ";\n";
		if (archive_enabled) {
			archived->statements.push_back(std::move(sql));
		}
	}
	steps.push_back(std::move(step));
	auto files_path = SqlUtils::GetStringSetting(context, "openivm_files_path");
	if (!files_path.empty()) {
		SqlUtils::WriteFile(files_path + "/openivm_upsert_queries_" + view_name + ".sql", false, query_file);
	}
	if (!archive_enabled) {
		return steps;
	}
	// The archive write joins the caller's transaction: it commits with the refresh,
	// a failure aborts it, and a rollback leaves no archive row.
	ProgramStep archive;
	archive.expand = [archived, archived_repair, needs_repair, metadata_location,
	                  describe = steps.back().describe_error](ClientContext &client) {
		auto executed = *archived;
		if (archived_repair.IsValid() && !*needs_repair) {
			executed.statements.erase_at(archived_repair.GetIndex());
		}
		ProgramStep write;
		for (auto &statement : BuildCompiledSQLArchiveStatements(client, executed, CompiledProgramOutcome::COMMITTED,
		                                                         metadata_location.catalog, metadata_location.schema)) {
			write.sql += statement + ";\n";
		}
		write.describe_error = [describe](const string &error) {
			return describe("could not archive its compiled SQL: " + error);
		};
		return vector<ProgramStep> {std::move(write)};
	};
	steps.push_back(std::move(archive));
	OPENIVM_DEBUG_PRINT("[REFRESH] Compiled transaction-local program for %s at %s\n", view_name.c_str(),
	                    timestamp.c_str());
	return steps;
}

// Writes the profile and history of a finished refresh. They commit or roll back with it.
static ProgramStep RecordTransactionalRefresh(const shared_ptr<Connection> &session, const string &view_name,
                                              const shared_ptr<TransactionalRefreshRun> &run, bool executed) {
	ProgramStep record;
	record.expand = [session, view_name, run, executed](ClientContext &client) {
		auto location = RefreshMetadata::CurrentLocation(*session);
		auto has_table = [&](const char *table) {
			return bool(SqlUtils::TryGetTable(LakeTransaction::For(client, location.catalog), location.catalog,
			                                  location.schema, table));
		};
		ProgramStep step;
		if (executed) {
			if (!SeparateMetadata::TryGet(client)) {
				MetadataLocator::ConcurrentCommit(client, "concurrent_commit_after_data");
			}
			auto duration_ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() -
			                                                                         run->execution_start)
			                       .count();
			run->profiler.AddMeasuredStep("execute_refresh_sql", duration_ms,
			                              "statements=" + to_string(run->statement_count));
			if (!run->estimate.strategy_label.empty() && has_table(openivm::HISTORY_TABLE)) {
				auto method = ExecutedStrategy(client, run->estimate);
				for (auto &statement : RefreshMetadata::RefreshHistoryStatements(
				         location.Table(openivm::HISTORY_TABLE), view_name, method, run->estimate, duration_ms)) {
					step.sql += statement + ";\n";
				}
			}
		}
		run->profiler.AddTotal();
		if (has_table(openivm::PROFILE_TABLE)) {
			step.sql += run->profiler.TakeStatements(location.Table(openivm::PROFILE_TABLE));
		}
		return step.sql.empty() ? vector<ProgramStep>() : vector<ProgramStep> {std::move(step)};
	};
	return record;
}

static ProgramStep HookStep(const RefreshHook &hook, const RefreshTarget &target, const string &display_name) {
	ProgramStep step;
	step.sql = hook.sql;
	step.user_sql = true;
	step.describe_error = [mode = hook.mode, display_name](const string &error) {
		return mode + "-hook for '" + display_name + "' failed: " + error;
	};
	return step;
}

// The steps of one view, built when its turn comes: earlier views and hooks of the program may have changed the
// metadata and the deltas.
static vector<ProgramStep> ExpandTransactionalNode(ClientContext &context, const shared_ptr<Connection> &session,
                                                   const RefreshTarget &target, bool run_hook) {
	auto &metadata_con = *session;
	RefreshMetadata metadata(metadata_con, &context);
	ScopedDisabledOptimizers optimizers(context, openivm::REFRESH_DISABLED_OPTIMIZERS);
	vector<ProgramStep> steps;
	auto run = make_shared_ptr<TransactionalRefreshRun>(context, target);
	const auto hook = run_hook ? ReadRefreshHook(metadata_con, target.view_name) : RefreshHook();
	run->has_hook = hook.Exists();
	auto view_record = metadata.LoadView(target.view_name);
	const auto display_name = DisplayViewName(metadata, target.view_schema_name, target.view_name);
	if (view_record) {
		auto check_start = std::chrono::steady_clock::now();
		DeltaActivityResult activity;
		if (CanSkipTransactionalRefresh(context, metadata, metadata_con, target, *view_record, hook, activity)) {
			OPENIVM_DEBUG_PRINT("[REFRESH] No pending changes in the caller transaction for %s\n",
			                    target.view_name.c_str());
			run->profiler.AddStep("check_empty_delta", check_start, "no pending source changes");
			ProgramStep advance;
			for (auto &source : activity.ducklake_snapshot_advances) {
				advance.sql += RefreshMetadata::BuildDuckLakeRefreshMetadataSQL(
				    target.view_name, source.table_name, to_string(source.snapshot_id),
				    RefreshMetadata::CurrentLocation(metadata_con).Table(openivm::DELTA_TABLES_TABLE),
				    source.source_table_id < 0 ? "" : to_string(source.source_table_id));
			}
			steps.push_back(std::move(advance));
			steps.push_back(RecordTransactionalRefresh(session, target.view_name, run, false));
			return steps;
		}
		run->profiler.AddStep("check_empty_delta", check_start);
	}
	auto refresh = [&]() {
		ProgramStep step;
		step.expand = [session, target, run](ClientContext &client) {
			ScopedDisabledOptimizers optimizers(client, openivm::REFRESH_DISABLED_OPTIMIZERS);
			auto built = BuildTransactionalRefreshSteps(client, session, target, run);
			MetadataLocator::ConcurrentCommit(client, "concurrent_commit_before_data");
			run->execution_start = std::chrono::steady_clock::now();
			return built;
		};
		step.describe_error = DescribeRefreshError(session, target);
		steps.push_back(std::move(step));
		steps.push_back(RecordTransactionalRefresh(session, target.view_name, run, true));
	};
	if (hook.Is("before") || hook.Is("replace")) {
		steps.push_back(HookStep(hook, target, display_name));
	}
	if (!hook.Is("replace")) {
		refresh();
	}
	if (hook.Is("after")) {
		steps.push_back(HookStep(hook, target, display_name));
		if (view_record && OwesAfterHook(hook, *view_record)) {
			// Delivered: committed or rolled back together with what the hook wrote.
			ProgramStep delivered;
			delivered.sql = MarkAfterHookSQL(RefreshMetadata::CurrentLocation(metadata_con).Table(openivm::VIEWS_TABLE),
			                                 target.view_name, false);
			steps.push_back(std::move(delivered));
		}
	}
	return steps;
}

// Upgrades the views of a refresh that an older OpenIVM version could only recompute and this one may maintain
// incrementally. A hook can replace the refresh, so a view with one keeps its definition as it is.
static vector<ViewUpgrade> PlanViewUpgrades(ClientContext &context, Connection &con,
                                            const vector<RefreshTarget> &nodes) {
	vector<ViewUpgrade> upgrades;
	auto location = RefreshMetadata::CurrentLocation(con);
	auto version = OpenivmExtension().Version();
	if (!location.IsNative() || version.empty() ||
	    StringUtil::CIEquals(SqlUtils::GetStringSetting(context, "openivm_refresh_mode"), "full")) {
		return upgrades;
	}
	// A registry from before classification versions has no such column: there is nothing to upgrade from.
	auto stored =
	    ReadMetadata(con, MetadataRead {openivm::VIEWS_TABLE, {"view_name", "type", "classification_version"}, {}});
	if (stored.error.HasError() && stored.error.Type() != ExceptionType::BINDER &&
	    stored.error.Type() != ExceptionType::CATALOG) {
		stored.error.Throw("Could not read the materialized views to upgrade: ");
	}
	unordered_set<string> selected;
	for (auto &node : nodes) {
		selected.insert(node.view_name);
	}
	unordered_set<string> outdated;
	for (auto &row : stored.rows) {
		if (selected.count(row[0].ToString()) && !row[1].IsNull() &&
		    row[1].GetValue<int64_t>() == static_cast<int64_t>(RefreshType::FULL_REFRESH) && !row[2].IsNull() &&
		    row[2].ToString() != version) {
			outdated.insert(row[0].ToString());
		}
	}
	if (outdated.empty()) {
		return upgrades;
	}
	auto hooks = ReadRefreshHooks(con, outdated);
	for (auto &node : nodes) {
		if (!outdated.count(node.view_name) || hooks[node.view_name].Exists()) {
			continue;
		}
		RefreshMetadata metadata(con);
		auto upgrade =
		    PlanViewUpgrade(context, metadata, location, node.view_name, node.view_catalog_name, node.view_schema_name);
		if (upgrade) {
			upgrades.push_back(std::move(*upgrade));
		}
	}
	return upgrades;
}

// The step that upgrades a view as part of the refresh. An upgrade can fail halfway, which would end the refresh, and
// the refresh does not depend on it. So it is tried first, before the program writes, and undone. The mutation gate is
// held from here on and no hook runs before the step, so the step finds the same definition and sources.
static ProgramStep UpgradeViewStep(ClientContext &context, const MetadataLocation &location, ViewUpgrade upgrade) {
	RunViewUpgrade(context, upgrade, /*keep=*/false);
	ProgramStep step;
	if (upgrade.failure.HasError()) {
		WarnFailedUpgrade(upgrade);
		step.sql = RecordViewVersionSQL(location, upgrade.view_name);
		return step;
	}
	step.statements = {upgrade.statement};
	step.collation = upgrade.collation;
	step.time_zone = upgrade.time_zone;
	step.search_path = upgrade.search_path;
	step.disabled_optimizers = openivm::REFRESH_DISABLED_OPTIMIZERS;
	step.describe_error = [target = upgrade.target](const string &error) {
		return "Could not reclassify materialized view " + target + ": " + error;
	};
	return step;
}

// Refreshes in more than one transaction, on other connections. Every such refresh goes through here, so none commits
// apart from a transaction that can still roll back.
static TransactionProgram RefreshStaged(ClientContext &context, Connection &metadata_con,
                                        const vector<RefreshTarget> &nodes, const vector<Value> &arguments,
                                        bool pipeline, const string &reason) {
	if (!OwnsTransaction(context)) {
		throw NotImplementedException("This refresh cannot run inside an explicit transaction or a refresh hook: %s, "
		                              "so it commits in several transactions. Run it in autocommit mode",
		                              reason);
	}
	OPENIVM_DEBUG_PRINT("[REFRESH] Staged refresh: %s\n", reason.c_str());
	ForEachLocation(metadata_con, nodes, [&](const MetadataLocation &location, const vector<RefreshTarget> &views) {
		for (auto &upgrade : PlanViewUpgrades(context, metadata_con, views)) {
			RunViewUpgrade(context, upgrade, /*keep=*/true);
			if (upgrade.failure.HasError()) {
				HelperConnection con(context);
				SqlUtils::QueryOrThrow(con, RecordViewVersionSQL(location, upgrade.view_name),
				                       "Could not record the reclassification attempt for %s: %s", upgrade.target);
				WarnFailedUpgrade(upgrade);
			}
		}
	});
	RefreshViewsLocked(context, arguments, pipeline);
	return TransactionProgram();
}

static TransactionProgram CompileTransactionalRefresh(ClientContext &context, const vector<Value> &arguments,
                                                      bool pipeline, bool cascade, bool run_hook) {
	// First, because a transaction takes a database's snapshot when it first touches it: in autocommit, waiting for
	// another refresh here still leaves this one a snapshot that includes it. Retain only the database-wide mutation
	// gate: a cross-system refresh delegates to a helper that acquires its own, non-recursive view lock.
	TransactionalMVLockState::Get(context).AcquireMutationLock();
	// Shared with the steps that compile a view when its turn comes.
	shared_ptr<Connection> session = make_shared_ptr<HelperConnection>(context);
	RefreshMetadata::ReadThroughTransaction(context, *session);
	auto &metadata_con = *session;
	SqlUtils::CopyDefaultCollation(context, *metadata_con.context);
	RefreshMetadata::UseCatalog(
	    context, metadata_con,
	    !pipeline && arguments.size() >= 3
	        ? StringValue::Get(arguments[0])
	        : ClientData::Get(context).catalog_search_path->GetDefault().GetCatalog().GetIdentifierName());

	auto target = ParseRefreshTarget(context, metadata_con, arguments, pipeline);
	const string requested_view_name = target.view_name;
	if (!pipeline && arguments.size() > 1) {
		RefreshMetadata names(metadata_con);
		target.view_name = names.FindViewKey(target.view_catalog_name, target.view_schema_name,
		                                     names.GetViewSQLName(target.view_name));
	}
	RefreshMetadata names_for_error(metadata_con);
	if (target.view_name.empty() || names_for_error.GetViewQuery(target.view_name).empty()) {
		const string &missing_name = target.view_name.empty() ? requested_view_name : target.view_name;
		throw CatalogException("Materialized view '%s' does not exist",
		                       DisplayViewName(names_for_error, target.view_schema_name, missing_name));
	}

	target.location = RefreshMetadata::CurrentLocation(metadata_con);
	target.cross_system = MetadataLocator::SpansDatabases(target.location, target.view_catalog_name);
	{
		// The staged cross-catalog path below commits outside the caller's transaction.
		// With an explicitly placed metadata catalog that would silently break atomicity.
		HelperConnection location_con(context);
		auto location = MetadataLocator::Resolve(context, location_con, target.view_catalog_name);
		MetadataLocator::RejectExplicitTransaction(context, location, target.view_catalog_name,
		                                           pipeline ? "PRAGMA refresh_pipeline" : "PRAGMA refresh");
	}
	ScopedDisabledOptimizers refresh_optimizers(context, openivm::REFRESH_DISABLED_OPTIMIZERS);
	RefreshMetadata metadata(metadata_con);
	auto nodes =
	    cascade ? RefreshOrder(context, metadata_con, arguments, pipeline, target) : vector<RefreshTarget> {target};
	auto separate = SeparateMetadata::TryGet(context);
	unordered_set<string> seen;
	string staged;
	for (auto &node : nodes) {
		seen.insert(node.view_name);
		auto name = [&](const RefreshTarget &view) {
			RefreshMetadata::UseLocation(metadata_con, view.location);
			auto result =
			    "materialized view '" + DisplayViewName(metadata, view.view_schema_name, view.view_name) + "'";
			RefreshMetadata::UseLocation(metadata_con, target.location);
			return result;
		};
		// Before the first view changes, because a staged refresh commits each view when it is done.
		auto read_only = MetadataLocator::ReadOnlyDatabase(context, {node.view_catalog_name, node.location.catalog});
		if (!read_only.empty()) {
			throw InvalidInputException("Cannot refresh %s: database '%s' is attached read-only. Reattach it "
			                            "read-write. With openivm_cascade_refresh = 'off', a refresh includes only the "
			                            "views it names",
			                            name(node), read_only);
		}
		if (!node.location.Matches(target.location)) {
			// openivm_metadata_catalog says that one location has all metadata, and the refresh of a view looks there.
			MetadataLocator::ValidateExclusive(metadata_con, target.location);
		}
		if (!staged.empty() || separate) {
			continue;
		}
		// DuckDB cannot write two databases in one transaction.
		if (node.cross_system) {
			staged = name(node) + " is in another database than its OpenIVM metadata";
		} else if (!node.location.Matches(nodes[0].location)) {
			staged = name(node) + " is in another database than " + name(nodes[0]);
		}
	}
	if (!staged.empty()) {
		return RefreshStaged(context, metadata_con, nodes, arguments, pipeline, staged);
	}
	// The views that no hook precedes. A hook can replace or drop a later view or change its sources, after which the
	// planned upgrade would put back an old definition. Such a view is upgraded when a refresh reaches it first.
	vector<RefreshTarget> upgradable;
	if (OwnsTransaction(context)) {
		// Elsewhere such a hook stays in the caller's transaction, where DuckDB refuses the second database.
		auto hooks = ReadRefreshHooks(metadata_con, seen);
		bool after_hook = false;
		SessionChanges changes;
		SkippedNodes skipped(context, metadata_con, nodes, hooks);
		for (idx_t i = 0; i < nodes.size(); i++) {
			auto &node = nodes[i];
			auto &hook = hooks[node.view_name];
			after_hook |= hook.Exists();
			if (!after_hook) {
				upgradable.push_back(node);
			}
			if (!run_hook || !hook.Exists()) {
				continue;
			}
			auto preview = PreviewHook(context, hook.sql, node.view_catalog_name, changes);
			skipped.AddHook(i, preview);
			if ((!preview.writes_other_database && preview.changes == changes) || skipped.Contains(i)) {
				continue;
			}
			if (preview.writes_other_database) {
				return RefreshStaged(context, metadata_con, nodes, arguments, pipeline,
				                     "a refresh hook writes to another database");
			}
			changes = preview.changes;
		}
	}

	TransactionProgram program;
	unordered_map<string, ProgramStep> upgrades;
	if (OwnsTransaction(context) && !separate) {
		// The trial of an upgrade cannot see what an enclosing transaction changed.
		auto location = RefreshMetadata::CurrentLocation(metadata_con);
		for (auto &upgrade : PlanViewUpgrades(context, metadata_con, upgradable)) {
			auto view_name = upgrade.view_name;
			upgrades[view_name] = UpgradeViewStep(context, location, std::move(upgrade));
		}
	}
	for (auto &node : nodes) {
		auto upgrade = upgrades.find(node.view_name);
		if (upgrade != upgrades.end()) {
			program.steps.push_back(std::move(upgrade->second));
		}
		ProgramStep step;
		step.expand = [session, node, run_hook](ClientContext &client) {
			return ExpandTransactionalNode(client, session, node, run_hook);
		};
		step.describe_error = DescribeRefreshError(session, node);
		program.steps.push_back(std::move(step));
	}
	if (separate) {
		ProgramStep prepare;
		prepare.expand = [separate](ClientContext &client) {
			separate->Prepare(client);
			return vector<ProgramStep>();
		};
		prepare.describe_error = DescribeRefreshError(session, target);
		program.steps.push_back(std::move(prepare));
	}
	return program;
}

static void ValidateRefreshArguments(const vector<Value> &arguments, bool pipeline) {
	if (pipeline) {
		PipelineTargets(arguments);
		return;
	}
	SqlUtils::RequireNonNullArguments(arguments, "refresh");
	if (arguments.size() != 1 && arguments.size() != 3 && arguments.size() != 5) {
		throw InvalidInputException("OpenIVM refresh received an unsupported argument list");
	}
}

static string RefreshQuery(ClientContext &context, const FunctionParameters &parameters, bool pipeline) {
	ValidateRefreshArguments(parameters.values, pipeline);
	if (OwnsTransaction(context)) {
		// Moving metadata into a lake, or to a newly configured openivm_metadata_schema, commits. So it comes before
		// the refresh takes its snapshot. It waits for other changes only when there is something to move.
		HelperConnection con(context);
		auto target = ParseRefreshTarget(context, con, parameters.values, pipeline);
		RefreshMetadata::PrepareMetadataSchema(context, target.view_catalog_name, false);
	}
	// One statement, so the refresh compiles and runs in the caller's transaction with nothing prepared before it.
	// The arguments are plain constants: a list would bind list_value, and looking that up opens the default database's
	// snapshot before the refresh holds the mutation gate.
	string call = "SELECT * FROM system.main." + string(EXECUTE_REFRESH_FUNCTION) + "(" + (pipeline ? "true" : "false");
	for (auto &argument : parameters.values) {
		call += ", " + argument.ToSQLString();
	}
	return call + ")";
}

string TransactionalRefreshQuery(ClientContext &context, const FunctionParameters &parameters) {
	return RefreshQuery(context, parameters, false);
}

string RefreshPipelineQuery(ClientContext &context, const FunctionParameters &parameters) {
	return RefreshQuery(context, parameters, true);
}

static unique_ptr<LogicalOperator> BindExecuteRefresh(ClientContext &context, TableFunctionBindInput &input,
                                                      TableIndex bind_index, vector<Identifier> &return_names) {
	SqlUtils::RequireNonNullArguments(input.inputs, EXECUTE_REFRESH_FUNCTION);
	auto pipeline = BooleanValue::Get(input.inputs[0]);
	vector<Value> arguments(input.inputs.begin() + 1, input.inputs.end());
	ValidateRefreshArguments(arguments, pipeline);
	return_names.emplace_back("Success");
	auto enabled = [&](const char *option) {
		auto entry = input.named_parameters.find(option);
		return entry == input.named_parameters.end() || BooleanValue::Get(entry->second);
	};
	const bool cascade = enabled("cascade"), hook = enabled("hook");
	return BindTransactionProgram(*input.binder, bind_index, [=](ClientContext &client) {
		return CompileTransactionalRefresh(client, arguments, pipeline, cascade, hook);
	});
}

TableFunction ExecuteRefreshFunction() {
	TableFunction function(EXECUTE_REFRESH_FUNCTION, {LogicalType::BOOLEAN}, nullptr);
	function.GetSignature()
	    .AddArgs("arguments", LogicalType::VARCHAR)
	    .AddKeywordOnly("cascade", LogicalType::BOOLEAN, Value::BOOLEAN(true))
	    .AddKeywordOnly("hook", LogicalType::BOOLEAN, Value::BOOLEAN(true));
	function.bind_operator = BindExecuteRefresh;
	return function;
}

} // namespace duckdb
