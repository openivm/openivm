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
#include "core/published_view.hpp"
#include "rules/column_hider.hpp"
#include "core/refresh_locks.hpp"
#include "core/sql_utils.hpp"
#include "core/transaction_program.hpp"
#include "core/scoped_optimizer_settings.hpp"
#include "duckdb/main/client_data.hpp"
#include "upsert/refresh_compiler.hpp"
#include "upsert/refresh_cost_model.hpp"
#include "upsert/refresh_internal.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/enums/catalog_type.hpp"
#include "duckdb/common/printer.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/prepared_statement.hpp"
#include "duckdb/main/query_result.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parser/query_node/insert_query_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_error_context.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/parser/statement/extension_statement.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include <chrono>

namespace duckdb {

static bool TrySkipEmptyRefresh(ClientContext &context, RefreshMetadata &metadata, Connection &con,
                                const RefreshTarget &target, DeltaActivityResult *active_activity,
                                const optional<string> &full_refresh_plan = {});

// User-facing "schema.name" for error messages; view_key is the internal storage key.
static string DisplayViewName(RefreshMetadata &metadata, const string &view_schema_name, const string &view_key) {
	return (view_schema_name.empty() ? string("main") : view_schema_name) + "." + metadata.GetViewSQLName(view_key);
}

// Refuses a child refresh while a snapshot-published source view has an interrupted refresh: its maintenance
// history runs past its pin, and consuming it would skip changes the parent's recovery does not repeat. The state is
// read as committed, so an explicit-transaction caller program, whose snapshot may predate it, is refused.
// `views_table` is the child's registry; a source view registers with its own catalog, possibly another registry.
static void RequireRecoveredSnapshotSources(ClientContext &context, Connection &con, const RefreshTarget &target,
                                            const RefreshMetadata::ViewRecord &record, const string &views_table,
                                            const string &display_name, bool caller_program = false) {
	for (auto &source : record.deltas) {
		auto table = source.find("table_name");
		if (table == source.end() || table->second.IsNull() ||
		    !StringUtil::StartsWith(table->second.ToString(), openivm::DATA_TABLE_PREFIX)) {
			continue;
		}
		auto parent = table->second.ToString().substr(strlen(openivm::DATA_TABLE_PREFIX));
		auto location = ResolveDuckLakeSourceLocation(con, target, table->second.ToString());
		if (!IsPinnedPublication(*con.context, location.catalog_name, location.schema_name, parent)) {
			continue;
		}
		auto parent_name = RefreshMetadata::KeyDisplayName(parent);
		// A native child refreshed on a helper connection would commit its hooks outside the caller's transaction.
		if (!context.transaction.IsAutoCommit() &&
		    (caller_program || !RefreshMetadata(con).IsDuckLakeCatalog(target.view_catalog_name))) {
			throw NotImplementedException("Refreshing materialized view '%s' over the snapshot-published materialized "
			                              "view '%s' is not supported inside an explicit transaction",
			                              display_name, parent_name);
		}
		auto catalog = source.find("source_catalog");
		const bool same_registry = catalog == source.end() || catalog->second.IsNull() ||
		                           StringUtil::CIEquals(catalog->second.ToString(), target.view_catalog_name);
		auto parent_views_table =
		    same_registry
		        ? views_table
		        : MetadataLocator::Resolve(context, con, catalog->second.ToString()).Table(openivm::VIEWS_TABLE);
		auto state = SqlUtils::QueryOrThrow(con,
		                                    "SELECT 1 FROM " + parent_views_table + " WHERE " +
		                                        RefreshMetadata::ViewKeyPredicate(parent) + " AND refresh_in_progress",
		                                    "Could not read the refresh state of the source of '%s': %s", display_name);
		if (state->RowCount() != 0) {
			throw CatalogException("Cannot refresh materialized view '%s': its source materialized view '%s' has an "
			                       "interrupted refresh. Refresh '%s' first",
			                       display_name, parent_name, parent_name);
		}
	}
}

// Another client committed a DuckLake source change while a refresh attempt read it. The
// attempt left nothing a retry cannot repair: native data rolled back, and DuckLake data
// committed without watermarks keeps the view marked for recomputation.
class ConcurrentSourceChangeException : public Exception {
public:
	explicit ConcurrentSourceChangeException(const string &message) : Exception(ExceptionType::TRANSACTION, message) {
	}
};

// Refresh attempts per PRAGMA while DuckLake sources keep changing underneath them.
static constexpr idx_t MAX_CONCURRENT_SOURCE_ATTEMPTS = 3;

// The DuckLake snapshot of every attached DuckLake catalog, taken before a refresh attempt
// compiles. Every DuckLake read of the attempt sees that snapshot or a later one. When no
// source table changed after it, all those reads saw the pinned state, so the pinned
// snapshot (or a later one with the same source state) is the watermark to store. Commits of
// the refresh itself (MV data, its delta and aux tables) are excluded by checking source
// tables only.
struct DuckLakeSourcePins {
	struct Source {
		DuckLakeSourceLocation loc;
		// The table id the source name denoted at the pinned snapshot; -1 if unknown.
		int64_t table_id = -1;
	};
	unordered_map<string, int64_t> snapshots;
	vector<Source> sources;
};

static DuckLakeSourcePins PinDuckLakeSources(Connection &con, RefreshMetadata &metadata, const RefreshTarget &target) {
	const auto &view_name = target.view_name;
	DuckLakeSourcePins pins;
	for (auto &delta_table : metadata.GetDeltaTables(view_name)) {
		if (!metadata.IsDuckLakeTable(view_name, delta_table)) {
			continue;
		}
		DuckLakeSourcePins::Source source;
		source.loc = ResolveDuckLakeSourceLocation(con, target, delta_table);
		pins.sources.push_back(std::move(source));
	}
	if (pins.sources.empty()) {
		return pins;
	}
	// Watermark placeholders may name any attached DuckLake catalog, so pin all of them.
	for (auto &catalog : MetadataLocator::AttachedCatalogs(*con.context->db, "ducklake")) {
		pins.snapshots[catalog.name] = metadata.GetCurrentDuckLakeSnapshot(catalog.name);
	}
	// Resolved after the snapshots, so a drop or recreate after the pin shows up as a change.
	for (auto &source : pins.sources) {
		auto snapshot = pins.snapshots.find(source.loc.catalog_name);
		if (snapshot != pins.snapshots.end()) {
			source.table_id = metadata.GetDuckLakeTableIdAt(source.loc.catalog_name, source.loc.schema_name,
			                                                source.loc.table_name, snapshot->second);
		}
	}
	OPENIVM_DEBUG_PRINT("[REFRESH] Pinned %zu DuckLake catalogs for %zu sources of %s\n", pins.snapshots.size(),
	                    pins.sources.size(), view_name.c_str());
	return pins;
}

// Throws ConcurrentSourceChangeException unless every DuckLake source is unchanged since
// its pinned snapshot. A source that cannot be verified counts as changed. Returns, per
// source catalog, the snapshot through which the sources were checked: no source changed
// between the pin and it, so it is as valid a watermark as the pin, and it skips the
// refresh's own commits to its backing, delta and aux tables.
static unordered_map<string, int64_t> RequireUnchangedSources(ClientContext &context, const DuckLakeSourcePins &pins,
                                                              const string &display_name) {
	HelperConnection con(context);
	RefreshMetadata metadata(con);
	unordered_map<string, int64_t> current;
	for (auto &source : pins.sources) {
		auto &loc = source.loc;
		auto pinned = pins.snapshots.find(loc.catalog_name);
		bool verified = pinned != pins.snapshots.end() && pinned->second >= 0;
		bool changed = false;
		if (verified) {
			auto now = current.find(loc.catalog_name);
			if (now == current.end()) {
				now = current.emplace(loc.catalog_name, metadata.GetCurrentDuckLakeSnapshot(loc.catalog_name)).first;
			}
			auto activity = ProbeDuckLakeTableChanges(con, loc, source.table_id, pinned->second, now->second);
			verified = activity.ok;
			changed = activity.has_changes;
		}
		if (!verified || changed) {
			string name = loc.catalog_name + "." + loc.schema_name + "." + loc.table_name;
			OPENIVM_DEBUG_PRINT("[REFRESH] %s changed or unverifiable during refresh of %s\n", name.c_str(),
			                    display_name.c_str());
			string problem = verified ? "' changed" : "' could not be checked for changes";
			string message = "DuckLake source table '" + name + problem + " while refreshing '" + display_name + "'";
			throw ConcurrentSourceChangeException(message);
		}
	}
	return current;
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

// Test-only: at `point` of the first attempt, commit openivm_test_concurrent_sql from another
// connection, as a concurrent client would.
static void InjectConcurrentCommit(ClientContext &context, const string &point, idx_t attempt) {
	if (attempt == 0) {
		MetadataLocator::ConcurrentCommit(context, point);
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

// The same for a staged program. Its transient change rows are temporary or inline, and also carry the timestamp.
static string StampRefreshProgram(Connection &con, const string &program, const string &view_name,
                                  const string &timestamp) {
	string result;
	con.context->RunFunctionInTransaction([&]() {
		ParserOptions options = SqlUtils::BuiltinParserOptions(*con.context);
		options.extensions = nullptr;
		for (auto &sql : SqlUtils::SplitSQLStatements(program)) {
			Parser parser(options);
			parser.ParseQuery(sql);
			if (parser.statements.empty()) {
				continue;
			}
			D_ASSERT(parser.statements.size() == 1);
			StampRefreshStatement(*con.context, options, view_name, timestamp, parser.statements[0], sql);
			if (sql.find("openivm_inline_delta") != string::npos ||
			    sql.find("openivm_refresh_delta_" + view_name) != string::npos) {
				sql = SqlUtils::ReplaceAllOccurrences(sql, openivm::UTC_NOW_SQL, timestamp);
			}
			result += sql + "\n;\n";
		}
	});
	return result;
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

static void CopySettings(ClientContext &context, Connection &con) {
	con.context->config.user_settings = context.config.user_settings;
	LakeTransaction::Identify(*con.context);
}

// Runs the upgrade in a transaction of its own and keeps or undoes it. An error that is not about the upgrade is
// thrown; any other one is recorded in `failure`.
static void RunViewUpgrade(ClientContext &context, ViewUpgrade &upgrade, bool keep) {
	if (upgrade.failure.HasError()) {
		return;
	}
	HelperConnection replacement(context);
	CopySettings(context, replacement);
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
	// Native replacement rolls back. A staged replacement can commit writes during publication.
	const auto type = upgrade.failure.Type();
	if (ReclassificationState::Get(*replacement.context).publication_started) {
		upgrade.failure.Throw("Could not reclassify " + upgrade.target +
		                      " after DuckLake replacement publication started: ");
	}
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
// Without a connection it binds in the caller's transaction, which must be running a refresh program.
static string ReadFullRefreshPlanSignature(ClientContext &context, optional_ptr<Connection> con,
                                           RefreshMetadata &metadata, const string &view_name,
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
	// Read before the transaction function: a value the view's record does not hold (a column an older
	// registry lacks) is read with a query on `con`, whose context the function holds locked.
	const auto query = metadata.GetViewQuery(view_name);
	const bool pinned_timezone = !metadata.GetCreationTimeZone(view_name).IsNull();
	if (!con) {
		return FullRefreshPlanSignature(context, query, tracked_sources, pinned_timezone);
	}
	string signature;
	con->context->RunFunctionInTransaction(
	    [&]() { signature = FullRefreshPlanSignature(*con->context, query, tracked_sources, pinned_timezone); });
	return signature;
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

// Generate and execute refresh SQL for a single view while the caller owns the mutation gate.
// When openivm_adaptive_refresh is on, also computes a cost estimate before execution
// and records execution history for the learned cost model.
static void RefreshViewAttempt(ClientContext &context, const RefreshTarget &target, bool skip_empty_refresh,
                               const string &after_hook, idx_t attempt, bool allow_plan_proof) {
	const auto &view_catalog_name = target.view_catalog_name;
	const auto &view_schema_name = target.view_schema_name;
	const auto &vn = target.view_name;
	const bool cross_system = target.cross_system;
	MVProfiler profiler(context, "total_refresh", vn, view_catalog_name);
	profiler.AddMeasuredStep("acquire_locks", 0, "database mutation gate pre-acquired");
	HelperConnection probe_con(context);
	auto metadata_location = RefreshMetadata::UseCatalog(context, probe_con, view_catalog_name);
	RefreshMetadata probe_meta(probe_con);
	if (metadata_location.read_only) {
		MetadataLocator::RequireWritable(
		    metadata_location, "refresh materialized view '" + DisplayViewName(probe_meta, view_schema_name, vn) + "'");
	}
	// Metadata stored outside the MV's database cannot commit with its data. The split
	// protocol commits (1) the interruption marker, (2) the MV data, (3) the watermarks
	// with the marker cleared. A failure at any point leaves the marker set, so the next
	// refresh recomputes the view instead of losing or re-applying changes.
	bool split_protocol = cross_system && metadata_location.explicit_placement;
	bool split_native = split_protocol && probe_meta.IsNativeCatalog(view_catalog_name);
	// Remote metadata can be shared by several clients; only the lease holder refreshes.
	RefreshLease lease(context, metadata_location, vn);
	// Every later metadata read of this attempt, including SQL generation, is served from one read.
	// It follows the lease: until then another client sharing remote metadata may refresh or replace
	// the view. The lease is re-entrant, so it nests under the one RefreshNodeWithHooks holds.
	auto view_record = probe_meta.LoadView(vn);
	// Served from the record rather than another metadata read.
	const string display_name = DisplayViewName(probe_meta, view_schema_name, vn);
	// Before anything reads source deltas, including the empty-delta shortcut below.
	auto source_pins = PinDuckLakeSources(probe_con, probe_meta, target);
	// After the pin: a source view marks its refresh before it commits maintenance changes, so every such commit
	// the pin includes is visible here. One made after the pin fails the source check, and the retry reads the marker.
	if (view_record) {
		RequireRecoveredSnapshotSources(context, probe_con, target, *view_record,
		                                metadata_location.Table(openivm::VIEWS_TABLE), display_name);
	}
	bool was_interrupted = false;
	int64_t refresh_epoch = 0;
	if (split_protocol) {
		auto state = probe_con.Query(
		    "SELECT refresh_in_progress" + string(lease.Active() ? ", COALESCE(refresh_epoch, 0)" : "") + " FROM " +
		    metadata_location.Table(openivm::VIEWS_TABLE) + " WHERE " + RefreshMetadata::ViewKeyPredicate(vn));
		if (state->HasError() || state->RowCount() != 1) {
			throw CatalogException("Could not read refresh state of '%s': %s", display_name,
			                       state->HasError() ? state->GetError() : string("view is not registered"));
		}
		was_interrupted =
		    !state->Collection().GetValue(0, 0).IsNull() && state->Collection().GetValue(0, 0).GetValue<bool>();
		if (lease.Active()) {
			refresh_epoch = state->Collection().GetValue(1, 0).GetValue<int64_t>();
		}
		OPENIVM_DEBUG_PRINT("[REFRESH] Split metadata protocol for %s (native data=%d, interrupted=%d)\n", vn.c_str(),
		                    split_native, was_interrupted);
	}
	if (!split_protocol && cross_system && view_record) {
		// Every cross-system recompute journals the marker, also with default metadata placement.
		auto marker = view_record->view.find("refresh_in_progress");
		was_interrupted =
		    marker != view_record->view.end() && !marker->second.IsNull() && marker->second.GetValue<bool>();
	}
	DeltaActivityResult delta_activity;
	DeltaActivityResult *precomputed_delta_activity = nullptr;
	Value previous_plan;
	optional<string> skippable_plan;
	if (allow_plan_proof && !cross_system && view_record) {
		previous_plan = probe_meta.GetFullRefreshPlan(vn);
		skippable_plan = ReadSkippablePlan(probe_meta, *view_record);
	}
	// An interrupted view must recompute even without pending deltas, or its marker stays set.
	if (skip_empty_refresh && !was_interrupted) {
		auto delta_check_start = std::chrono::steady_clock::now();
		// The shortcut advances DuckLake watermarks, which only the lease holder may do.
		lease.Require(display_name);
		if (TrySkipEmptyRefresh(context, probe_meta, probe_con, target, &delta_activity, skippable_plan)) {
			profiler.AddStep("check_empty_delta", delta_check_start, "no pending source changes");
			profiler.AddTotal();
			profiler.Flush();
			return;
		}
		profiler.AddStep("check_empty_delta", delta_check_start);
		if (!delta_activity.active_delta_table_names.empty() || delta_activity.requires_full_refresh) {
			precomputed_delta_activity = &delta_activity;
		}
	}
	const bool archive_enabled = CompiledSQLArchiveEnabled(context);
	CompiledProgram archived;
	if (archive_enabled) {
		archived.view_name = vn;
		auto archived_location = probe_meta.GetStoredViewLocation(vn, view_catalog_name, view_schema_name);
		archived.view_catalog = archived_location.catalog_name;
		archived.view_schema = archived_location.schema_name;
		archived.view_sql_name = probe_meta.GetViewSQLName(vn);
		archived.operation = "refresh";
		archived.compilation_id = profiler.RefreshId();
	}
	// Which archive outcome a failure implies. Native refreshes archive inside their
	// transaction; cross-catalog refreshes archive after their last commit.
	bool execution_started = false;
	bool effects_may_be_committed = false;
	// Whether MV data may have committed: a data statement ran outside a transaction or a
	// data COMMIT was attempted. Until then a failure rolls the data back completely, so the
	// split protocol can retract its interruption marker.
	bool data_may_be_committed = false;
	bool archive_handled = false;
	// Track whether we're inside an open exec_con transaction so any exception path can
	// rollback cleanly. Without explicit rollback, a throw mid-transaction relies on the
	// Connection destructor, which can leak uncommitted writes into the WAL under some
	// failure modes (e.g. rebinding errors thrown by Query itself, not reported as
	// HasError()). Rollback-then-throw keeps the WAL clean and leaves the DB valid.
	HelperConnection exec_con(context);
	SqlUtils::CopyTimeZone(context, *exec_con.context);
	SqlUtils::CopyExpressionDepth(context, *exec_con.context);
	// The program runs under the view's creation-time collation and TimeZone; GenerateRefreshSQL plans under them too.
	ScopedDefaultCollation creation_collation(*exec_con.context, probe_meta.GetRefreshCollation(vn, context));
	ScopedTimeZone creation_timezone(*exec_con.context, probe_meta.GetCreationTimeZone(vn));
	RefreshMetadata::UseCatalog(context, exec_con, view_catalog_name);
	ScopedViewSearchPath search_path(*exec_con.context, probe_meta.GetCreationSearchPath(vn));
	bool tx_open = false;
	// Failing to roll back is benign (the Connection destructor still cleans up); never mask the original error.
	auto rollback_open_transaction = [&]() {
		if (tx_open) {
			try {
				exec_con.Rollback();
			} catch (...) {
			}
			tx_open = false;
		}
	};
	bool intent_recorded = false;
	// Metadata statements of the split protocol run in one fenced metadata transaction.
	// Returns the error, or an empty string once committed.
	auto run_metadata = [&](const string &statements) -> string {
		HelperConnection meta_con(context);
		if (!split_protocol) {
			auto result = meta_con.Query(statements);
			return result->HasError() ? result->GetError() : string();
		}
		// This client's heartbeat would conflict with the fence on the same lease row and
		// spuriously fail one of them; hold it back until this transaction ends.
		auto renewal_pause = lease.PauseRenewal();
		meta_con.BeginTransaction();
		// The fence writes the lease row first, so a takeover that commits before this
		// transaction makes it fail instead of letting stale watermarks commit.
		auto error = lease.Fence(meta_con);
		if (error.empty()) {
			auto result = meta_con.Query(statements);
			if (result->HasError()) {
				error = result->GetError();
			}
		}
		if (!error.empty()) {
			meta_con.Query("ROLLBACK");
			return error;
		}
		auto committed = meta_con.Query("COMMIT");
		return committed->HasError() ? committed->GetError() : string();
	};
	try {
		bool adaptive_refresh = SqlUtils::GetBoolSetting(context, "openivm_adaptive_refresh", false);
		RefreshCostEstimate cost_estimate = {};

		// For cross_system (DuckLake or separately stored metadata) MVs, split the refresh SQL
		// into data ops (MV catalog) and metadata ops to avoid the cross-catalog write error.
		string meta_pre_sql, meta_post_sql;
		// A DuckLake data transaction makes backing rows, publication and downstream deltas
		// visible together. The native metadata intent and watermark still commit separately.
		bool has_downstream = cross_system && !split_native && !split_protocol && probe_meta.HasDownstreamViews(vn);
		bool standalone_ducklake = cross_system && !split_native && !split_protocol && !has_downstream &&
		                           probe_meta.IsDuckLakeCatalog(view_catalog_name);
		bool atomic_ducklake_data =
		    cross_system && !split_native && (split_protocol || has_downstream || standalone_ducklake);
		// Source-delta cleanup outside the database the data transaction writes (or, for native
		// data, outside the metadata catalog) is collected instead of inlined: one transaction
		// cannot write two databases. Every data step that runs in a transaction collects it.
		vector<string> deferred_cleanup;
		bool collect_cleanup = !cross_system || split_native || atomic_ducklake_data;
		RefreshCompileProfile compile_profile;
		ProjectionDeleteRetryPlan delete_retry_plan;
		bool disable_row_group_pruner = false;
		auto generate_start = std::chrono::steady_clock::now();
		string sql =
		    GenerateRefreshSQL(context, target, cross_system ? &meta_pre_sql : nullptr,
		                       cross_system ? &meta_post_sql : nullptr, profiler.Enabled() ? &compile_profile : nullptr,
		                       precomputed_delta_activity, adaptive_refresh ? &cost_estimate : nullptr,
		                       /*facts=*/nullptr, /*metadata_connection=*/nullptr, &delete_retry_plan,
		                       /*write_query_file=*/true, collect_cleanup ? &deferred_cleanup : nullptr, view_record,
		                       /*guard_nonfinite_repair=*/true, &disable_row_group_pruner);
		const auto refresh_time = probe_meta.NextRefreshTimestamp(context, vn);
		const auto refresh_timestamp = Value::TIMESTAMP(refresh_time).ToSQLString() + "::TIMESTAMP";
		sql = StampRefreshProgram(exec_con, sql, vn, refresh_timestamp);
		delete_retry_plan.fallback_program =
		    StampRefreshProgram(exec_con, delete_retry_plan.fallback_program, vn, refresh_timestamp);
		meta_post_sql = SqlUtils::ReplaceAllOccurrences(meta_post_sql, openivm::UTC_NOW_SQL, refresh_timestamp);
		// The ranked rowid program is compiled with the primary one, before refresh_in_progress is set.
		// It only runs when DuckLake reports that the exhaustive tuple delete removed more rows than the
		// negative delta requested, and defers the same cleanup, so it never writes outside the data
		// catalog either.
		string &fallback_sql = delete_retry_plan.fallback_program;
		vector<string> fallback_deferred_cleanup = deferred_cleanup;
		// The archived program is exactly what this refresh executes, in order: after a
		// delete retry, the fallback that replaced the rolled-back attempt, and for
		// DuckLake the snapshot publication between the data and watermark statements.
		const string *executed_program = &sql;
		const string *skipped_repair_program = nullptr;
		string publish_sql;
		auto set_archived_program = [&]() {
			if (!archive_enabled) {
				return;
			}
			archived.statements.clear();
			vector<const string *> parts {executed_program};
			if (cross_system) {
				parts = {&meta_pre_sql, executed_program, &publish_sql, &meta_post_sql};
			}
			for (auto part : parts) {
				for (auto &statement : SqlUtils::SplitSQLStatements(*part)) {
					if (part != skipped_repair_program || !StringUtil::StartsWith(statement, NONFINITE_REPAIR_MARKER)) {
						archived.statements.push_back(std::move(statement));
					}
				}
			}
		};
		set_archived_program();
		for (const auto &step : compile_profile.steps) {
			profiler.AddMeasuredStep(step.step_name, step.duration_ms, step.detail);
		}
		profiler.AddStep("generate_refresh_sql", generate_start,
		                 "sql_bytes=" + to_string(sql.size()) + ", meta_pre_bytes=" + to_string(meta_pre_sql.size()) +
		                     ", meta_post_bytes=" + to_string(meta_post_sql.size()));

		// IVM-generated SQL can nest deeply for multi-table joins + CTEs. Keep the
		// established guard while rejecting unexpectedly recursive generated plans.
		Settings::Set<MaxExpressionDepthSetting>(*exec_con.context, SetScope::SESSION, Value::UBIGINT(10000));
		// The generated refresh SQL already contains an explicit decorrelated plan. DuckDB's
		// deliminator can recurse through very deep stress-query CTE/subquery expansions and
		// overflow in the optimizer before the refresh query runs.
		// disabled_optimizers is a global option: scope it to this refresh instead of a SET, which
		// would leave it disabled for every later query of the database.
		ScopedDisabledOptimizers disabled_optimizers(context,
		                                             RefreshExecutionDisabledOptimizers(disable_row_group_pruner));
		// Refreshes update relational MV state; physical insertion order is not part of
		// the contract. Let DuckDB avoid large order-preservation buffers for big
		// INSERT/CREATE TABLE style refresh plans.
		Settings::Set<PreserveInsertionOrderSetting>(*exec_con.context, SetScope::SESSION, Value::BOOLEAN(false));
		// The archive lives in the metadata location exec_con selected (catalog and schema).
		string archive_catalog;
		string archive_schema;
		if (archive_enabled && !cross_system) {
			auto location = RefreshMetadata::CurrentLocation(exec_con);
			archive_catalog = location.catalog;
			archive_schema = location.schema;
		}
		// Refresh SQL uses fully qualified internal data/delta names. DuckLake-targeted
		// MVs write those objects in DuckLake; native MVs keep them in the physical DB.
		OPENIVM_DEBUG_PRINT("[UPSERT] Executing refresh SQL:\n%s\n", sql.c_str());
		OPENIVM_DEBUG_PRINT("[UPSERT] Generated refresh SQL size: %zu bytes\n", sql.size());

		InjectConcurrentCommit(context, "concurrent_commit_before_data", attempt);
		// DuckLake metadata is written through a separate connection because DuckDB forbids
		// writing the physical metadata catalog and DuckLake in one transaction.
		if (cross_system && !meta_pre_sql.empty()) {
			auto meta_pre_start = std::chrono::steady_clock::now();
			execution_started = true;
			// Outside the split protocol these metadata statements commit on their own
			// connection, each one even if a later statement of the batch fails, so no
			// failure after this point rolls the whole program back. The split protocol
			// commits them in one transaction: a failure leaves nothing committed.
			effects_may_be_committed = effects_may_be_committed || !split_protocol;
			auto meta_error = run_metadata(meta_pre_sql);
			if (!meta_error.empty()) {
				throw Exception(ExceptionType::EXECUTOR,
				                "IVM refresh of '" + display_name + "' failed before data refresh: " + meta_error);
			}
			// The in-progress marker has committed; a later rollback cannot undo it.
			effects_may_be_committed = true;
			intent_recorded = true;
			profiler.AddStep("metadata_pre_sql", meta_pre_start, "bytes=" + to_string(meta_pre_sql.size()));
		}
		if (split_protocol) {
			MetadataLocator::FailPoint(context, "after_intent");
			// Test-only: another client commits between the intent marker and the data step,
			// whose first statement then fails.
			InjectConcurrentCommit(context, "concurrent_commit_then_data_error", attempt);
		}
		if (lease.Active()) {
			if (MetadataLocator::TestPoint(context, "lease_lost_before_data")) {
				lease.SimulateTakeover(true);
			}
			lease.Require(display_name);
		}
		// Collected cleanup is handed over exactly once here: every collecting refresh opens a
		// data transaction. A cross-system refresh runs it itself after its watermarks commit,
		// so it removes the rows this refresh consumed; a native refresh hands it to its data
		// transaction, which runs it on commit together with the watermarks.
		vector<string> post_watermark_cleanup;
		if (collect_cleanup || delete_retry_plan.IsActive()) {
			exec_con.BeginTransaction();
			tx_open = true;
			if (cross_system) {
				post_watermark_cleanup = std::move(deferred_cleanup);
			} else {
				TransactionalMVLockState::Get(*exec_con.context).DeferDeltaCleanup(std::move(deferred_cleanup));
			}
		}
		auto start = std::chrono::steady_clock::now();
		unique_ptr<QueryResult> result;
		idx_t executed_statement_count = 0;
		bool retry_required = false;
		int64_t expected_delete_count = -1;
		int64_t actual_delete_count = -1;
		auto execute_program = [&](const string &program, const ProjectionDeleteRetryPlan *retry_plan) {
			execution_started = true;
			// Cross-catalog data statements outside a transaction commit individually.
			effects_may_be_committed = effects_may_be_committed || !tx_open;
			data_may_be_committed = data_may_be_committed || !tx_open;
			// Under a lease every statement is checked first, so a client past its deadline
			// stops before the next write; the data transaction then rolls back.
			bool crash_after_view_delta = MetadataLocator::TestPoint(context, "after_view_delta");
			string fail_data_point;
			for (auto point : {"data_statement_error", "concurrent_commit_then_data_error"}) {
				if (MetadataLocator::TestPoint(context, point)) {
					fail_data_point = point;
				}
			}
			bool fail_data_statement = !fail_data_point.empty();
			bool guarded_repair = program.find(NONFINITE_REPAIR_MARKER) != string::npos;
			bool split_program = profiler.Enabled() || (retry_plan && retry_plan->IsActive()) || lease.Active() ||
			                     crash_after_view_delta || fail_data_statement;
			if (!split_program && !guarded_repair) {
				executed_statement_count++;
				return exec_con.Query(program);
			}

			auto statements = SqlUtils::SplitSQLStatements(program);
			bool repair_needed = true;
			auto read_repair_flag = [&](QueryResult &flag_result) {
				if (!guarded_repair || flag_result.ColumnCount() != 1 ||
				    flag_result.GetNames()[0] != NONFINITE_REPAIR_FLAG) {
					return;
				}
				auto rows = flag_result.Collection().GetRows();
				repair_needed = std::any_of(rows.begin(), rows.end(), [](const ColumnDataRow &row) {
					auto flag = row.GetValue(0);
					return !flag.IsNull() && flag.GetValue<bool>();
				});
				OPENIVM_DEBUG_PRINT("[REFRESH] %s non-finite aggregate repair\n", repair_needed ? "Run" : "Skip");
			};
			auto skip_repair = [&]() {
				if (archive_enabled) {
					skipped_repair_program = &program;
					set_archived_program();
				}
			};
			if (!split_program) {
				// Use one query on each side of the repair decision. Both batches
				// share the transaction and DuckDB retains the MERGE's flag result.
				auto repair = std::find_if(statements.begin(), statements.end(), [](const string &statement) {
					return StringUtil::StartsWith(statement, NONFINITE_REPAIR_MARKER);
				});
				auto execute_batch = [&](idx_t begin, idx_t end) {
					string batch;
					for (idx_t i = begin; i < end; i++) {
						batch += statements[i] + "\n;\n";
					}
					executed_statement_count += end - begin;
					return exec_con.Query(batch);
				};
				idx_t repair_index = repair - statements.begin();
				auto prefix_result = execute_batch(0, repair_index);
				if (prefix_result->HasError() || repair == statements.end()) {
					return prefix_result;
				}
				for (auto *current = prefix_result.get(); current; current = current->next.get()) {
					read_repair_flag(*current);
				}
				if (!repair_needed) {
					skip_repair();
					repair_index++;
				}
				return execute_batch(repair_index, statements.size());
			}

			unique_ptr<QueryResult> program_result;
			for (idx_t stmt_idx = 0; stmt_idx < statements.size(); stmt_idx++) {
				if (guarded_repair && !repair_needed &&
				    StringUtil::StartsWith(statements[stmt_idx], NONFINITE_REPAIR_MARKER)) {
					skip_repair();
					continue;
				}
				executed_statement_count++;
				if (lease.Active()) {
					if (stmt_idx == 1 && MetadataLocator::TestPoint(context, "lease_lost_mid_data")) {
						lease.SimulateTakeover(true);
					}
					lease.Require(display_name);
				}
				auto stmt_start = std::chrono::steady_clock::now();
				const auto &statement = statements[stmt_idx];
				program_result = exec_con.Query(statement);
				if (profiler.Enabled()) {
					profiler.AddStep("execute_refresh_sql_stmt", stmt_start,
					                 "statement=" + to_string(stmt_idx + 1) + "/" + to_string(statements.size()) +
					                     ", bytes=" + to_string(statements[stmt_idx].size()) +
					                     ", sql=" + SqlUtils::SQLStatementPreview(statements[stmt_idx]));
				}
				if (program_result->HasError()) {
					break;
				}
				read_repair_flag(*program_result);
				if (crash_after_view_delta && WritesViewDelta(statements[stmt_idx], vn)) {
					MetadataLocator::FailPoint(context, "after_view_delta");
				}
				if (fail_data_statement) {
					// Test-only: an ordinary statement error after the first data statement ran.
					// Unlike a simulated crash, the normal failure handling runs.
					throw Exception(ExceptionType::EXECUTOR, "IVM refresh of '" + display_name +
					                                             "' failed: openivm_test_fail_point '" +
					                                             fail_data_point + "' failed a data statement");
				}
				if (!retry_plan || !retry_plan->IsActive()) {
					continue;
				}
				if (statements[stmt_idx] == retry_plan->expected_count_statement) {
					if (program_result->RowCount() != 1 || program_result->ColumnCount() != 1 ||
					    program_result->Collection().GetValue(0, 0).IsNull()) {
						throw InternalException("IVM exhaustive-delete count query returned an invalid result");
					}
					expected_delete_count = program_result->Collection().GetValue(0, 0).GetValue<int64_t>();
				} else if (statements[stmt_idx] == retry_plan->delete_statement) {
					if (expected_delete_count < 0 || program_result->RowCount() != 1 ||
					    program_result->ColumnCount() != 1 || program_result->Collection().GetValue(0, 0).IsNull()) {
						throw InternalException("IVM exhaustive-delete statement returned an invalid result");
					}
					actual_delete_count = program_result->Collection().GetValue(0, 0).GetValue<int64_t>();
					if (actual_delete_count != expected_delete_count) {
						retry_required = true;
						break;
					}
				}
			}
			return program_result;
		};

		if (skippable_plan && !precomputed_delta_activity) {
			// Only establish the proof when a later empty refresh can reuse it. Pending deltas
			// already require a rebuild, and its newer watermarks invalidate the previous proof.
			// Bind under the transaction that evaluates the stored query, so concurrent
			// catalog DDL cannot leave a proof for a different materialized result.
			D_ASSERT(tx_open && !delete_retry_plan.IsActive());
			auto actual_plan = ReadFullRefreshPlanSignature(context, exec_con, probe_meta, vn, view_catalog_name);
			auto proof = actual_plan.empty() ? "" : to_string(refresh_time.value) + "/" + actual_plan;
			if (proof != StringValue::Get(previous_plan)) {
				// A replay carries this literal timestamp rather than attesting the replay's binding.
				sql += "\n" + MetadataUpdate::View(vn).Set("full_refresh_plan", Value(proof)).ToSQL(metadata_location) +
				       ";\n";
				set_archived_program();
			}
		}
		result = execute_program(sql, delete_retry_plan.IsActive() ? &delete_retry_plan : nullptr);
		if (retry_required) {
			D_ASSERT(tx_open);
			exec_con.Rollback();
			tx_open = false;
			profiler.AddMeasuredStep("projection_delete_retry", 0,
			                         "expected_rows=" + to_string(expected_delete_count) +
			                             ", deleted_rows=" + to_string(actual_delete_count));
			OPENIVM_DEBUG_PRINT("[UPSERT] Exhaustive tuple delete for %s removed %lld rows; expected %lld. "
			                    "Retrying with ranked bag deletion.\n",
			                    vn.c_str(), static_cast<long long>(actual_delete_count),
			                    static_cast<long long>(expected_delete_count));
			exec_con.BeginTransaction();
			tx_open = true;
			if (!cross_system) {
				// The rollback discarded the cleanup handed to the first data transaction.
				// post_watermark_cleanup survives it and already holds the same statements.
				TransactionalMVLockState::Get(*exec_con.context)
				    .DeferDeltaCleanup(std::move(fallback_deferred_cleanup));
			}
			executed_program = &fallback_sql;
			set_archived_program();
			result = execute_program(fallback_sql, nullptr);
		}
		auto end = std::chrono::steady_clock::now();
		profiler.AddStep("execute_refresh_sql", start,
		                 "bytes=" + to_string(sql.size()) + ", statements=" + to_string(executed_statement_count));

		if (result->HasError()) {
			if (tx_open) {
				exec_con.Rollback();
				tx_open = false;
			}
			// Use a regular Exception (not InternalException) — a failed refresh is
			// recoverable (e.g. transaction-conflict on a shared delta table from two
			// parallel refreshes). InternalException causes DuckDB to flag the whole
			// database as invalidated, forcing a restart. We've already rolled back, so
			// the DB is in a clean state; the next refresh attempt should succeed.
			throw Exception(ExceptionType::EXECUTOR,
			                RefreshErrorMessage(result->GetError(), display_name, vn, probe_meta.GetViewSQLName(vn)));
		}
		if (!after_hook.empty()) {
			// Hooks are user SQL: they run under the caller's collation, TimeZone and Calendar, not the view's.
			ScopedDefaultCollation hook_collation(*exec_con.context,
			                                      Value(Settings::Get<DefaultCollationSetting>(context)));
			auto view_timezone = SessionTimeZone::Capture(*exec_con.context);
			SessionTimeZone::Capture(context).Restore(*exec_con.context);
			try {
				RunHook(exec_con, ParseHook(exec_con, after_hook));
			} catch (const std::exception &ex) {
				view_timezone.Restore(*exec_con.context);
				throw InvalidInputException("after-hook for '%s' failed: %s", display_name, ErrorData(ex).Message());
			}
			view_timezone.Restore(*exec_con.context);
		}

		// Transactional DuckLake reads all happened before this point, so verify before
		// committing anything; a changed source rolls this attempt back.
		bool sources_verified = false;
		// The DuckLake watermark per catalog: the pin, or the later snapshot through which the
		// source check proved the sources unchanged.
		auto watermark_snapshots = source_pins.snapshots;
		auto advance_watermarks = [&](const unordered_map<string, int64_t> &verified) {
			for (auto &entry : verified) {
				watermark_snapshots[entry.first] = entry.second;
			}
		};
		if (tx_open && !source_pins.sources.empty()) {
			advance_watermarks(RequireUnchangedSources(context, source_pins, display_name));
			sources_verified = true;
		}
		if (archive_enabled && tx_open && !cross_system) {
			// Same transaction as the refresh: the archive is visible exactly when the
			// refresh commits, and an archive failure rolls the refresh back.
			auto archive_start = std::chrono::steady_clock::now();
			auto archive_error = WriteCompiledProgram(context, exec_con, archived, CompiledProgramOutcome::COMMITTED,
			                                          archive_catalog, archive_schema);
			if (!archive_error.empty()) {
				throw Exception(ExceptionType::EXECUTOR,
				                "IVM refresh of '" + display_name +
				                    "' failed: could not archive its compiled SQL: " + archive_error);
			}
			profiler.AddStep("archive_compiled_sql", archive_start,
			                 "statements=" + to_string(archived.statements.size()));
		}
		if (tx_open) {
			if (split_protocol) {
				MetadataLocator::FailPoint(context, "before_data_commit");
				lease.Require(display_name);
			}
			// A failure inside COMMIT leaves the outcome unknown; never compensate for it.
			effects_may_be_committed = true;
			data_may_be_committed = true;
			exec_con.Commit();
			tx_open = false;
			archive_handled = !cross_system;
		}
		if (cross_system) {
			MetadataLocator::FailPoint(context, "after_data_commit");
		}
		InjectConcurrentCommit(context, "concurrent_commit_after_data", attempt);
		if (standalone_ducklake && !source_pins.sources.empty()) {
			// The transaction may have committed an MV snapshot after the pre-commit source
			// check. Verify sources again before advancing their watermarks past that snapshot.
			auto verify_start = std::chrono::steady_clock::now();
			advance_watermarks(RequireUnchangedSources(context, source_pins, display_name));
			profiler.AddStep("verify_post_commit_sources", verify_start);
		}
		if (!sources_verified && !source_pins.sources.empty()) {
			// DuckLake data statements committed one by one. Any source change since the pin
			// may have been read by some of them, so the watermarks stay unwritten and the
			// interruption marker set by meta_pre_sql makes the retry recompute the view.
			advance_watermarks(RequireUnchangedSources(context, source_pins, display_name));
		}
		// Publication tables live in the MV's internal location.
		auto internal_schema = probe_meta.GetInternalSchema(vn);
		auto internal_schema_name = internal_schema.empty() ? view_schema_name : internal_schema;
		if (cross_system && IsSnapshotPublication(*exec_con.context, view_catalog_name, internal_schema_name, vn)) {
			lease.Require(display_name);
			auto publication_start = std::chrono::steady_clock::now();
			auto publication = probe_con.Query("SELECT published_query FROM openivm_views WHERE " +
			                                   RefreshMetadata::ViewKeyPredicate(vn));
			if (publication->HasError() || publication->RowCount() != 1 ||
			    publication->Collection().GetValue(0, 0).IsNull()) {
				throw CatalogException("Could not read snapshot publication query for '%s'", vn);
			}
			auto prefix = SqlUtils::QualifiedPrefix(view_catalog_name, internal_schema_name);
			publish_sql = BuildSnapshotPublicationSQL(
			    exec_con, view_catalog_name, prefix + SqlUtils::QuoteIdentifier(PublishedViewName(vn)),
			    prefix + SqlUtils::QuoteIdentifier(IncrementalTableNames::DataTableName(vn)),
			    publication->Collection().GetValue(0, 0).ToString());
			set_archived_program();
			data_may_be_committed = true;
			SqlUtils::QueryOrThrow(exec_con, publish_sql, "Could not advance snapshot publication for '%s': %s", vn);
			profiler.AddStep("publish_snapshot", publication_start, "no physical publication copy");
		}
		if (cross_system && !meta_post_sql.empty()) {
			auto meta_post_start = std::chrono::steady_clock::now();
			if (meta_post_sql.find(DUCKLAKE_SNAPSHOT_PLACEHOLDER) != string::npos) {
				// The watermark is the snapshot pinned before compilation, or the later snapshot
				// through which the source check above proved the sources unchanged: either way
				// the refresh read exactly that source state. The snapshot current now could
				// contain another client's source commit that this refresh never read.
				for (auto &pin : watermark_snapshots) {
					string placeholder = DuckLakeSnapshotPlaceholder(pin.first);
					if (meta_post_sql.find(placeholder) == string::npos) {
						continue;
					}
					if (pin.second < 0) {
						throw Exception(ExceptionType::EXECUTOR, "IVM refresh of '" + display_name +
						                                             "' failed: could not read DuckLake snapshot for "
						                                             "catalog '" +
						                                             pin.first + "' before data refresh");
					}
					meta_post_sql = StringUtil::Replace(meta_post_sql, placeholder, to_string(pin.second));
				}
				// A failing watermark update is archived with the snapshot IDs it ran with.
				set_archived_program();
				if (meta_post_sql.find(DUCKLAKE_SNAPSHOT_PLACEHOLDER) != string::npos) {
					throw Exception(ExceptionType::EXECUTOR,
					                "IVM refresh of '" + display_name +
					                    "' failed: unresolved DuckLake snapshot placeholder after data refresh");
				}
			}
			if (lease.Active()) {
				// A client whose lease expired mid-refresh bumps the epoch after its late data
				// commit; then this commit must not clear the interruption marker.
				meta_post_sql += "SELECT CASE WHEN (SELECT COALESCE(refresh_epoch, 0) FROM " +
				                 metadata_location.Table(openivm::VIEWS_TABLE) + " WHERE " +
				                 RefreshMetadata::ViewKeyPredicate(vn) + ") = " + to_string(refresh_epoch) +
				                 " THEN NULL ELSE error('Another OpenIVM client overran its refresh lease for this "
				                 "view; the next refresh recomputes it') END AS openivm_epoch_check;\n";
			}
			if (lease.Active() && MetadataLocator::TestPoint(context, "lease_lost_before_watermark")) {
				// The takeover is not noticed locally: only the fence can stop this commit.
				lease.SimulateTakeover(false);
			}
			auto meta_error = run_metadata(meta_post_sql);
			if (!meta_error.empty()) {
				string recovery;
				if (lease.Active()) {
					// Our data may have committed after a takeover. Force recomputation even
					// if the new owner already cleared the marker.
					string poison_error;
					try {
						HelperConnection poison_con(context);
						auto poisoned = poison_con.Query(
						    MetadataUpdate::View(vn)
						        .Set("refresh_in_progress", Value::BOOLEAN(true))
						        .Set("refresh_epoch", MetadataValue::Expression("COALESCE(refresh_epoch, 0) + 1"))
						        .ToSQL(metadata_location));
						if (poisoned->HasError()) {
							poison_error = poisoned->GetError();
						}
					} catch (std::exception &ex) {
						poison_error = ex.what();
					}
					if (!poison_error.empty()) {
						recovery = ". OpenIVM could not mark the view for recomputation (" + poison_error +
						           "); if another client refreshed it meanwhile, its contents may be wrong. Once "
						           "the metadata catalog is reachable, repair it with SET openivm_refresh_mode = "
						           "'full' and PRAGMA refresh";
					}
				}
				throw Exception(ExceptionType::EXECUTOR, "IVM refresh of '" + display_name +
				                                             "' failed after data refresh: " + meta_error + recovery);
			}
			profiler.AddStep("metadata_post_sql", meta_post_start, "bytes=" + to_string(meta_post_sql.size()));
		}
		if (!post_watermark_cleanup.empty()) {
			// Housekeeping after the watermarks advanced: delete delta rows every consumer
			// has committed. Failures only retain rows that later refreshes exclude.
			HelperConnection cleanup_con(context);
			for (auto &cleanup : post_watermark_cleanup) {
				auto cleaned = cleanup_con.Query(cleanup);
				if (cleaned->HasError()) {
					Printer::Print("OpenIVM refresh committed; delta cleanup deferred: " + cleaned->GetError());
				}
			}
		}

		// Record execution history for the learned cost model.
		if (!cost_estimate.strategy_label.empty()) {
			auto history_start = std::chrono::steady_clock::now();
			auto duration_ms = std::chrono::duration_cast<std::chrono::milliseconds>(end - start).count();
			auto method = ExecutedStrategy(context, cost_estimate);
			// The execution connection can still be using the definition's creation search path.
			auto history_table = RefreshMetadata::CurrentLocation(exec_con).Table(openivm::HISTORY_TABLE);
			for (auto &statement :
			     RefreshMetadata::RefreshHistoryStatements(history_table, vn, method, cost_estimate, duration_ms)) {
				auto recorded = exec_con.Query(statement);
				if (recorded->HasError()) {
					OPENIVM_DEBUG_PRINT("[HISTORY] Failed to record: %s\n", recorded->GetError().c_str());
					break;
				}
			}
			OPENIVM_DEBUG_PRINT("[HISTORY] Recorded: view=%s, method=%s, duration=%ldms\n", vn.c_str(), method.c_str(),
			                    (long)duration_ms);
			profiler.AddStep("record_refresh_history", history_start, method);
		}
		if (archive_enabled && cross_system) {
			// DuckDB cannot commit the native archive with external-catalog data. Record
			// it once everything committed; if that fails, report the committed refresh
			// with an error instead of success.
			auto archive_start = std::chrono::steady_clock::now();
			// Collect again so the watermark carries its resolved snapshot IDs.
			set_archived_program();
			archive_handled = true;
			auto archive_error =
			    RecordCompiledProgram(context, view_catalog_name, archived, CompiledProgramOutcome::COMMITTED);
			if (!archive_error.empty()) {
				throw Exception(ExceptionType::EXECUTOR,
				                "IVM refresh of '" + display_name +
				                    "' committed, but OpenIVM could not archive its compiled SQL: " + archive_error);
			}
			profiler.AddStep("archive_compiled_sql", archive_start,
			                 "statements=" + to_string(archived.statements.size()));
		}
		profiler.AddTotal();
		profiler.Flush();
		return;
	} catch (SimulatedCrashException &) {
		// A crashed process loses its open transaction and runs no compensation; the
		// interruption marker and any lease remain for recovery to handle.
		rollback_open_transaction();
		lease.Abandon();
		throw;
	} catch (...) {
		// Roll back before propagating, also when Query() itself threw (vs returning HasError);
		// otherwise the tx would stay open until exec_con's destructor runs.
		rollback_open_transaction();
		if (split_protocol && intent_recorded && !data_may_be_committed && !was_interrupted) {
			// The data transaction rolled back, so nothing changed: retract our marker
			// rather than force a full recompute. Best effort; a set marker is still safe.
			// Under a lease the fence refuses this after a takeover, keeping the new
			// owner's marker.
			auto retraction =
			    MetadataUpdate::View(vn).Set("refresh_in_progress", Value::BOOLEAN(false)).ToSQL(metadata_location);
			if (lease.Active()) {
				// A client that overran its lease marks the view and bumps the epoch after its
				// late data commit, possibly while this client holds the lease. That marker must
				// survive: with a changed epoch this matches no row.
				retraction += " AND COALESCE(refresh_epoch, 0) = " + to_string(refresh_epoch);
			}
			try {
				auto cleared = run_metadata(retraction + ";\n");
				if (!cleared.empty()) {
					OPENIVM_DEBUG_PRINT("[REFRESH] Could not retract marker: %s\n", cleared.c_str());
				}
			} catch (...) {
			}
		}
		profiler.AddTotal();
		profiler.Flush();
		// Record the failed execution in its own metadata transaction. If that write
		// also fails, say so in the refresh error rather than dropping it silently.
		string archive_error;
		if (archive_enabled && execution_started && !archive_handled) {
			auto outcome =
			    effects_may_be_committed ? CompiledProgramOutcome::UNKNOWN : CompiledProgramOutcome::ATTEMPTED;
			archive_error = RecordCompiledProgram(context, view_catalog_name, archived, outcome);
			OPENIVM_DEBUG_PRINT("[ARCHIVE] Failed refresh of %s recorded as %s%s%s\n", vn.c_str(),
			                    CompiledProgramOutcomeName(outcome), archive_error.empty() ? "" : ": ",
			                    archive_error.c_str());
		}
		if (archive_error.empty()) {
			throw;
		}
		try {
			throw;
		} catch (std::exception &ex) {
			ErrorData error(ex);
			throw Exception(error.Type(), error.RawMessage() +
			                                  " (OpenIVM could not record this failed refresh in the compiled-SQL "
			                                  "archive: " +
			                                  archive_error + ")");
		}
	}
}

static void RefreshViewSerialized(ClientContext &context, const RefreshTarget &target, bool skip_empty_refresh,
                                  const string &after_hook, bool allow_plan_proof) {
	idx_t attempt = 0;
	while (true) {
		try {
			RefreshViewAttempt(context, target, skip_empty_refresh, after_hook, attempt, allow_plan_proof);
			return;
		} catch (ConcurrentSourceChangeException &ex) {
			if (++attempt >= MAX_CONCURRENT_SOURCE_ATTEMPTS) {
				ErrorData error(ex);
				string message = error.RawMessage() + " in each of " + to_string(MAX_CONCURRENT_SOURCE_ATTEMPTS) +
				                 " attempts. No change was lost: the next refresh starts from the last stored "
				                 "watermark, or recomputes the view if its data was already written";
				throw Exception(ExceptionType::TRANSACTION, message);
			}
			OPENIVM_DEBUG_PRINT("[REFRESH] Retrying %s after a concurrent source change\n", target.view_name.c_str());
		}
	}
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
                                const RefreshTarget &target, DeltaActivityResult *active_activity,
                                const optional<string> &full_refresh_plan) {
	const auto &view_name = target.view_name;
	// An explicit recompute is also a repair path when no source deltas were captured.
	if (!SqlUtils::GetBoolSetting(context, "openivm_skip_empty_deltas", true) ||
	    StringUtil::CIEquals(SqlUtils::GetStringSetting(context, "openivm_refresh_mode"), "full")) {
		return false;
	}
	const bool full_refresh = metadata.GetViewType(view_name) == RefreshType::FULL_REFRESH;
	if (full_refresh) {
		if (!full_refresh_plan) {
			return false;
		}
	} else {
		auto aux_target =
		    ResolveAuxCatalogTarget(metadata, con, view_name, target.view_catalog_name, target.view_schema_name);
		if (metadata.AuxStateNeedsRepair(view_name, aux_target.catalog_name, aux_target.schema_name)) {
			return false;
		}
	}

	auto delta_tables = metadata.GetDeltaTables(view_name);
	auto activity = BuildDeltaActivityResult(metadata, con, target, delta_tables);
	if (!activity.active_delta_table_names.empty() || activity.requires_full_refresh) {
		if (active_activity) {
			*active_activity = std::move(activity);
		}
		return false;
	}

	if (full_refresh) {
		if (full_refresh_plan->empty()) {
			return false;
		}
		SqlUtils::CopyTimeZone(context, *con.context);
		ScopedDefaultCollation creation_collation(*con.context, metadata.GetRefreshCollation(view_name, context));
		ScopedTimeZone creation_timezone(*con.context, metadata.GetCreationTimeZone(view_name));
		ScopedViewSearchPath binding_path(*con.context, metadata.GetCreationSearchPath(view_name));
		if (ReadFullRefreshPlanSignature(context, con, metadata, view_name, target.view_catalog_name) !=
		    *full_refresh_plan) {
			return false;
		}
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

static vector<string> RefreshOrder(ClientContext &context, Connection &con, RefreshMetadata &metadata,
                                   const vector<Value> &arguments, bool pipeline, const RefreshTarget &target) {
	auto mode = StringUtil::Lower(SqlUtils::GetStringSetting(context, "openivm_cascade_refresh", "downstream"));
	if (!pipeline) {
		return metadata.CascadeOrder(target.view_name, mode);
	}
	auto targets = PipelineTargets(arguments);
	for (auto &name : targets) {
		name = ResolveViewCatalogFromContext(context, con, name).view_name;
	}
	return metadata.GetPipelineRefreshOrder(targets, mode);
}

// Hooks are user SQL: they run under the caller's search path, collation and TimeZone. Each gets a connection of its
// own, so one hook's SET reaches no other.
struct HookConnection : public HelperConnection {
	explicit HookConnection(ClientContext &caller) : HelperConnection(caller) {
		SqlUtils::CopyDefaultCollation(caller, *context);
		SqlUtils::CopyTimeZone(caller, *context);
		ClientData::Get(*context).catalog_search_path->Set(ClientData::Get(caller).catalog_search_path->GetSetPaths(),
		                                                   CatalogSetPathType::SET_DIRECTLY);
	}
};

// Whether a hook writes to another database than the view, so that it must commit apart from the refresh. Only a
// statement that binds before the refresh proves that. Any other one, for example over a table an earlier statement
// creates or a temporary table of the caller, binds when its turn comes; if it then writes to another database, DuckDB
// refuses and the refresh rolls back.
static bool HookNeedsStaging(ClientContext &context, const string &hook_sql, const string &view_catalog) {
	HookConnection con(context);
	auto catalog = view_catalog;
	if (catalog.empty()) {
		catalog = SqlUtils::RequireCurrentDatabase(con, "Cannot resolve after-hook catalog: %s");
	}
	for (auto &statement : con.ExtractStatements(hook_sql)) {
		// Planning a CREATE MATERIALIZED VIEW in autocommit commits its source delta. A transaction of its own for each
		// statement leaves nothing behind, and an error in one does not affect the next.
		con.BeginTransaction();
		auto prepared = con.Prepare(std::move(statement));
		bool other_database = false;
		if (!prepared->HasError()) {
			for (const auto &modified : prepared->GetStatementProperties().modified_databases) {
				// Temporary tables can join any transaction.
				const auto &name = modified.first.GetIdentifierName();
				other_database |= !StringUtil::CIEquals(name, catalog) && !StringUtil::CIEquals(name, TEMP_CATALOG);
			}
		}
		prepared.reset();
		con.Rollback();
		if (other_database) {
			return true;
		}
	}
	return false;
}

// Refreshes one view, whose metadata is next to it, as a program in a transaction of its own.
static void RefreshInOwnTransaction(ClientContext &context, const RefreshTarget &target, bool with_hook) {
	HelperConnection con(context);
	CopySettings(context, con);
	con.Query("SELECT * FROM system.main." + string(EXECUTE_REFRESH_FUNCTION) + "(false, " +
	          Value(target.view_catalog_name).ToSQLString() + ", " + Value(target.view_schema_name).ToSQLString() +
	          ", " + Value(target.view_name).ToSQLString() +
	          ", cascade := false, hook := " + (with_hook ? "true" : "false") + ")")
	    ->ThrowIfError();
}

static void RefreshNodeWithHooks(ClientContext &context, Connection &con, const RefreshTarget &target) {
	const auto &view_name = target.view_name;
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
	auto hook_statements = ParseHook(con, hook.sql);
	auto run_hook = [&]() {
		HookConnection hook_con(context);
		// One transaction for the whole hook, so a retry repeats nothing that a failed attempt already wrote.
		hook_con.BeginTransaction();
		try {
			RunHook(hook_con, std::move(hook_statements));
			hook_con.Commit();
		} catch (const std::exception &ex) {
			throw InvalidInputException("%s-hook for '%s' failed: %s", hook.mode, display_name(),
			                            ErrorData(ex).Message());
		}
	};
	const bool has_refresh_hook = hook.Exists();
	bool pending_after_hook = false;
	if (has_refresh_hook) {
		// Before any hook runs or is staged. RefreshViewAttempt repeats the check after it pins the sources.
		auto view_record = RefreshMetadata(con).LoadView(view_name);
		if (view_record) {
			RequireRecoveredSnapshotSources(context, con, target, *view_record, openivm::VIEWS_TABLE, display_name());
			pending_after_hook = OwesAfterHook(hook, *view_record);
		}
	}
	// A repaired hook can change its target catalog while a committed
	// refresh still needs delivery. Preserve that already-staged boundary.
	const bool staged_hook = has_refresh_hook && (pending_after_hook || target.cross_system ||
	                                              HookNeedsStaging(context, hook.sql, target.view_catalog_name));
	if (!target.cross_system && !staged_hook) {
		RefreshInOwnTransaction(context, target, true);
		return;
	}
	const bool staged_after_hook = staged_hook && hook.Is("after");
	auto mark_after_hook = [&](bool pending) {
		SqlUtils::QueryOrThrow(con, MarkAfterHookSQL(openivm::VIEWS_TABLE, view_name, pending),
		                       "Cannot record after-hook state for '%s': %s", display_name());
	};
	OPENIVM_DEBUG_PRINT("[REFRESH] After-hook for %s: staged=%d pending=%d\n", view_name.c_str(), staged_after_hook,
	                    pending_after_hook);

	// Hook-bearing refreshes keep the old pre-hook empty skip semantics. Hook-free refreshes
	// compute the same delta activity under the view lock and reuse it during SQL generation.
	if (has_refresh_hook && !pending_after_hook) {
		lease.Require(display_name());
	}
	// An interrupted view must recompute even without pending deltas, or its marker stays set.
	bool skip_current_node = has_refresh_hook && !pending_after_hook && !metadata.IsRefreshInProgress(view_name) &&
	                         TrySkipEmptyRefresh(context, metadata, con, target, nullptr);
	if (!skip_current_node) {
		if (hook.Is("before")) {
			run_hook();
		}

		if (staged_after_hook) {
			mark_after_hook(true);
		}
		if (!hook.Is("replace") && !target.cross_system) {
			RefreshInOwnTransaction(context, target, false);
		} else if (!hook.Is("replace")) {
			RefreshViewSerialized(context, target, !has_refresh_hook || pending_after_hook,
			                      !staged_after_hook && hook.Is("after") ? hook.sql : "",
			                      !has_refresh_hook && context.transaction.IsAutoCommit());
		}

		if (staged_after_hook || hook.Is("replace")) {
			run_hook();
			if (staged_after_hook) {
				mark_after_hook(false);
			}
		}
	} else {
		OPENIVM_DEBUG_PRINT("[UPSERT] Skipped refresh node '%s'; continuing cascade traversal\n", view_name.c_str());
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
                                                         const MetadataLocation &location,
                                                         const RefreshTarget &target) {
	PipelineSkipCandidates candidates;
	if (target.cross_system || !location.IsNative() || location.read_only || location.explicit_placement ||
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

static void BindPipelineViews(Connection &con, RefreshMetadata &metadata, const MetadataLocation &metadata_location,
                              const RefreshTarget &target, const vector<string> &order) {
	vector<Value> keys;
	keys.reserve(order.size());
	for (const auto &node : order) {
		keys.emplace_back(node);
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
		auto entry = bindings.find(node);
		if (entry != bindings.end()) {
			binding = std::move(entry->second);
		} else {
			// Older rows can lack the stored location or name.
			auto location = metadata.GetStoredViewLocation(node, target.view_catalog_name, target.view_schema_name);
			binding.catalog = std::move(location.catalog_name);
			binding.schema = std::move(location.schema_name);
			binding.sql_name = metadata.GetViewSQLName(node);
			binding.query = metadata.GetViewQuery(node, binding.search_path);
			binding.time_zone = metadata.GetCreationTimeZone(node);
		}
		auto display_name = binding.schema + "." + binding.sql_name;
		{
			// A stored definition binds as its refresh will: under the view's search path and TimeZone.
			ScopedViewSearchPath binding_path(*con.context, binding.search_path);
			ScopedTimeZone binding_timezone(*con.context, binding.time_zone);
			BindQueryOrThrow(con, binding.query, display_name);
		}
		BindQueryOrThrow(con, "SELECT * FROM " + SqlUtils::FullName(binding.catalog, binding.schema, binding.sql_name),
		                 display_name);
	}
}

static void RefreshViewsLocked(ClientContext &context, const vector<Value> &arguments, bool pipeline) {
	OPENIVM_DEBUG_PRINT("[UPSERT] RefreshViewsLocked START\n");
	HelperConnection con(context);
	SqlUtils::CopyTimeZone(context, *con.context);
	SqlUtils::CopyDefaultCollation(context, *con.context);
	// The pipeline preflight binds each stored query on this connection.
	SqlUtils::CopyExpressionDepth(context, *con.context);
	auto target = ParseRefreshTarget(context, con, arguments, pipeline);

	// A newly configured openivm_metadata_schema takes effect for this refresh.
	RefreshMetadata::PrepareMetadataSchema(context, target.view_catalog_name, false);
	auto pipeline_metadata_location = RefreshMetadata::UseCatalog(context, con, target.view_catalog_name);
	// Only external data catalogs need a separate native metadata transaction.
	target.cross_system = MetadataLocator::SpansDatabases(pipeline_metadata_location, target.view_catalog_name);

	RefreshMetadata metadata(con);
	if (!pipeline && arguments.size() > 1) {
		target.view_name = metadata.FindViewKey(target.view_catalog_name, target.view_schema_name,
		                                        metadata.GetViewSQLName(target.view_name));
	}
	// Check cascade mode
	auto order = RefreshOrder(context, con, metadata, arguments, pipeline, target);
	if (pipeline) {
		if (SqlUtils::GetBoolSetting(context, "openivm_pipeline_preflight", true)) {
			// Rebind every selected definition before any refresh. A dropped source or an
			// incompatible schema must not be discovered after earlier nodes have committed.
			// Binding finds those errors, so the check stops there: optimizing and building a
			// physical plan, as EXPLAIN does, can cost far more on large generated SQL (#358).
			BindPipelineViews(con, metadata, pipeline_metadata_location, target, order);
		}
		auto candidates = ReadPipelineSkipCandidates(context, con, pipeline_metadata_location, target);
		vector<MVProfiler> skipped_profiles;
		auto flush_skipped_profiles = [&]() {
			if (!skipped_profiles.empty()) {
				MVProfiler::FlushBatch(skipped_profiles, pipeline_metadata_location.Table(openivm::PROFILE_TABLE));
			}
		};
		const bool profile_skips = SqlUtils::GetBoolSetting(context, "openivm_profile_refresh", false);
		for (auto &node : order) {
			auto probe_start = std::chrono::steady_clock::now();
			auto candidate = candidates.find(node);
			if (candidate != candidates.end() &&
			    PipelineDeltasAreEmpty(con, pipeline_metadata_location.catalog, candidate->second)) {
				if (profile_skips) {
					skipped_profiles.emplace_back(context, "total_refresh", node, pipeline_metadata_location.catalog);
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
			RefreshNodeWithHooks(context, con, target.ForView(con, node));
		}
		flush_skipped_profiles();
		return;
	}

	// Ancestors refresh first (this may populate our delta tables), dependents after.
	// Cascaded nodes run their hooks exactly like the named view.
	for (auto &node : order) {
		OPENIVM_DEBUG_PRINT("[CASCADE] Refreshing '%s'\n", node.c_str());
		RefreshNodeWithHooks(context, con, node == target.view_name ? target : target.ForView(con, node));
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
// transaction itself wrote, so a source in a lake that it wrote to requires a full refresh.
static DeltaActivityResult CallerTransactionActivity(ClientContext &context, RefreshMetadata &metadata, Connection &con,
                                                     const RefreshTarget &target, const DeltaStatsBySource &stats) {
	const auto &view_name = target.view_name;
	auto activity = BuildDeltaActivityResult(metadata, con, target, metadata.GetDeltaTables(view_name), &stats);
	auto written = MetaTransaction::Get(context).ModifiedDatabase();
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
		    written && StringUtil::CIEquals(written->GetName().GetIdentifierName(), source.catalog_name);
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
	return ReadFullRefreshPlanSignature(context, nullptr, metadata, target.view_name, target.view_catalog_name);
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
	if (view_record) {
		RequireRecoveredSnapshotSources(context, metadata_con, target, *view_record, openivm::VIEWS_TABLE,
		                                DisplayViewName(metadata, view_schema_name, view_name), true);
	}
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
	LakeTransaction::RecordRefresh(context, RefreshMetadata::CurrentLocation(metadata_con), view_name);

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
	auto program = GenerateRefreshSQL(
	    context, target, nullptr, nullptr, run->profiler.Enabled() ? &compile_profile : nullptr, &delta_activity,
	    &run->estimate, &facts, &metadata_con, nullptr, /*write_query_file=*/false, &deferred_cleanup, view_record,
	    /*guard_nonfinite_repair=*/true, &disable_row_group_pruner);
	for (const auto &entry : compile_profile.steps) {
		run->profiler.AddMeasuredStep(entry.step_name, entry.duration_ms, entry.detail);
	}
	run->profiler.AddStep("generate_refresh_sql", generate_start, "sql_bytes=" + to_string(program.size()));
	step.disabled_optimizers = RefreshExecutionDisabledOptimizers(disable_row_group_pruner);
	step.describe_error = DescribeRefreshError(session, target);
	if (run->profiler.Enabled()) {
		step.statement_finished = [run](const string &sql, std::chrono::steady_clock::time_point start) {
			run->profiler.AddStep("execute_refresh_sql_stmt", start,
			                      "statement=" + to_string(++run->statement_count) + ", bytes=" +
			                          to_string(sql.size()) + ", sql=" + SqlUtils::SQLStatementPreview(sql));
		};
	}
	if (MetadataLocator::TestPoint(context, "after_view_delta")) {
		step.statement_finished = [&context, view_name](const string &sql, std::chrono::steady_clock::time_point) {
			if (WritesViewDelta(sql, view_name)) {
				MetadataLocator::FailPoint(context, "after_view_delta");
			}
		};
	}
	lock_state.DeferDeltaCleanup(std::move(deferred_cleanup));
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
			           MetadataUpdate::View(view_name)
			               .Set("full_refresh_plan", Value(proof))
			               .ToSQL(RefreshMetadata::CurrentLocation(metadata_con)) +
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
	auto archive_location = RefreshMetadata::CurrentLocation(metadata_con);
	ProgramStep archive;
	archive.expand = [archived, archived_repair, needs_repair, archive_location,
	                  describe = steps.back().describe_error](ClientContext &client) {
		auto executed = *archived;
		if (archived_repair.IsValid() && !*needs_repair) {
			executed.statements.erase_at(archived_repair.GetIndex());
		}
		ProgramStep write;
		for (auto &statement : BuildCompiledSQLArchiveStatements(client, executed, CompiledProgramOutcome::COMMITTED,
		                                                         archive_location.catalog, archive_location.schema)) {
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
			InjectConcurrentCommit(client, "concurrent_commit_after_data", 0);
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

static ProgramStep HookStep(const RefreshHook &hook, const string &display_name) {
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
		// Before the skip and any hook. BuildTransactionalRefreshSteps repeats the check after a before-hook.
		RequireRecoveredSnapshotSources(context, metadata_con, target, *view_record, openivm::VIEWS_TABLE, display_name,
		                                true);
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
			InjectConcurrentCommit(client, "concurrent_commit_before_data", 0);
			run->execution_start = std::chrono::steady_clock::now();
			return built;
		};
		step.describe_error = DescribeRefreshError(session, target);
		steps.push_back(std::move(step));
		steps.push_back(RecordTransactionalRefresh(session, target.view_name, run, true));
	};
	if (hook.Is("before") || hook.Is("replace")) {
		steps.push_back(HookStep(hook, display_name));
	}
	if (!hook.Is("replace")) {
		refresh();
	}
	if (hook.Is("after")) {
		steps.push_back(HookStep(hook, display_name));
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
	auto location = RefreshMetadata::CurrentLocation(metadata_con);
	for (auto &upgrade : PlanViewUpgrades(context, metadata_con, nodes)) {
		RunViewUpgrade(context, upgrade, /*keep=*/true);
		if (upgrade.failure.HasError()) {
			HelperConnection con(context);
			SqlUtils::QueryOrThrow(con, RecordViewVersionSQL(location, upgrade.view_name),
			                       "Could not record the reclassification attempt for %s: %s", upgrade.target);
			WarnFailedUpgrade(upgrade);
		}
	}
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

	target.cross_system =
	    MetadataLocator::SpansDatabases(RefreshMetadata::CurrentLocation(metadata_con), target.view_catalog_name);
	{
		// The staged cross-catalog path below commits outside the caller's transaction.
		// With an explicitly placed metadata catalog that would silently break atomicity.
		HelperConnection location_con(context);
		auto location = MetadataLocator::Resolve(context, location_con, target.view_catalog_name);
		MetadataLocator::RejectExplicitTransaction(context, location, target.view_catalog_name,
		                                           pipeline ? "PRAGMA refresh_pipeline" : "PRAGMA refresh");
		MetadataLocator::RequireWritable(location, "refresh materialized view '" + requested_view_name + "'");
	}
	ScopedDisabledOptimizers refresh_optimizers(context, openivm::REFRESH_DISABLED_OPTIMIZERS);
	RefreshMetadata metadata(metadata_con);
	unordered_set<string> seen;
	vector<RefreshTarget> nodes;
	for (auto &node : cascade ? RefreshOrder(context, metadata_con, metadata, arguments, pipeline, target)
	                          : vector<string> {target.view_name}) {
		if (seen.insert(node).second) {
			nodes.push_back(node == target.view_name ? target : target.ForView(metadata_con, node));
		}
	}
	for (auto &node : nodes) {
		// DuckDB cannot write the metadata and another catalog in one transaction.
		if (node.cross_system) {
			return RefreshStaged(context, metadata_con, nodes, arguments, pipeline,
			                     "materialized view '" +
			                         DisplayViewName(metadata, node.view_schema_name, node.view_name) +
			                         "' is in another database than its OpenIVM metadata");
		}
	}
	if (OwnsTransaction(context) && nodes.size() > 1 &&
	    std::any_of(nodes.begin(), nodes.end(),
	                [&](const RefreshTarget &node) { return metadata.IsDuckLakeCatalog(node.view_catalog_name); })) {
		// A lake lists the changes of a parent view only once they committed. In one transaction, every view over
		// another view of this refresh would have to be recomputed, so each view gets its own.
		return RefreshStaged(context, metadata_con, nodes, arguments, pipeline, "it refreshes several views in a lake");
	}
	// The views that no hook precedes. A hook can replace or drop a later view or change its sources, after which the
	// planned upgrade would put back an old definition. Such a view is upgraded when a refresh reaches it first.
	vector<RefreshTarget> upgradable;
	if (OwnsTransaction(context)) {
		// Elsewhere such a hook stays in the caller's transaction, where DuckDB refuses the second database.
		auto hooks = ReadRefreshHooks(metadata_con, seen);
		bool after_hook = false;
		for (auto &node : nodes) {
			auto &hook = hooks[node.view_name];
			after_hook |= hook.Exists();
			if (!after_hook) {
				upgradable.push_back(node);
			}
			if (run_hook && hook.Exists() && HookNeedsStaging(context, hook.sql, node.view_catalog_name)) {
				return RefreshStaged(context, metadata_con, nodes, arguments, pipeline,
				                     "a refresh hook writes to another database");
			}
		}
	}

	TransactionProgram program;
	unordered_map<string, ProgramStep> upgrades;
	if (OwnsTransaction(context)) {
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
	if (OwnsTransaction(context) && !RefreshMetadata::ConfiguredMetadataSchema(context).empty()) {
		// A newly configured openivm_metadata_schema takes effect for this refresh. Moving the metadata commits, so it
		// comes before the refresh takes its snapshot.
		MutationLockGuard mutation_guard(context);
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
