#include "upsert/refresh.hpp"
#include "core/mv_profiler.hpp"
#include "delta/operators/join.hpp"

#include "core/compiled_sql_archive.hpp"
#include "core/incremental_checker.hpp"
#include "core/openivm_constants.hpp"
#include "core/openivm_debug.hpp"
#include "core/openivm_extension.hpp"
#include "core/parser.hpp"
#include "core/parser_ddl.hpp"
#include "core/parser_plan_helpers.hpp"
#include "core/refresh_metadata.hpp"
#include "core/published_view.hpp"
#include "rules/column_hider.hpp"
#include "core/refresh_locks.hpp"
#include "core/sql_utils.hpp"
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
#include "duckdb/main/prepared_statement_data.hpp"
#include "duckdb/main/query_result.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/main/table_description.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/comparison_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/parameter_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/query_node/insert_query_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_error_context.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/statement/extension_statement.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"
#include "duckdb/storage/storage_info.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include <chrono>
#include <list>
#include <map>

namespace duckdb {

static bool TrySkipEmptyRefresh(ClientContext &context, RefreshMetadata &metadata, Connection &con,
                                const RefreshTarget &target, DeltaActivityResult *active_activity,
                                const optional<string> &full_refresh_plan = {}, string *reason = nullptr);

// User-facing "schema.name" for error messages; view_key is the internal storage key.
static string DisplayViewName(RefreshMetadata &metadata, const string &view_schema_name, const string &view_key) {
	return (view_schema_name.empty() ? string("main") : view_schema_name) + "." + metadata.GetViewSQLName(view_key);
}

// Refuses a child refresh while a snapshot-published source view has an interrupted refresh: its maintenance
// history runs past its pin, and consuming it would skip changes the parent's recovery does not repeat. The state is
// read as committed, so an explicit-transaction caller program, whose snapshot may predate it, is refused.
// `views_table` is the child's registry; a source view registers with its own catalog, possibly another registry.
static void RequireRecoveredSnapshotSources(ClientContext &context, Connection &con, RefreshMetadata &metadata,
                                            const RefreshTarget &target, const RefreshMetadata::ViewRecord &record,
                                            const string &views_table, const string &display_name,
                                            bool caller_program = false) {
	optional<bool> clean_registry;
	for (auto &source : record.deltas) {
		auto table = source.find("table_name");
		if (table == source.end() || table->second.IsNull() ||
		    !StringUtil::StartsWith(table->second.ToString(), openivm::DATA_TABLE_PREFIX)) {
			continue;
		}
		auto catalog = source.find("source_catalog");
		const bool same_registry = catalog == source.end() || catalog->second.IsNull() ||
		                           StringUtil::CIEquals(catalog->second.ToString(), target.view_catalog_name);
		// If no view in this registry needs recovery, we can skip looking up
		// each parent's publication. Explicit transactions still need to
		// identify and reject snapshot parents.
		if (same_registry && !caller_program && context.transaction.IsAutoCommit() && target.cross_system) {
			if (!clean_registry.has_value()) {
				auto pending = con.Query("SELECT 1 FROM " + views_table + " WHERE refresh_in_progress LIMIT 1");
				clean_registry = !pending->HasError() && pending->RowCount() == 0;
			}
			if (clean_registry.value_or(false)) {
				continue;
			}
		}
		auto parent = table->second.ToString().substr(strlen(openivm::DATA_TABLE_PREFIX));
		auto location = ResolveDuckLakeSourceLocation(metadata, target, table->second.ToString());
		if (!IsSnapshotPublication(*con.context, location.catalog_name, location.schema_name, parent)) {
			continue;
		}
		auto parent_name = RefreshMetadata::KeyDisplayName(parent);
		// A native child refreshed on a helper connection would commit its hooks outside the caller's transaction.
		if (!context.transaction.IsAutoCommit() &&
		    (caller_program || !metadata.IsDuckLakeCatalog(target.view_catalog_name))) {
			throw NotImplementedException("Refreshing materialized view '%s' over the snapshot-published materialized "
			                              "view '%s' is not supported inside an explicit transaction",
			                              display_name, parent_name);
		}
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

// The parent locations are fixed for the duration of a refresh attempt,
// but each may be requested during pinning, change detection and compilation.
// Read them once in the same registry. Always read the publication markers after pinning.
static void LoadDuckLakeParentLocations(Connection &con, RefreshMetadata::ViewRecord &record) {
	vector<string> parents;
	for (auto &row : record.deltas) {
		auto table = row.find("table_name");
		auto type = row.find("catalog_type");
		if (type == row.end() || type->second.IsNull() || type->second.ToString() != "ducklake" || table == row.end() ||
		    table->second.IsNull()) {
			continue;
		}
		auto name = table->second.ToString();
		if (StringUtil::StartsWith(name, openivm::DATA_TABLE_PREFIX)) {
			parents.push_back(Value(name.substr(strlen(openivm::DATA_TABLE_PREFIX))).ToSQLString());
		}
	}
	if (parents.empty() || !record.view.count("internal_schema")) {
		return;
	}
	auto locations = con.Query("SELECT view_name, view_catalog, view_schema, internal_schema, view_sql_name, "
	                           "(sql_string IS NOT NULL AND sql_string <> '') AS parent_has_query FROM " +
	                           string(openivm::VIEWS_TABLE) + " WHERE view_name COLLATE \"binary\" IN (" +
	                           StringUtil::Join(parents, ", ") + ")");
	if (locations->HasError()) {
		return;
	}
	for (auto &row : locations->Collection().GetRows()) {
		auto &location = record.parent_locations[row.GetValue(0).ToString()];
		for (idx_t col = 1; col < locations->ColumnCount(); ++col) {
			location[locations->ColumnName(col).GetIdentifierName()] = row.GetValue(col);
		}
	}
}

static DuckLakeSourcePins PinDuckLakeSources(Connection &con, RefreshMetadata &metadata, const RefreshTarget &target) {
	const auto &view_name = target.view_name;
	DuckLakeSourcePins pins;
	for (auto &delta_table : metadata.GetDeltaTables(view_name)) {
		if (!metadata.IsDuckLakeTable(view_name, delta_table)) {
			continue;
		}
		DuckLakeSourcePins::Source source;
		source.loc = ResolveDuckLakeSourceLocation(metadata, target, delta_table);
		pins.sources.push_back(std::move(source));
	}
	if (pins.sources.empty()) {
		return pins;
	}
	// Watermark placeholders may name any attached DuckLake catalog, so pin all of them.
	for (auto &catalog : MetadataLocator::AttachedCatalogs(*con.context->db, "ducklake")) {
		pins.snapshots[catalog.name] = ReadDuckLakeRefreshSnapshot(con, catalog.name);
	}
	// Resolved after the snapshots, so a drop or recreate after the pin shows up as a change.
	if (pins.sources.size() > 1) {
		std::map<std::pair<string, string>, vector<string>> tables;
		for (auto &source : pins.sources) {
			auto &loc = source.loc;
			tables[{loc.catalog_name, loc.schema_name}].push_back(loc.table_name);
		}
		for (auto &entry : tables) {
			const auto &catalog = entry.first.first;
			const auto &schema = entry.first.second;
			auto snapshot = pins.snapshots.find(catalog);
			if (snapshot != pins.snapshots.end()) {
				metadata.PrefetchDuckLakeTableIds(catalog, schema, entry.second, snapshot->second);
			}
		}
	}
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

// A refresh normally advances the catalog without changing any input.
// Verify all its source IDs together, falling back to individual checks
// when a source changed or the catalog could not be verified.
static bool UnchangedCatalogInputs(Connection &con, const DuckLakeSourcePins &pins, const DuckLakeSourceLocation &loc,
                                   int64_t pinned, int64_t current) {
	if (pins.sources.size() <= 1 || current <= pinned) {
		return false;
	}
	vector<int64_t> ids;
	for (auto &candidate : pins.sources) {
		if (candidate.loc.catalog_name == loc.catalog_name) {
			ids.push_back(candidate.table_id);
		}
	}
	if (ids.size() <= 1) {
		return false;
	}
	auto batch = ProbeDuckLakeTableChanges(con, loc, ids, pinned, current);
	return batch.ok && !batch.has_changes;
}

// Throws ConcurrentSourceChangeException unless every DuckLake source is unchanged since
// its pinned snapshot. A source that cannot be verified counts as changed. Returns, per
// source catalog, the snapshot through which the sources were checked: no source changed
// between the pin and it, so it is as valid a watermark as the pin, and it skips the
// refresh's own commits to its backing, delta and aux tables.
static unordered_map<string, int64_t> RequireUnchangedSources(ClientContext &context, const DuckLakeSourcePins &pins,
                                                              const string &display_name,
                                                              optional_ptr<Connection> snapshot_reader = nullptr) {
	Connection con(*context.db.get());
	auto &reader = snapshot_reader ? *snapshot_reader : con;
	unordered_map<string, int64_t> current;
	unordered_set<string> unchanged;
	for (auto &source : pins.sources) {
		auto &loc = source.loc;
		if (unchanged.count(loc.catalog_name)) {
			continue;
		}
		auto pinned = pins.snapshots.find(loc.catalog_name);
		bool verified = pinned != pins.snapshots.end() && pinned->second >= 0;
		bool changed = false;
		if (verified) {
			auto now = current.find(loc.catalog_name);
			if (now == current.end()) {
				now = current.emplace(loc.catalog_name, ReadDuckLakeRefreshSnapshot(reader, loc.catalog_name)).first;
				if (UnchangedCatalogInputs(con, pins, loc, pinned->second, now->second)) {
					unchanged.insert(loc.catalog_name);
					continue;
				}
			}
			auto activity = ProbeDuckLakeTableChanges(con, loc, {source.table_id}, pinned->second, now->second);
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

// Test-only: at `point` of the first attempt, commit openivm_test_concurrent_sql from another
// connection, as a concurrent client would.
static void InjectConcurrentCommit(ClientContext &context, const string &point, idx_t attempt) {
	if (attempt == 0) {
		MetadataLocator::ConcurrentCommit(context, point);
	}
}

// Parse qualified identifiers so whitespace inside quoted namespaces is preserved.
static bool WritesTable(const string &statement, const string &op, const string &name) {
	for (auto pos = statement.find(op); pos != string::npos; pos = statement.find(op, pos + 1)) {
		idx_t end = 0;
		auto target = SqlUtils::ReadQualifiedIdentifier(statement, pos + op.size(), end);
		if (!target.empty() && StringUtil::CIEquals(target.back(), name)) {
			return true;
		}
	}
	return false;
}

static bool TryReclassifyView(ClientContext &context, Connection &metadata_con, RefreshMetadata &metadata,
                              const MetadataLocation &location, const RefreshMetadata::ViewRecord &record,
                              const string &catalog, const string &schema) {
	auto classified = record.view.find("classification_version");
	if (classified == record.view.end() || classified->second.IsNull() || !location.IsNative()) {
		return false;
	}
	auto version = OpenivmExtension().Version();
	if (version.empty() || classified->second.GetValue<string>() == version ||
	    metadata.GetViewType(record.view_name) != RefreshType::FULL_REFRESH ||
	    StringUtil::CIEquals(SqlUtils::GetStringSetting(context, "openivm_refresh_mode"), "full")) {
		return false;
	}
	// Native upgrades need a single transaction for the backing data and metadata.
	if (!StringUtil::CIEquals(location.catalog, catalog) && !metadata.IsDuckLakeCatalog(catalog)) {
		return false;
	}
	// Run the lifecycle program before pinning source watermarks for this refresh.
	Connection replacement(*context.db);
	TransactionalMVLockState::ShareMutationOwner(context, *replacement.context);
	replacement.context->config.user_settings = context.config.user_settings;
	Settings::Set<DefaultCollationSetting>(*replacement.context, SetScope::SESSION,
	                                       metadata.GetRefreshCollation(record.view_name, context));
	// A view without a recorded TimeZone is recreated under, and then records, the caller's.
	ScopedTimeZone creation_timezone(*replacement.context, metadata.GetCreationTimeZone(record.view_name));
	auto target = SqlUtils::FullName(catalog, schema, metadata.GetViewSQLName(record.view_name));
	auto query = record.view.find("reclassification_query");
	auto original = query == record.view.end() || query->second.IsNull() ? metadata.GetViewQuery(record.view_name)
	                                                                     : query->second.GetValue<string>();
	ErrorData failure;
	try {
		ScopedViewSearchPath search_path(*replacement.context, metadata.GetCreationSearchPath(record.view_name));
		Parser parser(SqlUtils::BuiltinParserOptions(context));
		parser.ParseQuery("CREATE TABLE IF NOT EXISTS " + target + " AS " + original);
		if (parser.statements.size() != 1 || parser.statements.front()->type != StatementType::CREATE_STATEMENT) {
			throw InvalidInputException("Invalid stored definition for reclassifying materialized view %s", target);
		}
		auto data = make_uniq<MaterializedViewParseData>(std::move(parser.statements.front()),
		                                                 metadata.GetRefreshInterval(record.view_name));
		data->target_name = target;
		data->is_replace = true;
		data->reclassify = true;
		data->view_query = std::move(original);
		data->original_query = "CREATE OR REPLACE MATERIALIZED VIEW " + target + " AS " + data->view_query;
		auto statement = make_uniq<ExtensionStatement>(
		    MaterializedViewParserExtension(MaterializedViewParserExtension::ParseCreateFunction,
		                                    MaterializedViewParserExtension::PlanCreateFunction),
		    std::move(data));
		auto result = replacement.Query(std::move(statement));
		if (!result->HasError()) {
			return true;
		}
		failure = result->GetErrorObject();
	} catch (const Exception &error) {
		failure = ErrorData(error);
	}
	// Native replacement rolls back. A staged replacement can commit writes during publication.
	const auto type = failure.Type();
	if (ReclassificationState::Get(*replacement.context).publication_started) {
		failure.Throw("Could not reclassify " + target + " after DuckLake replacement publication started: ");
	}
	if (Exception::InvalidatesDatabase(type) || type == ExceptionType::INTERRUPT ||
	    type == ExceptionType::OUT_OF_MEMORY || type == ExceptionType::PERMISSION ||
	    type == ExceptionType::DATA_CORRUPTION) {
		failure.Throw("Could not reclassify materialized view " + target + ": ");
	}
	SqlUtils::QueryOrThrow(metadata_con,
	                       "UPDATE " + location.Table(openivm::VIEWS_TABLE) +
	                           " SET classification_version = " + Value(version).ToSQLString() + " WHERE " +
	                           RefreshMetadata::ViewKeyPredicate(record.view_name),
	                       "Could not record the reclassification attempt for %s: %s", target);
	Printer::Print("Warning: could not upgrade materialized view " + target +
	               ". OpenIVM will run a full refresh. Please report this error to OpenIVM: " + failure.RawMessage());
	return true;
}

// A binding proof cannot cover a source whose writes this native program does not track.
static string ReadFullRefreshPlanSignature(Connection &con, RefreshMetadata &metadata, const string &view_name,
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
	string signature;
	con.context->RunFunctionInTransaction(
	    [&]() { signature = FullRefreshPlanSignature(*con.context, query, tracked_sources, pinned_timezone); });
	return signature;
}

class RefreshPlanCachePrepareException : public Exception {
public:
	explicit RefreshPlanCachePrepareException(const string &message) : Exception(ExceptionType::EXECUTOR, message) {
	}
};

class RefreshPlanCache : public ClientContextState {
public:
	explicit RefreshPlanCache(ClientContext &caller) : connection(*caller.db), caller(caller) {
	}

	Connection connection;

	unique_ptr<QueryResult> Execute(const string &statement, const string &sql, vector<Value> &parameters,
	                                const string &catalog, const string &view_name, RefreshMetadata &metadata,
	                                MVProfiler &profiler, optional_ptr<TableDescription> append_target = nullptr) {
		auto start = std::chrono::steady_clock::now();
		auto entry =
		    std::find_if(entries.begin(), entries.end(), [&](const Entry &cached) { return cached.sql == sql; });
		// In a large pipeline, short statements repeatedly pass through before the expensive
		// definitions. Keep those large plans resident instead of evicting purely by recency.
		if (entry == entries.end() && entries.size() == MAX_CACHED_PLANS) {
			for (auto it = entries.begin(); it != entries.end();) {
				if (StringUtil::CIEquals(it->catalog, catalog) &&
				    !CurrentCatalogs(it->prepared->GetStatementProperties(), catalog, it->read_only)) {
					it = entries.erase(it);
				} else {
					++it;
				}
			}
			if (entries.size() == MAX_CACHED_PLANS && sql.size() <= SmallestPlan()->sql.size()) {
				return connection.Query(statement);
			}
		}
		auto settings = connection.Query("SELECT list([name, value] ORDER BY name) FROM duckdb_settings()");
		if (settings->HasError()) {
			return std::move(settings);
		}
		auto environment = settings->Collection().GetValue(0, 0);
		if (entry != entries.end()) {
			if (Value::NotDistinctFrom(environment, entry->environment) &&
			    CurrentCatalogs(entry->prepared->GetStatementProperties(), catalog, bool(append_target))) {
				entries.splice(entries.begin(), entries, entry);
				profiler.AddStep("refresh_plan_cache_hit", start);
				return Run(parameters, append_target);
			}
			entries.erase(entry);
		}

		// The same proof used by the empty full-refresh check rejects untracked scans,
		// external functions, and expressions whose bindings depend on the query.
		if (ReadFullRefreshPlanSignature(connection, metadata, view_name, catalog).empty()) {
			profiler.AddStep("refresh_plan_cache_bypass", start, "view binding is not repeatable");
			return connection.Query(statement);
		}
		unique_ptr<PreparedStatement> prepared;
		{
			// Optimized DuckDB PREPARE deliberately replans table scans because
			// optimizers can embed facts about current data. Use its generic plan.
			auto &context = *connection.context;
			auto &settings = context.config.user_settings;
			auto saved = settings.IsSet(EnableOptimizerSetting::SettingIndex)
			                 ? Value::BOOLEAN(Settings::Get<EnableOptimizerSetting>(context))
			                 : Value();
			Settings::Set<EnableOptimizerSetting>(context, SetScope::SESSION, Value::BOOLEAN(false));
			try {
				const bool fail_prepare = MetadataLocator::TestPoint(caller, "refresh_cache_prepare_error");
				prepared = connection.Prepare(
				    fail_prepare ? "SELECT __openivm_missing_prepare_test_column FROM range(1)" : sql);
			} catch (...) {
				RestoreOptimizer(settings, saved);
				throw;
			}
			RestoreOptimizer(settings, saved);
		}
		if (prepared->HasError()) {
			auto &error = prepared->GetErrorObject();
			if (error.Type() == ExceptionType::PARSER || error.Type() == ExceptionType::BINDER ||
			    error.Type() == ExceptionType::NOT_IMPLEMENTED) {
				// PREPARE errors invalidate the active DuckDB transaction. Retry only after
				// rolling back every earlier statement in this attempt.
				throw RefreshPlanCachePrepareException(error.RawMessage());
			}
			return make_uniq<QueryResult>(error);
		}
		auto &properties = prepared->GetStatementProperties();
		if (!properties.bound_all_parameters || properties.always_require_rebind ||
		    properties.parameter_count != parameters.size() ||
		    !CurrentCatalogs(properties, catalog, bool(append_target))) {
			profiler.AddStep("refresh_plan_cache_bypass", start, "DuckDB did not produce a reusable native plan");
			return connection.Query(statement);
		}
		// Bound both the number of retained physical plans and the size of SQL keys.
		if (entries.size() == MAX_CACHED_PLANS) {
			entries.erase(SmallestPlan());
		}
		entries.push_front({catalog, sql, std::move(environment), std::move(prepared), bool(append_target)});
		profiler.AddStep("refresh_plan_cache_prepare", start);
		return Run(parameters, append_target);
	}

private:
	ClientContext &caller;
	static constexpr idx_t MAX_CACHED_PLANS = 4;
	struct Entry {
		string catalog;
		string sql;
		Value environment;
		unique_ptr<PreparedStatement> prepared;
		bool read_only;
	};
	std::list<Entry> entries;

	std::list<Entry>::iterator SmallestPlan() {
		return std::min_element(entries.begin(), entries.end(),
		                        [](const Entry &a, const Entry &b) { return a.sql.size() < b.sql.size(); });
	}

	static void RestoreOptimizer(LocalUserSettings &settings, const Value &saved) {
		if (saved.IsNull()) {
			settings.ClearSetting(EnableOptimizerSetting::SettingIndex);
		} else {
			settings.SetUserSetting(EnableOptimizerSetting::SettingIndex, saved);
		}
	}

	bool CurrentCatalogs(const StatementProperties &properties, const string &catalog, bool read_only) {
		if (properties.read_databases.empty() || properties.modified_databases.empty() != read_only) {
			return false;
		}
		const auto current = [&](const Identifier &name, const StatementProperties::CatalogIdentity &identity) {
			return StringUtil::CIEquals(name.GetIdentifierName(), catalog) &&
			       CheckCatalogIdentity(*connection.context, name, identity);
		};
		bool valid = true;
		connection.context->RunFunctionInTransaction([&] {
			for (auto &read : properties.read_databases) {
				valid = valid && current(read.first, read.second);
			}
			for (auto &write : properties.modified_databases) {
				valid = valid && current(write.first, write.second.identity);
			}
		});
		return valid;
	}

	unique_ptr<QueryResult> Run(vector<Value> &parameters, optional_ptr<TableDescription> append_target) {
		auto result = entries.front().prepared->Execute(parameters);
		if (result->HasError()) {
			entries.pop_front();
		} else if (append_target) {
			auto rows = result->TakeCollection();
			connection.Append(*append_target, *rows);
		}
		return result;
	}
};

static constexpr idx_t MAX_REFRESH_CACHE_SQL_BYTES = idx_t {4} * 1024 * 1024;

static bool CacheableFullRefreshInsert(const string &statement, const string &view_name) {
	constexpr char prefix[] = "INSERT INTO ";
	constexpr idx_t prefix_length = sizeof(prefix) - 1;
	if (statement.size() > MAX_REFRESH_CACHE_SQL_BYTES ||
	    !StringUtil::CIEquals(statement.substr(0, prefix_length), prefix)) {
		return false;
	}
	idx_t end = 0;
	auto target = SqlUtils::ReadQualifiedIdentifier(statement, prefix_length, end);
	return !target.empty() && (StringUtil::CIEquals(target.back(), IncrementalTableNames::DataTableName(view_name)) ||
	                           StringUtil::CIEquals(target.back(), PublishedViewName(view_name)));
}

static unique_ptr<ParameterExpression> RefreshPlanParameter(idx_t number) {
	auto parameter = make_uniq<ParameterExpression>();
	parameter->IdentifierMutable() = Identifier(to_string(number));
	return parameter;
}

static bool ReplaceRefreshWatermark(ParsedExpression &expression, const vector<Value> &watermarks,
                                    vector<Value> &parameters) {
	if (expression.GetExpressionClass() != ExpressionClass::COMPARISON) {
		return false;
	}
	auto &comparison = expression.Cast<ComparisonExpression>();
	if (comparison.Left().GetExpressionClass() != ExpressionClass::COLUMN_REF ||
	    !StringUtil::CIEquals(comparison.Left().Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName(),
	                          openivm::TIMESTAMP_COL) ||
	    comparison.Right().GetExpressionClass() != ExpressionClass::CAST) {
		return false;
	}
	auto &cast = comparison.RightMutable()->Cast<CastExpression>();
	auto target = cast.TargetType().ToString();
	if ((!StringUtil::CIEquals(target, "TIMESTAMP") && !StringUtil::CIEquals(target, "TIMESTAMP_US")) ||
	    cast.IsTryCast() || cast.Child().GetExpressionClass() != ExpressionClass::CONSTANT) {
		return false;
	}
	auto cutoff =
	    cast.Child().Cast<ConstantExpression>().GetLiteral().ToValue().DefaultTryCastAs(LogicalType::TIMESTAMP);
	if (!cutoff || std::none_of(watermarks.begin(), watermarks.end(),
	                            [&](const Value &watermark) { return Value::NotDistinctFrom(*cutoff, watermark); })) {
		return false;
	}
	// Number scan predicates independently, even when two inputs share a watermark.
	parameters.push_back(std::move(*cutoff));
	cast.ChildMutable() = RefreshPlanParameter(parameters.size());
	return true;
}

// The original SQL is retained for fallback and archival. Only the delta-producing INSERT
// can use a template. Its input watermark and output timestamp are bound for each execution.
static string ParameterizeRefreshDelta(Connection &con, const string &statement, const string &view_name,
                                       const vector<Value> &watermarks, vector<Value> &parameters,
                                       unique_ptr<TableDescription> &append_target) {
	auto &context = *con.context;
	if (statement.size() > MAX_REFRESH_CACHE_SQL_BYTES || statement.find("INSERT INTO ") == string::npos ||
	    std::none_of(watermarks.begin(), watermarks.end(),
	                 [&](const Value &watermark) { return statement.find(watermark.ToString()) != string::npos; })) {
		return {};
	}
	Parser parser(SqlUtils::BuiltinParserOptions(context));
	try {
		parser.ParseQuery(statement);
	} catch (const ParserException &) {
		return {};
	}
	if (parser.statements.size() != 1 || parser.statements.front()->type != StatementType::INSERT_STATEMENT ||
	    !parser.statements.front()->named_param_map.empty()) {
		return {};
	}
	auto &insert = *parser.statements.front()->Cast<InsertStatement>().node;
	auto &target = insert.qualified_name;
	if (!StringUtil::CIEquals(target.Name().GetIdentifierName(), SqlUtils::DeltaName(view_name)) ||
	    !insert.select_statement || insert.select_statement->node->type != QueryNodeType::SELECT_NODE ||
	    std::find(insert.columns.begin(), insert.columns.end(), Identifier(openivm::TIMESTAMP_COL)) !=
	        insert.columns.end()) {
		return {};
	}
	vector<Value> bound_watermarks;
	std::function<void(unique_ptr<ParsedExpression> &)> visit = [&](unique_ptr<ParsedExpression> &expression) {
		if (!ReplaceRefreshWatermark(*expression, watermarks, bound_watermarks)) {
			ParsedExpressionIterator::EnumerateChildren(*expression, visit);
		}
	};
	ParsedExpressionIterator::EnumerateQueryNodeChildren(insert, visit);
	if (bound_watermarks.empty()) {
		return {};
	}
	// DuckDB binds INSERT defaults even when all columns are supplied. Prepare the input
	// SELECT and pass its rows through DuckDB's existing INSERT appender in this transaction.
	auto description = con.TableInfo(target.Catalog(), target.Schema(), target.Name());
	auto &select = insert.select_statement->node->Cast<SelectNode>();
	Identifier timestamp_column(openivm::TIMESTAMP_COL);
	if (!description || description->readonly || !select.cte_map.map.empty() ||
	    description->columns.size() != insert.columns.size() + 1) {
		return {};
	}
	for (idx_t i = 0; i < insert.columns.size(); i++) {
		if (description->columns[i].Name() != insert.columns[i] || description->columns[i].Generated()) {
			return {};
		}
	}
	auto &column = description->columns.back();
	if (column.Name() != timestamp_column || column.Type() != LogicalType::TIMESTAMP || !column.HasDefaultValue() ||
	    column.DefaultValue().ToString() != openivm::UTC_NOW_SQL) {
		return {};
	}
	select.cte_map = std::move(insert.cte_map);
	bound_watermarks.push_back(Value::TIMESTAMP(MetaTransaction::Get(context).GetCurrentTransactionStartTimestamp()));
	select.select_list.push_back(
	    make_uniq<CastExpression>(LogicalType::TIMESTAMP, RefreshPlanParameter(bound_watermarks.size())));
	parameters = std::move(bound_watermarks);
	append_target = std::move(description);
	return insert.select_statement->ToString();
}

static vector<string> StableDistinctColumns(Connection &con, const DuckLakeRefreshHints &hints) {
	vector<string> columns;
	auto proof = con.Query(hints.set_check);
	if (proof->HasError() || proof->RowCount() != 1 || proof->ColumnCount() != hints.set_columns.size()) {
		return columns;
	}
	for (idx_t col = 0; col < proof->ColumnCount(); ++col) {
		auto ok = proof->Collection().GetValue(col, 0);
		if (!ok.IsNull() && ok.GetValue<bool>()) {
			columns.push_back(hints.set_columns[col]);
		}
	}
	return columns;
}

// Generate and execute refresh SQL for a single view while the caller owns the mutation gate.
// When openivm_adaptive_refresh is on, also computes a cost estimate before execution
// and records execution history for the learned cost model.
static void RefreshViewAttempt(ClientContext &context, const RefreshTarget &target, bool skip_empty_refresh,
                               const string &after_hook, idx_t attempt, bool allow_reclassification,
                               bool allow_plan_cache) {
	const auto &view_catalog_name = target.view_catalog_name;
	const auto &view_schema_name = target.view_schema_name;
	const auto &vn = target.view_name;
	const bool cross_system = target.cross_system;
	MVProfiler profiler(context, "total_refresh", vn, view_catalog_name);
	profiler.AddMeasuredStep("acquire_locks", 0, "database mutation gate pre-acquired");
	Connection probe_con(*context.db.get());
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
	const bool reclassified = allow_reclassification && view_record &&
	                          TryReclassifyView(context, probe_con, probe_meta, metadata_location, *view_record,
	                                            view_catalog_name, view_schema_name);
	if (reclassified) {
		view_record = probe_meta.LoadView(vn);
	}
	// Served from the record rather than another metadata read.
	const string display_name = DisplayViewName(probe_meta, view_schema_name, vn);
	// Before anything reads source deltas, including the empty-delta shortcut below.
	if (view_record) {
		LoadDuckLakeParentLocations(probe_con, *view_record);
	}
	bool pinned_probe = cross_system && !split_protocol && view_record && skip_empty_refresh &&
	                    context.transaction.IsAutoCommit() && probe_meta.IsDuckLakeCatalog(view_catalog_name);
	if (pinned_probe) {
		probe_con.BeginTransaction();
	}
	auto source_pins = PinDuckLakeSources(probe_con, probe_meta, target);
	if (view_record) {
		view_record->source_snapshots = source_pins.snapshots;
	}
	// After the pin: a source view marks its refresh before it commits maintenance changes, so every such commit
	// the pin includes is visible here. One made after the pin fails the source check, and the retry reads the marker.
	if (view_record) {
		// The catalog pin can also serve the publication and input probes. Recovery
		// markers still require a fresh read taken strictly after the pin.
		auto marker = pinned_probe ? make_uniq<Connection>(*context.db) : nullptr;
		RequireRecoveredSnapshotSources(context, marker ? *marker : probe_con, probe_meta, target, *view_record,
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
	if (allow_reclassification && !reclassified && !cross_system && view_record &&
	    probe_meta.GetViewType(vn) == RefreshType::FULL_REFRESH) {
		previous_plan = probe_meta.GetFullRefreshPlan(vn);
	}
	optional<string> skippable_plan;
	if (!previous_plan.IsNull()) {
		skippable_plan.emplace();
	}
	if (skippable_plan && !view_record->deltas.empty()) {
		// Native views can inherit a recovery marker, or have been rebuilt by
		// a replayed program that advanced their watermarks without attesting its binding.
		auto marker = view_record->view.find("refresh_in_progress");
		auto &first_source = view_record->deltas.front();
		auto refreshed_at = first_source.find("last_refresh_ts");
		if (marker != view_record->view.end() && !marker->second.IsNull() && !marker->second.GetValue<bool>() &&
		    refreshed_at != first_source.end() && !refreshed_at->second.IsNull()) {
			auto prefix = to_string(refreshed_at->second.GetValue<timestamp_t>().value) + "/";
			auto &proof = StringValue::Get(previous_plan);
			if (StringUtil::StartsWith(proof, prefix)) {
				skippable_plan = proof.substr(prefix.size());
			}
		}
	}
	// An interrupted view must recompute even without pending deltas, or its marker stays set.
	if (skip_empty_refresh && !was_interrupted) {
		auto delta_check_start = std::chrono::steady_clock::now();
		// The shortcut advances DuckLake watermarks, which only the lease holder may do.
		lease.Require(display_name);
		string reason = "no pending source changes";
		if (TrySkipEmptyRefresh(context, probe_meta, probe_con, target, &delta_activity, skippable_plan, &reason)) {
			if (pinned_probe) {
				probe_con.Commit();
			}
			profiler.AddStep("check_empty_delta", delta_check_start, reason);
			profiler.AddTotal();
			profiler.Flush();
			return;
		}
		profiler.AddStep("check_empty_delta", delta_check_start);
		if (!delta_activity.active_delta_table_names.empty() || delta_activity.requires_full_refresh) {
			precomputed_delta_activity = &delta_activity;
			if (view_record && !delta_activity.current_source_query.empty()) {
				// ComputeDelta binds through the same attempt-local record as the
				// data program. Never persist this resolution for a later attempt.
				view_record->view["sql_string"] = Value(delta_activity.current_source_query);
			}
		}
	}
	// An active standalone DuckLake refresh can plan on the same read snapshot as the
	// change probe. It still checks the current sources on a fresh connection before commit.
	const bool share_probe = pinned_probe && precomputed_delta_activity && precomputed_delta_activity->all_ducklake &&
	                         !precomputed_delta_activity->requires_full_refresh && !reclassified &&
	                         !SqlUtils::GetBoolSetting(context, "openivm_adaptive_refresh", false);
	if (pinned_probe && !share_probe) {
		probe_con.Commit();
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
	shared_ptr<RefreshPlanCache> plan_cache;
	vector<Value> plan_watermarks;
	if (allow_plan_cache && !cross_system && allow_reclassification && view_record &&
	    SqlUtils::GetBoolSetting(context, "openivm_cache_refresh_plans", false)) {
		auto type = probe_meta.GetViewType(vn);
		if (precomputed_delta_activity &&
		    (type == RefreshType::SIMPLE_PROJECTION || type == RefreshType::SIMPLE_AGGREGATE ||
		     type == RefreshType::AGGREGATE_GROUP || type == RefreshType::AGGREGATE_HAVING) &&
		    std::all_of(precomputed_delta_activity->sources.begin(), precomputed_delta_activity->sources.end(),
		                [&](const DeltaActivityResult::Source &source) {
			                return !source.ducklake && source.ok && !source.requires_full_refresh &&
			                       !source.last_update.IsNull() &&
			                       StringUtil::CIEquals(source.catalog_name, view_catalog_name);
		                })) {
			for (auto &source : precomputed_delta_activity->sources) {
				plan_watermarks.push_back(source.last_update);
			}
		}
		if (!plan_watermarks.empty() || (!previous_plan.IsNull() && !probe_meta.HasDownstreamViews(vn))) {
			plan_cache = context.registered_state->GetOrCreate<RefreshPlanCache>("openivm_refresh_plan_cache", context);
		}
	}
	optional<Connection> fresh_connection;
	if (!plan_cache) {
		fresh_connection.emplace(*context.db);
	}
	auto &exec_con = plan_cache ? plan_cache->connection : *fresh_connection;
	SqlUtils::CopyTimeZone(context, *exec_con.context);
	SqlUtils::CopyExpressionDepth(context, *exec_con.context);
	// The program runs under the view's creation-time collation and TimeZone; GenerateRefreshSQL plans under them too.
	ScopedDefaultCollation creation_collation(*exec_con.context, probe_meta.GetRefreshCollation(vn, context));
	ScopedTimeZone creation_timezone(*exec_con.context, probe_meta.GetCreationTimeZone(vn));
	TransactionalMVLockState::ShareMutationOwner(context, *exec_con.context);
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
	// Each metadata phase of the split protocol runs in one fenced transaction.
	// Returns the error, or an empty string once committed.
	auto run_metadata = [&](const string &statements, bool atomic_progress = false) -> string {
		Connection meta_con(*context.db.get());
		TransactionalMVLockState::ShareMutationOwner(context, *meta_con.context);
		if (!split_protocol && !atomic_progress) {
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
		if (view_record) {
			view_record->standalone_ducklake = standalone_ducklake;
		}
		bool atomic_ducklake_data =
		    cross_system && !split_native && (split_protocol || has_downstream || standalone_ducklake);
		// Source-delta cleanup outside the database the data transaction writes (or, for native
		// data, outside the metadata catalog) is collected instead of inlined: one transaction
		// cannot write two databases. Every data step that runs in a transaction collects it.
		vector<string> deferred_cleanup;
		bool collect_cleanup = !cross_system || split_native || atomic_ducklake_data;
		RefreshCompileProfile compile_profile;
		ProjectionDeleteRetryPlan delete_retry_plan;
		DuckLakeRefreshHints lake_hints;
		auto &stable_write = lake_hints.stable_rank;
		bool disable_row_group_pruner = false;
		auto generate_start = std::chrono::steady_clock::now();
		string sql =
		    GenerateRefreshSQL(context, target, cross_system ? &meta_pre_sql : nullptr,
		                       cross_system ? &meta_post_sql : nullptr, profiler.Enabled() ? &compile_profile : nullptr,
		                       precomputed_delta_activity, adaptive_refresh ? &cost_estimate : nullptr,
		                       /*facts=*/nullptr, /*metadata_connection=*/nullptr, &delete_retry_plan,
		                       /*write_query_file=*/true, collect_cleanup ? &deferred_cleanup : nullptr, view_record,
		                       /*guard_nonfinite_repair=*/true, &disable_row_group_pruner, bool(plan_cache),
		                       after_hook.empty() && !was_interrupted && !reclassified ? &lake_hints : nullptr,
		                       share_probe ? &probe_con : nullptr);
		if (share_probe) {
			probe_con.Commit();
		}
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
		// DuckDB already returns the number of rows written. A difference
		// between inserts and deletes makes a bag cancellation probe redundant.
		auto backing = IncrementalTableNames::DataTableName(vn);
		int64_t inserted = -1, deleted = -1, stage_rows = -1;
		bool kept_ranks = false;
		vector<string> stable_sets;
		auto execute_program = [&](const string &program, const ProjectionDeleteRetryPlan *retry_plan) {
			inserted = deleted = stage_rows = -1;
			kept_ranks = false;
			stable_sets.clear();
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
			const bool count_rows = standalone_ducklake && WritesTable(program, "DELETE FROM ", backing) &&
			                        WritesTable(program, "INSERT INTO ", backing);
			bool split_program = count_rows || plan_cache || profiler.Enabled() ||
			                     (retry_plan && retry_plan->IsActive()) || lease.Active() || crash_after_view_delta ||
			                     fail_data_statement;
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
				string delta_template;
				vector<Value> parameters;
				unique_ptr<TableDescription> append_target;
				if (plan_cache && !plan_watermarks.empty()) {
					delta_template =
					    ParameterizeRefreshDelta(exec_con, statement, vn, plan_watermarks, parameters, append_target);
				}
				if (plan_cache && (!delta_template.empty() ||
				                   (!previous_plan.IsNull() && CacheableFullRefreshInsert(statement, vn)))) {
					program_result =
					    plan_cache->Execute(statement, delta_template.empty() ? statement : delta_template, parameters,
					                        view_catalog_name, vn, probe_meta, profiler, append_target.get());
				} else {
					unique_ptr<SQLStatement> scoped;
					if (lake_hints.transient_left_keys && stmt_idx == 2 && statements.size() == 4 && tx_open &&
					    !plan_cache && precomputed_delta_activity) {
						scoped = BindSharedDuckLakeLookups(context, exec_con, statement, *precomputed_delta_activity,
						                                   profiler);
					}
					program_result = scoped ? exec_con.Query(std::move(scoped)) : exec_con.Query(statement);
				}
				if (profiler.Enabled()) {
					profiler.AddStep("execute_refresh_sql_stmt", stmt_start,
					                 "statement=" + to_string(stmt_idx + 1) + "/" + to_string(statements.size()) +
					                     ", bytes=" + to_string(statements[stmt_idx].size()) +
					                     ", sql=" + SqlUtils::SQLStatementPreview(statements[stmt_idx]));
				}
				if (program_result->HasError()) {
					break;
				}
				if (count_rows &&
				    program_result->GetStatementProperties().return_type == StatementReturnType::CHANGED_ROWS &&
				    program_result->RowCount() == 1 && program_result->ColumnCount() == 1 &&
				    program_result->GetTypes()[0] == LogicalType::BIGINT) {
					auto type = program_result->GetStatementType();
					// Only the two scoped writes depend on this temporary key set.
					// Keep the DROP and the usual source checks and watermark advance.
					if (lake_hints.transient_left_keys && stmt_idx == 0 && statements.size() == 4 &&
					    type == StatementType::CREATE_STATEMENT &&
					    StringUtil::StartsWith(statements.back(), "DROP TABLE IF EXISTS ")) {
						auto count = program_result->Collection().GetValue(0, 0);
						if (!count.IsNull() && count.GetValue<int64_t>() == 0) {
							profiler.AddMeasuredStep("empty_left_join_keys", 0);
							stmt_idx += 2;
						}
					}
					if (type == StatementType::CREATE_STATEMENT && !lake_hints.pair_stage.empty() &&
					    StringUtil::StartsWith(statement, lake_hints.pair_stage)) {
						auto count = program_result->Collection().GetValue(0, 0);
						stage_rows = stage_rows == -1 && !count.IsNull() ? count.GetValue<int64_t>() : -2;
						if (stage_rows > 0 && !lake_hints.set_check.empty()) {
							auto checked = std::chrono::steady_clock::now();
							stable_sets = StableDistinctColumns(exec_con, lake_hints);
							profiler.AddStep("distinct_support", checked, "columns=" + to_string(stable_sets.size()));
						}
					}
					auto insert = type == StatementType::INSERT_STATEMENT;
					if ((insert || type == StatementType::DELETE_STATEMENT) &&
					    WritesTable(statement, insert ? "INSERT INTO " : "DELETE FROM ", backing)) {
						auto count = program_result->Collection().GetValue(0, 0);
						if (insert && statement == stable_write.statement && !count.IsNull()) {
							kept_ranks = count.GetValue<int64_t>() > 0;
						}
						auto &rows = insert ? inserted : deleted;
						// Use only an unambiguous single delete/insert pair.
						rows = rows == -1 && !count.IsNull() ? count.GetValue<int64_t>() : -2;
					}
				}
				read_repair_flag(*program_result);
				if (crash_after_view_delta && WritesTable(statement, "INSERT INTO ", SqlUtils::DeltaName(vn))) {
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
			auto actual_plan = ReadFullRefreshPlanSignature(exec_con, probe_meta, vn, view_catalog_name);
			auto timestamp = MetaTransaction::Get(*exec_con.context).GetCurrentTransactionStartTimestamp();
			auto proof = actual_plan.empty() ? "" : to_string(timestamp.value) + "/" + actual_plan;
			if (proof != StringValue::Get(previous_plan)) {
				// A replay carries this literal timestamp rather than attesting the replay's binding.
				sql += "\nUPDATE " + metadata_location.Table(openivm::VIEWS_TABLE) +
				       " SET full_refresh_plan = " + Value(proof).ToSQLString() + " WHERE " +
				       RefreshMetadata::ViewKeyPredicate(vn) + ";\n";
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
			// Native query excerpts describe the generated program, not the user's SQL,
			// and can truncate storage keys before SQL-name substitution is possible.
			auto error = result->GetError();
			auto excerpt = error.find("\n\nLINE ");
			if (excerpt != string::npos) {
				error.resize(excerpt);
			}
			throw Exception(ExceptionType::EXECUTOR,
			                "IVM refresh of '" + display_name + "' failed: " +
			                    SqlUtils::ReplaceAllOccurrences(error, vn, probe_meta.GetViewSQLName(vn)));
		}
		if (!after_hook.empty()) {
			// Hooks are user SQL: they run under the caller's collation, TimeZone and Calendar, not the view's.
			ScopedDefaultCollation hook_collation(*exec_con.context,
			                                      Value(Settings::Get<DefaultCollationSetting>(context)));
			auto view_timezone = SessionTimeZone::Capture(*exec_con.context);
			SessionTimeZone::Capture(context).Restore(*exec_con.context);
			try {
				SqlUtils::QueryOrThrow<InvalidInputException>(exec_con, after_hook, "after-hook for '%s' failed: %s",
				                                              display_name);
			} catch (...) {
				view_timezone.Restore(*exec_con.context);
				throw;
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
			auto commit_start = std::chrono::steady_clock::now();
			exec_con.Commit();
			profiler.AddStep("commit", commit_start);
			tx_open = false;
			archive_handled = !cross_system;
		}
		if (cross_system) {
			MetadataLocator::FailPoint(context, "after_data_commit");
		}
		InjectConcurrentCommit(context, "concurrent_commit_after_data", attempt);
		// Read the post-commit snapshot on the connection that will publish it.
		// Manifest probes still have their own connection so a failed optional
		// probe cannot abort the publication transaction.
		if (standalone_ducklake) {
			exec_con.BeginTransaction();
			tx_open = true;
		}
		bool catalog_unchanged = false;
		if (standalone_ducklake && !source_pins.sources.empty()) {
			// The transaction may have committed an MV snapshot after the pre-commit source
			// check. Verify sources again before advancing their watermarks past that snapshot.
			auto verify_start = std::chrono::steady_clock::now();
			auto verified = RequireUnchangedSources(context, source_pins, display_name, &exec_con);
			advance_watermarks(verified);
			// A zero-row write may leave the entire catalog at the pinned
			// version. Replacing the publication in that case would needlessly
			// change the schema version for every subsequent reader.
			auto current = verified.find(view_catalog_name);
			auto pinned = source_pins.snapshots.find(view_catalog_name);
			catalog_unchanged =
			    current != verified.end() && pinned != source_pins.snapshots.end() && current->second == pinned->second;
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
		// Interrupted or explicit repair may need to publish an earlier data commit.
		bool reuse_publication =
		    catalog_unchanged && view_record && !was_interrupted && !reclassified && skip_empty_refresh &&
		    after_hook.empty() &&
		    !StringUtil::CIEquals(SqlUtils::GetStringSetting(context, "openivm_refresh_mode"), "full");
		string nonempty_hint, stable_change, covered_key, set_change, advanced_order;
		auto publication_start = std::chrono::steady_clock::now();
		if (cross_system && !reuse_publication &&
		    IsSnapshotPublication(*exec_con.context, view_catalog_name, internal_schema_name, vn)) {
			lease.Require(display_name);
			auto publication = probe_meta.GetPublishedQuery(vn);
			if (publication.IsNull()) {
				throw CatalogException("Could not read snapshot publication query for '%s'", vn);
			}
			auto prefix = SqlUtils::QualifiedPrefix(view_catalog_name, internal_schema_name);
			auto data = prefix + SqlUtils::QuoteIdentifier(backing);
			auto version = ReadDuckLakeRefreshSnapshot(exec_con, view_catalog_name, true);
			publish_sql = BuildSnapshotPublicationSQL(prefix + SqlUtils::QuoteIdentifier(PublishedViewName(vn)), data,
			                                          publication.ToString(), version);
			if (standalone_ducklake && version >= 0 && (kept_ranks || (inserted >= 0 && deleted > 0))) {
				auto oid = Catalog::GetCatalog(*exec_con.context, Identifier(view_catalog_name)).GetOid();
				auto change = DuckLakePublicationKey(oid, data, version);
				// A staged winner always replaces its key. A row of the FULL OUTER
				// diff yields an insert unless it is an unmatched deletion.
				if (deleted > 0 && deleted <= stage_rows && inserted == stage_rows) {
					covered_key = change + ":paired:" + lake_hints.paired_key;
					set_change = change;
					if (!lake_hints.advanced_order.empty()) {
						advanced_order = change + ":newer:" + lake_hints.advanced_order;
					}
				}
				if (kept_ranks) {
					stable_change = std::move(change);
				} else if (inserted != deleted) {
					nonempty_hint = std::move(change);
				} else if (executed_program->find("openivm_window_changed_" + vn) != string::npos) {
					// A compact write already discarded unchanged rows. This hint
					// only keeps work and is only useful for a complete projection.
					nonempty_hint = change + ":compact";
				}
			}
			set_archived_program();
			data_may_be_committed = true;
			SqlUtils::QueryOrThrow(exec_con, publish_sql, "Could not advance snapshot publication for '%s': %s", vn);
		}
		if (standalone_ducklake) {
			exec_con.Commit();
			tx_open = false;
		}
		if (!stable_change.empty()) {
			// A join looking up only these columns need not reread both
			// change feeds. The consumer must prove this is its sole change.
			for (auto &pair : {vector<string> {stable_write.key, stable_write.rank},
			                   vector<string> {stable_write.rank, stable_write.key}}) {
				RememberDuckLakeProjection(context, stable_change + ":join:" + NetDeltaProbeSQL(pair, ""), true);
				auto row = "ROW(" + StringUtil::Join(pair, ", ") + ")";
				RememberDuckLakeProjection(context, stable_change + ":window:" + row, true);
			}
		}
		if (!set_change.empty()) {
			if (lake_hints.entire_partition && !lake_hints.paired_key.empty()) {
				RememberDuckLakeProjection(
				    context, set_change + ":partition:" + SqlUtils::QuoteIdentifier(lake_hints.paired_key), true);
			}
			for (auto &key : stable_sets) {
				RememberDuckLakeProjection(context, set_change + ":distinct:" + key, true);
			}
		}
		RememberDuckLakeProjection(context, advanced_order, true);
		RememberDuckLakeProjection(context, covered_key, true);
		if (!nonempty_hint.empty()) {
			RememberDuckLakeProjection(context, nonempty_hint, false);
		}
		if (!publish_sql.empty()) {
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
					// The check describes these source rows even if the watermark write fails.
					// It is reusable only by an insertion feed starting at this exact pin.
					if (pin.first == lake_hints.normalized_catalog && !lake_hints.normalized_proof.empty()) {
						RememberDuckLakeProjection(context, lake_hints.normalized_proof + to_string(pin.second),
						                           lake_hints.normalized);
					}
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
			// The local DuckLake protocol has already committed the data and
			// publication. Advance the native watermarks and clear the recovery
			// marker in one commit. On rollback the old watermarks remain and
			// the separately committed interruption marker stays set.
			bool atomic_progress = standalone_ducklake && metadata_location.IsNative() && precomputed_delta_activity &&
			                       precomputed_delta_activity->all_ducklake;
			auto meta_error = run_metadata(meta_post_sql, atomic_progress);
			if (!meta_error.empty()) {
				string recovery;
				if (lease.Active()) {
					// Our data may have committed after a takeover. Force recomputation even
					// if the new owner already cleared the marker.
					string poison_error;
					try {
						Connection poison_con(*context.db.get());
						auto poisoned = poison_con.Query(
						    "UPDATE " + metadata_location.Table(openivm::VIEWS_TABLE) +
						    " SET refresh_in_progress = true, refresh_epoch = COALESCE(refresh_epoch, 0) + 1 "
						    "WHERE " +
						    RefreshMetadata::ViewKeyPredicate(vn));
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
			Connection cleanup_con(*context.db.get());
			TransactionalMVLockState::ShareMutationOwner(context, *cleanup_con.context);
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
			// Record "full" when openivm_refresh_mode = 'full' or the adaptive cost model picked
			// full recompute; otherwise record the selected refresh strategy label.
			string method = cost_estimate.strategy_label;
			if (cost_estimate.ShouldRecompute() ||
			    StringUtil::CIEquals(SqlUtils::GetStringSetting(context, "openivm_refresh_mode"), "full")) {
				method = "full";
			}

			RefreshMetadata(exec_con).RecordRefreshHistory(
			    vn, method, cost_estimate.incremental_compute, cost_estimate.incremental_upsert,
			    cost_estimate.recompute_compute, cost_estimate.recompute_replace, duration_ms);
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
	} catch (const RefreshPlanCachePrepareException &) {
		rollback_open_transaction();
		throw;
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
			string retraction = "UPDATE " + metadata_location.Table(openivm::VIEWS_TABLE) +
			                    " SET refresh_in_progress = false WHERE " + RefreshMetadata::ViewKeyPredicate(vn);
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
                                  const string &after_hook, bool allow_reclassification) {
	bool allow_plan_cache = true;
	idx_t attempt = 0;
	while (true) {
		try {
			RefreshViewAttempt(context, target, skip_empty_refresh, after_hook, attempt, allow_reclassification,
			                   allow_plan_cache);
			return;
		} catch (const RefreshPlanCachePrepareException &) {
			allow_plan_cache = false;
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

// Ignore order-only churn when all winners are interchangeable. First prove
// the bag of (partition, payload) is unchanged for every lookup. Then check
// that no touched key has a different payload in the pinned current rows.
static bool UnchangedRankedLookups(Connection &con, const WindowRankedLookup &lookups, const string &delta,
                                   const string &current, const string &change) {
	// Constant per single key implies constant on each finer composite partition.
	auto &value = lookups.value;
	auto &keys = lookups.keys;
	if (value.empty() || keys.size() < 2 || std::find(keys.begin(), keys.end(), value) != keys.end() ||
	    !std::all_of(lookups.composite.begin(), lookups.composite.end(),
	                 [&](auto &col) { return std::find(keys.begin(), keys.end(), col) != keys.end(); })) {
		return false;
	}
	// Use a single scan of the current rows, with a mark join per key.
	// If any group changed multiplicity we cannot skip. Otherwise every
	// group in d had both a removal and an insertion, so it supplies
	// exactly the witnesses needed to check the current rows.
	vector<string> checks;
	string replaced;
	for (auto &key : keys) {
		// A staged replacement deleted the entire partition. If the signed bag cancels
		// and has a single tuple per touched key, the current payload is constant for
		// that key. Other orderings still need the current rows, including unchanged peers.
		if (replaced.empty() && !change.empty() &&
		    LookupDuckLakeProjection(*con.context, change + ":partition:" + key, "").value_or(false)) {
			replaced = " UNION ALL SELECT 1 FROM d GROUP BY " + key + " HAVING count(*) > 1";
			continue;
		}
		checks.push_back("EXISTS (SELECT 1 FROM d WHERE c." + key + " IS NOT DISTINCT FROM d." + key + " AND c." +
		                 value + " IS DISTINCT FROM d." + value + ")");
	}
	auto names = StringUtil::Join(keys, ", ") + ", " + value;
	auto weight = string(openivm::MULTIPLICITY_COL);
	ScopedDefaultCollation binary(*con.context, Value(""));
	auto result = con.Query("WITH d AS MATERIALIZED (SELECT " + names + ", sum(" + weight + ") AS " + weight +
	                        " FROM " + delta + " GROUP BY " + names + ") SELECT 1 FROM d WHERE " + weight + " <> 0" +
	                        replaced + " UNION ALL SELECT 1 FROM (SELECT * FROM " + current + ") c WHERE " +
	                        StringUtil::Join(checks, " OR ") + " LIMIT 1");
	return !result->HasError() && result->RowCount() == 0;
}

// Check the projection as a bag unless every occurrence feeds a deduplication.
static bool UnchangedDuckLakeWindowInput(ClientContext &context, RefreshMetadata &metadata, Connection &con,
                                         const string &view, DeltaActivityResult::Source &source, string &current_query,
                                         bool &distinct, bool ranked) {
	if (!source.ok || source.backfill_source_table_id || source.last_snapshot_id < 0 ||
	    source.current_snapshot_id <= source.last_snapshot_id) {
		return false;
	}
	auto query = current_query.empty() ? metadata.GetViewQuery(view) : current_query;
	auto table = SqlUtils::FullName(source.catalog_name, source.schema_name, source.source_table_name);
	WindowRankedLookup lookups;
	vector<string> sum_inputs, columns;
	try {
		auto collation = metadata.GetRefreshCollation(view, context);
		if (!collation.IsNull() && !collation.ToString().empty()) {
			return false;
		}
		ScopedDefaultCollation creation_collation(*con.context, collation);
		ScopedTimeZone timezone(*con.context, metadata.GetCreationTimeZone(view));
		ScopedViewSearchPath path(*con.context, metadata.GetCreationSearchPath(view));
		con.context->RunFunctionInTransaction([&]() {
			columns = WindowInputColumns(*con.context, query, table, distinct, ranked ? &lookups : nullptr, sum_inputs);
		});
		if (!current_query.empty() && !columns.empty()) {
			source.ranked_sum_inputs = std::move(sum_inputs);
			current_query = std::move(query);
		}
	} catch (std::exception &) {
		return false;
	}
	if (columns.empty()) {
		return false;
	}
	auto key = columns.size() == 1 ? columns.front() : "ROW(" + StringUtil::Join(columns, ", ") + ")";
	auto delta = BuildDuckLakeSignedDeltaRelation({source.catalog_name, source.schema_name, source.source_table_name},
	                                              source.last_snapshot_id, source.current_snapshot_id);
	if (ranked) {
		return UnchangedRankedLookups(con, lookups, delta,
		                              table + " AT (VERSION => " + to_string(source.current_snapshot_id) + ")",
		                              source.single_change);
	}
	auto weight = string(openivm::MULTIPLICITY_COL);
	if (!distinct) {
		if (!source.has_deletes) {
			return false;
		}
		string proof;
		if (!source.single_change.empty()) {
			// A staged winner with a date beyond the old maximum cannot
			// cancel on a projection that includes that date. Keep the
			// refresh and avoid rereading both images to prove it.
			for (auto &column : columns) {
				if (LookupDuckLakeProjection(context, source.single_change + ":newer:" + column, "").value_or(false)) {
					return false;
				}
			}
			proof = source.single_change + ":window:" + key;
			auto cached = LookupDuckLakeProjection(context, proof, source.single_change);
			if (cached) {
				return *cached;
			}
		}
		auto result =
		    con.Query("SELECT 1 FROM " + delta + " GROUP BY " + key + " HAVING sum(" + weight + ") <> 0 LIMIT 1");
		if (result->HasError()) {
			return false;
		}
		bool empty = result->RowCount() == 0;
		RememberDuckLakeProjection(context, proof, empty);
		return empty;
	}
	// Every value in this projection of the compact diff occurred on both
	// sides of the very same commit. This proves set equality only.
	if (!source.single_change.empty() &&
	    LookupDuckLakeProjection(context, source.single_change + ":distinct:" + key, "").value_or(false)) {
		return true;
	}
	// A count of zero means the last copy left. A count equal to the net
	// increase means the first copy arrived. Both change the distinct set.
	// A delete and an insert for the same key in one commit prove that the
	// key was present on both sides, even if its multiplicity changed. This
	// is not true over several commits: a key can appear and disappear.
	auto changed = "sum(" + weight + ") <> 0";
	if (!source.single_change.empty() && source.has_deletes) {
		changed += " AND min(" + weight + ") = max(" + weight + ")";
	}
	auto current = table + " AT (VERSION => " + to_string(source.current_snapshot_id) + ")";
	auto counts = "SELECT " + key + " AS k, sum(" + weight + ") AS n FROM " + delta + " GROUP BY 1 HAVING " + changed;
	// Project each changed value once. A net insertion of n rows needs n+1
	// copies now to prove it already existed. For a net removal one remaining
	// copy suffices. Stop on that witness instead of counting all equal rows.
	const string stage = "temp.main.openivm_distinct_changes";
	auto rows = con.Query("CREATE OR REPLACE TEMP TABLE " + stage + " AS " + counts);
	if (rows->HasError() || rows->RowCount() != 1) {
		return false;
	}
	auto groups = rows->Collection().GetValue(0, 0).GetValue<int64_t>();
	if (groups == 0) {
		return true;
	}
	if (groups == 1) {
		const string threshold = "(SELECT greatest(n, 0) FROM " + stage + ")";
		auto witness = con.Query("SELECT 1 FROM (SELECT 1 FROM " + current + " WHERE " + key +
		                         " IS NOT DISTINCT FROM (SELECT k FROM " + stage + ") LIMIT (" + threshold +
		                         " + 1)) copies HAVING count(*) > " + threshold);
		return !witness->HasError() && witness->RowCount() != 0;
	}
	// Any subset with enough copies proves presence. Start with one vector
	// of matches per changed value. If skew hides a rare value, widen to
	// one row group and finally to the full snapshot.
	auto witnessed = [&](const string &limit) {
		auto result = con.Query("WITH d AS (SELECT *, row_number() OVER () AS g FROM " + stage +
		                        "), matches AS (SELECT d.g, d.n FROM (SELECT " + key + " AS k FROM " + current +
		                        ") s JOIN d ON s.k IS NOT DISTINCT FROM d.k" + limit +
		                        ") SELECT 1 FROM (SELECT g FROM matches GROUP BY g HAVING count(*) > max(n)) witnessed "
		                        "HAVING count(*) = " +
		                        to_string(groups));
		return !result->HasError() && result->RowCount() == 1;
	};
	auto keys = static_cast<idx_t>(groups);
	return (keys < DEFAULT_ROW_GROUP_SIZE / STANDARD_VECTOR_SIZE &&
	        witnessed(" LIMIT " + to_string(keys * STANDARD_VECTOR_SIZE))) ||
	       (keys <= DEFAULT_ROW_GROUP_SIZE && witnessed(" LIMIT " + to_string(DEFAULT_ROW_GROUP_SIZE))) ||
	       witnessed("");
}

static bool TrySkipEmptyRefresh(ClientContext &context, RefreshMetadata &metadata, Connection &con,
                                const RefreshTarget &target, DeltaActivityResult *active_activity,
                                const optional<string> &full_refresh_plan, string *reason) {
	const auto &view_name = target.view_name;
	// An explicit recompute is also a repair path when no source deltas were captured.
	if (!SqlUtils::GetBoolSetting(context, "openivm_skip_empty_deltas", true) ||
	    StringUtil::CIEquals(SqlUtils::GetStringSetting(context, "openivm_refresh_mode"), "full")) {
		return false;
	}
	auto type = metadata.GetViewType(view_name);
	const bool full_refresh = type == RefreshType::FULL_REFRESH;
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
	const bool use_publications =
	    active_activity && target.cross_system &&
	    (type == RefreshType::WINDOW_PARTITION || type == RefreshType::SIMPLE_PROJECTION ||
	     (type == RefreshType::AGGREGATE_GROUP && delta_tables.size() == 1 && !metadata.HasJoin(view_name)));
	auto activity = BuildDeltaActivityResult(metadata, con, target, delta_tables, use_publications);
	if (active_activity && activity.all_ducklake && !activity.requires_full_refresh && activity.tables_with_changes &&
	    type == RefreshType::WINDOW_PARTITION) {
		RefreshMetadata::WindowPartitionLineage lineage;
		metadata.GetWindowPartitionLineage(view_name, lineage);
		auto unscoped =
		    activity.tables_with_changes == 1 && (metadata.GetWindowPartitionColumns(view_name).empty() ||
		                                          !lineage.proven_columns || lineage.proven_columns->empty());
		for (auto &source : activity.sources) {
			if (!source.has_changes) {
				continue;
			}
			// A changed lookup outside the keyed plan forces a whole-view comparison.
			// Recheck keyed inputs only when the same parent feeds direct and lookup keys.
			bool ranked = false;
			if (!unscoped) {
				if (!lineage.keyed_sources || !source.has_deletes) {
					continue;
				}
				bool covered = false, direct = false, lookup = false;
				for (auto &op : lineage.ops) {
					if (ResolveDeltaMetadataKey(metadata, view_name, op.source, delta_tables) ==
					    source.delta_table_name) {
						covered = true;
						direct |= op.kind == WindowLineageKind::DIRECT;
						lookup |= op.kind == WindowLineageKind::LOOKUP;
					}
				}
				ranked =
				    direct && lookup && activity.tables_with_changes == 1 && !activity.current_source_query.empty();
				if (covered && !ranked) {
					continue;
				}
			}
			bool distinct = false;
			if (!UnchangedDuckLakeWindowInput(context, metadata, con, view_name, source, activity.current_source_query,
			                                  distinct, ranked)) {
				continue;
			}
			source.unchanged_projection = !distinct;
			if (activity.tables_with_changes == 1) {
				activity.ducklake_snapshot_advances.emplace_back(source.delta_table_name, source.current_snapshot_id,
				                                                 -1);
				if (reason) {
					*reason = ranked     ? "unchanged ranked lookups"
					          : distinct ? "unchanged distinct input"
					                     : "unchanged window input";
				}
				activity.active_delta_table_names.clear();
				break;
			}
		}
	}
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
		if (ReadFullRefreshPlanSignature(con, metadata, view_name, target.view_catalog_name) != *full_refresh_plan) {
			return false;
		}
	}

	// Idle inputs often share a watermark. Identity backfills are table-specific.
	std::map<int64_t, vector<string>> advances;
	for (auto &advance : activity.ducklake_snapshot_advances) {
		if (advance.snapshot_id < 0) {
			continue;
		}
		if (advance.source_table_id >= 0) {
			metadata.UpdateDuckLakeRefreshMetadata(view_name, {advance.table_name}, advance.snapshot_id,
			                                       advance.source_table_id);
		} else {
			advances[advance.snapshot_id].push_back(advance.table_name);
		}
	}
	for (auto &batch : advances) {
		metadata.UpdateDuckLakeRefreshMetadata(view_name, batch.second, batch.first);
	}
	OPENIVM_DEBUG_PRINT("[UPSERT] All delta tables empty — skipping refresh for '%s'\n", view_name.c_str());
	return true;
}

// Custom SQL to run before/after/instead of IVM; both outputs stay empty without a hook.
static void ReadRefreshHook(Connection &con, const string &view_name, string &hook_sql, string &hook_mode) {
	auto rows = con.Query("SELECT hook_sql, mode FROM openivm_refresh_hooks WHERE " +
	                      RefreshMetadata::ViewKeyPredicate(view_name));
	if (!rows->HasError() && rows->RowCount() > 0) {
		hook_sql = rows->Collection().GetValue(0, 0).ToString();
		hook_mode = StringUtil::Lower(rows->Collection().GetValue(1, 0).ToString());
	}
}

// PRAGMA refresh arguments: (view), (catalog, schema, view), or (catalog, schema, attached catalog,
// attached schema, view). A pipeline resolves its first target.
static RefreshTarget ParseRefreshTarget(ClientContext &context, Connection &con, const FunctionParameters &parameters,
                                        bool pipeline) {
	RefreshTarget target;
	auto &values = parameters.values;
	if (!pipeline && (values.size() == 3 || values.size() == 5)) {
		target.view_catalog_name = StringValue::Get(values[0]);
		target.view_schema_name = StringValue::Get(values[1]);
		target.view_name = StringValue::Get(values.back());
		if (values.size() == 5) {
			target.attached_db_catalog_name = StringValue::Get(values[2]);
			target.attached_db_schema_name = StringValue::Get(values[3]);
			target.cross_system = true;
		}
		return target;
	}
	return ResolveViewCatalogFromContext(context, con, StringValue::Get(values[0]));
}

static vector<string> PipelineTargets(const FunctionParameters &parameters) {
	vector<string> targets;
	for (auto &value : parameters.values) {
		if (value.IsNull() || StringValue::Get(value).empty()) {
			throw InvalidInputException("refresh_pipeline requires non-empty materialized view names");
		}
		targets.push_back(StringValue::Get(value));
	}
	return targets;
}

static vector<string> RefreshOrder(ClientContext &context, Connection &con, RefreshMetadata &metadata,
                                   const FunctionParameters &parameters, bool pipeline, const RefreshTarget &target) {
	auto mode = StringUtil::Lower(SqlUtils::GetStringSetting(context, "openivm_cascade_refresh", "downstream"));
	if (!pipeline) {
		return metadata.CascadeOrder(target.view_name, mode);
	}
	auto targets = PipelineTargets(parameters);
	for (auto &name : targets) {
		name = ResolveViewCatalogFromContext(context, con, name).view_name;
	}
	return metadata.GetPipelineRefreshOrder(targets, mode);
}

// Keep native hooks atomic when their writes belong to the MV catalog. Hooks
// touching another catalog use the same durable retry boundary as DuckLake.
static bool AfterHookNeedsStaging(Connection &con, const string &hook_sql, const string &view_catalog) {
	auto catalog = view_catalog;
	if (catalog.empty()) {
		catalog = SqlUtils::RequireCurrentDatabase(con, "Cannot resolve after-hook catalog: %s");
	}
	for (auto &statement : con.ExtractStatements(hook_sql)) {
		auto prepared = con.Prepare(std::move(statement));
		// A script can create an object used by a later statement. If binding
		// needs those earlier effects, classify it conservatively and execute
		// the unchanged script only after the refresh commits.
		if (prepared->HasError()) {
			return true;
		}
		for (const auto &modified : prepared->GetStatementProperties().modified_databases) {
			if (!StringUtil::CIEquals(modified.first.GetIdentifierName(), catalog)) {
				return true;
			}
		}
	}
	return false;
}

static void RefreshNodeWithHooks(ClientContext &context, Connection &con, const RefreshTarget &target) {
	const auto &view_name = target.view_name;
	RefreshMetadata metadata(con);
	// Only hook paths and their errors name the view; plain refreshes skip the metadata read.
	auto display_name = [&]() {
		return DisplayViewName(metadata, target.view_schema_name, view_name);
	};
	// Hooks and the refresh they wrap share one lease on remote metadata.
	Connection lease_con(*context.db);
	RefreshLease lease(context, MetadataLocator::Resolve(context, lease_con, target.view_catalog_name), view_name);
	// Check for refresh hooks (custom SQL to run before/after/instead of IVM)
	string hook_sql;
	string hook_mode;
	// Hooks are user SQL under the caller's collation and TimeZone, re-pinned for each so one hook's SET reaches no
	// other. A failing hook fails the refresh: before/replace hooks leave the view unchanged, and a
	// staged after-hook stays pending so the next refresh retries it.
	auto run_hook = [&]() {
		Value collation(Settings::Get<DefaultCollationSetting>(context));
		auto time_zone = SessionTimeZone::Capture(context);
		Settings::Set<DefaultCollationSetting>(*con.context, SetScope::SESSION, collation);
		time_zone.Restore(*con.context);
		auto result = con.Query(hook_sql);
		Settings::Set<DefaultCollationSetting>(*con.context, SetScope::SESSION, collation);
		time_zone.Restore(*con.context);
		if (result->HasError()) {
			throw InvalidInputException("%s-hook for '%s' failed: %s", hook_mode, display_name(), result->GetError());
		}
	};
	ReadRefreshHook(con, view_name, hook_sql, hook_mode);
	bool has_refresh_hook = !hook_sql.empty();
	if (has_refresh_hook) {
		// Before any hook runs or is staged. RefreshViewAttempt repeats the check after it pins the sources.
		auto view_record = RefreshMetadata(con).LoadView(view_name);
		if (view_record) {
			RequireRecoveredSnapshotSources(context, con, metadata, target, *view_record, openivm::VIEWS_TABLE,
			                                display_name());
		}
	}

	bool pending_after_hook = false;
	bool staged_after_hook = hook_mode == "after" && has_refresh_hook &&
	                         (target.cross_system || AfterHookNeedsStaging(con, hook_sql, target.view_catalog_name));
	if (hook_mode == "after" && has_refresh_hook) {
		auto pending = SqlUtils::QueryOrThrow(
		    con, "SELECT pending_after_hook FROM openivm_views WHERE " + RefreshMetadata::ViewKeyPredicate(view_name),
		    "Cannot read pending after-hook for '%s': %s", display_name());
		pending_after_hook = pending->RowCount() && !pending->Collection().GetValue(0, 0).IsNull() &&
		                     pending->Collection().GetValue(0, 0).GetValue<bool>();
		// A repaired hook can change its target catalog while a committed
		// refresh still needs delivery. Preserve that already-staged boundary.
		staged_after_hook = staged_after_hook || pending_after_hook;
		OPENIVM_DEBUG_PRINT("[REFRESH] After-hook for %s: staged=%d pending=%d\n", view_name.c_str(), staged_after_hook,
		                    pending_after_hook);
	}
	auto mark_after_hook = [&](bool pending) {
		SqlUtils::QueryOrThrow(con,
		                       "UPDATE openivm_views SET pending_after_hook = " + string(pending ? "true" : "false") +
		                           " WHERE " + RefreshMetadata::ViewKeyPredicate(view_name),
		                       "Cannot record after-hook state for '%s': %s", display_name());
	};

	// Hook-bearing refreshes keep the old pre-hook empty skip semantics. Hook-free refreshes
	// compute the same delta activity under the view lock and reuse it during SQL generation.
	if (has_refresh_hook && !pending_after_hook) {
		lease.Require(display_name());
	}
	// An interrupted view must recompute even without pending deltas, or its marker stays set.
	bool skip_current_node = has_refresh_hook && !pending_after_hook && !metadata.IsRefreshInProgress(view_name) &&
	                         TrySkipEmptyRefresh(context, metadata, con, target, nullptr);
	if (!skip_current_node) {
		if (!hook_sql.empty() && hook_mode == "before") {
			run_hook();
		}

		if (staged_after_hook) {
			mark_after_hook(true);
		}
		if (hook_mode != "replace") {
			RefreshViewSerialized(context, target, !has_refresh_hook || pending_after_hook,
			                      !staged_after_hook && hook_mode == "after" ? hook_sql : "",
			                      !has_refresh_hook && context.transaction.IsAutoCommit());
		}

		if (!hook_sql.empty() && (staged_after_hook || hook_mode == "replace")) {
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

static void RefreshViewsLocked(ClientContext &context, const FunctionParameters &parameters, bool pipeline) {
	OPENIVM_DEBUG_PRINT("[UPSERT] RefreshViewsLocked START\n");
	Connection con(*context.db.get());
	SqlUtils::CopyTimeZone(context, *con.context);
	SqlUtils::CopyDefaultCollation(context, *con.context);
	// The pipeline preflight binds each stored query on this connection.
	SqlUtils::CopyExpressionDepth(context, *con.context);
	// Hooks run through this helper connection while the caller owns the
	// database-wide mutation gate. Give tracked DML in the hook the same logical
	// owner so delta capture re-enters the gate instead of waiting on its caller.
	TransactionalMVLockState::ShareMutationOwner(context, *con.context);
	auto target = ParseRefreshTarget(context, con, parameters, pipeline);

	// A newly configured openivm_metadata_schema takes effect for this refresh.
	RefreshMetadata::PrepareMetadataSchema(context, target.view_catalog_name, false);
	auto pipeline_metadata_location = RefreshMetadata::UseCatalog(context, con, target.view_catalog_name);
	// Only external data catalogs need a separate native metadata transaction.
	auto metadata_catalog = SqlUtils::RequireCurrentDatabase(con, "OpenIVM could not resolve metadata catalog: %s");
	target.cross_system =
	    !target.view_catalog_name.empty() && !StringUtil::CIEquals(metadata_catalog, target.view_catalog_name);

	RefreshMetadata metadata(con);
	if (!pipeline && parameters.values.size() > 1) {
		target.view_name = metadata.FindViewKey(target.view_catalog_name, target.view_schema_name,
		                                        metadata.GetViewSQLName(target.view_name));
	}
	// Check cascade mode
	auto order = RefreshOrder(context, con, metadata, parameters, pipeline, target);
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

// The delta shape (UNCHANGED, INSERT_ONLY or MIXED) of a native source's rows at or after `watermark`, as the caller's
// transaction sees them including its uncommitted rows; "" when unreadable.
static string CallerTransactionDeltaShape(ClientContext &context, const RefreshMetadata::DeltaSource &source,
                                          const Value &watermark) {
	if (watermark.IsNull()) {
		return "";
	}
	auto since = watermark.DefaultCastAs(LogicalType::TIMESTAMP).GetValue<timestamp_t>();
	auto delta = SqlUtils::TryGetTable(context, source.catalog_name, source.delta_schema_name, source.delta_table_name);
	if (!delta || !delta->IsDuckTable() || !delta->ColumnExists(Identifier(openivm::TIMESTAMP_COL)) ||
	    !delta->ColumnExists(Identifier(openivm::MULTIPLICITY_COL))) {
		return "";
	}
	auto &timestamp_column = delta->GetColumn(Identifier(openivm::TIMESTAMP_COL));
	auto &multiplicity_column = delta->GetColumn(Identifier(openivm::MULTIPLICITY_COL));
	if (timestamp_column.Type().id() != LogicalTypeId::TIMESTAMP ||
	    multiplicity_column.Type().id() != LogicalTypeId::INTEGER) {
		return "";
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
	bool changed = false;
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
			if (!multiplicities.validity.RowIsValid(mul) || multiplicity_data[mul] < 0) {
				return "MIXED";
			}
			changed = true;
		}
	}
	return changed ? "INSERT_ONLY" : "UNCHANGED";
}

// Materialized-view names, read once per transactional refresh program: an earlier node writes such a source's deltas,
// so its shape is never read in advance. Like FindViewKey, a view without a recorded catalog matches any catalog.
struct MaterializedViewNames {
	bool loaded = false;
	bool readable = false;
	unordered_set<string> keys;

	static string Key(const string &catalog, const string &schema, const string &name) {
		return StringUtil::Lower(catalog) + '\0' + StringUtil::Lower(schema) + '\0' + StringUtil::Lower(name);
	}
	bool Load(Connection &con) {
		if (!loaded) {
			loaded = true;
			auto result = con.Query("SELECT COALESCE(view_catalog, ''), COALESCE(view_schema, 'main'), "
			                        "COALESCE(view_sql_name, view_name) FROM " +
			                        string(openivm::VIEWS_TABLE));
			readable = !result->HasError();
			if (readable) {
				for (auto &row : result->Collection().Rows()) {
					keys.insert(
					    Key(row.GetValue(0).ToString(), row.GetValue(1).ToString(), row.GetValue(2).ToString()));
				}
			}
		}
		return readable;
	}
	bool Contains(const string &catalog, const string &schema, const string &name) const {
		return keys.count(Key(catalog, schema, name)) || keys.count(Key("", schema, name));
	}
};

static string BuildTransactionalRefreshViewSQL(ClientContext &context, Connection &metadata_con,
                                               const RefreshTarget &target, bool shapes_are_exact,
                                               MaterializedViewNames &view_names, Value &creation_collation,
                                               Value &creation_search_path, Value &creation_timezone) {
	const auto &view_schema_name = target.view_schema_name;
	const auto &view_name = target.view_name;
	RefreshMetadata metadata(metadata_con, &context);
	// The same single read GenerateRefreshSQL would make, shared with it and serving the collation.
	auto view_record = metadata.LoadView(view_name);
	if (view_record) {
		RequireRecoveredSnapshotSources(context, metadata_con, metadata, target, *view_record, openivm::VIEWS_TABLE,
		                                DisplayViewName(metadata, view_schema_name, view_name), true);
	}
	creation_collation = metadata.GetRefreshCollation(view_name, context);
	creation_search_path = metadata.GetCreationSearchPath(view_name);
	creation_timezone = metadata.GetCreationTimeZone(view_name);
	auto sources = metadata.GetDeltaSources(view_name);
	auto &lock_state = TransactionalMVLockState::Get(context);
	DeltaActivityResult conservative_activity;
	const bool has_join = metadata.HasJoin(view_name);
	conservative_activity.has_join = has_join || sources.size() > 1;
	conservative_activity.tables_with_changes = sources.size();
	conservative_activity.any_has_deletes = true;
	conservative_activity.all_ducklake = false;
	for (auto &source : sources) {
		conservative_activity.active_delta_table_names.push_back(source.table_name);
		if (!StringUtil::CIEquals(source.catalog_type, "ducklake")) {
			const auto &catalog = source.catalog_name.empty() ? target.view_catalog_name : source.catalog_name;
			const auto &schema = source.schema_name.empty() ? view_schema_name : source.schema_name;
			auto table =
			    BaseTableNameFromDeltaKey(RefreshMetadata::SourceTableName(source.table_name, catalog, schema));
			lock_state.VerifyRefreshSourceSnapshot(catalog, schema, table, !shapes_are_exact);
			continue;
		}
		auto loc = ResolveDuckLakeSourceLocation(metadata, target, source.table_name);
		auto last_snapshot = metadata.GetLastSnapshotId(view_name, source.table_name);
		auto snapshot = metadata.GetCurrentDuckLakeSnapshot(loc.catalog_name);
		if (snapshot < last_snapshot) {
			throw TransactionException("DuckLake snapshot for '%s' predates the refresh watermark of '%s'",
			                           source.table_name, DisplayViewName(metadata, view_schema_name, view_name));
		}
		auto activity = ProbeDuckLakeSnapshotActivity(metadata, metadata_con, view_name, source.table_name,
		                                              loc.catalog_name, loc.schema_name, last_snapshot, snapshot);
		conservative_activity.requires_full_refresh |= activity.requires_full_refresh;
		DeltaActivityResult::Source source_activity;
		source_activity.delta_table_name = source.table_name;
		source_activity.backfill_source_table_id = activity.source_table_id_to_backfill >= 0;
		conservative_activity.sources.push_back(std::move(source_activity));
	}
	OPENIVM_DEBUG_PRINT("[REFRESH] Checked %zu DuckLake sources in the caller transaction for %s\n",
	                    conservative_activity.sources.size(), view_name.c_str());

	// The planning connection cannot see transaction-local deltas, so the join rule compiles without reading them
	// (compile_only). The program runs right away in the caller's transaction, so the delta shapes it sees now are
	// exact facts for join pruning, except for sources written earlier in the program: materialized views, and all
	// sources after a refresh hook. Only joins use shapes.
	openivm::CompileFacts facts;
	facts.compile_only = true;
	if (shapes_are_exact && has_join) {
		RefreshMetadata record_reader(metadata_con);
		auto record = record_reader.LoadView(view_name);
		// A full refresh has no join terms.
		if (record && (record_reader.GetViewType(view_name) == RefreshType::FULL_REFRESH ||
		               StringUtil::CIEquals(SqlUtils::GetStringSetting(context, "openivm_refresh_mode", ""), "full"))) {
			record.reset();
		}
		if (record && view_names.Load(metadata_con)) {
			// Like SourcePredicate, a delta row without a source catalog or schema matches the source's.
			auto watermark = [&](const RefreshMetadata::DeltaSource &source) {
				for (auto &row : record->deltas) {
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
			for (auto &source : sources) {
				if (StringUtil::CIEquals(source.catalog_type, "ducklake")) {
					continue;
				}
				auto key = RefreshMetadata::SourceTableName(source.table_name, source.catalog_name, source.schema_name);
				auto table = StringUtil::CIStartsWith(key, openivm::DELTA_PREFIX)
				                 ? key.substr(string(openivm::DELTA_PREFIX).size())
				                 : key;
				if (StringUtil::CIStartsWith(table, "openivm_") ||
				    view_names.Contains(source.catalog_name, source.schema_name, table)) {
					continue;
				}
				auto shape = CallerTransactionDeltaShape(context, source, watermark(source));
				if (!shape.empty()) {
					facts.delta_shape[SqlUtils::FullName(source.catalog_name, source.schema_name, table)] = shape;
				}
			}
		}
		OPENIVM_DEBUG_PRINT("[REFRESH] Read %zu caller-transaction delta shapes for %s\n", facts.delta_shape.size(),
		                    view_name.c_str());
	}
	ScopedDisabledOptimizers disabled_optimizers(context, openivm::TEMPLATE_DATA_DEPENDENT_OPTIMIZERS);
	vector<string> deferred_cleanup;
	bool disable_row_group_pruner = false;
	auto program = GenerateRefreshSQL(context, target, nullptr, nullptr, nullptr, &conservative_activity, nullptr,
	                                  &facts, &metadata_con, nullptr, true, &deferred_cleanup, view_record,
	                                  /*guard_nonfinite_repair=*/false, &disable_row_group_pruner);
	if (disable_row_group_pruner) {
		lock_state.DisableRefreshOptimizers(context, true);
	}
	lock_state.DeferDeltaCleanup(std::move(deferred_cleanup));
	// DEFAULT now() is transaction-stable. Stamp this invocation's emitted MV deltas
	// explicitly, and use the same boundary for its metadata, so subsequent refreshes
	// can distinguish them from deltas retained for other consumers.
	auto timestamp = Value::TIMESTAMP(Timestamp::GetCurrentTimestamp()).ToSQLString() + "::TIMESTAMP";
	ParserOptions options = SqlUtils::BuiltinParserOptions(context);
	options.extensions = nullptr;
	Parser parser(options);
	parser.ParseQuery(program);
	string stamped;
	CompiledProgram archived;
	const bool archive_enabled = CompiledSQLArchiveEnabled(context);
	for (auto &statement : parser.statements) {
		if (statement->type == StatementType::INSERT_STATEMENT) {
			auto &insert = *statement->Cast<InsertStatement>().node;
			if (StringUtil::CIEquals(insert.qualified_name.Name().GetIdentifierName(),
			                         SqlUtils::DeltaName(view_name)) &&
			    std::find(insert.columns.begin(), insert.columns.end(), openivm::TIMESTAMP_COL) ==
			        insert.columns.end()) {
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
				select_parser.ParseQuery("SELECT " + projection + ", " + timestamp + " FROM (" +
				                         insert.select_statement->ToString() + ") openivm_rows" + aliases);
				insert.select_statement =
				    unique_ptr_cast<SQLStatement, SelectStatement>(std::move(select_parser.statements[0]));
			}
		}
		auto sql = statement->ToString();
		if (statement->type == StatementType::UPDATE_STATEMENT ||
		    (statement->type == StatementType::INSERT_STATEMENT &&
		     StringUtil::CIEquals(statement->Cast<InsertStatement>().node->qualified_name.Name().GetIdentifierName(),
		                          SqlUtils::DeltaName(PublishedViewName(view_name))))) {
			sql = SqlUtils::ReplaceAllOccurrences(sql, openivm::UTC_NOW_SQL, timestamp);
		}
		stamped += sql + ";\n";
		if (archive_enabled) {
			archived.statements.push_back(std::move(sql));
		}
	}
	if (!archive_enabled) {
		return stamped;
	}
	// The archive write joins the caller's transaction: it commits with the refresh,
	// a failure aborts it, and a rollback leaves no archive row.
	auto archive_location = RefreshMetadata::CurrentLocation(metadata_con);
	auto location = metadata.GetStoredViewLocation(view_name, target.view_catalog_name, view_schema_name);
	archived.view_name = view_name;
	archived.view_catalog = location.catalog_name;
	archived.view_schema = location.schema_name;
	archived.view_sql_name = metadata.GetViewSQLName(view_name);
	archived.operation = "refresh";
	archived.compilation_id = NewCompilationId(view_name);
	for (auto &statement : BuildCompiledSQLArchiveStatements(context, archived, CompiledProgramOutcome::COMMITTED,
	                                                         archive_location.catalog, archive_location.schema)) {
		stamped += statement + ";\n";
	}
	OPENIVM_DEBUG_PRINT("[REFRESH] Compiled transaction-local program for %s at %s\n", view_name.c_str(),
	                    timestamp.c_str());
	return stamped;
}

static string RefreshQuery(ClientContext &context, const FunctionParameters &parameters, bool pipeline) {
	if (pipeline) {
		PipelineTargets(parameters);
	} else {
		SqlUtils::RequireNonNullArguments(parameters.values, "refresh");
	}
	if (context.transaction.IsAutoCommit()) {
		MutationLockGuard mutation_guard(context);
		// TODO: Replace query-pragma expansion with a native refresh operator/table
		// function that owns compilation, execution, and lock lifetime in one caller
		// transaction. Query pragmas are expanded through a preprocessing transaction;
		// its transaction-end callback can release ClientContextState locks before the
		// returned multi-statement program has fully completed. That boundary permits a
		// concurrent parent/child refresh to enter early and produce an MVCC update
		// conflict. Until refresh has a native execution boundary, retain the established
		// locked helper executor for autocommit calls. Explicit caller transactions use
		// the program below so their DML, MV changes, metadata, and rollback remain atomic.
		RefreshViewsLocked(context, parameters, pipeline);
		return "SELECT true AS Success";
	}
	if (!pipeline && parameters.values.size() != 1 && parameters.values.size() != 3 && parameters.values.size() != 5) {
		throw InvalidInputException("OpenIVM refresh received an unsupported argument list");
	}
	Connection metadata_con(*context.db);
	SqlUtils::CopyDefaultCollation(context, *metadata_con.context);
	RefreshMetadata::UseCatalog(
	    context, metadata_con,
	    !pipeline && parameters.values.size() >= 3
	        ? StringValue::Get(parameters.values[0])
	        : ClientData::Get(context).catalog_search_path->GetDefault().GetCatalog().GetIdentifierName());
	RefreshMetadata(metadata_con).SnapshotTransaction(context);

	auto target = ParseRefreshTarget(context, metadata_con, parameters, pipeline);
	const string requested_view_name = target.view_name;
	if (!pipeline && parameters.values.size() > 1) {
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

	if (!target.view_catalog_name.empty()) {
		auto current_database = SqlUtils::CurrentDatabase(metadata_con);
		target.cross_system =
		    target.cross_system ||
		    (!current_database.empty() && !StringUtil::CIEquals(current_database, target.view_catalog_name));
	}
	{
		// The staged cross-catalog path below commits outside the caller's transaction.
		// With an explicitly placed metadata catalog that would silently break atomicity.
		Connection location_con(*context.db);
		auto location = MetadataLocator::Resolve(context, location_con, target.view_catalog_name);
		MetadataLocator::RejectExplicitTransaction(context, location, target.view_catalog_name,
		                                           pipeline ? "PRAGMA refresh_pipeline" : "PRAGMA refresh");
		MetadataLocator::RequireWritable(location, "refresh materialized view '" + requested_view_name + "'");
	}
	// Retain only the database-wide mutation gate before choosing the execution
	// path. Cross-system refresh delegates to a helper that acquires its own view
	// lock; retaining that non-recursive view lock here would self-deadlock.
	TransactionalMVLockState::Get(context).AcquireMutationLock();
	// The returned program runs in the caller's transaction, outside RefreshViewAttempt's scope.
	TransactionalMVLockState::Get(context).DisableRefreshOptimizers(context);
	if (target.cross_system) {
		// DuckDB cannot commit writes to the native metadata catalog and an
		// attached external catalog in one transaction. Keep the staged path for
		// that boundary; native catalogs use the caller-transaction program below.
		RefreshViewsLocked(context, parameters, pipeline);
		return "SELECT true AS Success";
	}
	RefreshMetadata metadata(metadata_con);
	auto refresh_order = RefreshOrder(context, metadata_con, metadata, parameters, pipeline, target);

	// Switch to each view's collation and TimeZone as its statements run: a hook or SET GLOBAL may have moved them.
	auto caller_collation = SessionCollation::Capture(context);
	auto caller_timezone = SessionTimeZone::Capture(context);
	string program;
	unordered_set<string> seen;
	vector<RefreshTarget> ordered_nodes;
	for (auto &node : refresh_order) {
		if (!seen.insert(node).second) {
			continue;
		}
		ordered_nodes.push_back(target.ForView(metadata_con, node));
		auto &entry = ordered_nodes.back();
		if (entry.cross_system) {
			throw NotImplementedException(
			    "Transactional native refresh cannot include cross-catalog dependent view '%s'",
			    DisplayViewName(metadata, entry.view_schema_name, node));
		}
	}

	bool hook_before = false; // shapes read now hold only for nodes before any hook
	MaterializedViewNames view_names;
	for (auto &entry : ordered_nodes) {
		auto &node = entry.view_name;
		string hook_sql;
		string hook_mode;
		ReadRefreshHook(metadata_con, node, hook_sql, hook_mode);
		auto view_record = hook_mode == "replace" ? RefreshMetadata(metadata_con).LoadView(node) : nullptr;
		if (view_record) {
			// A replaced refresh is not compiled, so check its sources here.
			RequireRecoveredSnapshotSources(context, metadata_con, metadata, entry, *view_record, openivm::VIEWS_TABLE,
			                                DisplayViewName(metadata, entry.view_schema_name, node), true);
		}
		if (!hook_sql.empty() && hook_mode == "before") {
			program += hook_sql + ";\n";
			hook_before = true;
		}
		if (hook_mode != "replace") {
			Value creation_collation, creation_search_path, creation_timezone;
			auto node_program =
			    BuildTransactionalRefreshViewSQL(context, metadata_con, entry, !hook_before, view_names,
			                                     creation_collation, creation_search_path, creation_timezone);
			string toggle;
			if (hook_before || !caller_collation.is_set || caller_collation.value != creation_collation.ToString() ||
			    !creation_search_path.IsNull() ||
			    (!creation_timezone.IsNull() && !caller_timezone.Pins(creation_timezone))) {
				auto id = TransactionalMVLockState::Get(context).AddCollationSwitch(
				    creation_collation.ToString(), std::move(creation_search_path), std::move(creation_timezone));
				toggle = "SET SESSION " + string(REFRESH_COLLATION_SETTING) + " = " + to_string(id) + ";\n";
			}
			program += toggle + node_program + '\n' + toggle;
		}
		if (!hook_sql.empty() && (hook_mode == "after" || hook_mode == "replace")) {
			program += hook_sql + ";\n";
			hook_before = true;
		}
	}
	program += "SELECT true AS Success";
	return program;
}

void RefreshCollationSetting(ClientContext &context, SetScope scope, Value &parameter) {
	if (parameter.IsNull() || !TransactionalMVLockState::Get(context).ToggleCollation(parameter.GetValue<uint64_t>())) {
		throw InvalidInputException("%s is internal to OpenIVM refresh programs", REFRESH_COLLATION_SETTING);
	}
}

string TransactionalRefreshQuery(ClientContext &context, const FunctionParameters &parameters) {
	return RefreshQuery(context, parameters, false);
}

string RefreshPipelineQuery(ClientContext &context, const FunctionParameters &parameters) {
	return RefreshQuery(context, parameters, true);
}

} // namespace duckdb
