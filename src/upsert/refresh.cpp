#include "upsert/refresh.hpp"
#include "core/lake_transaction.hpp"
#include "core/metadata_writes.hpp"
#include "core/mv_profiler.hpp"
#include "delta/operators/join.hpp"

#include "core/compiled_sql_archive.hpp"
#include "core/incremental_checker.hpp"
#include "core/openivm_constants.hpp"
#include "core/openivm_debug.hpp"
#include "core/openivm_extension.hpp"
#include "core/parser.hpp"
#include "core/parser_ddl.hpp"
#include "core/metadata_rows.hpp"
#include "core/parser_plan_helpers.hpp"
#include "core/refresh_metadata.hpp"
#include "core/separate_metadata.hpp"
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
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/printer.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/prepared_statement.hpp"
#include "duckdb/main/query_result.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parser/query_node/insert_query_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/extension_statement.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/statement/delete_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "duckdb/storage/data_table.hpp"
#include <chrono>

namespace duckdb {

// User-facing "schema.name" for error messages; view_key is the internal storage key.
static string DisplayViewName(RefreshMetadata &metadata, const string &view_schema_name, const string &view_key) {
	return (view_schema_name.empty() ? string("main") : view_schema_name) + "." + metadata.GetViewSQLName(view_key);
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
	// Only the transaction-local native scan reports a catalog error exclusively for an absent table.
	if (stored.error.HasError() &&
	    (stored.error.Type() != ExceptionType::CATALOG || !RefreshMetadata::TransactionRead(con) ||
	     !RefreshMetadata::CurrentLocation(con).IsNative())) {
		throw InvalidInputException("Could not read the refresh hooks in openivm_refresh_hooks: %s",
		                            stored.error.RawMessage());
	}
	unordered_map<string, RefreshHook> hooks;
	for (auto &row : stored.rows) {
		if (!views.count(row[0].ToString())) {
			continue;
		}
		RefreshHook hook {row[1].ToString(), StringUtil::Lower(row[2].ToString())};
		if (!hook.Exists()) {
			continue;
		}
		if (hook.mode != "before" && hook.mode != "after" && hook.mode != "replace") {
			throw InvalidInputException("The refresh hook of '%s' has mode '%s'; expected 'before', 'after' or "
			                            "'replace'",
			                            RefreshMetadata::KeyDisplayName(row[0].ToString()), row[2].ToString());
		}
		hooks[row[0].ToString()] = std::move(hook);
	}
	return hooks;
}

static RefreshHook ReadRefreshHook(Connection &con, const string &view_name) {
	auto hooks = ReadRefreshHooks(con, {view_name});
	return hooks.empty() ? RefreshHook() : std::move(hooks.begin()->second);
}

// An older version may have committed the refresh without delivering its after-hook.
static bool PendingAfterHook(const RefreshMetadata::ViewRecord &record) {
	auto pending = record.view.find("pending_after_hook");
	return pending != record.view.end() && !pending->second.IsNull() && pending->second.GetValue<bool>();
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

using RefreshGroup = vector<const_reference<RefreshTarget>>;

// Group once for the passes over each registry. Execution still follows the original dependency order.
static vector<RefreshGroup> GroupByLocation(const vector<RefreshTarget> &nodes) {
	vector<RefreshGroup> groups;
	for (auto &node : nodes) {
		auto group = std::find_if(groups.begin(), groups.end(), [&](const RefreshGroup &views) {
			return views.front().get().location.Matches(node.location);
		});
		if (group == groups.end()) {
			groups.push_back({node});
		} else {
			group->emplace_back(node);
		}
	}
	return groups;
}

// Refreshes one view as a program in a transaction of its own.
static void RefreshInOwnTransaction(ClientContext &context, const RefreshTarget &target) {
	SessionConnection con(context);
	auto separate = target.cross_system
	                    ? SeparateMetadata::Attach(*con.context, target.view_catalog_name, target.view_name)
	                    : nullptr;
	SeparateMetadata::Run(con, separate,
	                      "SELECT * FROM system.main." + string(EXECUTE_REFRESH_FUNCTION) + "(false, " +
	                          Value(target.view_catalog_name).ToSQLString() + ", " +
	                          Value(target.view_schema_name).ToSQLString() + ", " +
	                          Value(target.view_name).ToSQLString() + ", cascade := false, hook := false)");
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
                              const RefreshGroup &order) {
	RefreshMetadata metadata(con);
	vector<Value> keys;
	keys.reserve(order.size());
	for (const RefreshTarget &node : order) {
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
	for (const RefreshTarget &node : order) {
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

// Counts a native source's rows at or after `watermark`, as the caller's transaction sees them including its
// uncommitted rows; not ok when unreadable.
static RefreshMetadata::DeltaChangeStats CallerTransactionDeltaStats(ClientContext &context,
                                                                     const RefreshMetadata::DeltaSource &source) {
	auto &watermark = source.last_update;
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
	TableFilterSet filters; // zone maps skip rows kept only for lagging views
	filters.PushFilter(ProjectionIndex(0), ExpressionFilter::CreateComparisonFilter(
	                                           ExpressionType::COMPARE_GREATERTHANOREQUALTO, Value::TIMESTAMP(since)));
	ScanNativeTable(context, *delta, {openivm::TIMESTAMP_COL, openivm::MULTIPLICITY_COL}, &filters,
	                [&](DataChunk &rows) {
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
	                });
	stats.ok = true;
	return stats;
}

// CallerTransactionDeltaStats of each native source. DuckLake sources have no delta table and are left out.
static DeltaStatsBySource CallerTransactionDeltaStats(ClientContext &context,
                                                      const vector<RefreshMetadata::DeltaSource> &sources) {
	DeltaStatsBySource stats;
	for (auto &source : sources) {
		if (!StringUtil::CIEquals(source.catalog_type, "ducklake")) {
			stats[source.table_name] = CallerTransactionDeltaStats(context, source);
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

// Ignore order-only churn when all winners are interchangeable. First prove
// the bag of (partition, payload) is unchanged for every lookup. Then check
// that no touched key has a different payload in the pinned current rows.
static bool UnchangedRankedLookups(ClientContext &context, Connection &con, const WindowRankedLookup &lookups,
                                   const string &delta, const string &current) {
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
	for (auto &key : keys) {
		checks.push_back("EXISTS (SELECT 1 FROM d WHERE c." + key + " IS NOT DISTINCT FROM d." + key + " AND c." +
		                 value + " IS DISTINCT FROM d." + value + ")");
	}
	auto names = StringUtil::Join(keys, ", ") + ", " + value;
	auto weight = string(openivm::MULTIPLICITY_COL);
	return QueryFindsNoRow(context, con,
	                       "WITH d AS MATERIALIZED (SELECT " + names + ", sum(" + weight + ") AS " + weight + " FROM " +
	                           delta + " GROUP BY " + names + ") SELECT 1 FROM d WHERE " + weight +
	                           " <> 0 UNION ALL SELECT 1 FROM (SELECT * FROM " + current + ") c WHERE " +
	                           StringUtil::Join(checks, " OR ") + " LIMIT 1");
}

// Check the projection as a bag unless every occurrence feeds a deduplication.
static bool UnchangedDuckLakeWindowInput(ClientContext &context, RefreshMetadata &metadata, Connection &con,
                                         const string &view, DeltaActivityResult::Source &source, string &current_query,
                                         bool &distinct, bool ranked, MVProfiler &profiler) {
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
		ScopedDefaultCollation creation_collation(context, collation);
		ScopedTimeZone timezone(context, metadata.GetCreationTimeZone(view));
		ScopedViewSearchPath path(context, metadata.GetCreationSearchPath(view));
		columns = WindowInputColumns(context, query, table, distinct, ranked ? &lookups : nullptr, sum_inputs);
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
	ScopedDefaultCollation binary(context, Value(""));
	auto key = columns.size() == 1 ? columns.front() : "ROW(" + StringUtil::Join(columns, ", ") + ")";
	auto delta = BuildDuckLakeSignedDeltaRelation({source.catalog_name, source.schema_name, source.source_table_name},
	                                              source.last_snapshot_id, source.current_snapshot_id);
	if (ranked) {
		return UnchangedRankedLookups(context, con, lookups, delta,
		                              table + " AT (VERSION => " + to_string(source.current_snapshot_id) + ")");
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
		auto start = std::chrono::steady_clock::now();
		auto empty = QueryFindsNoRow(
		    context, con, "SELECT 1 FROM " + delta + " GROUP BY " + key + " HAVING sum(" + weight + ") <> 0 LIMIT 1");
		profiler.AddStep("window_input_probe", start);
		RememberDuckLakeProjection(context, proof, empty);
		return empty;
	}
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
	// Check the surviving copies in the same statement. Never create scratch
	// tables in the caller's session while deciding whether a hook should run.
	return QueryFindsNoRow(context, con,
	                       "WITH d AS (" + counts + "), copies AS (SELECT " + key + " AS k, count(*) AS n FROM " +
	                           current +
	                           " GROUP BY 1) SELECT 1 FROM d LEFT JOIN copies c ON "
	                           "c.k IS NOT DISTINCT FROM d.k WHERE coalesce(c.n, 0) <= greatest(d.n, 0) LIMIT 1");
}

// Whether the caller's transaction sees no pending change for a view, so its refresh and its hooks do not run. The
// activity describes the snapshot advances to record even on a skip.
static bool CanSkipTransactionalRefresh(ClientContext &context, RefreshMetadata &metadata, Connection &metadata_con,
                                        const RefreshTarget &target, const RefreshMetadata::ViewRecord &record,
                                        const RefreshHook &hook, DeltaActivityResult &activity,
                                        DeltaStatsBySource &stats, string &reason, MVProfiler &profiler) {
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
	if (PendingAfterHook(record) ||
	    (interrupted != record.view.end() && !interrupted->second.IsNull() && interrupted->second.GetValue<bool>())) {
		return false;
	}
	auto sources = metadata.GetDeltaSources(view_name, target.attached_db_catalog_name, target.attached_db_schema_name);
	auto counts = CallerTransactionDeltaStats(context, sources);
	activity = CallerTransactionActivity(context, metadata, metadata_con, target, counts);
	// A before-hook may change sources or watermarks. Full refresh compiles without delta facts.
	if (!full_refresh && !hook.Is("before")) {
		stats = std::move(counts);
	}
	if (!hook.Exists() && activity.all_ducklake && !activity.requires_full_refresh && activity.tables_with_changes &&
	    metadata.GetViewType(view_name) == RefreshType::WINDOW_PARTITION) {
		auto delta_tables = metadata.GetDeltaTables(view_name);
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
			if (!UnchangedDuckLakeWindowInput(context, metadata, metadata_con, view_name, source,
			                                  activity.current_source_query, distinct, ranked, profiler)) {
				continue;
			}
			source.unchanged_projection = !distinct;
			if (activity.tables_with_changes == 1) {
				activity.ducklake_snapshot_advances.emplace_back(source.delta_table_name, source.current_snapshot_id,
				                                                 -1);
				reason = ranked     ? "unchanged ranked lookups"
				         : distinct ? "unchanged distinct input"
				                    : "unchanged window input";
				activity.active_delta_table_names.clear();
				break;
			}
		}
	}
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
	    : profiler(context, "total_refresh", target.view_name) {
		profiler.AddMeasuredStep("acquire_locks", 0, "database mutation gate pre-acquired");
	}

	// Only the skip check and the immediately following compilation may share these native counts.
	DeltaStatsBySource stats;
	DeltaActivityResult activity;
	LakeTransaction::OnPublication publish;
	MVProfiler profiler;
	RefreshCostEstimate estimate = {};
	std::chrono::steady_clock::time_point execution_start;
	idx_t statement_count = 0;
	bool has_hook = false;
	vector<string> deferred_cleanup;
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

// Accumulate facts from the exact program that produced this publication.
// A later refresh can use them only for a verified single change of this table.
struct DuckLakePublication {
	idx_t catalog_id;
	string table;
	DuckLakeRefreshHints hints;
	int64_t stage = -1, inserted = -1, deleted = -1;
	bool kept_ranks = false, compact = false;
	vector<string> stable_payload, stable_sets;
	optional_idx stage_index, stable_index;
	set<idx_t> inserts, deletes;

	static vector<string> StableColumns(ClientContext &context, const DuckLakeColumnCheck &check) {
		vector<string> columns;
		if (check.query.empty()) {
			return columns;
		}
		auto proof = QueryTransactionProgram(context, check.query);
		for (idx_t col = 0; col < check.columns.size(); col++) {
			auto ok = proof->GetValue(col, 0);
			if (!ok.IsNull() && ok.GetValue<bool>()) {
				columns.push_back(check.columns[col]);
			}
		}
		return columns;
	}

	void Observe(ClientContext &context, MVProfiler &profiler, idx_t i, int64_t rows) {
		if (stage_index.IsValid() && i == stage_index.GetIndex()) {
			stage = rows;
			if (rows && !hints.set_check.query.empty()) {
				auto start = std::chrono::steady_clock::now();
				stable_sets = StableColumns(context, hints.set_check);
				profiler.AddStep("distinct_support", start, "columns=" + to_string(stable_sets.size()));
			}
		}
		if (stable_index.IsValid() && i == stable_index.GetIndex() && rows) {
			kept_ranks = true;
			stable_payload = StableColumns(context, hints.rank_check);
		}
		if (inserts.count(i)) {
			inserted = inserted < 0 ? rows : inserted + rows;
		}
		if (deletes.count(i)) {
			deleted = deleted < 0 ? rows : deleted + rows;
		}
	}

	void Publish(ClientContext &context, int64_t version) {
		auto change = DuckLakePublicationKey(catalog_id, table, version);
		if (kept_ranks) {
			auto &stable_write = hints.stable_rank;
			// A join looking up only these columns need not reread both
			// change feeds. The consumer must prove this is its sole change.
			for (auto &pair : {vector<string> {stable_write.key, stable_write.rank},
			                   vector<string> {stable_write.rank, stable_write.key}}) {
				RememberDuckLakeProjection(context, change + ":join:" + NetDeltaProbeSQL(pair, ""), true);
				auto prefix = change + ":window:ROW(" + StringUtil::Join(pair, ", ");
				RememberDuckLakeProjection(context, prefix + ")", true);
				for (auto &value : stable_payload) {
					RememberDuckLakeProjection(context, prefix + ", " + value + ")", true);
				}
			}
		}
		if (inserts.size() != 1 || deletes.size() != 1 || inserted < 0 || deleted <= 0) {
			return;
		}
		if (inserted != deleted) {
			RememberDuckLakeProjection(context, change, false);
		} else if (compact) {
			RememberDuckLakeProjection(context, change + ":compact", false);
		}
		if (deleted <= stage && inserted == stage && !hints.paired_key.empty()) {
			RememberDuckLakeProjection(context, change + ":paired:" + hints.paired_key, true);
			if (!hints.advanced_order.empty()) {
				RememberDuckLakeProjection(context, change + ":newer:" + hints.advanced_order, true);
			}
			if (hints.entire_partition) {
				RememberDuckLakeProjection(context,
				                           change + ":partition:" + SqlUtils::QuoteIdentifier(hints.paired_key), true);
			}
			for (auto &key : stable_sets) {
				RememberDuckLakeProjection(context, change + ":distinct:" + key, true);
			}
		}
	}
};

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

	// Every earlier step has finished and this one runs right away, so the pending changes the caller's transaction
	// sees now are exact, and the plan may depend on them. The planning connection does not see them: when a source
	// cannot be read here, the program is compiled like a template (compile_only) that assumes nothing about it. A
	// full refresh does not need them.
	openivm::CompileFacts facts;
	auto &stats = run->stats;
	const bool reads_deltas =
	    view_record && metadata.GetViewType(view_name) != RefreshType::FULL_REFRESH &&
	    !StringUtil::CIEquals(SqlUtils::GetStringSetting(context, "openivm_refresh_mode", ""), "full");
	if (reads_deltas) {
		if (stats.empty()) {
			stats = CallerTransactionDeltaStats(context, sources);
		}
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
	auto &delta_activity = run->activity;
	if (delta_activity.sources.empty() || run->has_hook) {
		delta_activity = CallerTransactionActivity(context, metadata, metadata_con, target, stats);
	}
	facts.compile_only = !reads_deltas || delta_activity.requires_full_refresh ||
	                     std::any_of(delta_activity.sources.begin(), delta_activity.sources.end(),
	                                 [](const DeltaActivityResult::Source &source) { return !source.ok; });
	if (view_record && !facts.compile_only && !delta_activity.current_source_query.empty() &&
	    metadata.GetViewType(view_name) != RefreshType::GROUP_RECOMPUTE) {
		// Resolve publications for this invocation only. A later refresh must check again.
		view_record->view["sql_string"] = Value(delta_activity.current_source_query);
	}
	ScopedDisabledOptimizers disabled_optimizers(context, openivm::TEMPLATE_DATA_DEPENDENT_OPTIMIZERS);
	bool disable_row_group_pruner = false;
	auto generate_start = std::chrono::steady_clock::now();
	DuckLakeRefreshHints hints;
	auto program =
	    GenerateRefreshSQL(context, target, facts, run->profiler.Enabled() ? &run->profiler : nullptr, &delta_activity,
	                       &run->estimate, &metadata_con,
	                       /*write_query_file=*/false, &run->deferred_cleanup, view_record,
	                       /*guard_nonfinite_repair=*/true, &disable_row_group_pruner, nullptr, nullptr, &hints);
	run->profiler.AddStep("generate_refresh_sql", generate_start, "sql_bytes=" + to_string(program.size()));
	step.disabled_optimizers = RefreshExecutionDisabledOptimizers(disable_row_group_pruner);
	step.describe_error = DescribeRefreshError(session, target);
	auto separate = SeparateMetadata::TryGet(context);
	const bool test_view_delta = MetadataLocator::TestPoint(context, "after_view_delta");
	const bool test_data_error = MetadataLocator::TestPoint(context, "concurrent_commit_then_data_error");
	auto needs_repair = make_shared_ptr<bool>(true);
	if (run->profiler.Enabled() || test_view_delta || test_data_error || separate) {
		step.statement_finished = [&context, run, separate, view_name, test_view_delta, test_data_error, needs_repair,
		                           transient = hints.transient_left_keys](const string &sql,
		                                                                  std::chrono::steady_clock::time_point start) {
			if (run->profiler.Enabled()) {
				run->profiler.AddStep("execute_refresh_sql_stmt", start,
				                      "statement=" + to_string(++run->statement_count) + ", bytes=" +
				                          to_string(sql.size()) + ", sql=" + SqlUtils::SQLStatementPreview(sql));
			}
			if (run->profiler.Enabled() && transient && !*needs_repair &&
			    StringUtil::Contains(sql, "openivm_execute_drop_table")) {
				run->profiler.AddMeasuredStep("empty_left_join_keys", 0);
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
	}
	// DEFAULT now() is transaction-stable. Stamp this invocation's emitted MV deltas
	// explicitly, and use the same boundary for its metadata, so subsequent refreshes
	// can distinguish them from deltas retained for other consumers.
	const auto refresh_time = metadata.NextRefreshTimestamp(context, view_name);
	auto timestamp = Value::TIMESTAMP(refresh_time).ToSQLString() + "::TIMESTAMP";
	if (view_record && !run->has_hook && ReadSkippablePlan(metadata, *view_record) &&
	    HasNoPendingChanges(sources, CallerTransactionDeltaStats(context, sources))) {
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
	// Nonfinite aggregate repair and transient join key repair are mutually exclusive.
	step.flag_column = NONFINITE_REPAIR_FLAG;
	step.flag = needs_repair;
	auto files_path = SqlUtils::GetStringSetting(context, "openivm_files_path");
	string query_file;
	const bool transient_left_keys = hints.transient_left_keys;
	shared_ptr<DuckLakePublication> window;
	if (!run->has_hook && context.transaction.IsAutoCommit() && view_record && !facts.compile_only &&
	    LakeTransaction::KeepsMetadataOf(metadata_location.catalog, target.view_catalog_name)) {
		window = make_shared_ptr<DuckLakePublication>();
		window->compact = program.find("openivm_window_changed_" + view_name) != string::npos;
		window->hints = std::move(hints);
		window->catalog_id = Catalog::GetCatalog(context, Identifier(target.view_catalog_name)).GetOid();
		window->table = SqlUtils::FullName(target.view_catalog_name, view_schema_name,
		                                   IncrementalTableNames::DataTableName(view_name));
		step.changed_rows = [&context, window, run](idx_t i, int64_t count) {
			window->Observe(context, run->profiler, i, count);
		};
		run->publish = [window](ClientContext &lake, int64_t snapshot) {
			window->Publish(lake, snapshot);
		};
	}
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
		if (StringUtil::StartsWith(statement_sql, NONFINITE_REPAIR_MARKER)) {
			D_ASSERT(!step.guarded_statement.IsValid());
			step.guarded_statement = step.statements.size();
		}
		if (window) {
			auto index = step.statements.size();
			auto &info = window->hints;
			if (!info.pair_stage.empty() && StringUtil::StartsWith(sql, info.pair_stage)) {
				window->stage_index = index;
			}
			if (sql == info.stable_rank.statement) {
				window->stable_index = index;
			}
			if (statement->type == StatementType::INSERT_STATEMENT &&
			    statement->Cast<InsertStatement>().node->qualified_name.ToString() == window->table) {
				window->inserts.insert(index);
			} else if (statement->type == StatementType::DELETE_STATEMENT) {
				auto &table = statement->Cast<DeleteStatement>().node->table;
				if (table->type == TableReferenceType::BASE_TABLE &&
				    table->Cast<BaseTableRef>().GetQualifiedName().ToString() == window->table) {
					window->deletes.insert(index);
				}
			}
		}
		step.statements.push_back(std::move(statement));
		if (!files_path.empty()) {
			query_file += sql + ";\n";
		}
		if (archive_enabled) {
			archived->statements.push_back(std::move(sql));
		}
	}
	// A key-only CTAS guards the following delete and insert. Metadata writes and
	// cleanup must still execute even when no key matched.
	if (transient_left_keys) {
		auto &stmts = step.statements;
		for (idx_t i = 0; i + 3 < stmts.size(); ++i) {
			if (stmts[i]->type == StatementType::CREATE_STATEMENT &&
			    stmts[i + 1]->type == StatementType::DELETE_STATEMENT &&
			    stmts[i + 2]->type == StatementType::INSERT_STATEMENT &&
			    stmts[i + 3]->type == StatementType::DROP_STATEMENT) {
				step.guarded_statement = i + 1;
				step.guarded_count = 2;
				step.flag_column = "Count";
				ScopedDefaultCollation collation(context, step.collation);
				if (Settings::Get<DefaultCollationSetting>(context).empty()) {
					BindSharedDuckLakeLookups(context, *stmts[i + 2], delta_activity, run->profiler);
				}
				break;
			}
		}
	}
	auto archived_count = step.guarded_count;
	auto archived_repair = step.guarded_statement;
	steps.push_back(std::move(step));
	if (!files_path.empty()) {
		SqlUtils::WriteFile(files_path + "/openivm_upsert_queries_" + view_name + ".sql", false, query_file);
	}
	if (!archive_enabled) {
		return steps;
	}
	// The archive write joins the caller's transaction: it commits with the refresh,
	// a failure aborts it, and a rollback leaves no archive row.
	ProgramStep archive;
	archive.expand = [archived, archived_repair, archived_count, needs_repair, metadata_location,
	                  describe = steps.back().describe_error](ClientContext &client) {
		if (archived_repair.IsValid() && !*needs_repair) {
			for (idx_t i = 0; i < archived_count; i++) {
				archived->statements.erase_at(archived_repair.GetIndex());
			}
		}
		ProgramStep write;
		for (auto &statement : BuildCompiledSQLArchiveStatements(client, *archived, CompiledProgramOutcome::COMMITTED,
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

static void CompleteRefresh(ClientContext &client, const MetadataLocation &location, const string &view_name,
                            TransactionalRefreshRun &run) {
	// Only completed data steps justify cleanup or a consumer watermark.
	LakeTransaction::RecordRefresh(client, location, view_name, std::move(run.publish));
	if (auto separate = SeparateMetadata::TryGet(client)) {
		separate->DeferDeltaCleanup(std::move(run.deferred_cleanup));
	} else {
		TransactionalMVLockState::Get(client).DeferDeltaCleanup(std::move(run.deferred_cleanup));
		MetadataLocator::ConcurrentCommit(client, "concurrent_commit_after_data");
	}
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
			CompleteRefresh(client, location, view_name, *run);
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

static ProgramStep HookStep(ClientContext &context, const RefreshHook &hook, const RefreshTarget &target,
                            const string &display_name) {
	ProgramStep step;
	step.sql = hook.sql;
	step.hook_owner = &Catalog::GetCatalog(context, Identifier(target.view_catalog_name)).GetAttached();
	step.describe_error = [mode = hook.mode, display_name](const string &error) {
		return mode + "-hook for '" + display_name + "' failed: " + error;
	};
	return step;
}

// The selection fixes the order, but earlier views and hooks can change both the registry and the deltas.
// Decide once, here, in the caller's snapshot. A skipped hook must never bind, since binding can itself write.
static vector<ProgramStep> ExpandTransactionalNode(ClientContext &context, const shared_ptr<Connection> &session,
                                                   const RefreshTarget &target, bool run_hook) {
	auto &metadata_con = *session;
	RefreshMetadata metadata(metadata_con, &context);
	ScopedDisabledOptimizers optimizers(context, openivm::REFRESH_DISABLED_OPTIMIZERS);
	vector<ProgramStep> steps;
	auto run = make_shared_ptr<TransactionalRefreshRun>(context, target);
	const auto hook = ReadRefreshHook(metadata_con, target.view_name);
	run->has_hook = hook.Exists();
	auto view_record = metadata.LoadView(target.view_name);
	const auto display_name = DisplayViewName(metadata, target.view_schema_name, target.view_name);
	// A staged helper may see a newer registration. It can neither run the hook independently nor discard it.
	if (!run_hook && hook.Exists()) {
		throw InvalidInputException("Cannot skip the registered refresh hook of '%s'", display_name);
	}
	if (view_record) {
		if (PendingAfterHook(*view_record) && !hook.Is("after")) {
			throw InvalidInputException("Materialized view '%s' has a pending after-hook. Reconcile prior delivery "
			                            "and restore a local after-hook before refreshing",
			                            display_name);
		}
		auto check_start = std::chrono::steady_clock::now();
		auto &activity = run->activity;
		string reason = "no pending source changes";
		if (CanSkipTransactionalRefresh(context, metadata, metadata_con, target, *view_record, hook, activity,
		                                run->stats, reason, run->profiler)) {
			OPENIVM_DEBUG_PRINT("[REFRESH] No pending changes in the caller transaction for %s\n",
			                    target.view_name.c_str());
			run->profiler.AddStep("check_empty_delta", check_start, reason);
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
			if (MetadataLocator::TestPoint(client, "before_refresh_data")) {
				throw BinderException("openivm_test_fail_point 'before_refresh_data'");
			}
			MetadataLocator::ConcurrentCommit(client, "concurrent_commit_before_data");
			run->execution_start = std::chrono::steady_clock::now();
			return built;
		};
		step.describe_error = DescribeRefreshError(session, target);
		steps.push_back(std::move(step));
		steps.push_back(RecordTransactionalRefresh(session, target.view_name, run, true));
	};
	if (hook.Is("before") || hook.Is("replace")) {
		steps.push_back(HookStep(context, hook, target, display_name));
	}
	if (!hook.Is("replace")) {
		refresh();
	}
	if (hook.Is("after")) {
		steps.push_back(HookStep(context, hook, target, display_name));
		if (view_record && PendingAfterHook(*view_record)) {
			// Only acknowledge existing deliveries. This step and the after-hook must commit or roll back together.
			ProgramStep delivered;
			delivered.sql = MetadataUpdate::View(target.view_name)
			                    .Set("pending_after_hook", Value::BOOLEAN(false))
			                    .ToSQL(RefreshMetadata::CurrentLocation(metadata_con));
			steps.push_back(std::move(delivered));
		}
	}
	return steps;
}

// Upgrades the views of a refresh that an older OpenIVM version could only recompute and this one may maintain
// incrementally. A hook can replace the refresh, so a view with one keeps its definition as it is.
static vector<ViewUpgrade> PlanViewUpgrades(ClientContext &context, Connection &con, const RefreshGroup &nodes) {
	vector<ViewUpgrade> upgrades;
	auto location = RefreshMetadata::CurrentLocation(con);
	auto version = OpenivmExtension().Version();
	if (nodes.empty() || !location.IsNative() || version.empty() ||
	    StringUtil::CIEquals(SqlUtils::GetStringSetting(context, "openivm_refresh_mode"), "full")) {
		return upgrades;
	}
	// A registry from before classification versions has no such column: there is nothing to upgrade from.
	auto stored = ReadMetadata(
	    con,
	    MetadataRead {openivm::VIEWS_TABLE, {"view_name", "type", "classification_version", "pending_after_hook"}, {}});
	if (stored.error.HasError() && stored.error.Type() != ExceptionType::BINDER &&
	    stored.error.Type() != ExceptionType::CATALOG) {
		stored.error.Throw("Could not read the materialized views to upgrade: ");
	}
	unordered_set<string> selected;
	for (const RefreshTarget &node : nodes) {
		selected.insert(node.view_name);
	}
	unordered_set<string> outdated;
	for (auto &row : stored.rows) {
		if (selected.count(row[0].ToString()) && !row[1].IsNull() &&
		    row[1].GetValue<int64_t>() == static_cast<int64_t>(RefreshType::FULL_REFRESH) && !row[2].IsNull() &&
		    row[2].ToString() != version && (row[3].IsNull() || !row[3].GetValue<bool>())) {
			outdated.insert(row[0].ToString());
		}
	}
	if (outdated.empty()) {
		return upgrades;
	}
	// Both callers already excluded hooked views.
	for (const RefreshTarget &node : nodes) {
		if (!outdated.count(node.view_name)) {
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

// Only top-level autocommit may enter this path. Each helper can commit independently, so validate the entire
// selection before any upgrade or publication. Group by registry for these checks, then execute in dependency order.
static TransactionProgram RefreshStaged(ClientContext &context, Connection &metadata_con,
                                        const vector<RefreshTarget> &nodes, bool pipeline, const string &reason) {
	if (!OwnsTransaction(context)) {
		throw NotImplementedException("This refresh cannot run inside an explicit transaction or a refresh hook: %s, "
		                              "so it commits in several transactions. Run it in autocommit mode",
		                              reason);
	}
	// Admission is mandatory even with preflight disabled. An apparently idle view may become due later.
	auto groups = GroupByLocation(nodes);
	auto for_each_location = [&](auto run) {
		for (auto &views : groups) {
			auto &location = views.front().get().location;
			RefreshMetadata::UseLocation(metadata_con, location);
			run(location, views);
		}
	};
	for_each_location([&](const MetadataLocation &location, const RefreshGroup &views) {
		unordered_set<string> selected;
		for (const RefreshTarget &view : views) {
			selected.insert(view.view_name);
		}
		auto hooks = ReadRefreshHooks(metadata_con, selected);
		auto pending =
		    ReadMetadata(metadata_con, MetadataRead {openivm::VIEWS_TABLE, {"view_name", "pending_after_hook"}, {}});
		if (pending.error.HasError()) {
			pending.error.Throw("Could not check for pending after-hooks: ");
		}
		for (auto &row : pending.rows) {
			if (selected.count(row[0].ToString()) && !row[1].IsNull() && row[1].GetValue<bool>()) {
				throw InvalidInputException(
				    "Cannot refresh '%s' in stages with a pending after-hook. Reconcile prior delivery. Then refresh "
				    "the view alone with a local after-hook. If its metadata is in another database, remove the hook "
				    "instead and run: UPDATE %s SET pending_after_hook = false WHERE view_name = %s",
				    RefreshMetadata::KeyDisplayName(row[0].ToString()), location.Table(openivm::VIEWS_TABLE),
				    row[0].ToSQLString());
			}
		}
		if (!hooks.empty()) {
			auto &hook = *hooks.begin();
			throw InvalidInputException("Cannot refresh '%s' with its %s-hook in stages: %s. Refresh one database "
			                            "at a time with metadata in the same database",
			                            RefreshMetadata::KeyDisplayName(hook.first), hook.second.mode, reason);
		}
	});
	if (pipeline && SqlUtils::GetBoolSetting(context, "openivm_pipeline_preflight", true)) {
		HelperConnection session(context);
		CopySession(context, *session.context);
		for_each_location([&](const MetadataLocation &location, const RefreshGroup &views) {
			BindPipelineViews(metadata_con, session, location, views);
		});
	}
	for_each_location([&](const MetadataLocation &location, const RefreshGroup &views) {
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
	// Execute exactly the order checked above. Each view checks its inputs when it runs.
	for (auto &node : nodes) {
		RefreshInOwnTransaction(context, node);
	}
	return TransactionProgram();
}

// Choose the commit boundary once from the selected views and the placement of their metadata. A lake and
// metadata committed by that lake count as one destination. Reading another database never requires staging.
// Hooks cannot widen this boundary. A forbidden write must fail the program, never trigger a retry on a helper.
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
		return RefreshStaged(context, metadata_con, nodes, pipeline, staged);
	}
	TransactionProgram program;
	unordered_map<string, ProgramStep> upgrades;
	if (OwnsTransaction(context) && !separate) {
		// A hook can replace a later definition. Never plan an upgrade across it.
		auto hooks = ReadRefreshHooks(metadata_con, seen);
		RefreshGroup upgradable;
		for (auto &node : nodes) {
			if (hooks.count(node.view_name)) {
				break;
			}
			upgradable.push_back(node);
		}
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
		auto prepare = separate->PrepareStep();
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
