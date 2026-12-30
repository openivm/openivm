#include "duckdb/catalog/catalog_entry_retriever.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "core/vector_utils.hpp"
#include "core/parser.hpp"
#include "duckdb/planner/planner_extension.hpp"
#include "duckdb/planner/operator/logical_alter.hpp"
#include "duckdb/planner/operator/logical_create.hpp"
#include "duckdb/planner/operator/logical_drop.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

#include "core/plan_rewrite.hpp"
#include "core/compiled_sql_archive.hpp"
#include "core/openivm_constants.hpp"
#include "core/openivm_extension.hpp"
#include "core/parser_create_mv_helpers.hpp"
#include "core/parser_ddl.hpp"
#include "core/parser_plan_helpers.hpp"
#include "core/parser_sql_extractors.hpp"
#include "core/plan_rewrite_internal.hpp"
#include "core/refresh_locks.hpp"
#include "core/refresh_metadata.hpp"
#include "core/published_view.hpp"
#include "core/ivm_delta_model.hpp"
#include "delta/operators/join.hpp"
#include "core/ivm_view_classifier.hpp"
#include "core/incremental_checker.hpp"
#include "lpts_pipeline.hpp"
#include "core/sql_utils.hpp"
#include "core/spark_expression_marker.hpp"
#include "core/time_travel_pins.hpp"
#include "rules/column_hider.hpp"
#include "upsert/refresh_compiler.hpp"
#include "duckdb/common/printer.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "core/scoped_optimizer_settings.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/planner/bind_context.hpp"
#include "duckdb/parser/statement/drop_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/planner/binder.hpp"

#include "core/openivm_debug.hpp"

#include <chrono>
#include <functional>

namespace duckdb {

// Bound projections can disappear before the delta join is collected. Counting all source branches is an upper
// bound on the number of contiguous join leaves that can be exposed by that simplification.
static idx_t ProjectedLookupSourceLeafBound(const LogicalOperator &plan) {
	if (plan.children.empty()) {
		return 1;
	}
	idx_t leaves = 0;
	for (const auto &child : plan.children) {
		leaves += ProjectedLookupSourceLeafBound(*child);
	}
	return leaves;
}

struct MaterializedViewTarget {
	string catalog_name;
	string schema_name;
	string view_name;
	bool qualified;
};

static MaterializedViewTarget ResolveMaterializedViewTarget(ClientContext &context, const string &target_name) {
	auto components = SqlUtils::ParseQualifiedIdentifier(target_name);
	if (components.empty() || components.size() > 3) {
		throw ParserException("Invalid materialized-view target '%s'", target_name);
	}

	auto session = SqlUtils::SessionDefaultLocation(context);
	auto &default_catalog = session.catalog;
	auto &default_schema = session.schema;
	if (components.size() == 1) {
		return {default_catalog, default_schema, components[0], false};
	}
	if (components.size() == 2) {
		auto attached = DatabaseManager::Get(context).GetDatabase(context, Identifier(components[0]));
		if (attached) {
			string schema_name = StringUtil::CIEquals(default_catalog, components[0]) ? default_schema : DEFAULT_SCHEMA;
			return {components[0], schema_name, components[1], true};
		}
		return {default_catalog, components[0], components[1], true};
	}

	return {components[0], components[1], components[2], true};
}

// ALTER targets an existing view, so an unqualified name follows the search path like SELECT and DROP,
// instead of naming the first schema on the path as CREATE does.
static MaterializedViewTarget ResolveExistingMaterializedViewTarget(ClientContext &context, const string &target_name) {
	auto target = ResolveMaterializedViewTarget(context, target_name);
	if (target.qualified) {
		return target;
	}
	auto entry = SqlUtils::TryGetEntry(context, CatalogType::VIEW_ENTRY, string(), string(), target.view_name);
	if (entry) {
		target.catalog_name = entry->ParentCatalog().GetName().GetIdentifierName();
		target.schema_name = entry->ParentSchema().name.GetIdentifierName();
	}
	return target;
}

static vector<RefreshMetadata::GroupRecomputeSourceOccurrence>
BuildGroupRecomputeSourceOccurrences(const CreateMVPlanFacts &facts, const string &source_key) {
	vector<RefreshMetadata::GroupRecomputeSourceOccurrence> occurrences;
	unordered_map<string, idx_t> occurrence_index;
	for (auto &source : facts.source_occurrences) {
		if (source.table.empty()) {
			continue;
		}
		auto entry = occurrence_index.emplace(StringUtil::Lower(source.table), occurrences.size());
		if (entry.second) {
			occurrences.push_back({source.table, 0, source_key});
		}
		occurrences[entry.first->second].count++;
	}
	return occurrences;
}

static string UniqueInternalColumnName(const vector<string> &existing_cols, const string &base_name) {
	string candidate = base_name;
	for (idx_t suffix = 1; ContainsCI(existing_cols, candidate); suffix++) {
		candidate = base_name + "_" + std::to_string(suffix);
	}
	return candidate;
}

static bool CanOrderOriginalOutputs(const string &ordering, const vector<string> &prepared_names,
                                    const vector<string> &original_names) {
	if (prepared_names == original_names) {
		return true;
	}
	auto parser = Parser::GetBuiltinParser();
	parser.ParseQuery("SELECT 1 " + ordering);
	const auto &node = *parser.statements[0]->Cast<SelectStatement>().node;
	bool same_columns = true;
	for (const auto &order : node.modifiers[0]->Cast<OrderModifier>().orders) {
		ParsedExpressionIterator::VisitExpression<ColumnRefExpression>(
		    *order.expression, [&](const ColumnRefExpression &column) {
			    const auto &name = column.GetColumnName().GetIdentifierName();
			    auto match = std::find_if(prepared_names.begin(), prepared_names.end(),
			                              [&](const string &prepared) { return StringUtil::CIEquals(prepared, name); });
			    auto index = static_cast<idx_t>(match - prepared_names.begin());
			    same_columns &= match != prepared_names.end() && index < original_names.size() &&
			                    StringUtil::CIEquals(original_names[index], name);
		    });
	}
	return same_columns;
}

static bool RelationExists(ClientContext &context, const string &catalog_name, const string &schema_name,
                           const string &relation_name) {
	for (auto type : {CatalogType::TABLE_ENTRY, CatalogType::VIEW_ENTRY}) {
		if (SqlUtils::TryGetEntry(context, type, catalog_name, schema_name, relation_name)) {
			return true;
		}
	}
	return false;
}

static void DebugPrintDeltaViewModel(const DeltaViewModel &view_model, const PlanAnalysis &analysis,
                                     idx_t group_column_count) {
#if OPENIVM_DEBUG
	OPENIVM_DEBUG_PRINT("[CREATE MV] Detected IVM type: %s (aggregation=%d, "
	                    "projection=%d, group_cols=%zu)\n",
	                    RefreshTypeName(view_model.type), (int)analysis.found_aggregation,
	                    (int)analysis.found_projection, group_column_count);
	for (auto reason : view_model.strategy_reasons) {
		OPENIVM_DEBUG_PRINT("[CREATE MV] Strategy reason: %s\n", DeltaStrategyReasonName(reason));
	}
#endif
}

static void AppendUnusedSourceDropProgram(ClientContext &context, Connection &con,
                                          const vector<RefreshMetadata::DeltaSource> &sources, string &program,
                                          const unordered_map<string, string> &excluded_consumers);

static void PrepareMaterializedViewMetadataSnapshot(ClientContext &context, Connection &con) {
	if (!context.transaction.IsAutoCommit()) {
		// CREATE and ALTER must resolve against the same caller-visible registry,
		// including a metadata schema created earlier in this transaction.
		RefreshMetadata(con).SnapshotTransaction(context);
	}
	if (auto metadata_state = TransactionalMVMetadataState::TryGet(context)) {
		metadata_state->Apply(con);
	}
}

static ParserExtensionPlanResult PlanAlterMaterializedView(ClientContext &context,
                                                           unique_ptr<ParserExtensionParseData> parse_data,
                                                           string &view_key, string *metadata_catalog,
                                                           string *metadata_schema) {
	TransactionalMVLockState::Get(context).AcquireMutationLock();
	const auto creation_collation = Settings::Get<DefaultCollationSetting>(context);
	ScopedDefaultCollation planning_collation(context, Value(creation_collation));
	auto &parse_data_ref = dynamic_cast<MaterializedViewParseData &>(*parse_data);
	auto target = ResolveExistingMaterializedViewTarget(context, parse_data_ref.target_name);
	RefreshMetadata::PrepareMetadataSchema(context, target.catalog_name, false);
	Connection con(*context.db);
	auto metadata_location = MetadataLocator::Resolve(context, con, target.catalog_name);
	metadata_location = RefreshMetadata::UseCatalog(context, con, target.catalog_name);
	TransactionalMVLockState::ShareMutationOwner(context, *con.context);
	const auto &default_db = metadata_location.catalog;
	const auto &default_schema = metadata_location.schema;
	*metadata_catalog = default_db;
	*metadata_schema = default_schema;
	PrepareMaterializedViewMetadataSnapshot(context, con);
	ParserExtensionPlanResult result;

	// Only the metadata catalog is written, so explicit transactions stay atomic.
	MetadataLocator::RequireWritable(metadata_location, "alter materialized view");
	auto metadata_table = SqlUtils::FullName(default_db, default_schema, openivm::VIEWS_TABLE);
	auto target_key = RefreshMetadata(con).FindViewKey(target.catalog_name, target.schema_name, target.view_name);
	view_key = target_key;
	auto target_filter =
	    "view_name = " + Value(target_key).ToSQLString() + " AND " +
	    SqlUtils::IdentifierEqualsSQL("COALESCE(view_catalog, " + Value(default_db).ToSQLString() + ")",
	                                  Value(target.catalog_name).ToSQLString()) +
	    " AND " +
	    SqlUtils::IdentifierEqualsSQL("COALESCE(view_schema, 'main')", Value(target.schema_name).ToSQLString());
	// Helper reads use the temporary registry; only the executed UPDATE targets
	// the physical metadata table in the caller's transaction.
	auto tracked = con.Query("SELECT 1 FROM " + string(openivm::VIEWS_TABLE) + " WHERE " + target_filter);
	if (tracked->HasError() || tracked->RowCount() == 0) {
		throw CatalogException("Materialized view '%s' does not exist in OpenIVM metadata", parse_data_ref.target_name);
	}
	result.parameters.push_back(Value("UPDATE " + metadata_table + " SET refresh_interval = " +
	                                  parse_data_ref.alter_sql + " WHERE " + target_filter));
	OPENIVM_DEBUG_PRINT("[ALTER MV] Compiled refresh interval update for %s in %s\n", target_key.c_str(),
	                    metadata_table.c_str());
	ConfigureDDLExecutorResult(result, DDLExecutionMode::CALLER_TRANSACTION);
	return result;
}

static ParserExtensionPlanResult PlanCreateMaterializedView(ClientContext &context,
                                                            unique_ptr<ParserExtensionParseData> parse_data,
                                                            string &view_key, string *metadata_catalog = nullptr,
                                                            string *metadata_schema = nullptr) {
	// Allocation commits shared source deltas before the lifecycle program publishes
	// ownership. Keep other lifecycle operations out of that interval. Source-scoped
	// publication locks below also exclude untracked writers of each native source.
	// Native programs retain this gate until commit/rollback; the staged executor acquires
	// its re-entrant guard before suspending the caller transaction.
	TransactionalMVLockState::Get(context).AcquireMutationLock();
	// Captured once for planning, the metadata row and the program's executors (OPENIVM_DDL_COLLATION_PREFIX).
	const auto creation_collation = Settings::Get<DefaultCollationSetting>(context);
	ScopedDefaultCollation planning_collation(context, Value(creation_collation));
	// Refreshes run under the recorded TimeZone and Gregorian calendar, so casts reading them classify as stable.
	// Captured once, like the collation, for planning and the program's executors (OPENIVM_DDL_TIMEZONE_PREFIX).
	const auto creation_timezone = SessionTimeZone::CreationTimeZone(context);
	const bool pinned_timezone = !creation_timezone.empty();
	ScopedTimeZone planning_timezone(context, pinned_timezone ? Value(creation_timezone) : Value());
	auto &parse_data_ref = dynamic_cast<MaterializedViewParseData &>(*parse_data);
	auto statement = dynamic_cast<SQLStatement *>(parse_data_ref.statement.get());

	ParserExtensionPlanResult result;

	auto target = ResolveMaterializedViewTarget(context, parse_data_ref.target_name);
	// Apply a newly configured metadata schema before reading metadata: move existing
	// metadata there, or create it for a catalog's first materialized view.
	RefreshMetadata::PrepareMetadataSchema(context, target.catalog_name, true);
	Connection con(*context.db.get());
	auto metadata_location = MetadataLocator::Resolve(context, con, target.catalog_name);
	// Metadata outside the view's database is committed separately from its data. The
	// staged executor cannot join a caller transaction, so refuse rather than split it.
	// Refuse before selecting the location, which may create the metadata schema.
	MetadataLocator::RejectExplicitTransaction(context, metadata_location, target.catalog_name,
	                                           "CREATE MATERIALIZED VIEW");
	metadata_location = RefreshMetadata::UseCatalog(context, con, target.catalog_name);

	bool remote_metadata = metadata_location.explicit_placement && !metadata_location.IsNative();
	TransactionalMVLockState::ShareMutationOwner(context, *con.context);
	vector<MVProfileStep> create_profile_steps;
	bool create_profile_enabled = SqlUtils::GetBoolSetting(context, "openivm_profile_refresh", false);
	auto create_profile_now = []() {
		return std::chrono::steady_clock::now();
	};
	auto add_create_profile_step = [&](const string &step_name, std::chrono::steady_clock::time_point start,
	                                   const string &detail = string()) {
		auto duration_ms =
		    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start).count();
		create_profile_steps.push_back({step_name, duration_ms, detail});
	};

	// Keep source-name resolution in the caller's catalog/schema. Native metadata
	// belongs to the target catalog's metadata schema; DuckLake metadata remains native.
	auto context_start = create_profile_now();
	// A search path set by schema alone leaves the catalog implicit. Name it so MV
	// objects are qualified whenever the metadata schema differs from the caller's.
	auto session = SqlUtils::SessionDefaultLocation(context);
	const string &current_catalog = session.catalog;
	const string &current_schema = session.schema;
	add_create_profile_step("create_compile_session_context", context_start);

	// The helper has already selected the catalog and schema that own this view metadata.
	// In an explicit transaction a newly configured schema may not exist yet; the
	// lifecycle program creates it.
	auto default_context_start = create_profile_now();
	string default_db = metadata_location.catalog;
	string default_schema = metadata_location.schema;
	if (metadata_catalog) {
		*metadata_catalog = default_db;
	}
	if (metadata_schema) {
		*metadata_schema = default_schema;
	}
	add_create_profile_step("create_compile_default_context", default_context_start);
	string default_catalog_schema =
	    SqlUtils::QuoteIdentifier(default_db) + "." + SqlUtils::QuoteIdentifier(default_schema);
	string current_catalog_schema =
	    SqlUtils::QuoteIdentifier(current_catalog) + "." + SqlUtils::QuoteIdentifier(current_schema);
	// Whether the caller's catalog/schema differs from the metadata location the helper uses.
	const bool caller_location_differs = current_catalog != default_db || current_schema != default_schema;

	// Shared metadata migrations execute before the staged lifecycle program.
	// Retain their actual measurements in that CREATE's profile as well.
	InitializeMVMetadata(context, con, default_db, default_schema, remote_metadata,
	                     create_profile_enabled ? &create_profile_steps : nullptr);
	PrepareMaterializedViewMetadataSnapshot(context, con);

	MetadataLocator::RequireWritable(metadata_location, "create materialized view");
	MetadataLocator::ValidateExclusive(con, metadata_location);
	// A view inside the remote metadata catalog would share its database with the
	// metadata and skip the split protocol; that execution model is not validated.
	if (metadata_location.explicit_placement && !metadata_location.catalog_type.empty() &&
	    !metadata_location.IsNative() && StringUtil::CIEquals(metadata_location.catalog, target.catalog_name)) {
		throw NotImplementedException("Cannot create materialized view in '%s': it is the remote OpenIVM metadata "
		                              "catalog. Create the view in a native DuckDB or DuckLake catalog; only its "
		                              "metadata is stored in %s.",
		                              metadata_location.catalog, metadata_location.DisplayName());
	}

	// PAC compatibility boundary: internal planning uses a fresh connection, so
	// forward PAC settings when that extension is loaded in the caller session.
	bool pac_loaded = IsPacLoaded(context);
	ForwardPacSettingsIfLoaded(context, con);

	auto name_resolution_start = create_profile_now();
	string view_catalog_prefix;
	string sql_view_name = target.view_name;
	string view_name = RefreshMetadata(con).AllocateViewKey(target.catalog_name, target.schema_name, sql_view_name);
	view_key = view_name;
	if (remote_metadata) {
		auto descendants =
		    parse_data_ref.is_replace ? RefreshMetadata(con).GetDownstreamViewsStrict(view_name) : vector<string>();
		auto lease_keys = descendants;
		lease_keys.push_back(view_name);
		LifecycleLeaseState::Get(context).Acquire(context, metadata_location, std::move(lease_keys));
		if (parse_data_ref.is_replace && descendants != RefreshMetadata(con).GetDownstreamViewsStrict(view_name)) {
			throw TransactionException(
			    "Materialized view dependencies changed while acquiring lifecycle leases; retry CREATE OR REPLACE");
		}
	}
	string view_target_catalog = target.catalog_name;
	string view_target_schema = target.schema_name;
	if (target.qualified) {
		view_catalog_prefix = SqlUtils::QualifiedPrefix(view_target_catalog, view_target_schema);
	} else {
		// Qualify the data objects when their location differs from the metadata schema.
		if (caller_location_differs) {
			view_catalog_prefix = SqlUtils::QualifiedPrefix(current_catalog, current_schema);
		}
	}
	if (view_target_catalog.empty()) {
		view_target_catalog = default_db;
	}
	if (view_target_schema.empty()) {
		view_target_schema = default_schema;
	}
	RefreshMetadata metadata(con);
	bool target_is_ducklake = metadata.IsDuckLakeCatalog(view_target_catalog);
	// Metadata in another database than the view cannot commit in the view's transaction;
	// such CREATEs take the staged program (explicit transactions were rejected above).
	bool metadata_spans_databases =
	    metadata_location.explicit_placement && MetadataLocator::SpansDatabases(metadata_location, view_target_catalog);
	// Internal maintenance tables stay beside the MV unless openivm_internal_schema selects a
	// schema of the MV's own catalog (the lake for DuckLake MVs). A replaced view keeps the
	// placement of its existing tables, so dependants keep reading the same relations.
	auto internal_schema_setting = SqlUtils::GetStringSetting(context, openivm::INTERNAL_SCHEMA_SETTING);
	string internal_schema = internal_schema_setting;
	if (parse_data_ref.is_replace && !metadata.GetViewQuery(view_name).empty()) {
		internal_schema = metadata.GetInternalSchema(view_name);
	}
	if (StringUtil::CIEquals(internal_schema, view_target_schema)) {
		internal_schema.clear();
	}
	string internal_target_catalog = view_target_catalog;
	string internal_target_schema = internal_schema.empty() ? view_target_schema : internal_schema;
	// Publication and cleanup discover consumers across metadata catalogs from
	// the physical identity, even when the MV and metadata share the caller's schema.
	string internal_catalog_prefix = SqlUtils::QualifiedPrefix(internal_target_catalog, internal_target_schema);
	if (context.transaction.IsAutoCommit() && !internal_schema.empty() &&
	    StringUtil::CIEquals(view_target_catalog, default_db)) {
		// Shared source-delta allocation may create this same schema on a helper.
		// Create it before source planning opens the caller's native catalog snapshot,
		// so the caller can also create its backing/publication tables there.
		SqlUtils::QueryOrThrow(con,
		                       "CREATE SCHEMA IF NOT EXISTS " + SqlUtils::QuoteIdentifier(internal_target_catalog) +
		                           "." + SqlUtils::QuoteIdentifier(internal_target_schema),
		                       "OpenIVM could not initialize its internal schema: %s");
	}
	// Keep the user's AS-query body as the source of truth for original-SQL fallback,
	// qualifying its public source identities while the caller's search path is active.
	// Do not recover this from DuckDB's parsed QueryNode::ToString(): that path is a
	// best-effort pretty-printer and has segfaulted on set-operation query nodes with
	// incomplete CTE/query internals. LPTS remains the normalized serializer below
	// for supported logical plans; this string is only the safe fallback input.
	bool original_has_table_function = false;
	auto original_view_query =
	    openivm::TimeTravelPins::QualifySources(context, parse_data_ref.view_query, original_has_table_function);
	OPENIVM_DEBUG_PRINT("[CREATE MV] Internal objects for %s use %s.%s\n", view_name.c_str(),
	                    internal_target_catalog.c_str(), internal_target_schema.c_str());
	string data_table = IncrementalTableNames::DataTableName(view_name);
	string qdt = internal_catalog_prefix + SqlUtils::QuoteIdentifier(data_table);
	auto published = internal_catalog_prefix + SqlUtils::QuoteIdentifier(PublishedViewName(view_name));
	bool replaced_shared_storage =
	    parse_data_ref.is_replace && !target_is_ducklake &&
	    SharesNativePublicationStorage(context, internal_target_catalog, internal_target_schema, view_name);
	string qvn = view_catalog_prefix + SqlUtils::QuoteIdentifier(sql_view_name);
	bool staged_cross_catalog_replace = target_is_ducklake && parse_data_ref.is_replace;
	auto replaced_auxiliary_tables =
	    parse_data_ref.is_replace ? metadata.GetAuxiliaryTables(view_name) : vector<string>();
	auto replaced_sources = parse_data_ref.is_replace
	                            ? metadata.GetDeltaSources(view_name, view_target_catalog, view_target_schema)
	                            : vector<RefreshMetadata::DeltaSource>();
	// A view that leaves full refresh needs no version (NULL ends reclassification). One that stays on full refresh
	// records the current version so later refreshes skip it; `stays_full` keeps that version with `assignments`.
	auto finish_reclassification = [&](const string &assignments = "", bool stays_full = false) {
		result.parameters.emplace_back(
		    "UPDATE " + metadata_location.Table(openivm::VIEWS_TABLE) + " SET classification_version = " +
		    (assignments.empty() || stays_full ? Value(OpenivmExtension().Version()).ToSQLString() : "NULL") +
		    assignments + " WHERE " + RefreshMetadata::ViewKeyPredicate(view_name));
		ConfigureDDLExecutorResult(result, DDLExecutionMode::CALLER_TRANSACTION);
		return std::move(result);
	};
	if (staged_cross_catalog_replace &&
	    IsSnapshotPublication(context, internal_target_catalog, internal_target_schema, view_name)) {
		if (parse_data_ref.reclassify) {
			return finish_reclassification();
		}
		throw NotImplementedException("CREATE OR REPLACE is not supported for "
		                              "snapshot-published materialized views");
	}
	if (parse_data_ref.is_replace && (target_is_ducklake || metadata_spans_databases) && !parse_data_ref.reclassify &&
	    !metadata.GetViewQuery(view_name).empty()) {
		// The data and the metadata commit separately here, so a replacement stopped in between would leave the old
		// metadata over the new data.
		throw NotImplementedException("CREATE OR REPLACE is not supported for materialized view '%s': its data is in "
		                              "DuckLake or its OpenIVM metadata is in another database, so the replacement "
		                              "would not be atomic. Drop it first: DROP MATERIALIZED VIEW %s; CREATE "
		                              "MATERIALIZED VIEW %s AS ...",
		                              sql_view_name, qvn, qvn);
	}
	// Read before the USE below, after which unqualified metadata reads can miss the view's registry.
	const bool replaced_pinned_timezone =
	    parse_data_ref.reclassify && !metadata.GetCreationTimeZone(view_name).IsNull();
	string staged_data_table = "openivm_stage_" + view_name;
	string staged_qdt = internal_catalog_prefix + SqlUtils::QuoteIdentifier(staged_data_table);
	string initial_load_target = staged_cross_catalog_replace ? staged_qdt : qdt;
	string view_query = original_view_query; // will be overwritten by LPTS for DDL
	string top_k_suffix;                     // ORDER BY … LIMIT k, appended to the CREATE VIEW
	string top_k_order_suffix;               // ORDER BY only, used when fallback stored SQL already applied LIMIT
	add_create_profile_step("create_compile_name_resolution", name_resolution_start,
	                        "target_ducklake=" + string(target_is_ducklake ? "true" : "false"));

	if (!parse_data_ref.is_replace) {
		// Fail before registering cleanup DDL. Otherwise a duplicate CREATE attempt
		// can fail on the pre-existing backing table and then cleanup would drop the
		// original MV's user-facing view/data table.
		auto metadata_state = TransactionalMVMetadataState::TryGet(context);
		bool pending_drop = metadata_state && metadata_state->HasPendingViewDrop(view_name);
		bool already_exists =
		    !pending_drop && (RelationExists(context, view_target_catalog, view_target_schema, view_name) ||
		                      RelationExists(context, view_target_catalog, view_target_schema, sql_view_name) ||
		                      RelationExists(context, internal_target_catalog, internal_target_schema, data_table));
		// The mutation gate is held and an autocommit snapshot was renewed after admission, so a CREATE
		// that committed earlier is visible here. Name the user's view, not its internal key. A
		// write-write conflict that still reaches the physical CREATE is translated by the lifecycle
		// executor (parser_ddl.cpp).
		if (already_exists) {
			// Name what actually holds the name: a table, a plain view, or a materialized view.
			string kind = "materialized view";
			// Tables and views share one catalog set, so this lookup also returns a plain view.
			auto entry = SqlUtils::TryGetEntry(context, CatalogType::TABLE_ENTRY, view_target_catalog,
			                                   view_target_schema, sql_view_name);
			if (entry && entry->type == CatalogType::TABLE_ENTRY) {
				kind = "table";
			} else if (entry && entry->type == CatalogType::VIEW_ENTRY &&
			           RefreshMetadata(con)
			               .FindViewKey(view_target_catalog, view_target_schema, sql_view_name)
			               .empty()) {
				kind = "view";
			}
			throw CatalogException("%s \"%s\" already exists in \"%s\".\"%s\"", kind, sql_view_name,
			                       view_target_catalog, view_target_schema);
		}
	}

	// Check the registry above before switching from the metadata schema to the
	// user's catalog and schema for unqualified references in the MV query.
	if (caller_location_differs) {
		auto use_start = create_profile_now();
		con.Query("USE " + current_catalog_schema);
		add_create_profile_step("create_compile_use_context", use_start, current_catalog_schema);
	}

	// Plan through the caller context so objects created earlier in the same
	// transaction are visible. The helper connection remains for committed
	// metadata probes and cross-catalog DDL preparation only.
	con.BeginTransaction();
	// Plan with the optimizers refresh disables: the semi/anti subquery rewrite expects
	// DELIM joins, which the deliminator would otherwise replace before it runs.
	auto compile_optimizers = make_uniq<ScopedDisabledOptimizers>(context, openivm::REFRESH_DISABLED_OPTIMIZERS);
	// Peel time-travel pins the catalog cannot bind before anything plans this statement, keeping
	// each pin keyed by its relation so it can be re-attached to the generated SQL below.
	auto time_travel_pins = openivm::TimeTravelPins::Peel(context, *statement);
	// SQL OpenIVM binds or executes itself runs against the very catalog that cannot honour the pin,
	// so those copies drop it. The stored view SQL keeps it, and refresh re-attaches it when
	// rendering for a foreign dialect.
	auto &select_statement = *statement->Cast<CreateStatement>().info->Cast<CreateTableInfo>().query;
	auto local_view_query = time_travel_pins.Empty() ? original_view_query : select_statement.ToString();
	bool rewritten_exists = false;
	bool projected_exists_exceeds_join_limit = false;
	// Binds one source of a lookup rewrite in its SELECT's scope, returning its columns and a bound on its join leaves.
	DescribeLookupSource describe_lookup_source = [&](SelectNode &scope, TableRef &source,
	                                                  optional_ptr<idx_t> leaf_bound) {
		auto probe = make_uniq<SelectStatement>();
		probe->node = scope.Copy();
		auto &select = probe->node->Cast<SelectNode>();
		select.from_table = source.Copy();
		select.select_list.clear();
		select.select_list.push_back(make_uniq<StarExpression>());
		select.where_clause.reset();
		Planner source_planner(context);
		PlanWithSourceColumns(source_planner, std::move(probe));
		if (leaf_bound) {
			InlineCtesIfPresent(context, *source_planner.binder, source_planner.plan);
			*leaf_bound = ProjectedLookupSourceLeafBound(*source_planner.plan);
		}
		case_insensitive_map_t<LogicalType> columns;
		for (idx_t i = 0; i < source_planner.names.size(); i++) {
			columns.emplace(source_planner.names[i].GetIdentifierName(), source_planner.types[i]);
		}
		return columns;
	};
	// The query as the user wrote it: the lookup rewrites below alias the outputs they replace, so the public names'
	// provenance comes from this copy (#313).
	auto user_query = select_statement.node->Copy();
	if (time_travel_pins.Empty() && Settings::Get<DefaultCollationSetting>(context).empty()) {
		rewritten_exists = RewriteProjectedExistsLookups(select_statement, projected_exists_exceeds_join_limit,
		                                                 describe_lookup_source);
	}
	if (time_travel_pins.Empty() && RewriteUnionAntiExistsLookups(select_statement, describe_lookup_source)) {
		// Like the projected lookups, the original SQL still holds the anti join this rewrite removed.
		rewritten_exists = true;
	}
	// Plan the full CREATE TABLE AS SELECT statement (for plan walking)
	auto full_plan_start = create_profile_now();
	Planner planner(context);
	PlanWithSourceColumns(planner, statement->Copy());
	auto plan = std::move(planner.plan);
	RejectRowIdReferences(*plan);
	add_create_profile_step("create_compile_full_plan", full_plan_start);

	// Inline CTEs so create-MV facts see the folded structure.
	auto full_plan_rewrite_needs = InlineCtesIfPresent(context, *planner.binder, plan);

	// Plan the raw SELECT query separately for IVM plan rewrite + LPTS conversion
	vector<string> output_names;
	vector<LogicalType> output_types;
	vector<Identifier> fallback_output_names;
	vector<string> original_output_names;
	vector<LogicalType> original_output_types;
	vector<string> public_output_names; // the user-facing view's names for the visible outputs (#313)
	vector<LogicalType> fallback_output_types;
	unique_ptr<AstNode> initial_load_ast;
	idx_t visible_output_count = DConstants::INVALID_INDEX;
	string group_recompute_affected_query;
	string having_predicate;             // HAVING predicate as SQL (for VIEW WHERE clause, empty if no HAVING)
	bool lpts_fallback = false;          // set when LPTS can't serialize the plan and we fall back to SQL
	bool stored_query_has_top_k = false; // a TOP_N/LIMIT remains below the published ORDER BY/LIMIT
	bool window_reads_top_k = false;     // a window reads a nested top-k; its partitions come from the stored plan
	vector<string> topk_window_partitions;
	bool stored_query_has_aggregate_filter = false;
	bool pre_rewrite_has_aggregate_filter = false;
	bool has_hidden_minmax_having = false;
	bool has_computed_minmax_aggregate_projection = false;
	DerivedAggregateOutputInfo derived_aggregate_outputs;
	string single_sum_state_column;
	vector<RefreshMetadata::FullOuterScope> full_outer_scopes;
	bool has_computed_sum_aggregate_projection = false;
	bool has_query_dependent_binding = false;
	const bool spark_expression_markers = SqlUtils::GetBoolSetting(context, "openivm_spark_expression_markers", false);
	const bool spark_schema_only = SqlUtils::GetBoolSetting(context, OPENIVM_SPARK_SCHEMA_ONLY_SETTING, false);
	const bool preserve_spark_names =
	    spark_schema_only ||
	    ParseSqlDialectSetting(SqlUtils::GetStringSetting(context, OPENIVM_INPUT_DIALECT_SETTING, "duckdb"),
	                           OPENIVM_INPUT_DIALECT_SETTING) == SqlDialect::SPARK;
	{
		auto select_parse_plan_start = create_profile_now();
		Planner select_planner(context);
		PlanWithSourceColumns(select_planner, select_statement.Copy());
		auto select_plan = std::move(select_planner.plan);
		// DuckDB can fold query-dependent SQL values before plan analysis. Distinguish
		// those bindings from DuckLake scans, which require rebind for an unrelated reason.
		has_query_dependent_binding =
		    HasQueryDependentBinding(*select_statement.node, *select_plan, *select_planner.binder,
		                             select_planner.properties.always_require_rebind);
		auto select_output_names = IdentifiersToStrings(select_planner.names);
		visible_output_count = select_output_names.size();
		add_create_profile_step("create_compile_select_plan", select_parse_plan_start);

		// Inline CTEs without running the full optimizer, which can reshape plans
		// before OpenIVM's structural rewrites.
		auto select_rewrite_start = create_profile_now();
		auto select_rewrite_needs = InlineCtesIfPresent(context, *select_planner.binder, select_plan);
		pre_rewrite_has_aggregate_filter = select_rewrite_needs.aggregate_filters;
		auto decomposed_outputs = DirectDecomposedAggregateOutputs(*select_plan, select_output_names);

		// Apply IVM plan rewrites (DISTINCT → GROUP BY + COUNT, AVG → SUM + COUNT, LEFT JOIN key)
		PlanRewrite(context, *select_planner.binder, select_plan, select_output_names, select_rewrite_needs);

		// Hidden sort outputs need the same aggregate state as visible outputs.
		output_names = PrepareOutputNames(select_plan.get(), select_output_names, preserve_spark_names);
		StripPublicationModifiers(context, select_plan, output_names, top_k_suffix, top_k_order_suffix);
		stored_query_has_top_k = TotalizeTopKOrders(context, *select_planner.binder, *select_plan);
		RewriteNonFiniteSumInputs(context, *select_planner.binder, select_plan);
		// HAVING must reuse these state bindings without replacing their semantic aliases.
		InjectDerivedAggregateInputs(select_plan, spark_expression_markers);
		output_names = PrepareOutputNames(select_plan.get(), select_output_names, preserve_spark_names);
		// Strip HAVING filter from plan — data table stores all groups.
		// The predicate is extracted as SQL (using output aliases) for the VIEW WHERE clause.
		having_predicate = StripHavingFilter(context, select_plan, output_names);
		// Expose SUM's non-NULL counts after HAVING and hidden ordering outputs.
		InjectSumNonNullCounts(context, select_plan);
		InjectGroupSignCounts(context, *select_planner.binder, select_plan);
		InjectHiddenWindowPartitionKeys(*select_plan);
		output_names = PrepareOutputNames(select_plan.get(), select_output_names, preserve_spark_names);
		ValidateMaterializedViewOutputNames(select_output_names, output_names, visible_output_count);
		public_output_names = PreparePublicOutputNames(context, *user_query, select_output_names, visible_output_count,
		                                               preserve_spark_names);

		select_plan->ResolveOperatorTypes();
		output_types = select_plan->types;
		auto post_rewrite_facts = BuildCreateMVPlanFacts(select_plan.get(), current_catalog, pinned_timezone);
		window_reads_top_k = !post_rewrite_facts.windows.empty() && WindowNeedsTopKScope(*select_plan);
		fallback_output_types = select_planner.types;
		if (target_is_ducklake || !top_k_order_suffix.empty() ||
		    (window_reads_top_k && !post_rewrite_facts.ducklake_table_info.empty())) {
			// The original SQL exposes DuckDB's subquery names, before OpenIVM sanitizes them.
			original_output_names = IdentifiersToStrings(
			    BindContext::AliasColumnNames(Identifier("openivm_initial"), select_planner.names, {}));
			original_output_types = select_planner.types;
		}
		if (window_reads_top_k) {
			topk_window_partitions = TopKWindowPartitionColumns(*select_plan, output_names);
		}
		if (select_rewrite_needs.distinct && !post_rewrite_facts.aggregates.empty()) {
			auto &aggregate = *post_rewrite_facts.aggregates.front();
			for (idx_t i = 0; i < aggregate.expressions.size(); i++) {
				auto &expression = aggregate.expressions[i];
				if (expression->GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE &&
				    expression->Cast<BoundAggregateExpression>().Function().GetName().GetIdentifierName() == "sum") {
					single_sum_state_column =
					    ResolvePlanOutputColumn(ColumnBinding(aggregate.aggregate_index, ProjectionIndex(i)),
					                            *select_plan, post_rewrite_facts, output_names);
					break;
				}
			}
		}
		full_outer_scopes = BuildFullOuterScopes(post_rewrite_facts);
		stored_query_has_aggregate_filter = post_rewrite_facts.has_filter_above_aggregate;
		has_hidden_minmax_having = post_rewrite_facts.has_hidden_minmax_having_column;
		has_computed_minmax_aggregate_projection = post_rewrite_facts.has_computed_minmax_aggregate_projection;
		has_computed_sum_aggregate_projection = post_rewrite_facts.has_computed_sum_aggregate_projection;
		if (select_plan) {
			derived_aggregate_outputs = ExtractDerivedAggregateOutputs(context, *select_plan, post_rewrite_facts,
			                                                           output_names, decomposed_outputs);
			has_computed_sum_aggregate_projection &= !derived_aggregate_outputs.complete;
		}
		add_create_profile_step("create_compile_select_rewrite", select_rewrite_start,
		                        "output_cols=" + to_string(output_names.size()));

		auto lpts_start = create_profile_now();
		// A full refresh needs no incremental state. Keep unsupported plans out of the
		// serializer, which can turn a wide query into a deep chain of generated CTEs.
		const bool unsupported_plan =
		    !post_rewrite_facts.analysis.incremental_compatible &&
		    !BuildCreateMVPlanFacts(plan.get(), current_catalog, pinned_timezone).analysis.incremental_compatible;
		const bool keep_original_sql =
		    has_query_dependent_binding || unsupported_plan || projected_exists_exceeds_join_limit;
		// Repeated deduplicating inputs can survive CTE compaction under remapped bindings.
		// Check the generated references before selecting it as the stored projection.
		const bool check_join_selection_names =
		    (post_rewrite_facts.aggregates.size() > 1 ||
		     (post_rewrite_facts.analysis.found_distinct &&
		      post_rewrite_facts.source_occurrences.size() > post_rewrite_facts.source_table_info.size())) &&
		    output_names.size() == visible_output_count && time_travel_pins.Empty() &&
		    HasDerivedProjectionJoinInput(local_view_query, false);
		auto serialize_plan = [&](unique_ptr<LogicalOperator> &candidate) {
			PreserveBinaryCollationsForSerialization(*candidate);
			// CREATE MATERIALIZED VIEW always stores the view body in DuckDB's own dialect.
			// Refresh-time target dialects are selected per CompileFacts.
			SqlDialect dialect = SqlDialect::DUCKDB;
			auto ast = LogicalPlanToAst(context, candidate, dialect, time_travel_pins.Resolver(),
			                            CommonSubplanReusePolicy::PRESERVE_SOURCE_OCCURRENCES);
			auto cte_list = AstToCteList(*ast, dialect);
			auto sql = SqlUtils::StripTrailingSemicolon(cte_list->ToQuery(true, output_names));
			if (check_join_selection_names) {
				auto statement = SqlUtils::TryParseSelect(sql);
				if (!statement) {
					throw InternalException("Serialized join over a derived input is invalid");
				}
				Planner validation(context);
				validation.CreatePlan(std::move(statement));
			}
			initial_load_ast = std::move(ast);
			return sql;
		};
		if (post_rewrite_facts.analysis.found_distinct_on && !keep_original_sql) {
			auto affected_plan = select_plan->Copy(context);
			if (RemoveDistinctOnWinnerFilters(affected_plan)) {
				group_recompute_affected_query = serialize_plan(affected_plan);
			}
		}
		auto serialize_original = [&]() {
			try {
				view_query = serialize_plan(select_plan);
				OPENIVM_DEBUG_PRINT("[CREATE MV] LPTS view query without common-subplan compaction: %s\n",
				                    view_query.c_str());
			} catch (std::exception &) {
				view_query = original_view_query;
				lpts_fallback = true;
				OPENIVM_DEBUG_PRINT("[CREATE MV] LPTS fallback to original query: %s\n", view_query.c_str());
			}
		};
		if (!keep_original_sql) {
			try {
				// Compaction is optional and may throw after consuming or partially
				// rewriting its input. Run it on a candidate copy so fallback always
				// serializes the intact rewritten plan.
				auto compacted_plan = select_plan->Copy(context);
				compacted_plan = CompactCommonSubplans(context, *select_planner.binder, std::move(compacted_plan),
				                                       CommonSubplanCompactionMode::SERIALIZATION_SIZE);
				view_query = serialize_plan(compacted_plan);
				OPENIVM_DEBUG_PRINT("[CREATE MV] LPTS view query: %s\n", view_query.c_str());
			} catch (std::exception &) {
				// Common-subplan compaction is an optional size optimization. Some
				// already-normalized OpenIVM plans cannot be represented by DuckDB's
				// common-subplan optimizer, so retry the unchanged rewritten plan before
				// falling back to the user's SQL.
				serialize_original();
			}
		} else {
			// Preserve query-dependent values and avoid serializing unsupported or oversized plans.
			view_query = original_view_query;
			lpts_fallback = true;
			OPENIVM_DEBUG_PRINT("[CREATE MV] Using original SQL without LPTS: %s\n", view_query.c_str());
		}
		if (PlanNeedsOriginalSqlForLpts(post_rewrite_facts)) {
			view_query = original_view_query;
			lpts_fallback = true;
			OPENIVM_DEBUG_PRINT("[CREATE MV] LPTS can't round-trip this construct — "
			                    "using original SQL: %s\n",
			                    view_query.c_str());
		}
		// Kept even when LPTS succeeds here: a later decision can still store the original SQL.
		fallback_output_names = select_planner.names;
		add_create_profile_step("create_compile_lpts", lpts_start,
		                        "fallback=" + string(lpts_fallback ? "true" : "false") +
		                            "; query_bytes=" + to_string(view_query.size()));
	}
	con.Rollback();
	compile_optimizers.reset();

	OPENIVM_DEBUG_PRINT("[CREATE MV] View name: %s\n", view_name.c_str());
	OPENIVM_DEBUG_PRINT("[CREATE MV] View query: %s\n", view_query.c_str());
	OPENIVM_DEBUG_PRINT("[CREATE MV] Logical plan:\n%s\n", plan->ToString().c_str());

	// Apply the same safe FILTER normalization to the full analysis plan as to
	// select_plan above. Aggregates that cannot use NULL masking retain native FILTER.
	auto analysis_start = create_profile_now();
	if (full_plan_rewrite_needs.aggregate_filters) {
		RewriteAggregateFilters(context, plan);
	}
	// Fold uncorrelated constant scalar subqueries so the checker sees literals instead of the
	// scalar-subquery guard's ungrouped first() aggregate. (PlanRewrite already did this for select_plan.)
	if (full_plan_rewrite_needs.fold_constant_scalar_subqueries) {
		FoldConstantScalarSubqueries(context, plan);
	}

	InjectHiddenGroupKeys(plan);
	if (!lpts_fallback && !top_k_order_suffix.empty()) {
		// Classification must see the unlimited maintenance plan too. In particular,
		// an inherited ORDER BY can be separated from the outer LIMIT by projections.
		auto &analysis_query = plan->type == LogicalOperatorType::LOGICAL_CREATE_TABLE ? plan->children[0] : plan;
		auto analysis_names = output_names;
		string analysis_suffix, analysis_order;
		StripPublicationModifiers(context, analysis_query, analysis_names, analysis_suffix, analysis_order);
	}
	auto facts = BuildCreateMVPlanFacts(plan.get(), current_catalog, pinned_timezone);
	if (has_query_dependent_binding) {
		facts.analysis.MarkIncompatible("query-dependent value such as CURRENT_TIMESTAMP or a session setting");
		OPENIVM_DEBUG_PRINT("[CREATE MV] Query-dependent binding requires full refresh\n");
	}
	unordered_set<string> table_names;
	for (const auto &entry : facts.source_table_info) {
		// Temporary tables live only in one connection; change capture and refresh run on others.
		if (StringUtil::CIEquals(entry.second.catalog_name, TEMP_CATALOG)) {
			throw BinderException("Cannot create materialized view '%s': it reads temporary table '%s', and "
			                      "materialized views cannot read temporary tables",
			                      sql_view_name, entry.second.table_name);
		}
		table_names.insert(entry.second.table_name);
	}
	if (remote_metadata && !table_names.empty()) {
		auto candidates = StringUtil::Join(
		    table_names, ", ", [](const string &table) { return Value(PublishedSourceViewName(table)).ToSQLString(); });
		Connection dependency_con(*context.db);
		auto parents = SqlUtils::QueryOrThrow(dependency_con,
		                                      "SELECT view_name FROM " + metadata_location.Table(openivm::VIEWS_TABLE) +
		                                          " WHERE view_name IN (" + candidates + ")",
		                                      "Cannot resolve CREATE lifecycle dependencies: %s");
		vector<string> parent_keys;
		for (idx_t row = 0; row < parents->RowCount(); row++) {
			parent_keys.push_back(parents->Collection().GetValue(0, row).ToString());
		}
		LifecycleLeaseState::Get(context).Acquire(context, metadata_location, std::move(parent_keys));
	}
	auto analysis = facts.analysis;
	auto qualify_source = [&](const string &table_name) {
		return QualifyCreateSourceTable(context, table_name, facts, current_catalog, current_schema, default_db,
		                                default_schema);
	};
	add_create_profile_step("create_compile_analyze_plan", analysis_start,
	                        "sources=" + to_string(table_names.size()) +
	                            "; ducklake_sources=" + to_string(facts.ducklake_table_info.size()));
	if (analysis.found_delim_join && !analysis.found_aggregation && !analysis.found_single_join) {
		// Preserve DuckDB's dependent/DELIM_JOIN plan shape for refresh. LPTS can
		// round-trip lateral table functions, but its CTE-normalized SQL lowers them
		// into ordinary joins/table-function scans; that bypasses delim-join delta compilation
		// and sends the refresh plan through the generic N-way join rule instead.
		view_query = original_view_query;
		lpts_fallback = true;
	}
	auto classification_start = create_profile_now();
	// The original SQL still contains MARK joins if the normalized plan could not be stored.
	bool has_unsupported_incremental_construct =
	    facts.has_unsupported_set_operation || facts.has_pivot || (rewritten_exists && lpts_fallback);
	if (has_unsupported_incremental_construct) {
		// These views are maintained by full refresh, so store the user's query directly.
		// The CREATE-time IVM rewrites can add hidden columns for incremental paths (e.g.
		// LEFT JOIN match keys) that do not survive SQL set-operation arity rules.
		view_query = original_view_query;
		lpts_fallback = true;
	}
	bool stored_query_retains_having = !having_predicate.empty() && lpts_fallback;
	bool stored_query_retains_top_k = !top_k_suffix.empty() && lpts_fallback;
	// A row the stored query's top-k evicts belongs to a group no source delta row names.
	stored_query_has_top_k = stored_query_has_top_k || stored_query_retains_top_k;
	// A parent publication's historical scan is an implementation boundary, not
	// a user pin. Keep the live publication reference in a child's stored query
	// so its next refresh binds the parent's newly published snapshot.
	for (const auto &entry : facts.source_table_info) {
		const auto &source = entry.second;
		if (StringUtil::StartsWith(source.table_name, openivm::DATA_TABLE_PREFIX) &&
		    IsSnapshotPublication(context, source.catalog_name, source.schema_name,
		                          PublishedSourceViewName(source.table_name))) {
			// The initial load reads the parent's publication, while this view's watermark is the lake's
			// current snapshot. After an interrupted parent refresh those differ by maintenance changes the
			// parent has not published, and its recovery would not repeat them for this view.
			auto parent = PublishedSourceViewName(source.table_name);
			if (!context.transaction.IsAutoCommit()) {
				// The check below reads the parent's current state, which a transaction's older snapshot may predate.
				throw NotImplementedException("CREATE MATERIALIZED VIEW over the snapshot-published materialized view "
				                              "'%s' is not supported inside an explicit transaction",
				                              RefreshMetadata::KeyDisplayName(parent));
			}
			Connection parent_con(*context.db);
			// A source view registers with its own catalog, which can be another registry than this view's.
			auto parent_location = StringUtil::CIEquals(source.catalog_name, internal_target_catalog)
			                           ? metadata_location
			                           : MetadataLocator::Resolve(context, parent_con, source.catalog_name);
			auto interrupted =
			    SqlUtils::QueryOrThrow(parent_con,
			                           "SELECT 1 FROM " + parent_location.Table(openivm::VIEWS_TABLE) + " WHERE " +
			                               RefreshMetadata::ViewKeyPredicate(parent) + " AND refresh_in_progress",
			                           "Cannot read the refresh state of the source of '%s': %s", sql_view_name);
			if (interrupted->RowCount() != 0) {
				throw CatalogException("Cannot create materialized view '%s': its source materialized view '%s' has an "
				                       "interrupted refresh. Refresh '%s' first",
				                       sql_view_name, RefreshMetadata::KeyDisplayName(parent),
				                       RefreshMetadata::KeyDisplayName(parent));
			}
			view_query = SqlUtils::ReplaceTableReferences(
			    view_query, entry.first,
			    SqlUtils::FullName(source.catalog_name, source.schema_name,
			                       PublishedViewName(PublishedSourceViewName(source.table_name))));
		}
	}

	DeltaViewModelInput model_input;
	model_input.facts = &facts;
	model_input.output_names = &output_names;
	model_input.visible_output_count = visible_output_count;
	model_input.has_unsupported_incremental_construct = has_unsupported_incremental_construct;
	model_input.stored_query_has_aggregate_filter =
	    stored_query_has_aggregate_filter || pre_rewrite_has_aggregate_filter || stored_query_retains_having;
	model_input.stored_query_retains_aggregate_filter =
	    stored_query_has_aggregate_filter || stored_query_retains_having;
	model_input.stored_query_has_top_k = stored_query_has_top_k;
	model_input.has_hidden_minmax_having = has_hidden_minmax_having;
	model_input.has_computed_minmax_aggregate_projection = has_computed_minmax_aggregate_projection;
	model_input.has_computed_sum_aggregate_projection = has_computed_sum_aggregate_projection;
	model_input.has_top_level_redundant_distinct = facts.has_top_level_redundant_distinct;
	model_input.has_ducklake_source =
	    !facts.ducklake_table_info.empty() ||
	    (target_is_ducklake && std::any_of(table_names.begin(), table_names.end(), [](const string &name) {
		     return StringUtil::StartsWith(name, openivm::DATA_TABLE_PREFIX);
	     }));
	model_input.spark_expression_markers = facts.analysis.found_union_distinct && spark_expression_markers;
	const bool distinct_at_top = IsDistinctAtTop(facts, output_names) && !facts.has_top_level_redundant_distinct;

	// Populated by ExtractInnerDistinct when classified as DISTINCT_INCREMENTAL.
	vector<string> distinct_extracted_cols;
	// Outer-aggregate spec for the v0 aux-state pipeline. Single SUM(<arg>) only —
	// any other shape (multiple SUMs, AVG, COUNT, etc.) demotes to GROUP_RECOMPUTE.
	// `sum_arg` is the column name from the DISTINCT input (one of distinct_cols).
	// `sum_out` names the stored raw SUM state, including hidden state for cast outputs.
	string distinct_sum_arg;
	string distinct_sum_out;
	SemiAntiExtract semi_anti_extract;
	FilteredGroupCountExtract filtered_group_count_extract;
	FilteredGroupCountAuxRequirement filtered_group_count_aux_candidate;
	if (analysis.found_nested_aggregate &&
	    ExtractFilteredGroupCount(local_view_query, output_names, filtered_group_count_extract)) {
		string aux_table = "openivm_filtered_group_count_" + view_name;
		string group_q = SqlUtils::QuoteIdentifier(filtered_group_count_extract.group_col);
		string sum_q = SqlUtils::QuoteIdentifier(filtered_group_count_extract.sum_col);
		filtered_group_count_aux_candidate = {
		    {aux_table, qualify_source(filtered_group_count_extract.source), filtered_group_count_extract.group_col,
		     filtered_group_count_extract.sum_col, group_q, sum_q, filtered_group_count_extract.output_col,
		     filtered_group_count_extract.comparison_op, filtered_group_count_extract.threshold_sql,
		     filtered_group_count_extract.filter},
		    filtered_group_count_extract.source};
		model_input.filtered_group_count_aux_candidate = &filtered_group_count_aux_candidate;
	}

	auto &semi_anti = semi_anti_extract.meta;
	auto describe_columns = [&](const string &relation) {
		vector<string> names;
		auto described = con.Query("DESCRIBE SELECT * FROM " + relation);
		for (idx_t i = 0; !described->HasError() && i < described->RowCount(); i++) {
			names.push_back(described->Collection().GetValue(0, i).ToString());
		}
		return names;
	};
	// A plain view has no delta of its own, so it is inlined as its query; a materialized view has one.
	auto plain_view_sql = [&](const string &relation, string &view_name) -> string {
		vector<string> parts;
		try {
			parts = SqlUtils::ParseQualifiedIdentifier(qualify_source(relation));
		} catch (const ParserException &) {
			return "";
		}
		if (parts.size() != 3) {
			return "";
		}
		auto entry = SqlUtils::TryGetEntry(context, CatalogType::VIEW_ENTRY, parts[0], parts[1], parts[2]);
		if (!entry || entry->type != CatalogType::VIEW_ENTRY) {
			return "";
		}
		// The view query reads a materialized view through its publication, named by the view key.
		auto key = RefreshMetadata(con).AllocateViewKey(parts[0], parts[1], parts[2]);
		if (std::any_of(facts.source_table_info.begin(), facts.source_table_info.end(), [&](const auto &source) {
			    return StringUtil::CIEquals(PublishedSourceViewName(source.second.table_name), key);
		    })) {
			return "";
		}
		view_name = SqlUtils::FullName(parts[0], parts[1], parts[2]);
		auto &view = entry->Cast<ViewCatalogEntry>();
		// Resolve each relation the view reads as DuckDB binds the view: its catalog and schema first,
		// then its catalog, then the session's search path (Binder::GetSearchPath for a view).
		CatalogEntryRetriever retriever(context);
		retriever.SetSearchPath(
		    {CatalogSearchEntry(Identifier(view.ParentCatalog().GetName()), view.ParentSchema().name),
		     CatalogSearchEntry(Identifier(view.ParentCatalog().GetName()), Identifier(INVALID_SCHEMA), true)});
		auto sql = QualifyRelations(
		    InlineCommonTableExpressions(view.query->ToString()), [&](const BaseTableRef &inner) -> string {
			    QueryErrorContext inner_context;
			    EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, QualifiedName(inner.Table()), inner_context);
			    auto found = retriever.GetEntry(
			        EntryLookupInfo(lookup, Binder::BindTableName(retriever, inner.GetQualifiedName())),
			        OnEntryNotFound::RETURN_NULL);
			    return found ? SqlUtils::FullName(found->ParentCatalog().GetName(), found->ParentSchema().name,
			                                      found->name)
			                 : "";
		    });
		if (!view.aliases.empty()) {
			sql = "SELECT * FROM (" + sql + ") AS openivm_view(" +
			      SqlUtils::JoinQuotedColumns(IdentifiersToStrings(view.aliases)) + ")";
		}
		return sql;
	};
	auto semi_anti_extracted =
	    analysis.found_semi_anti_join && !analysis.found_aggregation &&
	    ExtractSemiAntiQuery(local_view_query, semi_anti_extract, describe_columns, plain_view_sql);
	if (semi_anti_extracted) {
		// The explicit SEMI/ANTI JOIN form keeps its relations as written.
		for (auto *relation : {&semi_anti.left_table, &semi_anti.right_table}) {
			bool derived = relation == &semi_anti.left_table ? semi_anti_extract.left_is_subquery
			                                                 : semi_anti_extract.right_is_subquery;
			string view_name;
			semi_anti_extracted = semi_anti_extracted && (derived || plain_view_sql(*relation, view_name).empty());
		}
	}
	if (semi_anti_extracted && semi_anti_extract.star_output) {
		// Name the expanded star's columns as the view does (id, id_1, ... for same-named ones).
		semi_anti_extracted = semi_anti.output_cols.size() == visible_output_count;
		for (idx_t i = 0; semi_anti_extracted && i < semi_anti.output_cols.size(); i++) {
			semi_anti.output_cols[i] = output_names[i];
		}
	}
	if (semi_anti_extracted) {
		bool derived_left = semi_anti_extract.left_is_subquery;
		semi_anti.derived_left = derived_left;
		semi_anti.derived_right = semi_anti_extract.right_is_subquery;
		semi_anti.distinct_output = semi_anti_extract.distinct_output;
		auto base_cols = derived_left ? vector<string>() : describe_columns(semi_anti.left_table);
		if (semi_anti.output_cols.empty()) {
			for (auto &name : base_cols) {
				semi_anti.output_cols.push_back(name);
				semi_anti_extract.output_exprs.push_back(SqlUtils::QuoteIdentifier(semi_anti.left_alias) + "." +
				                                         SqlUtils::QuoteIdentifier(name));
				semi_anti_extract.output_refs.push_back({semi_anti.left_alias, name});
			}
		}
		// Each aux-state column with the left-side expression it stores.
		vector<pair<string, string>> left_cols;
		vector<pair<string, string>> left_col_rewrites;
		auto find_left_col = [&](const string &col_name) {
			return std::find_if(left_cols.begin(), left_cols.end(), [&](const pair<string, string> &entry) {
				return StringUtil::CIEquals(entry.first, col_name);
			});
		};
		auto add_unique_left_col = [&](const string &base_name, const string &source_expr) {
			auto col_name = base_name;
			for (idx_t suffix = 1; find_left_col(col_name) != left_cols.end(); suffix++) {
				col_name = base_name + "_" + std::to_string(suffix);
			}
			left_cols.emplace_back(col_name, source_expr);
			return col_name;
		};
		// An output that is a plain reference to the left relation's column of the same name.
		auto output_alias_is_base_col = [&](const string &col_name) {
			auto table_name = SqlUtils::LastIdentifierPart(semi_anti.left_table);
			for (idx_t i = 0; i < semi_anti.output_cols.size(); i++) {
				auto &ref = semi_anti_extract.output_refs[i];
				if (StringUtil::CIEquals(semi_anti.output_cols[i], col_name) && !ref.empty() && ref.size() <= 2 &&
				    StringUtil::CIEquals(ref.back(), col_name) &&
				    (ref.size() == 1 || StringUtil::CIEquals(ref[0], semi_anti.left_alias) ||
				     StringUtil::CIEquals(ref[0], table_name))) {
					return true;
				}
			}
			return false;
		};
		for (idx_t i = 0; i < semi_anti.output_cols.size(); i++) {
			if (find_left_col(semi_anti.output_cols[i]) == left_cols.end()) {
				left_cols.emplace_back(semi_anti.output_cols[i], semi_anti_extract.output_exprs[i]);
			}
		}
		// The aux state must evaluate the semi/anti predicate on refresh. If the
		// MV projects only a subset of the left table, keep the base columns as
		// hidden aux-state key columns as well (e.g. output C_ID/C_LAST, predicate
		// uses C_W_ID). The user-facing MV still emits only output_cols.
		for (auto &col_name : base_cols) {
			string source_expr = semi_anti.left_alias + "." + SqlUtils::QuoteIdentifier(col_name);
			auto existing = find_left_col(col_name);
			if (existing == left_cols.end()) {
				left_cols.emplace_back(col_name, source_expr);
			} else if (!StringUtil::CIEquals(existing->second, source_expr) && !output_alias_is_base_col(col_name)) {
				left_col_rewrites.emplace_back(col_name, add_unique_left_col("openivm_saj_" + col_name, source_expr));
			}
		}
		if (!semi_anti_extract.left_key_col.empty() && !semi_anti_extract.left_key_expr.empty()) {
			semi_anti_extract.left_key_col =
			    add_unique_left_col(semi_anti_extract.left_key_col, semi_anti_extract.left_key_expr);
			semi_anti.predicate = semi_anti.left_alias + "." +
			                      SqlUtils::QuoteIdentifier(semi_anti_extract.left_key_col) + " = " +
			                      semi_anti_extract.right_key_expr;
		}
		if (semi_anti.null_aware && !semi_anti.null_aware_left_col.empty()) {
			semi_anti.null_aware_left_col =
			    add_unique_left_col(semi_anti.null_aware_left_col, semi_anti_extract.null_aware_left_expr);
		}
		for (auto &ref : semi_anti_extract.left_refs) {
			auto col_name = add_unique_left_col(ref.first, ref.second);
			if (col_name != ref.first) {
				left_col_rewrites.emplace_back(ref.first, col_name);
			}
		}
		for (auto &rewrite : left_col_rewrites) {
			// The NOT IN expression reads the left tuple too when it is correlated.
			for (auto *expression : {&semi_anti.predicate, &semi_anti.post_filter, &semi_anti.right_filter,
			                         &semi_anti.null_aware_right_expr}) {
				SqlUtils::RewriteColumnReferences(*expression, rewrite.first, rewrite.second,
				                                  {StringUtil::Lower(semi_anti.left_alias)}, false);
			}
		}
		vector<string> derived_projections;
		for (auto &entry : left_cols) {
			semi_anti.left_cols.push_back(entry.first);
			if (!derived_left) {
				semi_anti.left_exprs.push_back(entry.second);
				continue;
			}
			// The derived left input projects exactly the left columns; refresh substitutes
			// deltas into the leaf tables of its FROM tree.
			auto col_q = SqlUtils::QuoteIdentifier(entry.first);
			derived_projections.push_back(entry.second + " AS " + col_q);
			semi_anti.left_exprs.push_back(semi_anti.left_alias + "." + col_q);
		}
		if (derived_left) {
			semi_anti.left_table =
			    "(SELECT " + StringUtil::Join(derived_projections, ", ") + " FROM " + semi_anti_extract.left_from +
			    (semi_anti_extract.left_filter.empty() ? "" : " WHERE " + semi_anti_extract.left_filter) + ")";
			OPENIVM_DEBUG_PRINT("[CREATE MV] Derived semi/anti left input: %s\n", semi_anti.left_table.c_str());
		}
		// A derived input is maintained by delta terms when linear and by diffing otherwise; one over
		// relations refresh cannot read (a CTE, table function, ...) is not maintained this way.
		auto left_shape = derived_left ? ClassifySemiAntiInput(semi_anti.left_table) : SemiAntiInputShape::LINEAR;
		auto right_shape =
		    semi_anti.derived_right ? ClassifySemiAntiInput(semi_anti.right_table) : SemiAntiInputShape::LINEAR;
		semi_anti.left_nonlinear = left_shape == SemiAntiInputShape::NONLINEAR;
		// Key filters compare with the key equality's one collation; mixed collations or kinds are no key.
		auto scope_collation = [&](const vector<string> &columns, string &collation) {
			auto leaves = SemiAntiInputSourceNames(semi_anti.left_table);
			bool strings = false;
			bool others = false;
			case_insensitive_set_t collations;
			for (idx_t i = 0; i < columns.size(); i++) {
				if (columns[i].empty()) {
					continue;
				}
				auto typed = con.Query("SELECT " + SqlUtils::QuoteIdentifier(columns[i]) + " FROM " +
				                       qualify_source(leaves[i]) + " LIMIT 0");
				if (typed->HasError()) {
					return false;
				}
				auto &type = typed->GetTypes()[0];
				if (type.id() == LogicalTypeId::VARCHAR) {
					strings = true;
					auto column_collation = StringType::GetCollation(type);
					if (!column_collation.empty()) {
						collations.insert(column_collation);
					}
				} else {
					others = true;
				}
			}
			collation = collations.empty() ? "" : *collations.begin();
			return !(strings && others) && collations.size() <= 1;
		};
		// Prefer the semi/anti key; any left column whose value bounds where rows change will do.
		for (idx_t i = 0; semi_anti.left_nonlinear && semi_anti.left_scope_col.empty() && i <= left_cols.size(); i++) {
			auto &col = i == 0 ? semi_anti_extract.left_key_col : left_cols[i - 1].first;
			auto columns = col.empty() ? vector<string>() : SemiAntiInputScopeColumns(semi_anti.left_table, col);
			string collation;
			if (!columns.empty() && scope_collation(columns, collation)) {
				semi_anti.left_scope_col = col;
				semi_anti.left_scope_cols = columns;
				semi_anti.left_scope_collation = collation;
			}
		}
		semi_anti.right_nonlinear = right_shape == SemiAntiInputShape::NONLINEAR;
		if (!left_cols.empty() && left_shape != SemiAntiInputShape::UNSUPPORTED &&
		    right_shape != SemiAntiInputShape::UNSUPPORTED) {
			semi_anti.aux_table = "openivm_semi_anti_state_" + view_name;
			model_input.semi_anti_aux_candidate = &semi_anti;
		}
	}

	if (analysis.incremental_compatible && analysis.found_distinct && !distinct_at_top && analysis.found_aggregation) {
		// Inner DISTINCT under an aggregate. Two paths:
		//   - `openivm_distinct_aux_state = true` AND single-source body → DISTINCT_INCREMENTAL.
		//     Maintains per-DISTINCT-tuple count auxiliary state; on refresh emits ±1
		//     only on count transitions across zero (DBSP distinct(R)=sgn(R[t])). Strictly
		//     fewer rows reach the parent aggregate's MERGE than GROUP_RECOMPUTE.
		//   - Otherwise → GROUP_RECOMPUTE: re-evaluate only the outer GROUP BY keys touched
		//     by source deltas. Correctness-equivalent fallback; multi-source views stay
		//     there until the aux-state path can substitute each source independently.
		// Read the flag from the user's ClientContext (`context`), not the local
		// `con` — the local connection is a fresh one and doesn't inherit the
		// caller's session settings.
		if (SqlUtils::GetBoolSetting(context, "openivm_distinct_aux_state", false) &&
		    facts.source_table_info.size() == 1) {
			if (!ExtractInnerDistinct(local_view_query, distinct_extracted_cols)) {
				distinct_extracted_cols.clear();
				OPENIVM_DEBUG_PRINT("[CREATE MV] DISTINCT_INCREMENTAL extractor failed — demoting to "
				                    "GROUP_RECOMPUTE\n");
			}
		}
		// Inspect the outer aggregate collected by the existing plan-facts walk. v0 supports
		// exactly one SUM(<arg>) — `openivm_count_star` (auto-injected by PlanRewrite)
		// is allowed alongside it. Anything else (AVG, COUNT, MIN/MAX, multiple SUMs)
		// demotes back to GROUP_RECOMPUTE.
		if (!distinct_extracted_cols.empty()) {
			auto outer_agg = FindViewOutputAggregate(facts.root);
			int sum_count = 0;
			bool unsupported_agg = false;
			if (outer_agg) {
				auto &output_plan =
				    plan->type == LogicalOperatorType::LOGICAL_CREATE_TABLE ? *plan->children[0] : *plan;
				for (idx_t agg_index = 0; agg_index < outer_agg->expressions.size(); agg_index++) {
					auto &expr = outer_agg->expressions[agg_index];
					if (expr->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
						continue;
					}
					auto &bound = expr->Cast<BoundAggregateExpression>();
					const string &fname = bound.Function().GetName().GetIdentifierName();
					if (fname == "count_star") {
						continue; // injected by PlanRewrite — fine
					}
					if (fname != "sum") {
						unsupported_agg = true;
						break;
					}
					auto bcr =
					    bound.GetChildren().empty() ? nullptr : GetColumnRefThroughCasts(bound.GetChildren()[0].get());
					if (!bcr) {
						unsupported_agg = true;
						break;
					}
					distinct_sum_arg = bcr->GetAlias().empty() ? bcr->GetName().GetIdentifierName()
					                                           : bcr->GetAlias().GetIdentifierName();
					distinct_sum_out = !single_sum_state_column.empty()
					                       ? single_sum_state_column
					                       : ResolvePlanOutputColumn(
					                             ColumnBinding(outer_agg->aggregate_index, ProjectionIndex(agg_index)),
					                             output_plan, facts, output_names);
					if (distinct_sum_out.empty()) {
						distinct_sum_out = bound.GetAlias().GetIdentifierName();
					}
					sum_count++;
				}
			}
			if (!outer_agg || unsupported_agg || sum_count != 1) {
				distinct_sum_arg.clear();
				distinct_sum_out.clear();
				OPENIVM_DEBUG_PRINT("[CREATE MV] DISTINCT_INCREMENTAL outer-agg not "
				                    "single-SUM — demoting "
				                    "to GROUP_RECOMPUTE\n");
			} else if (distinct_sum_out.empty()) {
				// `SUM(c) AS s` puts the alias `s` on the SELECT-list BCR above the
				// aggregate, not on the BoundAggregateExpression itself. Recover it
				// from output_names: the SUM output column is the first non-group
				// position (group cols come first in the data table layout).
				if (analysis.group_count < output_names.size()) {
					distinct_sum_out = output_names[analysis.group_count];
				}
			}
		}
	}

	RefreshMetadata::DistinctAuxMeta distinct_aux_candidate;
	if (!distinct_sum_arg.empty() && !distinct_sum_out.empty()) {
		// PopulateDistinctAggregateInputs resolves the bound source, its expressions and filter.
		distinct_aux_candidate.aux_table = "openivm_distinct_count_" + view_name;
		distinct_aux_candidate.cols = distinct_extracted_cols;
		distinct_aux_candidate.sum_arg = distinct_sum_arg;
		distinct_aux_candidate.sum_out = distinct_sum_out;
		PopulateDistinctAggregateInputs(context, *planner.binder, facts, output_names, distinct_aux_candidate);
		if (!distinct_aux_candidate.SelectionTable().empty()) {
			D_ASSERT(initial_load_ast);
			distinct_aux_candidate.selected_view_sql = BuildDistinctSelectedViewSQL(
			    *initial_load_ast, distinct_aux_candidate.selected_input_columns, output_names);
		}
		model_input.distinct_aux_candidate = &distinct_aux_candidate;
	}
	RefreshMetadata::CountDistinctAuxMeta count_distinct_aux_candidate;
	if (analysis.found_count_distinct && facts.source_table_info.size() == 1 && analysis.group_count > 0 &&
	    analysis.group_count < output_names.size()) {
		if (SqlUtils::GetBoolSetting(context, "openivm_stateful_auxstate", false)) {
			vector<string> candidate_group_columns;
			for (idx_t i = 0; i < analysis.group_count && i < output_names.size(); i++) {
				candidate_group_columns.push_back(output_names[i]);
			}
			CountDistinctExtract cd_extract;
			if (ExtractCountDistinctAggregate(local_view_query, candidate_group_columns, output_names, cd_extract)) {
				// Auxiliary columns must not collide with group outputs or the multiplicity counter.
				auto aux_columns = candidate_group_columns;
				aux_columns.push_back("_count");
				cd_extract.distinct_col = UniqueInternalColumnName(aux_columns, cd_extract.distinct_col);
				count_distinct_aux_candidate = {"openivm_aux_" + view_name, qualify_source(cd_extract.source),
				                                candidate_group_columns,    cd_extract.group_exprs,
				                                cd_extract.distinct_col,    cd_extract.distinct_expr,
				                                cd_extract.output_col,      cd_extract.filter};
				model_input.count_distinct_aux_candidate = &count_distinct_aux_candidate;
			} else {
				OPENIVM_DEBUG_PRINT("[CREATE MV] COUNT_DISTINCT_INCREMENTAL extractor failed — demoting to "
				                    "GROUP_RECOMPUTE\n");
			}
		}
	}
	auto view_model = BuildDeltaViewModel(model_input);
	view_model.full_outer_scopes = std::move(full_outer_scopes);
	RefreshMetadata::LeftJoinSecondaryMeta leftjoin_secondary;
	if (view_model.type == RefreshType::AGGREGATE_GROUP && facts.analysis.found_left_join) {
		leftjoin_secondary =
		    BuildLeftJoinSecondaryDeltaSQL(*planner.binder, facts, output_names, view_name, internal_catalog_prefix);
		if (leftjoin_secondary.sql.empty()) {
			// The aggregate MERGE requires the Larson & Zhou correction for null-padded row
			// transitions. An incomplete correction is not optional: recompute only the groups
			// reached from source deltas instead of silently applying incorrect arithmetic.
			OPENIVM_DEBUG_PRINT("[CREATE MV] LEFT JOIN secondary-delta unsupported; using GROUP_RECOMPUTE\n");
			view_model.type = RefreshType::GROUP_RECOMPUTE;
			view_model.group_recompute_affected_mode = GroupRecomputeAffectedMode::SOURCE_DELTA;
		}
	}
	auto lineage_start = create_profile_now();
	if (lpts_fallback) {
		// The original SQL lacks the totalized top-k order and hidden keys used by the partition proof.
		topk_window_partitions.clear();
	}
	PopulateDeltaViewModelLineage(context, view_model, facts, output_names, model_input.has_ducklake_source,
	                              window_reads_top_k, topk_window_partitions);
	if (view_model.has_left_join_key_source) {
		BuildLeftJoinLookupPatches(context,
		                           plan->type == LogicalOperatorType::LOGICAL_CREATE_TABLE ? *plan->children[0] : *plan,
		                           facts, output_names, view_model.left_join_key_source);
	}
	RefreshType refresh_type = view_model.type;
	// These strategies rewrite each join tree into per-input delta terms, which supports a limited number of
	// inputs. Reject a larger join here rather than accept a view whose every refresh would fail. Group and
	// partition recompute derive affected keys without that rewrite and keep working for wider joins.
	const bool delta_join_refresh =
	    refresh_type == RefreshType::SIMPLE_PROJECTION || refresh_type == RefreshType::SIMPLE_AGGREGATE ||
	    refresh_type == RefreshType::AGGREGATE_GROUP || refresh_type == RefreshType::AGGREGATE_HAVING;
	if (delta_join_refresh && facts.root) {
		// CompileJoinDelta flattens DuckLake inputs through projection and filter wrappers for SIMPLE_PROJECTION.
		const bool flatten_ducklake = refresh_type == RefreshType::SIMPLE_PROJECTION &&
		                              SqlUtils::GetBoolSetting(context, "openivm_ducklake_nterm", true);
		for (auto *op : facts.plan_nodes_post_order) {
			if (op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
			    op->type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT ||
			    op->type == LogicalOperatorType::LOGICAL_ANY_JOIN) {
				auto inputs = CountJoinDeltaInputs(*op, flatten_ducklake);
				if (inputs.count > inputs.limit) { // mull-ignore: cxx_gt_to_ge
					throw NotImplementedException("Cannot create materialized view '%s': it joins %llu tables, and "
					                              "incremental maintenance supports at most %llu tables per join",
					                              sql_view_name, inputs.count, inputs.limit);
				}
			}
		}
	}
	// A window over a nested top-k keeps the LPTS SQL with its totalized order and hidden keys.
	const bool ducklake_backed_window =
	    refresh_type == RefreshType::WINDOW_PARTITION && (target_is_ducklake || !facts.ducklake_table_info.empty());
	const bool ducklake_window_partition = ducklake_backed_window && !window_reads_top_k;
	if (ducklake_window_partition && !lpts_fallback) {
		view_query = original_view_query;
		lpts_fallback = true;
		OPENIVM_DEBUG_PRINT("[CREATE MV] DuckLake window MV uses original SQL for initial data table: %s\n",
		                    view_query.c_str());
	}
	const bool ducklake_outer_bound = ducklake_window_partition && top_k_suffix.size() > top_k_order_suffix.size();
	const bool stored_window_order = ducklake_window_partition && !top_k_order_suffix.empty() &&
	                                 !CanOrderOriginalOutputs(top_k_order_suffix, output_names, original_output_names);
	stored_query_retains_top_k |= ducklake_outer_bound;
	if (refresh_type == RefreshType::WINDOW_PARTITION && stored_query_retains_top_k &&
	    top_k_suffix.size() > top_k_order_suffix.size()) {
		// A stored outer bound can refill from a partition absent from the source delta.
		view_model.window_requires_result_diff = true;
		view_model.window_lineage.ops.clear();
		view_model.window_lineage.ops.emplace_back();
		view_model.window_lineage.ops.back().kind = WindowLineageKind::ALL_PARTITIONS;
		OPENIVM_DEBUG_PRINT("[CREATE MV] Diffing window results for a stored outer selection\n");
	}
	if (stored_window_order) {
		// A shift in ordinal can affect a partition absent from the source delta.
		view_model.window_requires_result_diff = true;
	}
	idx_t lineage_entry_count = 0;
	string lineage_json = BuildDeltaViewModelLineageJson(view_model, lineage_entry_count);
	if (parse_data_ref.reclassify) {
		// A state-free projection can keep its data and the exact watermark at which it was built.
		bool reuse_storage = false;
		if (refresh_type == RefreshType::SIMPLE_PROJECTION && !target_is_ducklake && !metadata_spans_databases &&
		    !replaced_shared_storage && replaced_sources.size() == 1 && facts.source_table_info.size() == 1 &&
		    facts.source_occurrences.size() == 1 && time_travel_pins.Empty() && top_k_suffix.empty() &&
		    output_names.size() == visible_output_count && metadata.GetViewQuery(view_name) == original_view_query &&
		    std::all_of(facts.plan_nodes_post_order.begin(), facts.plan_nodes_post_order.end(), [](const auto &node) {
			    auto type = node->type;
			    return type == LogicalOperatorType::LOGICAL_CREATE_TABLE ||
			           type == LogicalOperatorType::LOGICAL_PROJECTION || type == LogicalOperatorType::LOGICAL_FILTER ||
			           type == LogicalOperatorType::LOGICAL_GET;
		    })) {
			auto &old_source = replaced_sources.front();
			auto &source = facts.source_table_info.begin()->second;
			auto &data = SqlUtils::GetTable(context, internal_target_catalog, internal_target_schema, data_table);
			reuse_storage =
			    old_source.catalog_type == "duckdb" &&
			    StringUtil::CIEquals(source.catalog_name, old_source.catalog_name) &&
			    StringUtil::CIEquals(source.schema_name, old_source.schema_name) &&
			    StringUtil::CIEquals(SqlUtils::DeltaName(source.table_name),
			                         RefreshMetadata::SourceTableName(old_source.table_name, old_source.catalog_name,
			                                                          old_source.schema_name)) &&
			    !IncrementalTableNames::IsMaintenanceTable(source.table_name) &&
			    data.GetColumns().GetColumnNames() == output_names && data.GetTypes() == output_types;
		}
		auto unpinned = refresh_type != RefreshType::FULL_REFRESH && pinned_timezone && !replaced_pinned_timezone
		                    ? BuildCreateMVPlanFacts(plan.get(), current_catalog, false).analysis
		                    : PlanAnalysis();
		// A DuckLake rebuild records its watermarks after its load commits, so a row committed in between would count
		// as consumed. A view that is incremental only under a recorded TimeZone stays on full refresh there.
		if (target_is_ducklake && !unpinned.incremental_compatible) {
			return finish_reclassification(
			    ", full_refresh_reason = " + Value(unpinned.incompatible_reason).ToSQLString(), true);
		}
		// Rows stored before the view recorded a TimeZone may come from any zone. A projection that is stable
		// only under the recorded TimeZone is rebuilt, which computes its rows under the zone it then records.
		if (!unpinned.incremental_compatible) {
			OPENIVM_DEBUG_PRINT("[CREATE MV] Rebuilding %s to record its TimeZone\n", view_name.c_str());
			reuse_storage = false;
		}
		if (reuse_storage) {
			OPENIVM_DEBUG_PRINT("[CREATE MV] Reclassified %s without replacing storage (type %d)\n", view_name.c_str(),
			                    int(refresh_type));
			auto clear_full_refresh_plan =
			    metadata.GetFullRefreshPlan(view_name).IsNull() ? "" : ", full_refresh_plan = NULL";
			return finish_reclassification(", type = " + to_string(int(refresh_type)) +
			                               ", reclassification_query = NULL, full_refresh_reason = NULL, "
			                               "lineage_json = " +
			                               Value(lineage_json).ToSQLString() + clear_full_refresh_plan);
		}
		if (refresh_type == RefreshType::FULL_REFRESH) {
			// A view migrated from before full_refresh_reason existed gets its reason here.
			return finish_reclassification(
			    ", full_refresh_reason = " + Value(view_model.full_refresh_reason).ToSQLString(), true);
		}
	}
	int64_t lineage_duration_ms =
	    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - lineage_start).count();
	string model_profile_detail =
	    create_profile_enabled ? BuildDeltaViewModelProfileDetail(view_model, lineage_entry_count) : string();
	// An ordered stored query may use sort expressions unavailable from its output.
	// Rank the ordered result before materializing it so publication can preserve
	// the final order without rebinding those expressions against the data table.
	// DuckDB preserves order through the single subquery and empty OVER window;
	// the persisted rank survives unordered table writes and refreshes.
	bool stored_order_ordinal = stored_window_order || (refresh_type == RefreshType::FULL_REFRESH && lpts_fallback &&
	                                                    !top_k_order_suffix.empty());
	if (stored_order_ordinal) {
		view_query = "SELECT *, ROW_NUMBER() OVER () AS " + string(openivm::PUBLISHED_ORDINAL_COL) + " FROM (" +
		             view_query + ") openivm_ordered";
		OPENIVM_DEBUG_PRINT("[CREATE MV] Stored order ordinal for %s\n", view_name.c_str());
	}
	auto aggregate_columns = std::move(view_model.group_columns);
	// The original query supplies the physical column names when LPTS could not render the plan: DuckDB's own
	// deduplicated labels.
	auto fallback_column_names =
	    BindContext::AliasColumnNames(Identifier("openivm_initial"), fallback_output_names, {});
	if (refresh_type == RefreshType::GROUP_RECOMPUTE && lpts_fallback && !fallback_output_names.empty()) {
		auto &names = fallback_column_names;
		const auto visible_end =
		    output_names.begin() + static_cast<vector<string>::difference_type>(visible_output_count);
		for (auto &key : aggregate_columns) {
			auto output = std::find(output_names.begin(), visible_end, key);
			if (output != visible_end) {
				key = names[output - output_names.begin()].GetIdentifierName();
			}
		}
	}
	auto aggregate_types = std::move(view_model.aggregate_types);
	auto window_partition_columns = std::move(view_model.window_partition_columns);
	auto window_order_columns = std::move(view_model.window_order_columns);
	bool has_minmax_metadata = view_model.has_minmax_metadata;
	auto group_recompute_affected_mode = view_model.group_recompute_affected_mode;
	auto group_recompute_source_occurrences =
	    BuildGroupRecomputeSourceOccurrences(facts, view_model.group_recompute_source_key);
	if (target_is_ducklake && refresh_type == RefreshType::GROUP_RECOMPUTE && !lpts_fallback &&
	    group_recompute_affected_mode == GroupRecomputeAffectedMode::CURRENT_DIFF &&
	    group_recompute_source_occurrences.size() == 1 && group_recompute_source_occurrences.front().count == 2) {
		SetJoinedGroupScope(facts, output_names, aggregate_columns, group_recompute_source_occurrences.front());
	}
	string full_outer_join_cols = std::move(view_model.full_outer_join_cols);

	const bool ducklake_original_window = target_is_ducklake && ducklake_window_partition;
	const bool use_original_output_layout = ducklake_original_window || stored_window_order;
	// Original-SQL storage (LPTS fallback) holds the query's own names, not the sanitized ones; a replacement
	// publishes and remaps against those real columns.
	const bool fallback_output_layout = lpts_fallback && !use_original_output_layout && !view_model.HasSemiAntiAux();
	const auto fallback_physical_names = IdentifiersToStrings(fallback_column_names);
	const auto &physical_output_names = use_original_output_layout ? original_output_names
	                                    : fallback_output_layout   ? fallback_physical_names
	                                                               : output_names;
	const auto &physical_output_types = use_original_output_layout ? original_output_types
	                                    : fallback_output_layout   ? fallback_output_types
	                                                               : output_types;
	const bool restore_public_window_names = ducklake_backed_window && window_reads_top_k && !lpts_fallback;
	// When the stored layout uses the sanitized output names (incremental storage, and semi/anti auxiliary state even
	// under the LPTS fallback), the user-facing view restores the query's own names (#313). Original-SQL layouts
	// already store DuckDB's names, so they need no renaming.
	const bool restore_public_output_names = !use_original_output_layout && !fallback_output_layout;
	add_create_profile_step("create_compile_classification", classification_start, model_profile_detail);

	DebugPrintDeltaViewModel(view_model, analysis, aggregate_columns.size());
	OPENIVM_DEBUG_PRINT("[CREATE MV] Source tables:");
	for (const auto &t : table_names) {
		OPENIVM_DEBUG_PRINT(" %s", t.c_str());
	}
	OPENIVM_DEBUG_PRINT("\n");

	if (remote_metadata) {
		vector<string> source_leases;
		for (auto &entry : facts.source_table_info) {
			auto &source = entry.second;
			source_leases.push_back(
			    LifecycleLeaseState::SourceKey(source.catalog_name, source.schema_name, source.table_name));
			auto parent = PublishedSourceViewName(source.table_name);
			if (parent != source.table_name) {
				source_leases.push_back(std::move(parent));
			}
		}
		LifecycleLeaseState::Get(context).Acquire(context, metadata_location, std::move(source_leases));
	}

	vector<string> ddl;
	vector<string> cleanup_ddl;
	vector<string> metadata_ddl;
	vector<string> aux_metadata_ddl;
	vector<pair<string, string>> staged_aux_tables;
	unordered_map<string, string> aux_state_targets;
	auto add_cleanup = [&](const string &query) {
		if (staged_cross_catalog_replace) {
			return;
		}
		cleanup_ddl.push_back(string(OPENIVM_DDL_CLEANUP_PREFIX) + query);
	};
	auto add_profile_marker = [&](const string &step_name, const string &detail = string()) {
		ddl.push_back(EncodeDDLOperation(OPENIVM_DDL_PROFILE_PREFIX, {view_name, step_name, detail}));
	};
	auto add_profile_record = [&](const string &step_name, int64_t duration_ms, const string &detail = string()) {
		ddl.push_back(EncodeDDLOperation(OPENIVM_DDL_PROFILE_RECORD_PREFIX,
		                                 {view_name, step_name, to_string(duration_ms), detail}));
	};
	auto get_aux_state_target = [&](const string &aux_table) {
		auto existing = aux_state_targets.find(aux_table);
		if (existing != aux_state_targets.end()) {
			return existing->second;
		}
		auto published_target = internal_catalog_prefix + SqlUtils::QuoteIdentifier(aux_table);
		if (!staged_cross_catalog_replace) {
			aux_state_targets.emplace(aux_table, published_target);
			return published_target;
		}
		auto staged_target = internal_catalog_prefix + SqlUtils::QuoteIdentifier("openivm_stage_" + aux_table);
		ddl.push_back("drop table if exists " + staged_target);
		cleanup_ddl.push_back(string(OPENIVM_DDL_CLEANUP_PREFIX) + "DROP TABLE IF EXISTS " + staged_target);
		staged_aux_tables.emplace_back(staged_target, published_target);
		aux_state_targets.emplace(aux_table, staged_target);
		return staged_target;
	};
	for (const auto &step : create_profile_steps) {
		add_profile_record(step.step_name, step.duration_ms, step.detail);
	}

	add_profile_marker("create_mv_system_tables", "refresh_type=" + string(RefreshTypeName(refresh_type)) +
	                                                  "; lpts_fallback=" + string(lpts_fallback ? "true" : "false"));
	AppendCreateMVSystemTablesDDL(context, default_db, default_schema, ddl, view_name, parse_data_ref.is_replace,
	                              view_target_catalog, view_target_schema, sql_view_name, remote_metadata);
	// Durable pointers from every native catalog that receives OpenIVM objects to the
	// metadata location, so a reopened database finds it without session settings.
	{
		unordered_set<string> marked;
		auto add_marker = [&](const string &catalog) {
			if (catalog.empty() || !marked.insert(StringUtil::Lower(catalog)).second) {
				return;
			}
			for (auto &marker : MetadataLocator::MarkerDDL(con, metadata_location, catalog)) {
				ddl.push_back(marker);
			}
		};
		add_marker(view_target_catalog);
		// External view catalogs cannot hold a marker. Their legacy metadata candidate, the
		// default (frontend) database, does, so a reopened session without the settings
		// keeps using this location instead of silently registering views elsewhere.
		if (!MetadataLocator::IsNativeCatalog(con, view_target_catalog)) {
			add_marker(MetadataLocator::PhysicalDefaultCatalog(*context.db));
		}
		// Native per-view metadata is discovered in its own catalog. Forwarding
		// another source catalog to it would steal that catalog's metadata owner
		// and force the caller transaction to write a second database.
		if (metadata_spans_databases) {
			for (auto &source : facts.source_table_info) {
				if (!facts.ducklake_table_info.count(source.first)) {
					add_marker(source.second.catalog_name);
				}
			}
		}
	}
	auto system_ddl_end = ddl.size();
	if (!internal_schema.empty()) {
		// Created in the data catalog's own transaction: the caller's for native MVs,
		// the staged lake connection for DuckLake MVs.
		ddl.push_back("CREATE SCHEMA IF NOT EXISTS " + SqlUtils::QuoteIdentifier(internal_target_catalog) + "." +
		              SqlUtils::QuoteIdentifier(internal_schema));
	}

	bool has_downstream_views = false;
	bool preserve_consumer_deltas = false;
	if (parse_data_ref.is_replace) {
		Connection dependency_con(*context.db);
		RefreshMetadata::UseCatalog(context, dependency_con, view_target_catalog);
		RefreshMetadata dependency_metadata(dependency_con);
		dependency_metadata.SnapshotTransaction(context);
		auto transaction_state = TransactionalMVMetadataState::TryGet(context);
		has_downstream_views = dependency_metadata.HasDownstreamViews(view_name, true, transaction_state);
		preserve_consumer_deltas =
		    !target_is_ducklake && dependency_metadata.HasDownstreamViews(view_name, false, transaction_state);
	}
	vector<string> replacement_delta_projection;
	vector<string> retained_publication_columns;
	vector<string> replacement_public_names;
	string preserved_delta = SqlUtils::QuoteIdentifier("openivm_replace_delta_" + view_name);
	string creation_timestamp = Value::TIMESTAMP(Timestamp::GetCurrentTimestamp()).ToSQLString() + "::TIMESTAMP";
	if (has_downstream_views || parse_data_ref.reclassify) {
		Parser replacement_parser(SqlUtils::BuiltinParserOptions(context));
		replacement_parser.ParseQuery(view_query);
		Planner replacement_planner(context);
		replacement_planner.CreatePlan(std::move(replacement_parser.statements[0]));
		// The column names of an internal table: `lake_table` in DuckLake, else `native_table`.
		auto internal_columns = [&](const string &lake_table, const string &native_table, const string &missing) {
			vector<string> names;
			if (target_is_ducklake) {
				// Do not open a lake read transaction on the caller before staged DDL
				// commits through its helper (SQLite metadata would retain a read lock).
				auto info = con.TableInfo(Identifier(internal_target_catalog), Identifier(internal_target_schema),
				                          Identifier(lake_table));
				if (!info) {
					throw CatalogException(missing, view_name);
				}
				for (auto &column : info->columns) {
					names.push_back(column.Name().GetIdentifierName());
				}
			} else {
				auto &table =
				    SqlUtils::GetTable(context, internal_target_catalog, internal_target_schema, native_table);
				for (auto &column : table.GetColumns().Logical()) {
					names.push_back(column.Name().GetIdentifierName());
				}
			}
			return names;
		};
		vector<string> old_visible, new_visible;
		vector<LogicalType> new_visible_types;
		auto old_names =
		    internal_columns(data_table, replaced_shared_storage ? PublishedViewName(view_name) : data_table,
		                     "Missing maintenance table for materialized view '%s'");
		for (auto &name : old_names) {
			if (!IncrementalTableNames::IsInternalColumn(name)) {
				old_visible.push_back(name);
			}
		}
		// A view stored from the original SQL exposes DuckDB's deduplicated labels (`X x`, `X x_1`).
		auto replacement_names = IdentifiersToStrings(
		    BindContext::AliasColumnNames(Identifier("openivm_initial"), replacement_planner.names, {}));
		for (idx_t i = 0; i < replacement_planner.names.size(); i++) {
			auto &name = replacement_planner.names[i].GetIdentifierName();
			auto old_name = name;
			if (!IncrementalTableNames::IsInternalColumn(name)) {
				if (restore_public_window_names && new_visible.size() < old_visible.size()) {
					old_name = old_visible[new_visible.size()];
				}
				new_visible.push_back(replacement_names[i]);
				new_visible_types.push_back(replacement_planner.types[i]);
			}
			auto column = SqlUtils::QuoteIdentifier(name);
			if (std::find(old_names.begin(), old_names.end(), old_name) == old_names.end()) {
				replacement_delta_projection.push_back("NULL AS " + column);
			} else {
				replacement_delta_projection.push_back(
				    old_name == name ? column : SqlUtils::QuoteIdentifier(old_name) + " AS " + column);
			}
		}
		vector<string> old_public_names;
		vector<LogicalType> old_public_types;
		if (target_is_ducklake) {
			auto old_public = SqlUtils::QueryOrThrow(con, "SELECT * FROM " + qvn + " LIMIT 0",
			                                         "Could not read the public schema of '%s': %s", view_name);
			old_public_names = IdentifiersToStrings(old_public->GetNames());
			old_public_types = old_public->GetTypes();
		} else {
			auto &old_public = Catalog::GetEntry<ViewCatalogEntry>(
			    context, QualifiedName(Identifier(view_target_catalog), Identifier(view_target_schema),
			                           Identifier(sql_view_name)));
			old_public.BindView(context);
			auto columns = old_public.GetColumnInfo();
			old_public_names = IdentifiersToStrings(columns->names);
			// The view's column alias list renames its leading columns (#313).
			for (idx_t i = 0; i < old_public.aliases.size() && i < old_public_names.size(); i++) {
				old_public_names[i] = old_public.aliases[i].GetIdentifierName();
			}
			old_public_types = columns->types;
		}
		if (parse_data_ref.reclassify && restore_public_output_names && old_public_names == new_visible) {
			// Reclassification keeps the names of a view published before #313 with its stored names.
			public_output_names = old_public_names;
		}
		const auto &public_names = restore_public_window_names   ? original_output_names
		                           : restore_public_output_names ? public_output_names
		                                                         : new_visible;
		const auto &public_types = restore_public_window_names ? original_output_types : new_visible_types;
		if (old_public_names != public_names || old_public_types != public_types) {
			if (parse_data_ref.reclassify) {
				return finish_reclassification();
			}
			throw BinderException(
			    "Cannot change the visible schema of materialized view '%s' while dependent views exist",
			    sql_view_name);
		}
		// Dependents bind the retained publication, whose names can differ from the old maintenance table's.
		if (has_downstream_views || new_visible != old_visible || old_public_names != old_visible) {
			replacement_public_names = std::move(old_public_names);
			for (auto &name : internal_columns(PublishedViewName(view_name), PublishedViewName(view_name),
			                                   "Missing publication table for materialized view '%s'")) {
				retained_publication_columns.push_back(name);
			}
		}
	}
	if (preserve_consumer_deltas) {
		replacement_delta_projection.push_back(openivm::MULTIPLICITY_COL);
		replacement_delta_projection.push_back(openivm::TIMESTAMP_COL);
		ddl.push_back("CREATE TEMP TABLE " + preserved_delta + " AS SELECT * FROM " + internal_catalog_prefix +
		              SqlUtils::QuoteIdentifier(SqlUtils::DeltaName(view_name)));
		ddl.push_back("INSERT INTO " + preserved_delta + " BY NAME SELECT *, -1::INTEGER AS openivm_multiplicity, " +
		              creation_timestamp + " AS openivm_timestamp FROM " + qdt);
		OPENIVM_DEBUG_PRINT("[CREATE MV] Retaining consumer deltas across replacement of %s\n", view_name.c_str());
	}

	if (parse_data_ref.is_replace && !staged_cross_catalog_replace) {
		add_profile_marker("create_mv_replace_cleanup");
		string qvn_drop = view_catalog_prefix + SqlUtils::QuoteIdentifier(sql_view_name);
		string qdv_drop = internal_catalog_prefix + SqlUtils::QuoteIdentifier(SqlUtils::DeltaName(view_name));
		if (metadata_spans_databases) {
			// The staged helper would route DROP VIEW through OpenIVM's lifecycle DROP, which
			// also removes the view's metadata and source delta tables no other view reads,
			// although this CREATE already set them up. Drop only the catalog entry.
			DropInfo view_drop;
			view_drop.type = CatalogType::VIEW_ENTRY;
			view_drop.SetCatalog(Identifier(view_target_catalog));
			view_drop.SetSchema(Identifier(view_target_schema));
			view_drop.SetName(Identifier(sql_view_name));
			view_drop.if_not_found = OnEntryNotFound::RETURN_NULL;
			ddl.push_back(BuildDropStatement(view_drop));
		} else {
			ddl.push_back("DROP VIEW IF EXISTS " + qvn_drop);
		}
		ddl.push_back(string(replaced_shared_storage ? "DROP VIEW IF EXISTS " : "DROP TABLE IF EXISTS ") + qdt);
		ddl.push_back("DROP TABLE IF EXISTS " + qdv_drop);
		for (auto &aux_table : replaced_auxiliary_tables) {
			ddl.push_back("DROP TABLE IF EXISTS " + internal_catalog_prefix + SqlUtils::QuoteIdentifier(aux_table));
		}
		ddl.push_back(SqlUtils::DeleteViewRowsSQL(openivm::DELTA_TABLES_TABLE, view_name));
		ddl.push_back(SqlUtils::DeleteViewRowsSQL(openivm::HISTORY_TABLE, view_name));
		ddl.push_back(SqlUtils::DeleteViewRowsSQL(openivm::PROFILE_TABLE, view_name));
	}

	string refresh_val = parse_data_ref.refresh_interval > 0 ? to_string(parse_data_ref.refresh_interval) : "null";
	auto &cols_to_store = analysis.found_window ? window_partition_columns : aggregate_columns;
	optional<bool> window_requires_result_diff;
	if (refresh_type == RefreshType::WINDOW_PARTITION) {
		window_requires_result_diff = view_model.window_requires_result_diff;
	}
	string group_cols_val = ViewListSqlLiteralOrNull(cols_to_store, analysis.found_window, window_requires_result_diff);
	if (ducklake_window_partition) {
		// The stored original SQL binds partition equality under the creation collation.
		group_cols_val = Value(RefreshMetadata::SerializeWindowColumns(cols_to_store, window_requires_result_diff,
		                                                               false, Value(creation_collation)))
		                     .ToSQLString();
	}
	string window_order_cols_val = ViewListSqlLiteralOrNull(window_order_columns, true);
	string agg_types_val = ViewListSqlLiteralOrNull(aggregate_types);
	auto optional_text = [](const string &value) {
		return value.empty() ? string("null") : Value(value).ToSQLString();
	};
	auto having_val = stored_query_retains_having ? "null" : optional_text(having_predicate);
	auto group_recompute_mode_val = Value(GroupRecomputeAffectedModeName(group_recompute_affected_mode)).ToSQLString();
	auto group_recompute_source_occurrences_val =
	    group_recompute_source_occurrences.empty()
	        ? "null"
	        : Value(RefreshMetadata::GroupRecomputeSourceOccurrencesToJson(group_recompute_source_occurrences))
	              .ToSQLString();
	auto full_outer_join_cols_val = analysis.found_full_outer ? optional_text(full_outer_join_cols) : "null";

	if (refresh_type == RefreshType::FULL_REFRESH) {
		D_ASSERT(!view_model.full_refresh_reason.empty());
		Printer::Print("Warning: materialized view '" + sql_view_name +
		               "' uses constructs not supported for incremental maintenance (" +
		               view_model.full_refresh_reason + "). Full refresh will be used.");
	}
	// An unexpanded table macro or query_table can resolve names inside its body.
	auto creation_search_path =
	    original_has_table_function && (refresh_type == RefreshType::FULL_REFRESH || lpts_fallback)
	        ? SearchPathSetting::GetSetting(context)
	        : Value();
	string full_refresh_plan;
	if (refresh_type == RefreshType::FULL_REFRESH && view_query == original_view_query && !target_is_ducklake &&
	    metadata_location.IsNative() && StringUtil::CIEquals(metadata_location.catalog, view_target_catalog)) {
		case_insensitive_set_t sources;
		for (auto &entry : facts.source_table_info) {
			auto &source = entry.second;
			if (StringUtil::CIEquals(source.catalog_name, view_target_catalog)) {
				sources.insert(SqlUtils::FullName(source.catalog_name, source.schema_name, source.table_name));
			}
		}
		full_refresh_plan = FullRefreshPlanSignature(context, view_query, sources, pinned_timezone);
	}
	// Source metadata can be populated in an earlier transaction of the CREATE program.
	auto full_refresh_plan_sql = full_refresh_plan.empty()
	                                 ? "null"
	                                 : "(SELECT epoch_us(min(last_refresh_ts))::VARCHAR || '/' || " +
	                                       Value(full_refresh_plan).ToSQLString() + " FROM " +
	                                       metadata_location.Table(openivm::DELTA_TABLES_TABLE) + " WHERE " +
	                                       RefreshMetadata::ViewKeyPredicate(view_name) + ")";

	auto view_row_sql =
	    "insert or replace into " + string(openivm::VIEWS_TABLE) +
	    " (view_name, view_sql_name, view_catalog, view_schema, sql_string, type, has_minmax, has_left_join, "
	    "has_join, last_update, "
	    "refresh_interval, refresh_in_progress, group_columns, window_order_columns, aggregate_types, "
	    "having_predicate, group_recompute_affected_mode, "
	    "group_recompute_source_occurrences_json, has_full_outer, "
	    "full_outer_join_cols, internal_schema, default_collation, reclassification_query, classification_version, "
	    "full_refresh_plan, full_refresh_reason, creation_search_path, creation_timezone) "
	    "values ('" +
	    SqlUtils::EscapeSingleQuotes(view_name) + "', '" + SqlUtils::EscapeSingleQuotes(sql_view_name) + "', '" +
	    SqlUtils::EscapeSingleQuotes(view_target_catalog) + "', '" + SqlUtils::EscapeSingleQuotes(view_target_schema) +
	    "', '" + SqlUtils::EscapeSingleQuotes(view_query) + "', " + to_string((int)refresh_type) + ", " +
	    (has_minmax_metadata ? "true" : "false") + ", " + (analysis.found_left_join ? "true" : "false") + ", " +
	    (analysis.found_join ? "true" : "false") + ", " + string(openivm::UTC_NOW_SQL) + ", " + refresh_val +
	    ", false, " + group_cols_val + ", " + window_order_cols_val + ", " + agg_types_val + ", " + having_val + ", " +
	    group_recompute_mode_val + ", " + group_recompute_source_occurrences_val + ", " +
	    (analysis.found_full_outer ? "true" : "false") + ", " + full_outer_join_cols_val + ", " +
	    optional_text(internal_schema) + ", " + Value(creation_collation).ToSQLString() + ", " +
	    (refresh_type == RefreshType::FULL_REFRESH && view_query != original_view_query
	         ? Value(original_view_query).ToSQLString()
	         : "null") +
	    ", " +
	    (refresh_type == RefreshType::FULL_REFRESH ? Value(OpenivmExtension().Version()).ToSQLString() : "null") +
	    ", " + full_refresh_plan_sql + ", " +
	    (refresh_type == RefreshType::FULL_REFRESH ? Value(view_model.full_refresh_reason).ToSQLString() : "null") +
	    ", " + creation_search_path.ToSQLString() + ", " + optional_text(creation_timezone) + ")";
	for (auto &statement : MetadataLocator::ReplaceRowsSQL(
	         metadata_location, view_row_sql, "view_name = '" + SqlUtils::EscapeSingleQuotes(view_name) + "'")) {
		metadata_ddl.push_back(statement);
	}

	if (!group_recompute_affected_query.empty()) {
		aux_metadata_ddl.push_back(
		    BuildUpdateViewJsonSQL("group_recompute_affected_query", group_recompute_affected_query, view_name));
	}
	if (!lineage_json.empty()) {
		aux_metadata_ddl.push_back(BuildUpdateViewJsonSQL("lineage_json", lineage_json, view_name));
	}
	aux_metadata_ddl.push_back(
	    BuildUpdateViewJsonSQL("derived_aggregate_outputs_json",
	                           RefreshMetadata::DerivedAggregateOutputsToJson(derived_aggregate_outputs), view_name));
	add_profile_record("create_compile_lineage", lineage_duration_ms, "entries=" + to_string(lineage_entry_count));

	if (SqlUtils::GetBoolSetting(context, "openivm_enable_view_matching", false)) {
		// table_names may include openivm_data_<x> when this MV reads from
		// another MV (DuckDB binds the user-facing view to its data table).
		// Strip the prefix so source_tables_json reflects user-facing names
		// and the dependency-edge lookup hits a registered MV row.
		vector<string> sorted_tables;
		sorted_tables.reserve(table_names.size());
		for (const auto &t : table_names) {
			sorted_tables.push_back(PublishedSourceViewName(t));
		}
		std::sort(sorted_tables.begin(), sorted_tables.end());
		metadata_ddl.push_back(
		    BuildUpdateViewJsonSQL("source_tables_json", SqlUtils::JsonArray(sorted_tables), view_name));
		// Replace any prior edges for this child, then re-emit. INSERTs are
		// conditional on the source being a registered MV (the SELECT
		// returns zero rows for non-MV sources).
		metadata_ddl.push_back(SqlUtils::DeleteViewRowsSQL(openivm::MV_DEPS_TABLE, view_name, "child_view"));
		for (const auto &t : sorted_tables) {
			metadata_ddl.push_back("INSERT INTO " + string(openivm::MV_DEPS_TABLE) +
			                       " (parent_view, child_view, edge_kind) SELECT view_name, '" +
			                       SqlUtils::EscapeSingleQuotes(view_name) + "', 'direct' FROM " +
			                       string(openivm::VIEWS_TABLE) + " WHERE view_name = '" +
			                       SqlUtils::EscapeSingleQuotes(t) + "'");
		}
	}

	// DISTINCT_INCREMENTAL: create the per-tuple count auxiliary table and store its
	// metadata so refresh-time can find the source SQL, the column list, and the aux
	// table name. The aux table is populated from the (DISTINCT-stripped) input SQL
	// at CREATE time; refresh-time MERGE keeps it in sync with delta multiplicities.
	// The private Spark compiler binds schemas, including auxiliary state that
	// can produce rows even when every synthetic source table is empty.
	auto emit_initial_ctas = [&](string sql) {
		if (spark_schema_only) {
			sql += " WITH NO DATA";
		}
		ddl.push_back(std::move(sql));
	};
	const bool replace_aux = parse_data_ref.is_replace && !staged_cross_catalog_replace;
	auto emit_aux = [&](const string &step, const string &aux_table, const string &json_column, const string &json,
	                    const std::function<string(const string &aux_target)> &build_create) {
		add_profile_marker(step);
		emit_initial_ctas(build_create(get_aux_state_target(aux_table)));
		add_cleanup("DROP TABLE IF EXISTS " + internal_catalog_prefix + SqlUtils::QuoteIdentifier(aux_table));
		aux_metadata_ddl.push_back(BuildUpdateViewJsonSQL(json_column, json, view_name));
	};
	if (view_model.HasDistinctAux()) {
		const auto &meta = view_model.distinct_aux;
		emit_aux("create_mv_distinct_aux", meta.aux_table, "distinct_aux_meta_json",
		         RefreshMetadata::DistinctAuxMetaToJson(meta), [&](const string &aux_target) {
			         return BuildDistinctAuxStateCreateSQL(aux_target, meta, meta.source, replace_aux);
		         });
		if (!meta.SelectionTable().empty()) {
			add_profile_marker("create_mv_distinct_selection");
			emit_initial_ctas(BuildDistinctSelectionCreateSQL(get_aux_state_target(meta.SelectionTable()), meta,
			                                                  get_aux_state_target(meta.aux_table)));
			add_cleanup("DROP TABLE IF EXISTS " + internal_catalog_prefix +
			            SqlUtils::QuoteIdentifier(meta.SelectionTable()));
		}
	}
	if (view_model.HasCountDistinctAux()) {
		const auto &meta = view_model.count_distinct_aux;
		emit_aux("create_mv_count_distinct_aux", meta.aux_table, "count_distinct_aux_meta_json",
		         RefreshMetadata::ToJson(meta), [&](const string &aux_target) {
			         return BuildCountDistinctAuxStateCreateSQL(aux_target, meta, qualify_source(meta.source),
			                                                    replace_aux);
		         });
	}
	if (view_model.HasFilteredGroupCountAux()) {
		const auto &req = view_model.filtered_group_count_aux;
		const auto &meta = req.meta;
		emit_aux("create_mv_filtered_group_count_aux", meta.aux_table, "aggregate_decomposition_json",
		         RefreshMetadata::ToJson(meta), [&](const string &aux_target) {
			         return BuildFilteredGroupCountAuxStateCreateSQL(aux_target, meta,
			                                                         qualify_source(req.create_source), replace_aux);
		         });
	}
	if (view_model.HasSemiAntiAux()) {
		const auto &meta = view_model.semi_anti_aux;
		auto left_source = SemiAntiInputRelation(meta.left_table, meta.derived_left, qualify_source);
		auto right_source = SemiAntiInputRelation(meta.right_table, meta.derived_right, qualify_source);
		emit_aux("create_mv_semi_anti_aux", meta.aux_table, "semi_anti_aux_meta_json", RefreshMetadata::ToJson(meta),
		         [&](const string &aux_target) {
			         auto identity = BindRefreshRowIdentity(context, SqlDialect::DUCKDB, left_source, meta.left_alias,
			                                                meta.left_cols, meta.left_exprs);
			         return BuildSemiAntiAuxStateCreateSQL(aux_target, meta, left_source, right_source, replace_aux,
			                                               identity);
		         });
		auto stats = RefreshMetadata::SemiAntiRightStatsTable(meta);
		if (!stats.empty()) {
			emit_initial_ctas(
			    BuildSemiAntiRightStatsCreateSQL(get_aux_state_target(stats), meta, right_source, replace_aux));
			add_cleanup("DROP TABLE IF EXISTS " + internal_catalog_prefix + SqlUtils::QuoteIdentifier(stats));
		}
	}

	// LEFT JOIN pipeline secondary-delta (Larson & Zhou): generate the secondary-delta INSERT once at CREATE
	// time and store it; refresh appends it between the primary-delta INSERT and the MERGE.
	if (!leftjoin_secondary.sql.empty()) {
		add_profile_marker("create_mv_leftjoin_secondary");
		aux_metadata_ddl.push_back(BuildUpdateViewJsonSQL("leftjoin_secondary_meta_json",
		                                                  RefreshMetadata::ToJson(leftjoin_secondary), view_name));
	}

	const auto &source_table_info = facts.source_table_info;
	const auto &dl_table_info = facts.ducklake_table_info; // keyed by qualified physical name
	auto source_metadata_key = [&](const SourceTableInfo &source, const string &name) {
		return facts.source_name_counts.at(source.table_name) > 1
		           ? SqlUtils::FullName(source.catalog_name, source.schema_name, name)
		           : name;
	};

	unordered_map<string, string> snapshots_by_catalog;
	for (const auto &entry : dl_table_info) {
		const auto &cat = entry.second.catalog_name;
		if (!snapshots_by_catalog.count(cat)) {
			auto snapshot = metadata.GetCurrentDuckLakeSnapshot(cat);
			snapshots_by_catalog[cat] = snapshot < 0 ? "null" : to_string(snapshot);
		}
	}

	// Physical delta of each native source. A source has one delta shared by all its views,
	// so an existing one is reused wherever it lives. New deltas of user tables go to the
	// internal schema of the source's own catalog under a schema-qualified name; deltas of
	// OpenIVM's own relations stay beside them.
	struct SourceDeltaPlacement {
		string schema_name;
		string table_name;
	};
	unordered_map<string, SourceDeltaPlacement> source_delta_placements;
	unordered_set<string> allocated_source_deltas;
	for (const auto &source_entry : source_table_info) {
		if (dl_table_info.count(source_entry.first)) {
			continue;
		}
		const auto &source = source_entry.second;
		TransactionalMVLockState::Get(context).AcquireSourcePublicationLock(source.catalog_name, source.schema_name,
		                                                                    source.table_name);
		SourceDeltaPlacement placement;
		auto registered = RefreshMetadata::FindRegisteredSourceDelta(context, source.catalog_name, source.schema_name,
		                                                             source.table_name);
		auto existing = RefreshMetadata::FindSourceDeltaForMutation(context, source.catalog_name, source.schema_name,
		                                                            source.table_name);
		if (!existing) {
			existing = registered;
		}
		if (!existing && !context.transaction.IsAutoCommit()) {
			TransactionalMVLockState::Get(context).VerifySourceSnapshot(source.catalog_name, source.schema_name,
			                                                            source.table_name);
		}
		// Change capture looks for moved deltas only in native catalogs.
		bool internal_relation =
		    IncrementalTableNames::IsMaintenanceTable(source.table_name) ||
		    Catalog::GetCatalog(context, Identifier(source.catalog_name)).GetCatalogType() != "duckdb";
		if (existing) {
			placement.schema_name = existing->schema.name.GetIdentifierName();
			placement.table_name = existing->name.GetIdentifierName();
		} else {
			placement.schema_name =
			    internal_schema_setting.empty() || internal_relation ? source.schema_name : internal_schema_setting;
			placement.table_name =
			    RefreshMetadata::SourceDeltaTableName(source.schema_name, source.table_name, placement.schema_name);
			// Legacy colocated names can equal a moved source's encoded name. Never adopt
			// an unowned relation; persist a free physical name instead. Also reserve names
			// for other sources in this CREATE program, whose tables do not exist yet.
			auto preferred = placement.table_name;
			idx_t suffix = 0;
			while (SqlUtils::TryGetEntry(context, CatalogType::TABLE_ENTRY, source.catalog_name, placement.schema_name,
			                             placement.table_name) ||
			       allocated_source_deltas.count(StringUtil::Lower(
			           SqlUtils::FullName(source.catalog_name, placement.schema_name, placement.table_name)))) {
				placement.table_name = preferred + "__openivm_" + to_string(++suffix);
			}
		}
		allocated_source_deltas.insert(
		    StringUtil::Lower(SqlUtils::FullName(source.catalog_name, placement.schema_name, placement.table_name)));
		source_delta_placements[source_entry.first] = placement;
		OPENIVM_DEBUG_PRINT(
		    "[CREATE MV] Source %s uses delta %s\n", source_entry.first.c_str(),
		    SqlUtils::FullName(source.catalog_name, placement.schema_name, placement.table_name).c_str());
	}

	vector<string> source_metadata_values;
	unordered_map<string, vector<string>> snapshot_update_tables_by_catalog;
	unordered_set<string> inserted_meta_table_names;
	for (const auto &source_entry : source_table_info) {
		const auto &source = source_entry.second;
		const auto &table_name = source.table_name;
		string catalog_type = "duckdb";
		string snapshot_val = "null";
		string source_table_id_val = "null";
		string meta_table_name = SqlUtils::DeltaName(table_name);
		string source_catalog_val = source.catalog_name;
		string source_schema_val = source.schema_name;
		string delta_schema_val = "null";
		string delta_table_name_val = "null";
		auto placement = source_delta_placements.find(source_entry.first);
		if (placement != source_delta_placements.end()) {
			delta_table_name_val = Value(placement->second.table_name).ToSQLString();
			if (!StringUtil::CIEquals(placement->second.schema_name, source.schema_name)) {
				delta_schema_val = Value(placement->second.schema_name).ToSQLString();
			}
		}

		auto it = dl_table_info.find(source_entry.first);
		if (it != dl_table_info.end()) {
			catalog_type = "ducklake";
			meta_table_name = it->second.table_name; // case-preserved name
			snapshot_val = snapshots_by_catalog.at(it->second.catalog_name);
			if (it->second.table_id >= 0) {
				source_table_id_val = to_string(it->second.table_id);
			}
			source_catalog_val = it->second.catalog_name;
			source_schema_val = it->second.schema_name;
			snapshot_update_tables_by_catalog[source_catalog_val].push_back(
			    source_metadata_key(source, meta_table_name));
			OPENIVM_DEBUG_PRINT("[CREATE MV] DuckLake table '%s' → meta_name='%s', snap=%s\n", table_name.c_str(),
			                    meta_table_name.c_str(), snapshot_val.c_str());
		}

		meta_table_name = source_metadata_key(source, meta_table_name);
		OPENIVM_DEBUG_PRINT("[CREATE MV] Source %s -> metadata key %s\n", source_entry.first.c_str(),
		                    meta_table_name.c_str());
		// A single physical source can appear under multiple logical names after planning.
		// DuckLake chained views are the common case: the query can contain both the
		// user-facing MV name and its backing openivm_data_* table. Metadata is keyed by
		// (view_name, table_name), so emit only one dependency row for the canonical
		// metadata table name after the DuckLake mapping above.
		if (!inserted_meta_table_names.insert(meta_table_name).second) {
			continue;
		}

		source_metadata_values.push_back(
		    "('" + SqlUtils::EscapeSingleQuotes(view_name) + "', '" + SqlUtils::EscapeSingleQuotes(meta_table_name) +
		    "', " + string(openivm::UTC_NOW_SQL) + ", '" + SqlUtils::EscapeSingleQuotes(catalog_type) + "', " +
		    snapshot_val + ", " + string(openivm::UTC_NOW_SQL) + ", '" +
		    SqlUtils::EscapeSingleQuotes(source_catalog_val) + "', '" +
		    SqlUtils::EscapeSingleQuotes(source_schema_val) + "', " + source_table_id_val + ", " + delta_schema_val +
		    ", " + delta_table_name_val + ")");
	}
	const bool collated_identifiers = SqlUtils::ContainsCollatedString(LogicalType::VARCHAR, creation_collation);
	vector<string> source_metadata_ddl;
	if (!source_metadata_values.empty()) {
		auto insert =
		    "into " + string(openivm::DELTA_TABLES_TABLE) +
		    " (view_name, table_name, last_update, catalog_type, last_snapshot_id, "
		    "last_refresh_ts, source_catalog, source_schema, source_table_id, delta_schema, delta_table_name) "
		    "values " +
		    StringUtil::Join(source_metadata_values, ", ");
		auto view_key_filter = "view_name = " + Value(view_name).ToSQLString();
		if (collated_identifiers) {
			// INSERT OR REPLACE uses the session collation for its conflict keys. CREATE OR REPLACE
			// already removed the old rows. A retry of an interrupted CREATE may also need cleanup.
			if (!parse_data_ref.is_replace) {
				source_metadata_ddl.push_back(
				    "DELETE FROM " + string(openivm::DELTA_TABLES_TABLE) +
				    " WHERE view_name COLLATE \"binary\" = " + Value(view_name).ToSQLString());
			}
			source_metadata_ddl.push_back("insert " + insert);
		} else {
			source_metadata_ddl =
			    MetadataLocator::ReplaceRowsSQL(metadata_location, "insert or replace " + insert, view_key_filter);
		}
	}

	const string files_path = SqlUtils::GetStringSetting(context, "openivm_files_path");
	const bool has_files_path = !files_path.empty();
	// --- Compiled DDL (MV creation, delta tables, delta view) ---
	// Physical data table stores all columns (including openivm_* internal cols).
	// DuckLake-targeted MVs store the data/delta tables in DuckLake and keep only
	// OpenIVM metadata in the physical default catalog. CREATE/REFRESH split metadata
	// writes from DuckLake data writes because DuckDB cannot commit one transaction
	// across both catalogs.
	// Staged initialization uses a helper connection. Reproduce the caller's full search
	// path when the stored definition can resolve names inside a table function.
	add_profile_marker("create_mv_initial_load", "sources=" + to_string(table_names.size()) +
	                                                 "; generated_query_bytes=" + to_string(view_query.size()));
	// The original query has no OpenIVM helper columns, even when the normalized plan does.
	// A schema-only Spark compilation binds its own backing relation.
	bool share_native_storage =
	    !spark_schema_only && !parse_data_ref.is_replace && !metadata_spans_databases &&
	    facts.ducklake_table_info.empty() && !stored_order_ordinal &&
	    Catalog::GetCatalog(context, Identifier(internal_target_catalog)).IsDuckCatalog() && top_k_suffix.empty() &&
	    top_k_order_suffix.empty() && having_predicate.empty() &&
	    (lpts_fallback || std::none_of(physical_output_names.begin(), physical_output_names.end(),
	                                   IncrementalTableNames::IsInternalColumn)) &&
	    (refresh_type == RefreshType::FULL_REFRESH ||
	     (refresh_type == RefreshType::WINDOW_PARTITION &&
	      SqlUtils::GetBoolSetting(context, "openivm_shared_native_publication", true)) ||
	     (refresh_type == RefreshType::SIMPLE_PROJECTION &&
	      SqlUtils::GetBoolSetting(context, "openivm_shared_native_publication", true) && !analysis.found_left_join &&
	      !analysis.found_full_outer && (!analysis.found_join || !HasDerivedProjectionJoinInput(view_query, false))));
	const bool batch_ducklake_creation = target_is_ducklake && !parse_data_ref.is_replace;
	if (batch_ducklake_creation) {
		// Keep the initial data and publication in one DuckLake commit. Native
		// metadata remains outside this transaction, as required across catalogs.
		ddl.push_back("BEGIN TRANSACTION");
	}
	if (!creation_search_path.IsNull()) {
		ddl.push_back("SET search_path = " + creation_search_path.ToSQLString());
	} else if (caller_location_differs) {
		ddl.push_back("use " + current_catalog_schema);
	}
	if (staged_cross_catalog_replace) {
		ddl.push_back("drop table if exists " + staged_qdt);
		cleanup_ddl.push_back(string(OPENIVM_DDL_CLEANUP_PREFIX) + "DROP TABLE IF EXISTS " + staged_qdt);
	}
	if (view_model.HasSemiAntiAux()) {
		const auto &meta = view_model.semi_anti_aux;
		emit_initial_ctas("create table " + initial_load_target + " as " +
		                  BuildSemiAntiDataRowsSQL(get_aux_state_target(meta.aux_table), meta));
	} else {
		auto initial_query = time_travel_pins.StripFrom(context, view_query);
		const bool selected_distinct = view_model.HasDistinctAux() && !view_model.distinct_aux.representative_input &&
		                               view_model.distinct_aux.sign_columns.empty() &&
		                               !view_model.distinct_aux.SelectionTable().empty();
		// The bridge runs this query on Spark, which has no openivm_neg_sign.
		string spark_query;
		if (spark_schema_only) {
			spark_query = SparkBridgeInitialLoadSQL(
			    context, initial_query,
			    selected_distinct ? view_model.distinct_aux.selected_input_columns : vector<string>(), output_names);
		}
		if (!spark_query.empty() && !selected_distinct) {
			initial_query = spark_query;
		}
		if (view_model.HasDistinctAux() &&
		    (view_model.distinct_aux.representative_input || !view_model.distinct_aux.sign_columns.empty())) {
			const auto &meta = view_model.distinct_aux;
			initial_query = UseDistinctRepresentatives(initial_query, meta, get_aux_state_target(meta.aux_table));
		} else if (selected_distinct) {
			const auto &meta = view_model.distinct_aux;
			// Without its trailing ';', which would end a schema-only CTAS before WITH NO DATA.
			initial_query = SqlUtils::ReplaceTableReferences(
			    SqlUtils::StripTrailingSemicolon(spark_query.empty() ? meta.selected_view_sql : spark_query),
			    "openivm_distinct_selected", get_aux_state_target(meta.SelectionTable()));
		}
		if (share_native_storage) {
			OPENIVM_DEBUG_PRINT("[CREATE MV] Shared native publication storage for %s\n", view_name.c_str());
			auto ordinal = SqlUtils::QuoteIdentifier(openivm::PUBLISHED_ORDINAL_COL);
			emit_initial_ctas("CREATE TABLE " + published + " AS SELECT *, CAST(0 AS BIGINT) AS " + ordinal +
			                  " FROM (" + initial_query + ") openivm_initial");
			ddl.push_back("ALTER TABLE " + published + " ALTER COLUMN " + ordinal + " SET DEFAULT 0");
			ddl.push_back("CREATE VIEW " + qdt + " AS SELECT * EXCLUDE (" + ordinal + ") FROM " + published);
		} else {
			if (target_is_ducklake && (!lpts_fallback || ducklake_original_window)) {
				initial_query =
				    DuckLakeInitialLoadQuery(std::move(initial_query), physical_output_names, physical_output_types);
			}
			emit_initial_ctas("create table " + initial_load_target + " as " + initial_query);
		}
	}
	if (staged_cross_catalog_replace) {
		// DuckDB cannot make the DuckLake objects and native metadata atomic
		// together. Materialize the expensive replacement under an unpublished
		// name first; CREATE OR REPLACE publishes it only after the query succeeds.
		if (parse_data_ref.reclassify) {
			ddl.emplace_back(OPENIVM_DDL_RECLASSIFICATION_PUBLISH);
		}
		for (auto &entry : staged_aux_tables) {
			ddl.push_back("create or replace table " + entry.second + " as select * from " + entry.first);
			ddl.push_back("drop table " + entry.first);
		}
		ddl.push_back("create or replace table " + qdt + " as select * from " + staged_qdt);
		ddl.push_back("drop table " + staged_qdt);
		for (auto &aux_table : replaced_auxiliary_tables) {
			if (!aux_state_targets.count(aux_table)) {
				ddl.push_back("DROP TABLE IF EXISTS " + internal_catalog_prefix + SqlUtils::QuoteIdentifier(aux_table));
			}
		}
	}
	if (!view_catalog_prefix.empty() || !creation_search_path.IsNull()) {
		// Keep the same connection after a DuckLake CTAS. Reopening here can force
		// connection teardown while DuckLake still owns the transaction used by the
		// CTAS, which surfaces as a self-inflicted SQLite metadata "database is
		// locked" on complex chained MV creates.
		ddl.push_back("use " + default_catalog_schema);
	}
	add_cleanup("DROP VIEW IF EXISTS " + qvn);
	add_cleanup(string(share_native_storage ? "DROP VIEW IF EXISTS " : "DROP TABLE IF EXISTS ") + qdt);
	if (pac_loaded) {
		add_profile_marker("create_mv_session_settings", "pac");
		ddl.push_back("SET pac_check = false");
		ddl.push_back("SET pac_rewrite = false");
	}

	// User-facing VIEW hides internal openivm_* columns via EXCLUDE.
	// If LPTS fell back to the original SQL, the data table lacks the rewrite's
	// hidden columns (for example AVG/STDDEV state). The stored order ordinal,
	// when present, passes through publication and is hidden by the public view.
	// Skip EXCLUDE here so CREATE VIEW does not name nonexistent rewrite columns.
	add_profile_marker("create_mv_user_view");
	{
		// Collect internal column names from the LPTS output
		vector<string> internal_cols;
		if (view_model.HasSemiAntiAux()) {
			// The semi/anti data table holds the outputs, and with DISTINCT their support count.
			if (view_model.semi_anti_aux.distinct_output) {
				internal_cols.push_back(openivm::DISTINCT_COUNT_COL);
			}
		} else if (!lpts_fallback) {
			for (auto &name : output_names) {
				if (IncrementalTableNames::IsInternalColumn(name)) {
					internal_cols.push_back(name);
				}
			}
		}
		string having_where =
		    (having_predicate.empty() || stored_query_retains_having) ? "" : " where " + having_predicate;
		// For aggregate+top-k the VIEW appends ORDER BY ... LIMIT k after the HAVING WHERE.
		// If the stored query fell back to the original SQL, the data table is already limited,
		// but the user-facing view still needs ORDER BY for deterministic MV semantics.
		string top_k_view_suffix;
		if (stored_query_retains_top_k) {
			top_k_view_suffix = top_k_order_suffix.empty() ? "" : " " + top_k_order_suffix;
		} else {
			top_k_view_suffix = top_k_suffix.empty() ? "" : " " + top_k_suffix;
		}
		string view_tail = having_where + top_k_view_suffix;
		const auto ordinal_order =
		    " ORDER BY " + string(openivm::PUBLISHED_ORDINAL_COL) + (stored_window_order ? " ASC" : "");
		string published_query = "SELECT *";
		if (!internal_cols.empty()) {
			published_query += " EXCLUDE (" + SqlUtils::JoinQuotedColumns(internal_cols) + ")";
		}
		if (!stored_order_ordinal) {
			published_query +=
			    top_k_order_suffix.empty() ? ", CAST(0 AS BIGINT)" : ", ROW_NUMBER() OVER (" + top_k_order_suffix + ")";
		}
		// Rank the selected rows, not every raw group before TOP_N. The ordinal
		// describes order within the published relation, including after OFFSET.
		// Without a bound, retain the direct form: an extra nested ORDER BY
		// would sort the entire relation again without reducing window input.
		bool rank_selected_rows = !stored_query_retains_top_k && !top_k_order_suffix.empty() &&
		                          StringUtil::StartsWith(top_k_suffix.substr(top_k_order_suffix.size()), " LIMIT ");
		string published_source = qdt + (stored_order_ordinal ? "" : view_tail);
		if (rank_selected_rows) {
			published_source = "(SELECT * FROM " + published_source + ") openivm_selected";
		}
		if (!stored_order_ordinal) {
			published_query += " AS " + string(openivm::PUBLISHED_ORDINAL_COL);
		}
		published_query += " FROM " + published_source;
		if (rank_selected_rows || stored_window_order) {
			// Also marks ordered publication as global for affected-key scoping.
			published_query += ordinal_order;
		}
		auto published_delta =
		    internal_catalog_prefix + SqlUtils::QuoteIdentifier(SqlUtils::DeltaName(PublishedViewName(view_name)));
		vector<string> visible_columns;
		vector<LogicalType> visible_types;
		for (idx_t index = 0; index < physical_output_names.size(); index++) {
			auto &name = physical_output_names[index];
			if (!IncrementalTableNames::IsInternalColumn(name)) {
				visible_columns.push_back(name);
				visible_types.push_back(physical_output_types[index]);
			}
		}
		visible_columns.push_back(openivm::PUBLISHED_ORDINAL_COL);
		visible_types.push_back(LogicalType::BIGINT);
		if (!retained_publication_columns.empty() && retained_publication_columns != visible_columns) {
			// A consumer still binds the publication's physical schema, even when the new
			// maintenance query uses normalized names for the same public columns.
			if (retained_publication_columns.size() != visible_columns.size()) {
				throw CatalogException("Invalid retained publication schema for materialized view '%s'", view_name);
			}
			vector<string> projection;
			for (idx_t i = 0; i < visible_columns.size(); i++) {
				projection.push_back(SqlUtils::QuoteIdentifier(visible_columns[i]) + " AS " +
				                     SqlUtils::QuoteIdentifier(retained_publication_columns[i]));
			}
			published_query = "SELECT " + StringUtil::Join(projection, ", ") + " FROM (" + published_query +
			                  ") openivm_replacement_publication";
			if (!top_k_view_suffix.empty()) {
				published_query += ordinal_order;
			}
			visible_columns = std::move(retained_publication_columns);
		}
		if (parse_data_ref.is_replace && !has_downstream_views && !target_is_ducklake) {
			ddl.push_back("DROP TABLE IF EXISTS " + published);
			ddl.push_back("DROP TABLE IF EXISTS " + published_delta);
		}
		bool snapshot_publication = target_is_ducklake && !spark_schema_only && !parse_data_ref.is_replace &&
		                            having_where.empty() && top_k_view_suffix.empty() &&
		                            SqlUtils::GetBoolSetting(context, "openivm_snapshot_publication", false);
		if (snapshot_publication) {
			// Time travel reads within a maintenance write transaction see pending
			// changes. Pin only committed maintenance, then create the public
			// objects.
			ddl.push_back("COMMIT");
			ddl.push_back("BEGIN TRANSACTION");
			ddl.push_back(EncodeDDLOperation(OPENIVM_DDL_SNAPSHOT_PUBLICATION_PREFIX,
			                                 {view_target_catalog, published, qdt, published_query}));
		} else if (!share_native_storage) {
			ddl.push_back(string(staged_cross_catalog_replace && !has_downstream_views
			                         ? "CREATE OR REPLACE TABLE "
			                         : "CREATE TABLE IF NOT EXISTS ") +
			              published + " AS " + published_query);
		}
		if (target_is_ducklake) {
			// Derive the empty companion schema directly, as for the maintenance
			// delta table, without running another DuckLake CTAS pipeline.
			ddl.push_back(BuildCreateDeltaFromDataOperation(published_delta, published,
			                                                staged_cross_catalog_replace && !has_downstream_views));
		} else {
			ddl.push_back("CREATE TABLE IF NOT EXISTS " + published_delta +
			              " AS SELECT *, 1::INTEGER AS openivm_multiplicity, " + string(openivm::UTC_NOW_SQL) +
			              " AS openivm_timestamp FROM " + published + " LIMIT 0");
		}
		if (parse_data_ref.is_replace) {
			ddl.push_back(BuildPublishViewSQL(
			    view_name, internal_catalog_prefix, published_query, visible_columns, visible_types, target_is_ducklake,
			    SqlUtils::FullName(default_db, default_schema, openivm::DELTA_TABLES_TABLE), {}, creation_timestamp,
			    SqlDialect::DUCKDB, "", "", RefreshMetadata::MetadataTables(con, openivm::DELTA_TABLES_TABLE), false,
			    false, RowIdentity {creation_collation, SqlDialect::DUCKDB}));
		}
		aux_metadata_ddl.push_back(BuildUpdateViewJsonSQL("published_query", published_query, view_name));
		// DuckLake stores uncollated columns. The user-facing view applies the output collations again,
		// while refresh keeps reading the stored bytes directly.
		auto restored_collations = target_is_ducklake ? DuckLakeCollatedOutputsSQL(visible_columns, visible_types) : "";
		string public_aliases;
		const auto &public_names = restore_public_window_names         ? original_output_names
		                           : !replacement_public_names.empty() ? replacement_public_names
		                           : restore_public_output_names       ? public_output_names
		                                                               : replacement_public_names;
		if (!public_names.empty() && public_names.size() + 1 == visible_columns.size() &&
		    !std::equal(public_names.begin(), public_names.end(), visible_columns.begin(), visible_columns.end() - 1)) {
			// Publication can retain normalized names when the replacement uses the original ones.
			public_aliases = " (" + SqlUtils::JoinQuotedColumns(public_names) + ")";
		}
		ddl.push_back(string(staged_cross_catalog_replace ? "CREATE OR REPLACE VIEW " : "CREATE VIEW ") + qvn +
		              public_aliases + " AS SELECT * EXCLUDE (" + string(openivm::PUBLISHED_ORDINAL_COL) + ")" +
		              restored_collations + " FROM " + published + (top_k_order_suffix.empty() ? "" : ordinal_order));
		add_cleanup(string(snapshot_publication ? "DROP VIEW IF EXISTS " : "DROP TABLE IF EXISTS ") + published);
		add_cleanup("DROP TABLE IF EXISTS " + published_delta);
	}
	// Delta table for the MV — based on the DATA table (has all columns)
	add_profile_marker("create_mv_mv_delta_table");
	string qdv = internal_catalog_prefix + SqlUtils::QuoteIdentifier(SqlUtils::DeltaName(view_name));
	ddl.push_back(
	    BuildCreateDeltaFromDataOperation(qdv, share_native_storage ? published : qdt, staged_cross_catalog_replace));
	if (share_native_storage) {
		ddl.push_back("ALTER TABLE " + qdv + " DROP COLUMN " + openivm::PUBLISHED_ORDINAL_COL);
	}
	if (preserve_consumer_deltas) {
		ddl.push_back("INSERT INTO " + qdv + " BY NAME SELECT " + StringUtil::Join(replacement_delta_projection, ", ") +
		              " FROM " + preserved_delta);
		ddl.push_back("DROP TABLE " + preserved_delta);
		ddl.push_back("INSERT INTO " + qdv + " BY NAME SELECT *, 1::INTEGER AS openivm_multiplicity, " +
		              creation_timestamp + " AS openivm_timestamp FROM " + qdt);
	}

	add_cleanup("DROP TABLE IF EXISTS " + qdv);

	if (batch_ducklake_creation) {
		add_profile_marker("create_mv_physical_commit");
		ddl.push_back("COMMIT");
	}

	vector<string> native_watermark_ddl;
	add_profile_marker("create_mv_source_delta_tables", "source_count=" + to_string(source_table_info.size()));
	for (const auto &source_entry : source_table_info) {
		const auto &source = source_entry.second;
		const auto &table_name = source.table_name;
		if (dl_table_info.count(source_entry.first)) {
			continue;
		}
		Value catalog_value(source.catalog_name);
		Value schema_value(source.schema_name);

		auto catalog_schema = SqlUtils::QualifiedPrefix(catalog_value.ToString(), schema_value.ToString());
		auto &placement = source_delta_placements.at(source_entry.first);
		auto delta_prefix = SqlUtils::QualifiedPrefix(source.catalog_name, placement.schema_name);
		string create_schema;
		if (!StringUtil::CIEquals(placement.schema_name, source.schema_name)) {
			// The internal schema belongs to the source's catalog and transaction.
			create_schema = "CREATE SCHEMA IF NOT EXISTS " + SqlUtils::QuoteIdentifier(source.catalog_name) + "." +
			                SqlUtils::QuoteIdentifier(placement.schema_name) + ";\n";
		}

		// The delta table appends openivm_multiplicity and openivm_timestamp to the source columns; a source
		// column of the same name would make every later write to the source fail.
		if (!IncrementalTableNames::IsMaintenanceTable(table_name)) {
			if (auto source_table =
			        SqlUtils::TryGetTable(context, source.catalog_name, source.schema_name, table_name)) {
				for (auto &column : source_table->GetColumns().Logical()) {
					auto column_name = column.Name().GetIdentifierName();
					if (StringUtil::CIEquals(column_name, openivm::MULTIPLICITY_COL) ||
					    StringUtil::CIEquals(column_name, openivm::TIMESTAMP_COL)) {
						throw BinderException(
						    "Cannot create a materialized view over '%s': its column '%s' uses a name "
						    "reserved for OpenIVM change tracking",
						    table_name, column_name);
					}
				}
			}
		}
		auto create_delta = create_schema + "create table if not exists " + delta_prefix +
		                    SqlUtils::QuoteIdentifier(placement.table_name) + " as select *, 1::INTEGER as " +
		                    string(openivm::MULTIPLICITY_COL) + ", " + string(openivm::UTC_NOW_SQL) + " as " +
		                    string(openivm::TIMESTAMP_COL) + " from " + catalog_schema +
		                    SqlUtils::QuoteIdentifier(table_name) + " limit 0";
		// The initial load already includes every visible source delta, including
		// writes earlier in this transaction and changes retained for other MVs.
		auto source_delta = delta_prefix + SqlUtils::QuoteIdentifier(placement.table_name);
		bool local_source = Catalog::GetCatalog(context, Identifier(source.catalog_name)).IsDuckCatalog() &&
		                    !IncrementalTableNames::IsMaintenanceTable(table_name);
		if (local_source) {
			create_delta += ";\n" + RefreshMetadata::SourceDeltaMappingDDL(source.catalog_name, source.schema_name,
			                                                               table_name, placement.schema_name,
			                                                               placement.table_name, collated_identifiers);
		}
		auto mapping_probe =
		    local_source
		        ? "SELECT CASE WHEN EXISTS (SELECT 1 FROM " +
		              SqlUtils::FullName(source.catalog_name, DEFAULT_SCHEMA, openivm::SOURCE_DELTA_MAP_TABLE) +
		              " WHERE source_schema COLLATE \"binary\" = " +
		              Value(StringUtil::Lower(source.schema_name)).ToSQLString() +
		              " AND table_name COLLATE \"binary\" = " +
		              Value(StringUtil::Lower(SqlUtils::DeltaName(table_name))).ToSQLString() +
		              " AND delta_schema COLLATE \"binary\" = " + Value(placement.schema_name).ToSQLString() +
		              " AND delta_table_name COLLATE \"binary\" = " + Value(placement.table_name).ToSQLString() +
		              ") THEN true ELSE error('Source delta mapping is not initialized') END"
		        : string();
		auto allocated = InitializeSourceDelta(context, con, source_delta, create_delta, mapping_probe);
		if (allocated) {
			TransactionalMVLockState::Get(context).RecordSourceDeltaAllocation(
			    {source_metadata_key(source, SqlUtils::DeltaName(table_name)), "duckdb", source.catalog_name,
			     source.schema_name, placement.schema_name, placement.table_name});
		}
		if (!context.transaction.IsAutoCommit() &&
		    (!SqlUtils::TryGetTable(context, source.catalog_name, placement.schema_name, placement.table_name) ||
		     (local_source &&
		      !RefreshMetadata::FindSourceDelta(context, source.catalog_name, source.schema_name, table_name)))) {
			// Even redundant CREATE IF NOT EXISTS enlists the source catalog as a
			// writer. Reuse deltas visible to the caller without issuing source DDL;
			// a delta removed earlier in this transaction still needs recreation.
			ddl.push_back(std::move(create_delta));
		}
		// A newly allocated shared delta is empty and was committed after source
		// planning opened the caller's snapshot. Its creation watermark needs no
		// physical scan; existing or caller-created deltas still use the caller's
		// visible rows, including uncommitted changes in an explicit transaction.
		auto watermark = allocated ? creation_timestamp
		                           : "COALESCE((SELECT MAX(openivm_timestamp) + INTERVAL '1 microsecond' FROM " +
		                                 source_delta + "), " + creation_timestamp + ")";
		native_watermark_ddl.push_back(
		    BuildSourceWatermarkUpdate(SqlUtils::FullName(default_db, default_schema, openivm::DELTA_TABLES_TABLE),
		                               view_name, source_metadata_key(source, SqlUtils::DeltaName(table_name)),
		                               watermark, creation_timestamp, !context.transaction.IsAutoCommit()));
	}

	// --- Index DDL (for aggregate group queries) ---
	// The index belongs to the MV state, not its sources. DuckLake-backed state cannot have it.
	// With explicitly placed metadata the data objects are always qualified, and refresh looks
	// the index up in every native view catalog; its full recompute upserts against it.
	bool explicit_native = metadata_location.explicit_placement && metadata.IsNativeCatalog(view_target_catalog);
	if ((refresh_type == RefreshType::AGGREGATE_GROUP || refresh_type == RefreshType::AGGREGATE_HAVING) &&
	    !aggregate_columns.empty() && !target_is_ducklake && (view_catalog_prefix.empty() || explicit_native) &&
	    CanCreateGroupIndex(aggregate_columns, output_names, output_types)) {
		add_profile_marker("create_view_index", "columns=" + to_string(aggregate_columns.size()));
		string index_name = SqlUtils::QuoteIdentifier(data_table + openivm::INDEX_SUFFIX);
		ddl.push_back("create unique index " + index_name + " on " + qdt + "(" +
		              SqlUtils::JoinQuotedColumns(aggregate_columns) + ")");
	}

	// Restore the metadata catalog so subsequent unqualified references to
	// system tables (openivm_delta_tables, etc.) resolve correctly. The USE
	// inserted before `create table qdt as view_query` routed unqualified base
	// tables through the user's catalog; flip back for the metadata UPDATE below.
	if (caller_location_differs) {
		add_profile_marker("create_mv_restore_catalog");
		ddl.push_back("use " + default_catalog_schema);
	}

	// Record source-table metadata only after physical MV objects exist. If a later
	// DuckLake publish fails, the DDL executor removes these rows before the retry.
	add_profile_marker("create_mv_source_metadata", "rows=" + to_string(source_metadata_ddl.size()));
	if (batch_ducklake_creation) {
		// Physical objects are committed; register their native metadata atomically
		// without paying a separate durable commit for every row and watermark.
		ddl.push_back("BEGIN TRANSACTION");
	}
	if (staged_cross_catalog_replace) {
		ddl.push_back(SqlUtils::DeleteViewRowsSQL(openivm::DELTA_TABLES_TABLE, view_name));
		ddl.push_back(SqlUtils::DeleteViewRowsSQL(openivm::HISTORY_TABLE, view_name));
		ddl.push_back(SqlUtils::DeleteViewRowsSQL(openivm::PROFILE_TABLE, view_name));
	}
	ddl.insert(ddl.end(), source_metadata_ddl.begin(), source_metadata_ddl.end());
	ddl.insert(ddl.end(), native_watermark_ddl.begin(), native_watermark_ddl.end());

	add_cleanup(SqlUtils::DeleteViewRowsSQL(openivm::DELTA_TABLES_TABLE, view_name));

	// After all tables are created and populated, update DuckLake snapshot IDs
	// to the current snapshot. This ensures the first refresh only sees changes
	// made AFTER the MV was created (not the initial data load).
	add_profile_marker("create_mv_snapshot_metadata");
	for (auto &entry : snapshot_update_tables_by_catalog) {
		unordered_set<string> seen_tables;
		vector<string> table_literals;
		for (auto &table_name : entry.second) {
			if (!seen_tables.insert(table_name).second) {
				continue;
			}
			table_literals.push_back("'" + SqlUtils::EscapeSingleQuotes(table_name) + "'");
		}
		if (table_literals.empty()) {
			continue;
		}
		// Use the DuckLake catalog for current_snapshot() — NOT view_catalog_prefix
		// or current_catalog. For cross-system MVs (native MV reading from dl.*),
		// view_catalog_prefix is empty and current_catalog is the physical-default
		// (e.g. the file DB) which doesn't have `current_snapshot()`.
		string snapshot_catalog = SqlUtils::QuoteIdentifier(entry.first);
		ddl.push_back("UPDATE " + string(openivm::DELTA_TABLES_TABLE) + " SET last_snapshot_id = (SELECT id FROM " +
		              snapshot_catalog + ".current_snapshot()) WHERE view_name = '" +
		              SqlUtils::EscapeSingleQuotes(view_name) + "' AND table_name COLLATE \"binary\" IN (" +
		              StringUtil::Join(table_literals, ", ") + ")");
	}

	// Publish the MV metadata last. CREATE MV touches both the physical DuckDB catalog
	// and DuckLake's external metadata catalog, so OpenIVM cannot rely on a single
	// cross-catalog transaction. Cleanup is armed after the duplicate-name guard;
	// late publication keeps incomplete attempts out of openivm_views.
	add_profile_marker("create_mv_publish_metadata",
	                   "rows=" + to_string(metadata_ddl.size() + aux_metadata_ddl.size()));
	ddl.insert(ddl.end(), metadata_ddl.begin(), metadata_ddl.end());
	ddl.insert(ddl.end(), aux_metadata_ddl.begin(), aux_metadata_ddl.end());
	// Snapshot physical placements before deleting old ownership. Retained sources
	// still use the same delta; removed sources can be dropped only when no other
	// view in any metadata catalog owns them. The mutation gate protects this check.
	for (auto &old_source : replaced_sources) {
		bool retained = false;
		for (auto &source_entry : source_table_info) {
			auto &source = source_entry.second;
			retained |=
			    StringUtil::CIEquals(old_source.catalog_name, source.catalog_name) &&
			    StringUtil::CIEquals(old_source.schema_name, source.schema_name) &&
			    StringUtil::CIEquals(RefreshMetadata::SourceTableName(old_source.table_name, old_source.catalog_name,
			                                                          old_source.schema_name),
			                         SqlUtils::DeltaName(source.table_name));
		}
		if (retained) {
			continue;
		}
		string cleanup;
		AppendUnusedSourceDropProgram(context, con, {old_source}, cleanup,
		                              {{SqlUtils::FullName(default_db, default_schema, openivm::DELTA_TABLES_TABLE),
		                                "'" + SqlUtils::EscapeValue(view_name) + "'"}});
		if (cleanup.empty()) {
			continue;
		}
		OPENIVM_DEBUG_PRINT("[CREATE MV] Cleaning removed source delta %s after replacement of %s\n",
		                    old_source.delta_table_name.c_str(), view_name.c_str());
		if (!target_is_ducklake && StringUtil::CIEquals(view_target_catalog, default_db) &&
		    !StringUtil::CIEquals(old_source.catalog_name, default_db)) {
			// DuckDB cannot write two native catalogs in one transaction. Delete an
			// external orphan only after publication commits; rollback discards it.
			TransactionalMVLockState::Get(context).DeferUnusedSourceDeltaCleanup(old_source);
		} else {
			ddl.push_back(cleanup);
		}
	}
	if (batch_ducklake_creation) {
		add_profile_marker("create_mv_metadata_commit");
		ddl.push_back("COMMIT");
	}
	add_cleanup(SqlUtils::DeleteViewRowsSQL(openivm::MV_DEPS_TABLE, view_name, "child_view"));
	add_cleanup(SqlUtils::DeleteViewRowsSQL(openivm::VIEWS_TABLE, view_name));

	OPENIVM_DEBUG_PRINT("[CREATE MV] Compiled %lu DDL queries for bind phase\n", (unsigned long)ddl.size());

	bool caller_transactional_ddl =
	    !target_is_ducklake && !metadata_spans_databases &&
	    (view_catalog_prefix.empty() || StringUtil::CIEquals(view_target_catalog, default_db));
	// The view-specific program (everything after the system tables) in execution order.
	// Caller-transaction programs are archived exactly as rendered for execution. Staged
	// programs keep the operations the DDL executor resolves from catalog state at
	// execution time; it archives the SQL those operations ran. The reference file is
	// written before execution, so it describes them with comments instead.
	string system_tables_sql;
	string compiled_sql;
	const bool archive_enabled = CompiledSQLArchiveEnabled(context);
	vector<string> compiled_program;
	for (size_t i = 0; i < ddl.size(); i++) {
		if (StringUtil::StartsWith(ddl[i], OPENIVM_DDL_PROFILE_PREFIX) ||
		    StringUtil::StartsWith(ddl[i], OPENIVM_DDL_PROFILE_RECORD_PREFIX) ||
		    StringUtil::StartsWith(ddl[i], OPENIVM_DDL_PROFILE_TABLE_PREFIX) ||
		    ddl[i] == OPENIVM_DDL_RECLASSIFICATION_PUBLISH) {
			continue;
		}
		string executor_note;
		if (i < system_ddl_end) {
			system_tables_sql += ddl[i] + ";\n\n";
			continue;
		} else if (StringUtil::StartsWith(ddl[i], OPENIVM_DDL_SNAPSHOT_PUBLICATION_PREFIX)) {
			executor_note = "-- OpenIVM pins publication to its own committed "
			                "DuckLake snapshot at execution time.";
		} else if (StringUtil::StartsWith(ddl[i], OPENIVM_DDL_CREATE_DELTA_FROM_DATA_PREFIX)) {
			executor_note = "-- OpenIVM derives the MV delta-table schema from the "
			                "physical data table "
			                "at DDL execution time.";
		}
		compiled_sql += executor_note.empty() ? ddl[i] + ";\n\n" : executor_note + "\n\n";
		if (!archive_enabled) {
			continue;
		}
		if (caller_transactional_ddl) {
			auto rendered = RenderTransactionalStatement(ddl[i], default_db, default_schema);
			compiled_program.insert(compiled_program.end(), rendered.begin(), rendered.end());
		} else {
			compiled_program.push_back(ddl[i]);
		}
	}

	// Write reference SQL files if openivm_files_path is set
	if (has_files_path) {
		SqlUtils::WriteFile(files_path + "/openivm_system_tables.sql", false, system_tables_sql);
		SqlUtils::WriteFile(files_path + "/openivm_compiled_queries_" + view_name + ".sql", false, compiled_sql);
	}

	if (archive_enabled) {
		// Archive the program atomically with CREATE's metadata: inside the caller's
		// transaction, inside the batched native metadata transaction, or in one
		// dedicated metadata transaction for staged programs (whose cleanup removes
		// the MV if this write fails). A failed or rolled-back CREATE stores nothing.
		// A staged DuckLake replacement has no cleanup once it committed, so its
		// archive failure is reported as committed but not archived. The DDL executor
		// writes staged archives itself, after resolving the operations it executed.
		CompiledProgram archived;
		archived.view_name = view_name;
		archived.view_catalog = view_target_catalog;
		archived.view_schema = view_target_schema;
		archived.view_sql_name = sql_view_name;
		archived.operation = "create";
		archived.compilation_id = NewCompilationId(view_name, "create");
		archived.statements = std::move(compiled_program);
		vector<string> archive_ddl;
		if (caller_transactional_ddl) {
			archive_ddl = BuildCompiledSQLArchiveStatements(context, archived, CompiledProgramOutcome::COMMITTED,
			                                                default_db, default_schema);
		} else {
			auto mode = batch_ducklake_creation        ? DDLArchiveMode::CURRENT_TRANSACTION
			            : staged_cross_catalog_replace ? DDLArchiveMode::AFTER_COMMIT
			                                           : DDLArchiveMode::OWN_TRANSACTION;
			archive_ddl = BuildArchiveProgramOperation(archived, mode, default_db, default_schema);
		}
		archive_ddl.insert(
		    archive_ddl.begin(),
		    EncodeDDLOperation(OPENIVM_DDL_PROFILE_PREFIX, {view_name, "create_mv_archive_compiled_sql",
		                                                    "statements=" + to_string(archived.statements.size())}));
		if (batch_ducklake_creation) {
			D_ASSERT(ddl.back() == "COMMIT");
			ddl.insert(ddl.end() - 1, archive_ddl.begin(), archive_ddl.end());
		} else {
			ddl.insert(ddl.end(), archive_ddl.begin(), archive_ddl.end());
		}
		OPENIVM_DEBUG_PRINT("[CREATE MV] Archiving %zu compiled statements as %s\n", archived.statements.size(),
		                    archived.compilation_id.c_str());
	}

	// Only arm cleanup after system setup and the duplicate-name guard have succeeded.
	ddl.insert(ddl.begin() + static_cast<vector<string>::difference_type>(system_ddl_end), cleanup_ddl.begin(),
	           cleanup_ddl.end());

	// The staged executor starts in the default database's main schema, regardless
	// of the caller's search path or whether placement was discovered on reopen.
	// Caller-transaction rendering removes USE and qualifies metadata statements.
	ddl.insert(ddl.begin(), "USE " + default_catalog_schema);
	if (!StringUtil::CIEquals(default_schema, DEFAULT_SCHEMA) &&
	    !Catalog::GetCatalog(context, Identifier(default_db))
	         .GetSchema(context, Identifier(default_schema), OnEntryNotFound::RETURN_NULL)) {
		ddl.insert(ddl.begin(), "CREATE SCHEMA IF NOT EXISTS " + default_catalog_schema);
	}

	// Pass DDL via result.parameters — the bind function receives them as input.inputs.
	// This replaces the fragile thread-local pending-DDL mechanism.
	result.parameters.push_back(Value(string(OPENIVM_DDL_PROFILE_TABLE_PREFIX) +
	                                  SqlUtils::FullName(default_db, default_schema, openivm::PROFILE_TABLE)));
	result.parameters.push_back(Value(string(OPENIVM_DDL_COLLATION_PREFIX) + creation_collation));
	if (pinned_timezone) {
		result.parameters.push_back(Value(string(OPENIVM_DDL_TIMEZONE_PREFIX) + creation_timezone));
	}
	for (auto &q : ddl) {
		result.parameters.push_back(Value(q));
	}

	// Return DDL executor table function
	ConfigureDDLExecutorResult(result, caller_transactional_ddl ? DDLExecutionMode::CALLER_TRANSACTION
	                                                            : DDLExecutionMode::STAGED_CROSS_CATALOG);
	return result;
}

// Bind only to discover sources, then start the autocommit write transaction
// AFTER admission. Otherwise an untracked writer can commit while CREATE waits
// for its source, leaving the initial load on a snapshot without that write.
// Explicit transactions retain their snapshot and use the retry checks above.
static void AdmitAutocommitCreateSources(ClientContext &context, MaterializedViewParseData &parse_data) {
	if (!context.transaction.IsAutoCommit()) {
		return;
	}
	auto &locks = TransactionalMVLockState::Get(context);
	{
		auto statement = parse_data.statement->Copy();
		openivm::TimeTravelPins::Peel(context, *statement);
		auto &select = *statement->Cast<CreateStatement>().info->Cast<CreateTableInfo>().query;
		Planner planner(context);
		planner.CreatePlan(select.Copy());
		InlineCtesIfPresent(context, *planner.binder, planner.plan);
		auto facts = BuildCreateMVPlanFacts(planner.plan.get(), SqlUtils::SessionDefaultLocation(context).catalog);
		for (const auto &entry : facts.source_table_info) {
			if (!facts.ducklake_table_info.count(entry.first)) {
				const auto &source = entry.second;
				locks.AcquireSourcePublicationLock(source.catalog_name, source.schema_name, source.table_name);
			}
		}
	}
	auto publication_locks = locks.TakeSourcePublicationLocks();
	// DuckLake-only discovery can also open a native catalog snapshot. Renew it
	// before shared metadata initialization commits tables on the helper, even
	// though these sources need no native publication admission.
	// No physical lifecycle step has run. Do not renew a caller transaction that
	// has writes (for example if invoked from a containing maintenance program).
	if (context.transaction.ActiveTransaction().ModifiedDatabase()) {
		throw TransactionException("OpenIVM source admission requires an unwritten autocommit transaction");
	}
	auto query_id = context.transaction.GetActiveQuery();
	// A read-only commit preserves the enclosing native planner's profiling state;
	// TransactionContext::Rollback would reset it. The outer mutation guard and
	// these source guards survive the transaction callbacks, so there is no gap.
	context.transaction.Commit();
	context.transaction.BeginTransaction();
	context.transaction.SetActiveQuery(query_id);
	locks.RestoreSourcePublicationLocks(std::move(publication_locks));
	OPENIVM_DEBUG_PRINT("[CREATE MV] Renewed autocommit snapshot after source admission\n");
}

ParserExtensionPlanResult
MaterializedViewParserExtension::PlanCreateFunction(ParserExtensionInfo *info, ClientContext &context,
                                                    unique_ptr<ParserExtensionParseData> parse_data) {
	MutationLockGuard admission_guard(context);
	AdmitAutocommitCreateSources(context, dynamic_cast<MaterializedViewParseData &>(*parse_data));
	auto lifecycle_info = make_shared_ptr<TransactionalDDLInfo>();
	auto result = PlanCreateMaterializedView(context, std::move(parse_data), lifecycle_info->view_key,
	                                         &lifecycle_info->metadata_catalog, &lifecycle_info->metadata_schema);
	if (result.function.name == OPENIVM_TRANSACTIONAL_DDL_FUNCTION) {
		result.function.function_info = std::move(lifecycle_info);
	}
	return result;
}

ParserExtensionPlanResult
MaterializedViewParserExtension::PlanAlterFunction(ParserExtensionInfo *info, ClientContext &context,
                                                   unique_ptr<ParserExtensionParseData> parse_data) {
	MutationLockGuard admission_guard(context);
	auto lifecycle_info = make_shared_ptr<TransactionalDDLInfo>();
	auto result = PlanAlterMaterializedView(context, std::move(parse_data), lifecycle_info->view_key,
	                                        &lifecycle_info->metadata_catalog, &lifecycle_info->metadata_schema);
	if (result.function.name == OPENIVM_TRANSACTIONAL_DDL_FUNCTION) {
		result.function.function_info = std::move(lifecycle_info);
	}
	return result;
}

static void AppendTrackedViewDropProgram(ClientContext &context, RefreshMetadata &metadata, const string &view_name,
                                         const RefreshMetadata::StoredViewLocation &location, string &program,
                                         vector<RefreshMetadata::DeltaSource> &sources, bool cascade,
                                         OnEntryNotFound if_not_found) {
	auto data_name = IncrementalTableNames::DataTableName(view_name);
	string data_ref;
	auto view_entry = SqlUtils::TryGetEntry(context, CatalogType::VIEW_ENTRY, location.catalog_name,
	                                        location.schema_name, metadata.GetViewSQLName(view_name));
	if (view_entry) {
		data_ref = SqlUtils::FindTableReference(view_entry->Cast<ViewCatalogEntry>().GetQuery().ToString(), data_name);
	}
	auto internal_schema = metadata.GetInternalSchema(view_name);
	string internal_prefix = SqlUtils::QualifiedPrefix(
	    location.catalog_name, internal_schema.empty() ? location.schema_name : internal_schema);
	if (!data_ref.empty() && internal_schema.empty()) {
		auto separator = data_ref.rfind('.');
		internal_prefix = separator == string::npos ? "" : data_ref.substr(0, separator + 1);
	} else {
		data_ref = internal_prefix + SqlUtils::QuoteIdentifier(data_name);
	}

	DropInfo view_drop;
	view_drop.type = CatalogType::VIEW_ENTRY;
	view_drop.SetCatalog(Identifier(location.catalog_name));
	view_drop.SetSchema(Identifier(location.schema_name));
	view_drop.SetName(Identifier(metadata.GetViewSQLName(view_name)));
	// Tracked descendants are already dropped in reverse dependency order. DuckLake
	// rejects CASCADE syntax even when no dependencies remain.
	view_drop.cascade = cascade && !metadata.IsDuckLakeCatalog(location.catalog_name);
	view_drop.if_not_found = if_not_found;
	program += BuildDropStatement(view_drop) + ";\n";
	bool shared_storage = SharesNativePublicationStorage(
	    context, location.catalog_name, internal_schema.empty() ? location.schema_name : internal_schema, view_name);
	program += string(shared_storage ? "DROP VIEW IF EXISTS " : "DROP TABLE IF EXISTS ") + data_ref + ";\n";
	program +=
	    "DROP TABLE IF EXISTS " + internal_prefix + SqlUtils::QuoteIdentifier(SqlUtils::DeltaName(view_name)) + ";\n";
	program += string(IsSnapshotPublication(context, location.catalog_name,
	                                        internal_schema.empty() ? location.schema_name : internal_schema, view_name)
	                      ? "DROP VIEW IF EXISTS "
	                      : "DROP TABLE IF EXISTS ") +
	           internal_prefix + SqlUtils::QuoteIdentifier(PublishedViewName(view_name)) + ";\n";
	program += "DROP TABLE IF EXISTS " + internal_prefix +
	           SqlUtils::QuoteIdentifier(SqlUtils::DeltaName(PublishedViewName(view_name))) + ";\n";
	for (auto &aux_table : metadata.GetAuxiliaryTables(view_name)) {
		program += "DROP TABLE IF EXISTS " + internal_prefix + SqlUtils::QuoteIdentifier(aux_table) + ";\n";
	}
	// A same-name re-create must not inherit this view's learned cost history or profiles.
	for (auto table : {openivm::REFRESH_HOOKS_TABLE, openivm::HISTORY_TABLE, openivm::PROFILE_TABLE}) {
		program += SqlUtils::DeleteViewRowsSQL(table, view_name) + ";\n";
	}
	program += "DELETE FROM " + string(openivm::MV_DEPS_TABLE) + " WHERE parent_view = '" +
	           SqlUtils::EscapeValue(view_name) + "' OR child_view = '" + SqlUtils::EscapeValue(view_name) + "';\n";
	program += SqlUtils::DeleteViewRowsSQL(openivm::DELTA_TABLES_TABLE, view_name) + ";\n";
	program += SqlUtils::DeleteViewRowsSQL(openivm::VIEWS_TABLE, view_name) + ";\n";
	auto view_sources = metadata.GetDeltaSources(view_name, location.catalog_name, location.schema_name);
	sources.insert(sources.end(), view_sources.begin(), view_sources.end());
}

static string QualifyDropMetadata(const string &program, const MetadataLocation &location) {
	return SqlUtils::RewriteTableReferences(program, [&](const vector<string> &parts) {
		if (!parts.empty()) {
			for (auto table : {openivm::REFRESH_HOOKS_TABLE, openivm::HISTORY_TABLE, openivm::PROFILE_TABLE,
			                   openivm::MV_DEPS_TABLE, openivm::DELTA_TABLES_TABLE, openivm::VIEWS_TABLE}) {
				if (StringUtil::CIEquals(parts.back(), table)) {
					return location.Table(table);
				}
			}
		}
		return string();
	});
}

static void AppendUnusedSourceDropProgram(ClientContext &context, Connection &con,
                                          const vector<RefreshMetadata::DeltaSource> &sources, string &program,
                                          const unordered_map<string, string> &excluded_consumers) {
	unordered_set<string> checked_sources;
	for (auto &source : sources) {
		if (source.catalog_type == "ducklake" ||
		    RefreshMetadata(con).IsMaterializedViewDelta(source, TransactionalMVMetadataState::TryGet(context))) {
			continue;
		}
		auto identity = source.catalog_name + "\n" + source.schema_name + "\n" + source.table_name;
		if (!checked_sources.insert(identity).second) {
			continue;
		}
		if (!RefreshMetadata::HasSourceDeltaConsumers(con, source, TransactionalMVMetadataState::TryGet(context),
		                                              excluded_consumers)) {
			// The physical delta may sit in an internal schema under a schema-qualified name.
			program += "DROP TABLE IF EXISTS " +
			           SqlUtils::FullName(source.catalog_name, source.delta_schema_name, source.delta_table_name) +
			           ";\n";
		}
	}
}

using TrackedDropView = pair<MetadataLocation, string>;

static void SelectDropMetadata(ClientContext &context, Connection &con, const MetadataLocation &location) {
	TransactionalMVLockState::ShareMutationOwner(context, *con.context);
	RefreshMetadata::UseLocation(con, location);
	if (auto metadata_state = TransactionalMVMetadataState::TryGet(context)) {
		metadata_state->Apply(con);
	}
}

// Physical MV sources preserve catalog/schema identity across registries, unlike
// a single registry's dependency edges. Return descendants before their parents.
static vector<TrackedDropView> CollectTrackedViewDropOrder(ClientContext &context, Connection &con,
                                                           const vector<MetadataLocation> &locations,
                                                           const vector<TrackedDropView> &roots) {
	vector<TrackedDropView> views;
	unordered_set<string> seen;
	std::function<void(const TrackedDropView &)> collect = [&](const TrackedDropView &view) {
		SelectDropMetadata(context, con, view.first);
		auto metadata_location = RefreshMetadata::CurrentLocation(con);
		if (!seen.insert(SqlUtils::FullName(metadata_location.catalog, metadata_location.schema, view.second)).second) {
			return;
		}
		auto internal = RefreshMetadata(con).GetInternalLocation(view.second);
		vector<TrackedDropView> children;
		for (auto &location : locations) {
			SelectDropMetadata(context, con, location);
			string predicate;
			for (auto &source : {SqlUtils::DeltaName(view.second), IncrementalTableNames::DataTableName(view.second),
			                     PublishedViewName(view.second), SqlUtils::DeltaName(PublishedViewName(view.second))}) {
				if (!predicate.empty()) {
					predicate += " OR ";
				}
				predicate += "(" +
				             RefreshMetadata::SourcePredicate(source, internal.catalog_name, internal.schema_name,
				                                              location.catalog, DEFAULT_SCHEMA) +
				             ")";
			}
			auto rows =
			    SqlUtils::QueryOrThrow(con,
			                           "SELECT DISTINCT view_name FROM " + string(openivm::DELTA_TABLES_TABLE) +
			                               " WHERE " + predicate + " ORDER BY view_name",
			                           "OpenIVM could not resolve downstream dependencies for '%s': %s", view.second);
			for (idx_t row = 0; row < rows->RowCount(); row++) {
				children.emplace_back(location, rows->Collection().GetValue(0, row).ToString());
			}
		}
		for (auto &child : children) {
			collect(child);
		}
		views.push_back(view);
	};
	for (auto &root : roots) {
		collect(root);
	}
	return views;
}

// Hold all remote lifecycle leases in catalog/key order, then verify that the
// dependency closure did not change while the leases were being acquired.
static vector<TrackedDropView> LeaseTrackedViewDropOrder(ClientContext &context, Connection &con,
                                                         const vector<MetadataLocation> &locations,
                                                         const vector<TrackedDropView> &roots) {
	auto views = CollectTrackedViewDropOrder(context, con, locations, roots);
	auto ordered = views;
	std::sort(ordered.begin(), ordered.end(), [](const TrackedDropView &left, const TrackedDropView &right) {
		return left.first.Table(left.second) < right.first.Table(right.second);
	});
	bool remote = false;
	for (auto &view : ordered) {
		SelectDropMetadata(context, con, view.first);
		auto location = RefreshMetadata::CurrentLocation(con);
		remote |= !location.IsNative();
		LifecycleLeaseState::Get(context).Acquire(context, location, {view.second});
	}
	if (remote) {
		auto checked = CollectTrackedViewDropOrder(context, con, locations, roots);
		if (checked.size() != views.size() ||
		    !std::equal(checked.begin(), checked.end(), views.begin(),
		                [](const TrackedDropView &left, const TrackedDropView &right) {
			                return left.first.Matches(right.first) && left.second == right.second;
		                })) {
			throw TransactionException(
			    "Materialized view dependencies changed while acquiring lifecycle leases; retry DROP");
		}
	}
	return views;
}

// DuckDB cannot commit writes to two attached native databases in one
// transaction. Diagnose a cross-catalog cascade before binding any cleanup SQL.
static void RejectCrossCatalogDropInTransaction(ClientContext &context, Connection &con,
                                                const vector<TrackedDropView> &views, const string &target_catalog,
                                                const string &statement) {
	if (context.transaction.IsAutoCommit()) {
		return;
	}
	for (auto &view : views) {
		if (StringUtil::CIEquals(view.first.catalog, target_catalog) || view.first.explicit_placement) {
			// Explicit metadata placement has its own, more specific transaction
			// diagnostic in TrackedDropProgram::Append.
			continue;
		}
		SelectDropMetadata(context, con, view.first);
		RefreshMetadata metadata(con);
		auto location = metadata.GetStoredViewLocation(view.second);
		auto name =
		    SqlUtils::FullName(location.catalog_name, location.schema_name, metadata.GetViewSQLName(view.second));
		OPENIVM_DEBUG_PRINT("[DROP] Refusing cross-catalog explicit transaction for '%s' in '%s'\n", name.c_str(),
		                    view.first.catalog.c_str());
		throw CatalogException("Cannot run %s inside an explicit transaction: dependent materialized view '%s' is "
		                       "registered in database '%s'; a single transaction can only write to a single attached "
		                       "database. Run the cascade in autocommit mode or drop the dependent view first.",
		                       statement, name, view.first.catalog);
	}
}

struct TrackedDropProgram {
	string sql;
	vector<RefreshMetadata::DeltaSource> sources;
	unordered_map<string, string> excluded_consumers;
	bool staged = false;

	void Append(ClientContext &context, Connection &con, const TrackedDropView &view, const string &owner_catalog,
	            bool cascade, OnEntryNotFound if_not_found, const string &fallback_catalog = "",
	            const string &fallback_schema = "") {
		SelectDropMetadata(context, con, view.first);
		auto metadata_location = RefreshMetadata::CurrentLocation(con);
		RefreshMetadata metadata(con);
		auto location = metadata.GetStoredViewLocation(view.second, fallback_catalog, fallback_schema);
		MetadataLocator::RequireWritable(metadata_location, "drop materialized view");
		MetadataLocator::RejectExplicitTransaction(context, metadata_location, location.catalog_name, "DROP");
		LifecycleLeaseState::Get(context).Acquire(context, metadata_location, {view.second});
		string local_program;
		AppendTrackedViewDropProgram(context, metadata, view.second, location, local_program, sources, cascade,
		                             if_not_found);
		sql += QualifyDropMetadata(local_program, metadata_location);
		auto &excluded = excluded_consumers[RefreshMetadata::MetadataTable(con, openivm::DELTA_TABLES_TABLE)];
		if (!excluded.empty()) {
			excluded += ", ";
		}
		excluded += Value(view.second).ToSQLString();
		staged |= MetadataLocator::SpansDatabases(metadata_location, location.catalog_name) ||
		          !StringUtil::CIEquals(metadata_location.catalog, owner_catalog) ||
		          metadata.IsDuckLakeCatalog(location.catalog_name);
		OPENIVM_DEBUG_PRINT("[DROP] Appended tracked view '%s' (staged=%d)\n", view.second.c_str(), staged);
	}
};

// TABLE CASCADE and SCHEMA CASCADE remove the same ownership closure. Build one
// cleanup program before any physical drop, so shared source deltas are tested
// against the complete set of removed consumers across metadata catalogs.
static string BuildSourceDropProgram(ClientContext &context, DropInfo &drop_info) {
	TransactionalMVLockState::Get(context).AcquireMutationLock();

	const bool schema_drop = drop_info.type == CatalogType::SCHEMA_ENTRY;
	auto drop_statement = [&]() {
		return BuildDropStatement(drop_info) + ";\n";
	};
	if (schema_drop) {
		// Schema paths are [catalog, schema] in DuckDB 2.0. Resolve the catalog
		// before normalizing the internal executor's catalog/schema/name arguments.
		auto binder = Binder::CreateBinder(context);
		auto resolved = binder->ResolveCatalog(context, drop_info.GetQualifiedName());
		auto &catalog = Catalog::GetCatalog(context, resolved.Path().front());
		drop_info.SetQualifiedName(catalog.GetName(), Identifier(), resolved.Name());
		auto schema = catalog.GetSchema(context, drop_info.GetQualifiedName().Name(), OnEntryNotFound::RETURN_NULL);
		if (!schema || !drop_info.cascade) {
			// RESTRICT must retain DuckDB's native dependency error, with no cleanup.
			return drop_statement();
		}
		drop_info.SetName(Identifier(schema->name));
	} else {
		auto &qualified = drop_info.GetQualifiedName();
		auto table_entry =
		    SqlUtils::TryGetEntry(context, CatalogType::TABLE_ENTRY, qualified.Catalog().GetIdentifierName(),
		                          qualified.Schema().GetIdentifierName(), qualified.Name().GetIdentifierName());
		if (!table_entry) {
			// Resolve this DROP when the native driver reaches it; temporary objects
			// may have been created by preceding statements in the same batch.
			// Keep the unresolved reference for the DROP executor's native bind; assigning
			// the current metadata schema here loses temporary and search-path identities.
			return drop_statement();
		}
		drop_info.SetName(Identifier(table_entry->name));
		drop_info.SetCatalog(Identifier(table_entry->ParentCatalog().GetName()));
		drop_info.SetSchema(Identifier(table_entry->ParentSchema().name));

		// Lifecycle/refresh programs own their internal state cleanup. They are not
		// source-table deletions and must not produce a second set of retractions.
		if (table_entry->temporary ||
		    IncrementalTableNames::IsMaintenanceTable(drop_info.GetQualifiedName().Name().GetIdentifierName()) ||
		    (table_entry->ParentCatalog().IsDuckCatalog() &&
		     !RefreshMetadata::FindSourceDeltaForMutation(context,
		                                                  drop_info.GetQualifiedName().Catalog().GetIdentifierName(),
		                                                  drop_info.GetQualifiedName().Schema().GetIdentifierName(),
		                                                  drop_info.GetQualifiedName().Name().GetIdentifierName()))) {
			return drop_statement();
		}
	}

	// The resolved target: a schema drop names its schema in the name slot.
	const auto target_catalog = drop_info.GetQualifiedName().Catalog().GetIdentifierName();
	const auto target_schema = drop_info.GetQualifiedName().Schema().GetIdentifierName();
	const auto target_name = drop_info.GetQualifiedName().Name().GetIdentifierName();
	const bool ducklake =
	    !schema_drop && Catalog::GetCatalog(context, Identifier(target_catalog)).GetCatalogType() == "ducklake";
	Connection con(*context.db);
	TransactionalMVLockState::ShareMutationOwner(context, *con.context);
	RefreshMetadata::UseCatalog(context, con, target_catalog);
	auto locations = RefreshMetadata::MetadataLocations(context, openivm::VIEWS_TABLE);
	vector<TrackedDropView> roots;
	vector<string> dependent_views;
	TrackedDropProgram program;
	for (auto &registry : locations) {
		SelectDropMetadata(context, con, registry);
		if (!schema_drop) {
			LifecycleLeaseState::Get(context).Acquire(
			    context, RefreshMetadata::CurrentLocation(con),
			    {LifecycleLeaseState::SourceKey(target_catalog, target_schema, target_name)});
		}
		if (schema_drop) {
			auto namespace_matches = [&](const string &catalog_name, const string &schema_name) {
				return StringUtil::CIEquals(catalog_name, target_catalog) &&
				       StringUtil::CIEquals(schema_name, target_name);
			};
			auto metadata_location = RefreshMetadata::CurrentLocation(con);
			auto rows = SqlUtils::QueryOrThrow(
			    con, "SELECT view_name FROM " + string(openivm::VIEWS_TABLE) + " ORDER BY view_name",
			    "OpenIVM could not resolve schema ownership for '%s': %s", target_name);
			RefreshMetadata metadata(con);
			for (idx_t row = 0; row < rows->RowCount(); row++) {
				auto key = rows->Collection().GetValue(0, row).ToString();
				auto location = metadata.GetStoredViewLocation(key);
				auto internal = metadata.GetInternalLocation(key);
				// Public objects, backing objects, sources and source deltas have
				// independent placements. Dropping any owner's namespace needs the
				// same cleanup; dropping the registry removes every local owner.
				bool affected = namespace_matches(metadata_location.catalog, metadata_location.schema) ||
				                namespace_matches(location.catalog_name, location.schema_name) ||
				                namespace_matches(internal.catalog_name, internal.schema_name);
				for (auto &source : metadata.GetDeltaSources(key, location.catalog_name, location.schema_name)) {
					affected |= namespace_matches(source.catalog_name, source.schema_name) ||
					            (source.catalog_type != "ducklake" &&
					             namespace_matches(source.catalog_name, source.delta_schema_name));
				}
				if (affected) {
					roots.emplace_back(registry, std::move(key));
				}
			}
			continue;
		}
		auto owners = RefreshMetadata::SourceOwnerPredicate(target_name, target_catalog, target_schema, ducklake,
		                                                    registry.catalog);
		auto dependent_rows =
		    SqlUtils::QueryOrThrow(con,
		                           "SELECT DISTINCT view_name FROM " + string(openivm::DELTA_TABLES_TABLE) + " WHERE " +
		                               owners + " ORDER BY view_name",
		                           "OpenIVM could not resolve materialized views depending on '%s': %s", target_name);
		if (!dependent_rows->RowCount()) {
			continue;
		}
		if (!drop_info.cascade && ducklake) {
			// DuckLake sources have no OpenIVM delta buffer to retract into. Retained MVs
			// observe the drop through their recorded DuckLake table id: a same-named
			// replacement has a new id, which forces a full recompute on refresh.
			OPENIVM_DEBUG_PRINT("[DROP] Retaining MVs of DuckLake source '%s'\n", target_name.c_str());
			return drop_statement();
		}
		if (!drop_info.cascade) {
			// Retained MVs must observe removal before a same-named replacement.
			auto source = SqlUtils::FullName(target_catalog, target_schema, target_name);
			return "DELETE FROM " + source + ";\n" + BuildDropStatement(drop_info) + ";\n";
		}
		if (ducklake && !context.transaction.IsAutoCommit()) {
			throw CatalogException("Cannot run DROP TABLE %s CASCADE inside an explicit transaction: its materialized "
			                       "views keep OpenIVM metadata in native catalog '%s', and DuckDB cannot write both "
			                       "catalogs in one transaction. Run the DROP in autocommit mode.",
			                       SqlUtils::FullName(target_catalog, target_schema, target_name), registry.catalog);
		}
		for (idx_t row = 0; row < dependent_rows->RowCount(); row++) {
			roots.emplace_back(registry, dependent_rows->Collection().GetValue(0, row).ToString());
		}
	}
	auto drop_views = LeaseTrackedViewDropOrder(context, con, locations, roots);
	RejectCrossCatalogDropInTransaction(context, con, drop_views, target_catalog,
	                                    schema_drop ? "DROP SCHEMA CASCADE" : "DROP TABLE CASCADE");
	for (auto &view : drop_views) {
		program.Append(context, con, view, target_catalog, true, OnEntryNotFound::RETURN_NULL);
		TransactionalMVMetadataState::Get(context).RegisterViewDrop(view.second);
		dependent_views.push_back(view.second);
	}
	if (dependent_views.empty()) {
		return drop_statement();
	}
	AppendUnusedSourceDropProgram(context, con, program.sources, program.sql, program.excluded_consumers);
	for (auto &source : program.sources) {
		program.staged |= !StringUtil::CIEquals(source.catalog_name, target_catalog);
	}
	if (ducklake) {
		drop_info.cascade = false;
	}
	program.sql += drop_statement();
	OPENIVM_DEBUG_PRINT("[DROP] Compiled %s cleanup for '%s', views=%zu, staged=%d\n",
	                    schema_drop ? "schema" : "source", target_name.c_str(), dependent_views.size(), program.staged);
	if (context.transaction.IsAutoCommit() && program.staged) {
		ExecuteStagedDDL(context, {Value(program.sql)});
		return "SELECT true AS Success";
	}
	auto &state = TransactionalMVMetadataState::Get(context);
	state.RegisterSQL(program.sql, dependent_views.front());
	for (idx_t index = 1; index < dependent_views.size(); index++) {
		state.IncludeView(dependent_views[index]);
	}
	return program.sql;
}

static string BuildMaterializedViewDropProgram(ClientContext &context, DropInfo &drop_info) {
	if (drop_info.type == CatalogType::SCHEMA_ENTRY) {
		return BuildSourceDropProgram(context, drop_info);
	}
	Binder::BindSchemaOrCatalog(context, drop_info.GetQualifiedNameMutable());
	if (drop_info.type == CatalogType::TABLE_ENTRY) {
		return BuildSourceDropProgram(context, drop_info);
	}
	if (drop_info.type != CatalogType::VIEW_ENTRY) {
		throw InternalException("OpenIVM DROP rewrite expected DROP VIEW");
	}
	// Resolve ownership and shared-delta consumers under the same gate as CREATE.
	// Retain it through native commit or the staged executor's re-entrant guard.
	TransactionalMVLockState::Get(context).AcquireMutationLock();

	string catalog_name = drop_info.GetQualifiedName().Catalog().GetIdentifierName();
	string schema_name = drop_info.GetQualifiedName().Schema().GetIdentifierName();
	auto view_entry = SqlUtils::TryGetEntry(context, CatalogType::VIEW_ENTRY, catalog_name, schema_name,
	                                        drop_info.GetQualifiedName().Name().GetIdentifierName());
	if (view_entry) {
		catalog_name = view_entry->ParentCatalog().GetName().GetIdentifierName();
		schema_name = view_entry->ParentSchema().name.GetIdentifierName();
	}
	// An unset session catalog is the default database, where CREATE registered the
	// view; DROP VIEW IF EXISTS must find leftover metadata of an interrupted DROP there.
	auto session = SqlUtils::SessionDefaultLocation(context);
	if (catalog_name.empty()) {
		catalog_name = session.catalog;
	}
	if (schema_name.empty()) {
		schema_name = session.schema;
	}
	drop_info.SetCatalog(Identifier(catalog_name));
	drop_info.SetSchema(Identifier(schema_name));

	Connection con(*context.db);
	auto metadata_location = RefreshMetadata::UseCatalog(context, con, catalog_name);
	if (auto metadata_state = TransactionalMVMetadataState::TryGet(context)) {
		metadata_state->Apply(con);
	}
	auto view_key = RefreshMetadata(con).FindViewKey(catalog_name, schema_name,
	                                                 drop_info.GetQualifiedName().Name().GetIdentifierName());
	if (view_key.empty() && metadata_location.explicit_placement && !metadata_location.IsNative() &&
	    con.TableInfo(Identifier(metadata_location.catalog), Identifier(metadata_location.schema),
	                  Identifier(openivm::REFRESH_LEASE_TABLE))) {
		// A CREATE may own this name before publishing its metadata. Even IF EXISTS
		// must not remove that creator's physical view in the publication window.
		LifecycleLeaseState::Get(context).Acquire(
		    context, metadata_location,
		    {RefreshMetadata(con).AllocateViewKey(catalog_name, schema_name,
		                                          drop_info.GetQualifiedName().Name().GetIdentifierName())});
		view_key = RefreshMetadata(con).FindViewKey(catalog_name, schema_name,
		                                            drop_info.GetQualifiedName().Name().GetIdentifierName());
	}
	if (view_key.empty()) {
		return BuildDropStatement(drop_info) + ";\n";
	}
	string program = BuildDropStatement(drop_info) + ";\n";

	auto tracked = con.Query("SELECT view_catalog, view_schema FROM " + string(openivm::VIEWS_TABLE) +
	                         " WHERE view_name = '" + SqlUtils::EscapeValue(view_key) + "'");
	if (tracked->HasError() || tracked->RowCount() == 0) {
		return program;
	}
	if (!tracked->Collection().GetValue(0, 0).IsNull() && !tracked->Collection().GetValue(1, 0).IsNull()) {
		if (!StringUtil::CIEquals(tracked->Collection().GetValue(0, 0).ToString(), catalog_name) ||
		    !StringUtil::CIEquals(tracked->Collection().GetValue(1, 0).ToString(), schema_name)) {
			return program;
		}
	} else {
		// Rows created before target identity was persisted can only be cleaned
		// through the default search-path location. A qualified same-named view
		// elsewhere is not sufficient proof of ownership.
		auto &default_entry = ClientData::Get(context).catalog_search_path->GetDefault();
		if (!StringUtil::CIEquals(default_entry.GetCatalog().GetIdentifierName(), catalog_name) ||
		    !StringUtil::CIEquals(default_entry.GetSchema().GetIdentifierName(), schema_name)) {
			return program;
		}
	}

	auto root_metadata_location = RefreshMetadata::CurrentLocation(con);
	auto drop_views =
	    LeaseTrackedViewDropOrder(context, con, RefreshMetadata::MetadataLocations(context, openivm::VIEWS_TABLE),
	                              {{root_metadata_location, view_key}});
	if (!drop_info.cascade && drop_views.size() > 1) {
		throw CatalogException("Cannot drop materialized view '%s' because dependent materialized views exist. "
		                       "Use CASCADE to drop them too.",
		                       drop_info.GetQualifiedName().ToString());
	}
	RejectCrossCatalogDropInTransaction(context, con, drop_views, catalog_name, "DROP VIEW CASCADE");
	TrackedDropProgram drop_program;
	for (auto &view : drop_views) {
		drop_program.Append(context, con, view, root_metadata_location.catalog, drop_info.cascade,
		                    view.first.Matches(root_metadata_location) && view.second == view_key
		                        ? drop_info.if_not_found
		                        : OnEntryNotFound::RETURN_NULL,
		                    catalog_name, schema_name);
	}
	AppendUnusedSourceDropProgram(context, con, drop_program.sources, drop_program.sql,
	                              drop_program.excluded_consumers);
	for (auto &source : drop_program.sources) {
		drop_program.staged |= !StringUtil::CIEquals(source.catalog_name, catalog_name);
	}
	OPENIVM_DEBUG_PRINT("[DROP] Compiled view cleanup for '%s', views=%zu, staged=%d\n",
	                    drop_info.GetQualifiedName().Name().GetIdentifierName().c_str(), drop_views.size(),
	                    drop_program.staged);
	// An explicit transaction must retain its own writes and native catalog-write
	// checks, just as source/schema cleanup does. A helper would commit outside it.
	if (drop_program.staged && context.transaction.IsAutoCommit()) {
		ExecuteStagedDDL(context, {Value(drop_program.sql)});
		return "SELECT true AS Success";
	}
	// Each mutation retains its registry before helper-local replay shadows it.
	auto &state = TransactionalMVMetadataState::Get(context);
	state.RegisterSQL(drop_program.sql, view_key);
	for (auto &view : drop_views) {
		state.RegisterViewDrop(view.second);
	}
	return drop_program.sql;
}

// Whether catalog.schema.name is the user-facing view of a registered materialized view.
static bool IsRegisteredMaterializedView(ClientContext &context, const string &catalog, const string &schema,
                                         const string &name) {
	// A lookup failure, such as a detached metadata catalog, must not read as "not a materialized view": it would let
	// plain view DDL change the view behind its registry. Only a missing views table confirms absence.
	Connection con(*context.db);
	RefreshMetadata::UseCatalog(context, con, catalog);
	if (auto metadata_state = TransactionalMVMetadataState::TryGet(context)) {
		metadata_state->Apply(con);
	}
	return !RefreshMetadata(con).FindViewKey(catalog, schema, name, true).empty();
}

// Plain view DDL would change the user-facing view of a materialized view behind OpenIVM's metadata, which keys
// refresh, capture and DROP by its name. Reject it and point to the materialized-view statements.
static void RejectPlainViewDDLOnMaterializedView(ClientContext &context, LogicalOperator &plan) {
	if (plan.type == LogicalOperatorType::LOGICAL_ALTER) {
		auto &info = *plan.Cast<LogicalAlter>().info;
		if (info.type != AlterType::ALTER_VIEW) {
			return;
		}
		auto &name = info.GetQualifiedName();
		auto entry = SqlUtils::TryGetEntry(context, CatalogType::VIEW_ENTRY, name.Catalog().GetIdentifierName(),
		                                   name.Schema().GetIdentifierName(), name.Name().GetIdentifierName());
		if (entry && IsRegisteredMaterializedView(context, entry->ParentCatalog().GetName().GetIdentifierName(),
		                                          entry->ParentSchema().name.GetIdentifierName(),
		                                          entry->name.GetIdentifierName())) {
			throw CatalogException("Cannot ALTER VIEW '%s': it is a materialized view. Use ALTER MATERIALIZED VIEW, or "
			                       "drop and recreate the materialized view under a new name.",
			                       entry->name.GetIdentifierName());
		}
		return;
	}
	if (plan.type != LogicalOperatorType::LOGICAL_CREATE_VIEW) {
		return;
	}
	auto &create = plan.Cast<LogicalCreate>();
	// Only native catalogs: a DuckLake CREATE OR REPLACE MATERIALIZED VIEW replaces its user-facing view with
	// CREATE OR REPLACE VIEW in a staged helper program.
	if (create.info->on_conflict != OnCreateConflict::REPLACE_ON_CONFLICT || !create.schema ||
	    !create.schema->ParentCatalog().IsDuckCatalog()) {
		return;
	}
	auto name = create.info->GetQualifiedName().Name().GetIdentifierName();
	if (IsRegisteredMaterializedView(context, create.schema->ParentCatalog().GetName().GetIdentifierName(),
	                                 create.schema->name.GetIdentifierName(), name)) {
		throw CatalogException("Cannot CREATE OR REPLACE VIEW '%s': it is a materialized view. Use CREATE OR REPLACE "
		                       "MATERIALIZED VIEW, or DROP MATERIALIZED VIEW first.",
		                       name);
	}
}

// The post-bind hook renders lifecycle SQL after earlier client statements have
// executed. Each generated statement binds after the preceding step finishes.
void BindMaterializedViewLifecycle(PlannerExtensionInput &input, BoundStatement &statement) {
	if (statement.plan && statement.plan->type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = statement.plan->Cast<LogicalGet>();
		if (get.function.GetName().GetIdentifierName() == OPENIVM_TRANSACTIONAL_DDL_FUNCTION) {
			auto &info = get.function.function_info->Cast<TransactionalDDLInfo>();
			TransactionalMVMetadataState::Get(input.context)
			    .Register(input.context, get.parameters, info.view_key, info.metadata_catalog, info.metadata_schema);
			auto program =
			    RenderTransactionalDDL(input.context, get.parameters, info.metadata_catalog, info.metadata_schema);
			statement.plan =
			    BindLifecycleProgram(input.context, input.binder, program, ProgramCreationCollation(get.parameters),
			                         ProgramCreationTimeZone(get.parameters));
			return;
		}
	}
	if (statement.plan) {
		RejectPlainViewDDLOnMaterializedView(input.context, *statement.plan);
	}
	if (!statement.plan || statement.plan->type != LogicalOperatorType::LOGICAL_DROP) {
		return;
	}
	auto &drop = statement.plan->Cast<LogicalDrop>().info->Cast<DropInfo>();
	if (!HasDropExecutor(drop.type)) {
		return;
	}
	auto program = BuildMaterializedViewDropProgram(input.context, drop);
	OPENIVM_DEBUG_PRINT("[DROP] Binding common lifecycle for native DROP '%s'\n",
	                    drop.GetQualifiedName().Name().GetIdentifierName().c_str());
	statement.plan = BindLifecycleProgram(input.context, input.binder, program);
}

} // namespace duckdb
