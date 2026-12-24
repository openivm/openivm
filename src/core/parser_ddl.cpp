#include "duckdb/transaction/meta_transaction.hpp"
#include "core/parser_ddl.hpp"
#include "core/mv_profiler.hpp"

#include "core/compiled_sql_archive.hpp"
#include "core/metadata_location.hpp"
#include "core/openivm_constants.hpp"
#include "core/openivm_debug.hpp"
#include "core/parser_create_mv_helpers.hpp"
#include "core/published_view.hpp"
#include "core/refresh_locks.hpp"
#include "core/refresh_metadata.hpp"
#include "core/scoped_optimizer_settings.hpp"
#include "core/sql_utils.hpp"
#include "core/transaction_program.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/common/printer.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/execution/expression_executor_state.hpp"
#include "duckdb/execution/executor.hpp"
#include "duckdb/execution/operator/set/physical_recursive_cte.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/main/valid_checker.hpp"
#include "duckdb/parallel/event.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parallel/meta_pipeline.hpp"
#include "duckdb/parallel/pipeline.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"
#include "duckdb/planner/operator/logical_drop.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/statement/drop_statement.hpp"
#include "duckdb/parser/tableref/bound_ref_wrapper.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/transaction/local_storage.hpp"

#include <chrono>
#include <cctype>
#include <cstring>
#include <unordered_set>

namespace duckdb {

namespace {

static const vector<string> &MetadataStatementPrefixes() {
	static const vector<string> prefixes = {
	    "create table if not exists ",
	    "alter table ",
	    "insert or replace into ",
	    "insert or ignore into ",
	    "insert into ",
	    "update ",
	    "delete from ",
	};
	return prefixes;
}

// Inspect only the generated mutation's target, never names in its query or literals.
struct MetadataMutationTarget {
	idx_t start = 0;
	idx_t end = 0;
	vector<string> parts;

	bool Matches(const string &table) const {
		return !parts.empty() && StringUtil::CIEquals(parts.back(), table);
	}
	bool Matches(const vector<string> &tables) const {
		return std::any_of(tables.begin(), tables.end(), [&](const string &table) { return Matches(table); });
	}
};

static MetadataMutationTarget ReadMetadataMutationTarget(const string &statement) {
	MetadataMutationTarget target;
	idx_t offset = 0;
	while (offset < statement.size() && std::isspace(static_cast<unsigned char>(statement[offset]))) {
		offset++;
	}
	for (auto &prefix : MetadataStatementPrefixes()) {
		if (offset + prefix.size() <= statement.size() &&
		    StringUtil::CIEquals(statement.data() + offset, prefix.size(), prefix.data(), prefix.size())) {
			target.start = offset + prefix.size();
			target.parts = SqlUtils::ReadQualifiedIdentifier(statement, target.start, target.end);
			break;
		}
	}
	return target;
}

// Search-path changes are never rolled back. A program run in the caller's session
// must not depend on them, or a failure would leave the caller in another schema.
static bool IsSearchPathStatement(const string &statement) {
	auto trimmed = statement;
	StringUtil::Trim(trimmed);
	auto lower = StringUtil::Lower(trimmed);
	return StringUtil::StartsWith(lower, "use ") || StringUtil::StartsWith(lower, "set search_path");
}

// Only generated metadata mutations need qualification. Materialization and
// publication statements contain user SQL, whose literals and CTE names must
// never be interpreted as references to our control tables. Generated metadata
// reads (the duplicate-name guards) are qualified at construction instead.
static string QualifyMetadataMutation(const string &statement, const string &catalog, const string &schema) {
	auto target = ReadMetadataMutationTarget(statement);
	if (!target.Matches(MetadataTableNames())) {
		return statement;
	}
	auto qualified = statement;
	if (target.parts.size() == 1) {
		qualified.replace(target.start, target.end - target.start,
		                  SqlUtils::FullName(catalog, schema, target.parts[0]));
	}
	// Only unqualified reads belong to this location; other registries retain their identity.
	return SqlUtils::RewriteTableReferences(qualified, [&](const vector<string> &parts) {
		if (parts.size() == 1) {
			for (auto &table : MetadataTableNames()) {
				if (StringUtil::CIEquals(parts[0], table)) {
					return SqlUtils::FullName(catalog, schema, table);
				}
			}
		}
		return string();
	});
}

struct DDLExecutorBindData : public TableFunctionData {
	vector<string> ddl;
};

struct DDLExecutorGlobalData : public GlobalTableFunctionState {
	idx_t offset = 0;
};

unique_ptr<GlobalTableFunctionState> DDLExecutorInitFunction(ClientContext &context, TableFunctionInitInput &input) {
	return make_uniq<DDLExecutorGlobalData>();
}

// The fields of an operation encoded by EncodeDDLOperation, after its prefix.
vector<string> DecodeDDLFields(const string &statement, const char *prefix) {
	vector<string> fields(1);
	for (idx_t i = strlen(prefix); i < statement.size(); i++) {
		if (statement[i] == '\t') {
			fields.emplace_back();
		} else if (statement[i] == '\\' && i + 1 < statement.size()) {
			i++;
			fields.back().push_back(statement[i] == 't' ? '\t' : statement[i]);
		} else {
			fields.back().push_back(statement[i]);
		}
	}
	return fields;
}

// A CREATE profile marker opens a step measured by the executor; a record carries its own duration.
struct ProfileOperation {
	bool measured = false;
	string view_name;
	string step_name = "create_mv_unclassified";
	int64_t duration_ms = 0;
	string detail;
};

bool TryParseProfileOperation(const string &statement, ProfileOperation &op) {
	const char *prefix = OPENIVM_DDL_PROFILE_PREFIX;
	if (StringUtil::StartsWith(statement, OPENIVM_DDL_PROFILE_RECORD_PREFIX)) {
		op.measured = true;
		prefix = OPENIVM_DDL_PROFILE_RECORD_PREFIX;
	} else if (!StringUtil::StartsWith(statement, prefix)) {
		return false;
	}
	auto fields = DecodeDDLFields(statement, prefix);
	if (fields.size() != (op.measured ? 4 : 3)) {
		op.detail = statement.substr(strlen(prefix));
		return true;
	}
	op.view_name = fields[0];
	op.step_name = fields[1];
	op.detail = fields.back();
	if (op.measured) {
		try {
			op.duration_ms = std::stoll(fields[2]);
		} catch (...) {
			op.duration_ms = 0;
		}
	}
	return true;
}

const char *ArchiveModeName(DDLArchiveMode mode) {
	switch (mode) {
	case DDLArchiveMode::CURRENT_TRANSACTION:
		return "current_transaction";
	case DDLArchiveMode::OWN_TRANSACTION:
		return "own_transaction";
	default:
		return "after_commit";
	}
}

struct DeltaSchemaDDL {
	string sql;
	idx_t column_count = 0;
};

struct CreateDeltaOperation {
	bool replace = false;
	string delta_table;
	string data_table;
};

// False for a malformed payload.
bool ParseCreateDeltaOperation(const string &statement, CreateDeltaOperation &op) {
	auto fields = DecodeDDLFields(statement, OPENIVM_DDL_CREATE_DELTA_FROM_DATA_PREFIX);
	if (fields.size() != 3 || (fields[0] != "create" && fields[0] != "replace") || fields[1].empty() ||
	    fields[2].empty()) {
		return false;
	}
	op.replace = fields[0] == "replace";
	op.delta_table = fields[1];
	op.data_table = fields[2];
	return true;
}

static DeltaSchemaDDL BuildDeltaSchemaDDL(const vector<pair<string, string>> &source_columns, const string &delta_table,
                                          const string &data_table, OnCreateConflict on_conflict) {
	if (source_columns.empty()) {
		throw CatalogException("Could not derive IVM delta schema from empty column list for data table '%s'",
		                       data_table);
	}
	vector<string> columns;
	unordered_set<string> seen_column_names;
	for (auto &column : source_columns) {
		auto &column_name = column.first;
		auto &column_type = column.second;
		if (column_name.empty() || column_type.empty()) {
			throw CatalogException("Could not derive IVM delta schema from data table '%s': empty column name or type",
			                       data_table);
		}
		if (!seen_column_names.insert(StringUtil::Lower(column_name)).second) {
			throw CatalogException("Could not derive IVM delta schema from data table '%s': duplicate column '%s'",
			                       data_table, column_name);
		}
		if (StringUtil::CIEquals(column_name, openivm::MULTIPLICITY_COL) ||
		    StringUtil::CIEquals(column_name, openivm::TIMESTAMP_COL)) {
			throw CatalogException("Could not derive IVM delta schema from data table '%s': reserved OpenIVM column "
			                       "'%s' is already present",
			                       data_table, column_name);
		}
		columns.push_back(SqlUtils::QuoteIdentifier(column_name) + " " + column_type);
	}
	columns.push_back(string(openivm::MULTIPLICITY_COL) + " INTEGER DEFAULT 1");
	columns.push_back(string(openivm::TIMESTAMP_COL) + " TIMESTAMP DEFAULT " + string(openivm::UTC_NOW_SQL));
	DeltaSchemaDDL result;
	result.sql = string(on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT  ? "create or replace table "
	                    : on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT ? "create table if not exists "
	                                                                          : "create table ") +
	             delta_table + " (" + StringUtil::Join(columns, ", ") + ")";
	result.column_count = source_columns.size();
	return result;
}

DeltaSchemaDDL BuildCreateDeltaFromDataSQL(Connection &conn, const string &delta_table, const string &data_table,
                                           bool replace) {
	auto described = conn.Query("DESCRIBE SELECT * FROM " + data_table);
	if (described->HasError()) {
		throw CatalogException("Could not derive IVM delta schema from data table '" + data_table +
		                       "': " + described->GetError());
	}
	vector<pair<string, string>> columns;
	for (idx_t row = 0; row < described->RowCount(); row++) {
		if (described->Collection().GetValue(0, row).IsNull() || described->Collection().GetValue(1, row).IsNull()) {
			throw CatalogException(
			    "Could not derive IVM delta schema from data table '%s': DESCRIBE returned a NULL column name or type",
			    data_table);
		}
		columns.emplace_back(described->Collection().GetValue(0, row).ToString(),
		                     described->Collection().GetValue(1, row).ToString());
	}
	return BuildDeltaSchemaDDL(columns, delta_table, data_table,
	                           replace ? OnCreateConflict::REPLACE_ON_CONFLICT : OnCreateConflict::IGNORE_ON_CONFLICT);
}

// Staged execution suspends the caller transaction. Its rollback callback must
// not reclaim source allocations before the staged program publishes ownership.
class StagedSourceDeltaCleanup {
public:
	explicit StagedSourceDeltaCleanup(ClientContext &context)
	    : owner(TransactionalMVLockState::Get(context)), allocations(owner.TakeSourceDeltaAllocations()),
	      publication_locks(owner.TakeSourcePublicationLocks()) {
	}
	~StagedSourceDeltaCleanup() {
		owner.CleanupSourceDeltaAllocations(allocations);
	}

private:
	TransactionalMVLockState &owner;
	vector<RefreshMetadata::DeltaSource> allocations;
	// Staged execution suspends the planning transaction. Keep source exclusion
	// until its helper publishes ownership or reclaims the unowned allocations.
	vector<unique_ptr<SourceAdmissionGuard>> publication_locks;
};

void ExecuteDDL(ClientContext &context, const vector<string> &ddl) {
	if (ddl.empty()) {
		return;
	}
	if (!OwnsTransaction(context)) {
		throw NotImplementedException("This statement cannot run inside an explicit transaction or a refresh hook: it "
		                              "writes to more than one database, which DuckDB cannot do in one transaction, so "
		                              "it would commit on its own. Run it in autocommit mode");
	}
	// Staged programs plan and run generated SQL too, including CREATE's population query.
	ScopedDisabledOptimizers program_optimizers(context, openivm::REFRESH_DISABLED_OPTIMIZERS);
	auto &db = DatabaseInstance::GetDatabase(context);
	auto conn = make_uniq<Connection>(db);
	SqlUtils::CopyTimeZone(context, *conn->context);
	SqlUtils::CopyDefaultCollation(context, *conn->context);
	SqlUtils::CopySessionSetting(context, *conn->context, "openivm_spark_expression_markers");
	// Programs run under the caller's collation and TimeZone; a CREATE program pins its recorded ones (below).
	auto program_collation =
	    make_uniq<ScopedDefaultCollation>(*conn->context, Value(Settings::Get<DefaultCollationSetting>(context)));
	unique_ptr<ScopedTimeZone> program_timezone;
	TransactionalMVLockState::ShareMutationOwner(context, *conn->context);
	MutationLockGuard mutation_guard(context);
	StagedSourceDeltaCleanup source_delta_cleanup(context);
	bool suspended_autocommit_transaction = false;
	auto restore_outer_transaction = [&]() {
		if (suspended_autocommit_transaction && !context.transaction.HasActiveTransaction()) {
			context.transaction.BeginTransaction();
		}
	};
	if (context.transaction.HasActiveTransaction()) {
		context.transaction.Rollback(nullptr);
		suspended_autocommit_transaction = true;
	}
	MVProfiler profiler(context, "create_mv_total");
	auto lifecycle_leases = LifecycleLeaseState::TryGet(context);
	string current_profile_step = "create_mv_unclassified";
	string current_profile_detail;
	vector<string> pending_ddl;
	// SQL SET uses this setting's GLOBAL_DEFAULT scope; keep the helper override private.
	Settings::Set<PreserveInsertionOrderSetting>(*conn->context, SetScope::SESSION, Value::BOOLEAN(false));
	auto depth_result = conn->Query("SET max_expression_depth=10000");
	if (depth_result->HasError()) {
		throw CatalogException("Failed to configure OpenIVM DDL connection: " + depth_result->GetError());
	}
	vector<string> cleanup_ddl;
	// The program to archive, as compiled, and the SQL each executor operation ran.
	vector<string> archive_statements;
	unordered_map<string, string> executed_operations;
	auto run_cleanup = [&]() {
		if (!conn->context->transaction.IsAutoCommit()) {
			conn->Rollback();
		}
		for (const auto &cleanup : cleanup_ddl) {
			if (lifecycle_leases && !lifecycle_leases->CanCleanup()) {
				Printer::Print(
				    "OpenIVM retained staged objects because lifecycle lease ownership could not be confirmed");
				return;
			}
			OPENIVM_DEBUG_PRINT("[DDLExecutorExecuteFunction] Cleanup DDL: %s\n", cleanup.c_str());
			auto cleanup_result = conn->Query(cleanup);
			if (cleanup_result->HasError()) {
				OPENIVM_DEBUG_PRINT("[DDLExecutorExecuteFunction] Cleanup failed: %s\n",
				                    cleanup_result->GetError().c_str());
			}
		}
	};
	auto finish = [&]() {
		profiler.AddTotal();
		profiler.Flush();
		restore_outer_transaction();
	};
	auto fail_ddl = [&](const string &message) {
		run_cleanup();
		finish();
		throw CatalogException("Failed to execute IVM DDL: " + message);
	};
	auto require_lifecycle = [&]() {
		if (lifecycle_leases) {
			try {
				lifecycle_leases->Require();
			} catch (std::exception &ex) {
				fail_ddl(ex.what());
			}
		}
	};
	auto flush_pending = [&]() {
		if (pending_ddl.empty()) {
			return;
		}
		string query = StringUtil::Join(pending_ddl, ";\n");
		size_t bytes = 0;
		for (auto &ddl : pending_ddl) {
			bytes += ddl.size();
		}
		OPENIVM_DEBUG_PRINT("[DDLExecutorExecuteFunction] Executing DDL batch (%lu statements): %s\n",
		                    (unsigned long)pending_ddl.size(), query.c_str());
		auto ddl_start = std::chrono::steady_clock::now();
		unique_ptr<QueryResult> r;
		if (profiler.Enabled() || (lifecycle_leases && lifecycle_leases->Active())) {
			auto statements = SqlUtils::SplitSQLStatements(query);
			for (idx_t i = 0; i < statements.size(); i++) {
				require_lifecycle();
				auto statement_start = std::chrono::steady_clock::now();
				r = conn->Query(statements[i]);
				profiler.AddStep("create_mv_sql_stmt", statement_start,
				                 "phase=" + current_profile_step + "; statement=" + to_string(i + 1) + "/" +
				                     to_string(statements.size()) +
				                     "; sql=" + SqlUtils::SQLStatementPreview(statements[i]));
				if (r->HasError()) {
					break;
				}
			}
		} else {
			r = conn->Query(query);
		}
		profiler.AddStep(current_profile_step, ddl_start,
		                 current_profile_detail + "; statements=" + to_string(pending_ddl.size()) +
		                     "; bytes=" + to_string(bytes));
		if (r->HasError()) {
			bool is_unique_index = pending_ddl.size() == 1 &&
			                       StringUtil::Contains(StringUtil::Lower(pending_ddl[0]), "create unique index") &&
			                       StringUtil::Contains(r->GetError(), "Data contains duplicates");
			if (is_unique_index) {
				Printer::Print("Warning: could not create unique index for MV — group_columns "
				               "are not unique in MV output. Refresh will still work (no index).");
				pending_ddl.clear();
				return;
			}
			fail_ddl(r->GetError());
		}
		if (lifecycle_leases && lifecycle_leases->Active() && current_profile_step == "create_mv_physical_commit" &&
		    MetadataLocator::TestPoint(context, "ddl_lease_lost_after_data")) {
			lifecycle_leases->SimulateTakeover();
			fail_ddl("lifecycle lease was taken over after the data commit");
		}
		pending_ddl.clear();
	};
	for (auto &q : ddl) {
		require_lifecycle();
		if (q == OPENIVM_DDL_RECLASSIFICATION_PUBLISH) {
			// A failed staging query can still leave the original view intact.
			flush_pending();
			ReclassificationState::Get(context).publication_started = true;
			continue;
		}
		if (StringUtil::StartsWith(q, OPENIVM_DDL_PROFILE_TABLE_PREFIX)) {
			profiler.SetProfileTable(q.substr(strlen(OPENIVM_DDL_PROFILE_TABLE_PREFIX)));
			continue;
		}
		if (StringUtil::StartsWith(q, OPENIVM_DDL_COLLATION_PREFIX)) {
			MetadataLocator::ConcurrentCommit(context, "concurrent_commit_before_create");
			program_collation.reset();
			program_collation = make_uniq<ScopedDefaultCollation>(*conn->context, ProgramCreationCollation({Value(q)}));
			continue;
		}
		if (StringUtil::StartsWith(q, OPENIVM_DDL_TIMEZONE_PREFIX)) {
			program_timezone = make_uniq<ScopedTimeZone>(*conn->context, ProgramCreationTimeZone({Value(q)}));
			continue;
		}
		if (StringUtil::StartsWith(q, OPENIVM_DDL_SNAPSHOT_PUBLICATION_PREFIX)) {
			flush_pending();
			auto fields = DecodeDDLFields(q, OPENIVM_DDL_SNAPSHOT_PUBLICATION_PREFIX);
			if (fields.size() != 4) {
				fail_ddl("malformed snapshot-publication payload");
			}
			try {
				auto publication_sql = BuildSnapshotPublicationSQL(*conn, fields[0], fields[1], fields[2], fields[3]);
				executed_operations[q] = publication_sql;
				pending_ddl.push_back(std::move(publication_sql));
			} catch (std::exception &ex) {
				fail_ddl(ex.what());
			}
			flush_pending();
			continue;
		}
		ProfileOperation profile_op;
		if (TryParseProfileOperation(q, profile_op)) {
			flush_pending();
			if (!profile_op.view_name.empty()) {
				profiler.SetViewName(profile_op.view_name, *conn);
			}
			if (profile_op.measured) {
				profiler.AddMeasuredStep(profile_op.step_name, profile_op.duration_ms, profile_op.detail);
			} else {
				current_profile_step = profile_op.step_name;
				current_profile_detail = profile_op.detail;
			}
			continue;
		}
		if (StringUtil::StartsWith(q, OPENIVM_DDL_CREATE_DELTA_FROM_DATA_PREFIX)) {
			flush_pending();
			CreateDeltaOperation operation;
			if (!ParseCreateDeltaOperation(q, operation)) {
				fail_ddl("malformed delta-schema payload");
			}
			auto ddl_start = std::chrono::steady_clock::now();
			DeltaSchemaDDL derived;
			try {
				derived =
				    BuildCreateDeltaFromDataSQL(*conn, operation.delta_table, operation.data_table, operation.replace);
			} catch (std::exception &ex) {
				profiler.AddStep(current_profile_step, ddl_start,
				                 current_profile_detail + "; delta_schema_derivation_failed=true");
				fail_ddl(ex.what());
			}
			executed_operations[q] = derived.sql;
			auto statement_start = std::chrono::steady_clock::now();
			auto r = conn->Query(derived.sql);
			profiler.AddStep("create_mv_sql_stmt", statement_start,
			                 "phase=" + current_profile_step +
			                     "; statement=1/1; sql=" + SqlUtils::SQLStatementPreview(derived.sql));
			profiler.AddStep(current_profile_step, ddl_start,
			                 current_profile_detail + "; statements=1; bytes=" + to_string(derived.sql.size()) +
			                     "; derived_from_data_schema=true; columns=" + to_string(derived.column_count));
			if (r->HasError()) {
				fail_ddl(r->GetError());
			}
			continue;
		}
		if (StringUtil::StartsWith(q, OPENIVM_DDL_CLEANUP_PREFIX)) {
			flush_pending();
			cleanup_ddl.push_back(q.substr(strlen(OPENIVM_DDL_CLEANUP_PREFIX)));
			continue;
		}
		if (StringUtil::StartsWith(q, OPENIVM_DDL_ARCHIVE_STATEMENT_PREFIX)) {
			archive_statements.push_back(q.substr(strlen(OPENIVM_DDL_ARCHIVE_STATEMENT_PREFIX)));
			continue;
		}
		if (StringUtil::StartsWith(q, OPENIVM_DDL_ARCHIVE_WRITE_PREFIX)) {
			flush_pending();
			auto archive_start = std::chrono::steady_clock::now();
			auto fields = DecodeDDLFields(q, OPENIVM_DDL_ARCHIVE_WRITE_PREFIX);
			bool after_commit = fields[0] == ArchiveModeName(DDLArchiveMode::AFTER_COMMIT);
			bool own_transaction = fields[0] != ArchiveModeName(DDLArchiveMode::CURRENT_TRANSACTION);
			auto write_archive = [&]() -> string {
				if (fields.size() != 9) {
					return "malformed compiled-SQL archive payload";
				}
				CompiledProgram program;
				program.view_name = fields[3];
				program.view_catalog = fields[4];
				program.view_schema = fields[5];
				program.view_sql_name = fields[6];
				program.operation = fields[7];
				program.compilation_id = fields[8];
				// Archive what ran: executor operations become the SQL they executed.
				for (auto &statement : archive_statements) {
					auto executed = executed_operations.find(statement);
					if (executed != executed_operations.end()) {
						program.statements.push_back(executed->second);
					} else if (StringUtil::StartsWith(statement, OPENIVM_DDL_SNAPSHOT_PUBLICATION_PREFIX) ||
					           StringUtil::StartsWith(statement, OPENIVM_DDL_CREATE_DELTA_FROM_DATA_PREFIX)) {
						return "the compiled program references an executor operation that did not run";
					} else {
						program.statements.push_back(statement);
					}
				}
				if (own_transaction) {
					auto begun = conn->Query("BEGIN TRANSACTION");
					if (begun->HasError()) {
						return begun->GetError();
					}
				}
				auto error = WriteCompiledProgram(context, *conn, program, CompiledProgramOutcome::COMMITTED, fields[1],
				                                  fields[2]);
				if (!error.empty() || !own_transaction) {
					return error;
				}
				auto committed = conn->Query("COMMIT");
				return committed->HasError() ? committed->GetError() : string();
			};
			auto error = write_archive();
			profiler.AddStep(current_profile_step, archive_start,
			                 current_profile_detail + "; mode=" + fields[0] +
			                     "; archive_statements=" + to_string(archive_statements.size()));
			archive_statements.clear();
			if (error.empty()) {
				continue;
			}
			if (!after_commit) {
				// The program has not committed yet, or its cleanup removes it.
				fail_ddl("could not archive compiled SQL: " + error);
			}
			// The program's effects have committed and cannot be cleaned up; never report
			// success without the archive.
			if (!conn->context->transaction.IsAutoCommit()) {
				conn->Rollback();
			}
			finish();
			throw CatalogException("CREATE OR REPLACE MATERIALIZED VIEW committed, but OpenIVM could not archive "
			                       "its compiled SQL: " +
			                       error);
		}
		pending_ddl.push_back(q);
	}
	flush_pending();
	finish();
}

unique_ptr<FunctionData> DDLExecutorBindFunction(ClientContext &context, TableFunctionBindInput &input,
                                                 vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto bind_data = make_uniq<DDLExecutorBindData>();
	for (auto &param : input.inputs) {
		auto q = param.GetValue<string>();
		if (!q.empty()) {
			bind_data->ddl.push_back(std::move(q));
		}
	}
	names.emplace_back("MATERIALIZED VIEW CREATION");
	return_types.emplace_back(LogicalType::BOOLEAN);
	return std::move(bind_data);
}

void DDLExecutorExecuteFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &bind_data = data_p.bind_data->Cast<DDLExecutorBindData>();
	auto &gdata = dynamic_cast<DDLExecutorGlobalData &>(*data_p.global_state);
	if (gdata.offset >= 1) {
		return;
	}
	ExecuteDDL(context, bind_data.ddl);
	output.data[0].SetValue(0, Value::BOOLEAN(true));
	output.SetCardinalityUnsafe(1);
	gdata.offset++;
}

} // namespace

LifecycleChanges &LifecycleChanges::Get(ClientContext &context) {
	return *context.registered_state->GetOrCreate<LifecycleChanges>("openivm_lifecycle_changes");
}

optional_ptr<LifecycleChanges> LifecycleChanges::TryGet(ClientContext &context) {
	return context.registered_state->Get<LifecycleChanges>("openivm_lifecycle_changes");
}

string EncodeDDLOperation(const char *prefix, const vector<string> &fields) {
	string result = prefix;
	for (idx_t i = 0; i < fields.size(); i++) {
		if (i > 0) {
			result += '\t';
		}
		for (auto c : fields[i]) {
			if (c == '\\' || c == '\t') {
				result += '\\';
			}
			result += c == '\t' ? 't' : c;
		}
	}
	return result;
}

string BuildCreateDeltaFromDataOperation(const string &delta_table, const string &data_table, bool replace) {
	return EncodeDDLOperation(OPENIVM_DDL_CREATE_DELTA_FROM_DATA_PREFIX,
	                          {replace ? "replace" : "create", delta_table, data_table});
}

vector<string> BuildArchiveProgramOperation(const CompiledProgram &program, DDLArchiveMode mode,
                                            const string &metadata_catalog, const string &metadata_schema) {
	vector<string> result;
	if (program.statements.empty()) {
		return result;
	}
	for (auto &statement : program.statements) {
		result.push_back(string(OPENIVM_DDL_ARCHIVE_STATEMENT_PREFIX) + statement);
	}
	result.push_back(EncodeDDLOperation(OPENIVM_DDL_ARCHIVE_WRITE_PREFIX,
	                                    {ArchiveModeName(mode), metadata_catalog, metadata_schema, program.view_name,
	                                     program.view_catalog, program.view_schema, program.view_sql_name,
	                                     program.operation, program.compilation_id}));
	return result;
}

string BuildSourceWatermarkUpdate(const string &metadata_table, const string &view_name, const string &source_name,
                                  const string &watermark, const string &refresh_timestamp) {
	return "UPDATE " + metadata_table + " SET last_update = " + watermark + ", last_refresh_ts = " + refresh_timestamp +
	       " WHERE " + RefreshMetadata::DeltaSourceKeyPredicate(view_name, source_name);
}

// A concurrent duplicate CREATE can lose on the physical data table with DuckDB's write-write
// conflict, which names the internal table. Its key encodes the lowercase catalog, schema and
// view name in hex, so recover the user-facing name. Returns empty if this is not that conflict.
static string DuplicateCreateMessage(const string &error) {
	if (error.find("write-write conflict on create") == string::npos) {
		return string();
	}
	static const string KEY_PREFIX = "openivm_data___openivm_mv_";
	auto start = error.find(KEY_PREFIX);
	if (start == string::npos) {
		return string();
	}
	vector<string> parts;
	string current;
	for (auto i = start + KEY_PREFIX.size(); i < error.size() && parts.size() < 3; i++) {
		char c = error[i];
		if (c == '_') {
			parts.push_back(std::move(current));
			current.clear();
		} else if (std::isxdigit(static_cast<unsigned char>(c))) {
			current += c;
		} else {
			return string();
		}
	}
	if (parts.size() != 3) {
		return string();
	}
	vector<string> decoded;
	for (auto &part : parts) {
		if (part.empty() || part.size() % 2 != 0) {
			return string();
		}
		string name;
		for (idx_t i = 0; i < part.size(); i += 2) {
			name += static_cast<char>(std::stoi(part.substr(i, 2), nullptr, 16));
		}
		decoded.push_back(std::move(name));
	}
	return "materialized view \"" + decoded[2] + "\" already exists in \"" + decoded[0] + "\".\"" + decoded[1] + "\"";
}

static Value ProgramEntry(const vector<Value> &parameters, const char *prefix) {
	for (auto &parameter : parameters) {
		auto entry = parameter.ToString();
		if (StringUtil::StartsWith(entry, prefix)) {
			return Value(entry.substr(strlen(prefix)));
		}
	}
	return Value();
}

Value ProgramCreationCollation(const vector<Value> &parameters) {
	return ProgramEntry(parameters, OPENIVM_DDL_COLLATION_PREFIX);
}

Value ProgramCreationTimeZone(const vector<Value> &parameters) {
	return ProgramEntry(parameters, OPENIVM_DDL_TIMEZONE_PREFIX);
}

unique_ptr<LogicalOperator> BindLifecycleProgram(Binder &binder, string sql, Value creation_collation,
                                                 Value creation_timezone) {
	ProgramStep step;
	step.sql = std::move(sql);
	step.disabled_optimizers = openivm::REFRESH_DISABLED_OPTIMIZERS;
	step.collation = std::move(creation_collation);
	step.time_zone = std::move(creation_timezone);
	return BindTransactionProgram(binder, binder.GenerateTableIndex(), [step](ClientContext &context) {
		if (!step.collation.IsNull()) {
			MetadataLocator::ConcurrentCommit(context, "concurrent_commit_before_create");
		}
		TransactionProgram program;
		program.steps.push_back(step);
		// Planning registered the statement's metadata with the transaction.
		program.has_side_effects = true;
		program.describe_error = DuplicateCreateMessage;
		return program;
	});
}

static const char *DropExecutorName(CatalogType type) {
	switch (type) {
	case CatalogType::TABLE_ENTRY:
		return "openivm_execute_drop_table";
	case CatalogType::SCHEMA_ENTRY:
		return "openivm_execute_drop_schema";
	default:
		return "openivm_execute_drop_view";
	}
}

bool HasDropExecutor(CatalogType type) {
	return type == CatalogType::TABLE_ENTRY || type == CatalogType::VIEW_ENTRY || type == CatalogType::SCHEMA_ENTRY;
}

string BuildDropStatement(const DropInfo &drop_info) {
	return "SELECT * FROM " + string(DropExecutorName(drop_info.type)) + "('" +
	       SqlUtils::EscapeValue(drop_info.GetQualifiedName().Catalog().GetIdentifierName()) + "', '" +
	       SqlUtils::EscapeValue(drop_info.GetQualifiedName().Schema().GetIdentifierName()) + "', '" +
	       SqlUtils::EscapeValue(drop_info.GetQualifiedName().Name().GetIdentifierName()) + "', " +
	       (drop_info.cascade ? "true" : "false") + ", " +
	       (drop_info.if_not_found == OnEntryNotFound::RETURN_NULL ? "true" : "false") + ")";
}

struct DropViewBindData : public TableFunctionData {
	DropViewBindData() = default;

	explicit DropViewBindData(const DropInfo &info) : info(info) {
	}

	DropInfo info;
};

struct DropViewGlobalState : public GlobalTableFunctionState {
	bool finished = false;
};

static unique_ptr<FunctionData> BindDropEntry(ClientContext &context, TableFunctionBindInput &input,
                                              vector<LogicalType> &return_types, vector<Identifier> &names,
                                              CatalogType type) {
	if (input.inputs.size() != 5) {
		throw InternalException("OpenIVM DROP executor expected five arguments");
	}
	auto result = make_uniq<DropViewBindData>();
	result->info.type = type;
	result->info.SetCatalog(Identifier(StringValue::Get(input.inputs[0])));
	result->info.SetSchema(Identifier(StringValue::Get(input.inputs[1])));
	result->info.SetName(Identifier(StringValue::Get(input.inputs[2])));
	if (type == CatalogType::SCHEMA_ENTRY) {
		result->info.SetQualifiedName(QualifiedName::FromPath(
		    {Identifier(StringValue::Get(input.inputs[0])), Identifier(StringValue::Get(input.inputs[2]))}));
	}
	result->info.cascade = BooleanValue::Get(input.inputs[3]);
	result->info.if_not_found =
	    BooleanValue::Get(input.inputs[4]) ? OnEntryNotFound::RETURN_NULL : OnEntryNotFound::THROW_EXCEPTION;
	if (!input.binder) {
		throw InternalException("OpenIVM DROP executor requires a binder");
	}
	// Bind when this statement is reached, after preceding batch statements have
	// executed. Native DROP binding resolves search paths (including temp.main),
	// rejects internal entries and registers writes only for persistent objects.
	DropStatement drop;
	drop.info = make_uniq<DropInfo>(result->info);
	auto bound = input.binder->Bind(static_cast<SQLStatement &>(drop));
	auto &resolved = bound.plan->Cast<LogicalDrop>().info->Cast<DropInfo>();
	result->info.SetQualifiedName(resolved.GetQualifiedName());
	return_types.push_back(LogicalType::BOOLEAN);
	names.emplace_back("Success");
	return std::move(result);
}

static unique_ptr<FunctionData> BindDropView(ClientContext &context, TableFunctionBindInput &input,
                                             vector<LogicalType> &return_types, vector<Identifier> &names) {
	return BindDropEntry(context, input, return_types, names, CatalogType::VIEW_ENTRY);
}

static unique_ptr<FunctionData> BindDropTable(ClientContext &context, TableFunctionBindInput &input,
                                              vector<LogicalType> &return_types, vector<Identifier> &names) {
	return BindDropEntry(context, input, return_types, names, CatalogType::TABLE_ENTRY);
}

static unique_ptr<FunctionData> BindDropSchema(ClientContext &context, TableFunctionBindInput &input,
                                               vector<LogicalType> &return_types, vector<Identifier> &names) {
	return BindDropEntry(context, input, return_types, names, CatalogType::SCHEMA_ENTRY);
}

static unique_ptr<GlobalTableFunctionState> InitDropView(ClientContext &context, TableFunctionInitInput &input) {
	return make_uniq<DropViewGlobalState>();
}

static void ExecuteDropView(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &state = input.global_state->Cast<DropViewGlobalState>();
	if (state.finished) {
		return;
	}
	auto &bind_data = input.bind_data->Cast<DropViewBindData>();
	auto &catalog = Catalog::GetCatalog(context, bind_data.info.type == CatalogType::SCHEMA_ENTRY
	                                                 ? bind_data.info.GetQualifiedName().Path().front()
	                                                 : bind_data.info.GetQualifiedName().Catalog());
	DropInfo info(bind_data.info);
	bool source_delta_drop =
	    info.type == CatalogType::TABLE_ENTRY &&
	    SqlUtils::IsDelta(info.GetQualifiedName().Name().GetIdentifierName()) &&
	    SqlUtils::TryGetEntry(context, CatalogType::TABLE_ENTRY, info.GetQualifiedName().Catalog().GetIdentifierName(),
	                          info.GetQualifiedName().Schema().GetIdentifierName(),
	                          info.GetQualifiedName().Name().GetIdentifierName());
	vector<reference<TableCatalogEntry>> schema_tables;
	if (info.type == CatalogType::SCHEMA_ENTRY && info.cascade && catalog.IsDuckCatalog()) {
		auto schema = catalog.GetSchema(context, info.GetQualifiedName().Name(), OnEntryNotFound::RETURN_NULL);
		if (schema) {
			schema->Scan(context, CatalogType::TABLE_ENTRY, [&](CatalogEntry &entry) {
				if (entry.type == CatalogType::TABLE_ENTRY) {
					schema_tables.push_back(entry.Cast<TableCatalogEntry>());
				}
			});
		}
	}
	catalog.DropEntry(context, info);
	if (catalog.IsDuckCatalog() && (info.type == CatalogType::TABLE_ENTRY || info.type == CatalogType::SCHEMA_ENTRY)) {
		RefreshMetadata::RemoveSourceDeltaMapping(
		    context, catalog.GetName().GetIdentifierName(),
		    info.type == CatalogType::SCHEMA_ENTRY ? info.GetQualifiedName().Name().GetIdentifierName()
		                                           : info.GetQualifiedName().Schema().GetIdentifierName(),
		    info.GetQualifiedName().Name().GetIdentifierName(), info.type == CatalogType::SCHEMA_ENTRY);
	}
	// Native schema CASCADE drops through CatalogSet, bypassing the local-storage
	// cleanup in DuckSchemaEntry::DropEntry. Discard pending appends only after a
	// successful DROP, or commit would flush them into the removed table allocation.
	// Use the captured entries, not names that a later CREATE can reuse.
	for (auto &table : schema_tables) {
		LocalStorage::Get(context, catalog).DropTable(table.get().GetStorage());
	}
	if (!schema_tables.empty()) {
		OPENIVM_DEBUG_PRINT("[DROP] Discarded local storage for %zu schema tables in %s.%s\n", schema_tables.size(),
		                    catalog.GetName().GetIdentifierName().c_str(),
		                    info.GetQualifiedName().Name().GetIdentifierName().c_str());
	}
	if (info.type == CatalogType::SCHEMA_ENTRY) {
		// Match PhysicalDrop's search-path handling when dropping the current schema.
		auto &current = ClientData::Get(context).catalog_search_path->GetDefault();
		if (StringUtil::CIEquals(catalog.GetName().GetIdentifierName(), current.GetCatalog().GetIdentifierName()) &&
		    StringUtil::CIEquals(info.GetQualifiedName().Name().GetIdentifierName(),
		                         current.GetSchema().GetIdentifierName())) {
			SchemaSetting::SetLocal(context, DEFAULT_SCHEMA);
		}
	}
	if (source_delta_drop) {
		TransactionalMVLockState::Get(context).RecordSourceDeltaDrop(
		    info.GetQualifiedName().Catalog().GetIdentifierName(), info.GetQualifiedName().Schema().GetIdentifierName(),
		    info.GetQualifiedName().Name().GetIdentifierName());
		OPENIVM_DEBUG_PRINT("[DROP] Recorded transaction-local source delta removal %s\n",
		                    SqlUtils::FullName(info.GetQualifiedName().Catalog(), info.GetQualifiedName().Schema(),
		                                       info.GetQualifiedName().Name())
		                        .c_str());
	}
	output.data[0].SetValue(0, Value::BOOLEAN(true));
	output.SetCardinalityUnsafe(1);
	state.finished = true;
}

vector<string> RenderTransactionalStatement(const string &input, const string &metadata_catalog,
                                            const string &metadata_schema) {
	if (IsSearchPathStatement(input)) {
		return {};
	}
	auto statement = QualifyMetadataMutation(input, metadata_catalog, metadata_schema);
	if (StringUtil::StartsWith(statement, OPENIVM_DDL_CREATE_DELTA_FROM_DATA_PREFIX)) {
		CreateDeltaOperation operation;
		if (!ParseCreateDeltaOperation(statement, operation)) {
			throw InternalException("Malformed OpenIVM delta-schema operation");
		}
		return {"SELECT true FROM openivm_create_delta_from_data(" + Value(operation.delta_table).ToSQLString() + ", " +
		        Value(operation.data_table).ToSQLString() + ", " + (operation.replace ? "true" : "false") + ")"};
	}
	try {
		auto parser = Parser::GetBuiltinParser();
		parser.ParseQuery(statement);
		if (parser.statements.size() == 1 && parser.statements[0]->type == StatementType::DROP_STATEMENT) {
			auto &drop = parser.statements[0]->Cast<DropStatement>();
			if (HasDropExecutor(drop.info->type)) {
				return {BuildDropStatement(*drop.info)};
			}
		}
	} catch (std::exception &) {
		// The normal DuckDB parser will produce the authoritative error when the
		// transactional program is executed.
	}
	return {statement};
}

TableFunction CreateDeltaFromDataFunction() {
	TableFunction function("openivm_create_delta_from_data",
	                       {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BOOLEAN}, nullptr);
	function.bind_replace = [](ClientContext &context, TableFunctionBindInput &input) -> unique_ptr<TableRef> {
		auto delta_table = input.inputs[0].ToString();
		auto data_table = input.inputs[1].ToString();
		auto parts = SqlUtils::ParseQualifiedIdentifier(data_table);
		if (parts.empty() || parts.size() > 3) {
			throw InternalException("Invalid OpenIVM delta source '%s'", data_table);
		}
		Identifier catalog(parts.size() == 3 ? parts[0] : string());
		Identifier schema(parts.size() >= 2 ? parts[parts.size() - 2] : string());
		Binder::BindSchemaOrCatalog(context, catalog, schema);
		auto &table = Catalog::GetEntry<TableCatalogEntry>(
		    context, QualifiedName(Identifier(catalog), Identifier(schema), Identifier(parts.back())));
		vector<pair<string, string>> columns;
		for (auto &column : table.GetColumns().Logical()) {
			columns.emplace_back(column.Name(), column.Type().ToString());
		}
		// Bind after the preceding lifecycle step creates the data table, in the
		// caller's transaction. Defaults belong in CREATE: ALTER SET DEFAULT now()
		// cannot be replayed before DuckDB initializes its default database.
		auto ddl = BuildDeltaSchemaDDL(columns, delta_table, data_table,
		                               input.inputs[2].GetValue<bool>() ? OnCreateConflict::REPLACE_ON_CONFLICT
		                                                                : OnCreateConflict::ERROR_ON_CONFLICT);
		auto parser = Parser::GetBuiltinParser();
		parser.ParseQuery(ddl.sql);
		auto binder = Binder::CreateBinder(context, input.binder);
		auto bound = binder->Bind(*parser.statements[0]);
		OPENIVM_DEBUG_PRINT("[LIFECYCLE] Bound delta schema with defaults for %s\n", delta_table.c_str());
		return make_uniq<BoundRefWrapper>(std::move(bound), std::move(binder));
	};
	return function;
}

static void SerializeDropEntry(Serializer &serializer, const optional_ptr<FunctionData> bind_data,
                               const BoundTableFunction &function) {
	// LogicalGet's fallback deserializer calls bind without a Binder. Retain the
	// native binder's resolved target instead of resolving the search path again.
	serializer.WriteProperty(100, "drop_info", &bind_data->Cast<DropViewBindData>().info);
}

static unique_ptr<FunctionData> DeserializeDropEntry(Deserializer &deserializer, BoundTableFunction &function) {
	auto info = deserializer.ReadProperty<unique_ptr<ParseInfo>>(100, "drop_info");
	return make_uniq<DropViewBindData>(info->Cast<DropInfo>());
}

TableFunction DropEntryFunction(CatalogType type) {
	D_ASSERT(HasDropExecutor(type));
	const bool is_table = type == CatalogType::TABLE_ENTRY;
	const bool is_schema = type == CatalogType::SCHEMA_ENTRY;
	TableFunction function(
	    DropExecutorName(type),
	    {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BOOLEAN, LogicalType::BOOLEAN},
	    ExecuteDropView, is_schema ? BindDropSchema : (is_table ? BindDropTable : BindDropView), InitDropView);
	function.serialize = SerializeDropEntry;
	function.deserialize = DeserializeDropEntry;
	return function;
}

string RenderTransactionalDDL(ClientContext &context, const vector<Value> &parameters, const string &metadata_catalog,
                              const string &metadata_schema) {
	string sql;
	idx_t logical_statement_count = 0;
	auto append_statement = [&](const string &statement, bool logical_statement = true) {
		if (statement.empty()) {
			return;
		}
		sql += statement;
		if (statement.back() != ';') {
			sql += ';';
		}
		sql += '\n';
		if (logical_statement) {
			logical_statement_count++;
		}
	};
	bool profile_enabled = SqlUtils::GetBoolSetting(context, "openivm_profile_refresh", false);
	vector<ProfileOperation> profile_rows;
	// The open marker step and the statement count when it opened.
	unique_ptr<pair<ProfileOperation, idx_t>> pending_profile;
	auto finish_profile_marker = [&]() {
		if (!pending_profile) {
			return;
		}
		auto row = std::move(pending_profile->first);
		if (!row.detail.empty()) {
			row.detail += "; ";
		}
		row.detail += "statements=" + to_string(logical_statement_count - pending_profile->second) +
		              "; transactional_program=true; duration_not_measured=true";
		profile_rows.push_back(std::move(row));
		pending_profile.reset();
	};
	for (auto &parameter : parameters) {
		auto statement = parameter.GetValue<string>();
		if (statement.empty() || StringUtil::StartsWith(statement, OPENIVM_DDL_CLEANUP_PREFIX) ||
		    StringUtil::StartsWith(statement, OPENIVM_DDL_PROFILE_TABLE_PREFIX) ||
		    StringUtil::StartsWith(statement, OPENIVM_DDL_COLLATION_PREFIX) ||
		    StringUtil::StartsWith(statement, OPENIVM_DDL_TIMEZONE_PREFIX)) {
			continue;
		}
		ProfileOperation profile_op;
		if (TryParseProfileOperation(statement, profile_op)) {
			if (profile_enabled && profile_op.measured) {
				profile_rows.push_back(std::move(profile_op));
			} else if (profile_enabled) {
				finish_profile_marker();
				pending_profile =
				    make_uniq<pair<ProfileOperation, idx_t>>(std::move(profile_op), logical_statement_count);
			}
			continue;
		}
		auto rendered = RenderTransactionalStatement(statement, metadata_catalog, metadata_schema);
		for (idx_t i = 0; i < rendered.size(); i++) {
			// Delta-schema defaults are part of their CREATE TABLE step.
			append_statement(rendered[i], i == 0);
		}
	}
	if (profile_enabled) {
		finish_profile_marker();
		if (!profile_rows.empty()) {
			auto view_name = profile_rows.front().view_name;
			ProfileOperation total;
			total.view_name = view_name;
			total.step_name = "create_mv_total";
			total.detail = "transactional_program=true; duration_not_measured=true";
			profile_rows.push_back(std::move(total));
			auto now = std::chrono::steady_clock::now().time_since_epoch();
			auto refresh_id = view_name + "_create_tx_" +
			                  to_string(std::chrono::duration_cast<std::chrono::nanoseconds>(now).count());
			// The lifecycle program restores the caller search path before these writes.
			auto profile_table = SqlUtils::FullName(metadata_catalog, metadata_schema, openivm::PROFILE_TABLE);
			OPENIVM_DEBUG_PRINT("[PROFILE] Recording CREATE MV profile in %s\n", profile_table.c_str());
			for (idx_t step_order = 0; step_order < profile_rows.size(); step_order++) {
				auto &row = profile_rows[step_order];
				append_statement("INSERT INTO " + profile_table +
				                     " (refresh_id, view_name, profile_timestamp, step_order, step_name, duration_ms, "
				                     "detail) VALUES ('" +
				                     SqlUtils::EscapeValue(refresh_id) + "', '" + SqlUtils::EscapeValue(row.view_name) +
				                     "', CAST(current_timestamp AS TIMESTAMP), " + to_string(step_order) + ", '" +
				                     SqlUtils::EscapeValue(row.step_name) + "', " + to_string(row.duration_ms) + ", '" +
				                     SqlUtils::EscapeValue(row.detail) + "')",
				                 false);
			}
		}
	}
	append_statement("SELECT true AS \"MATERIALIZED VIEW CREATION\"");
	return sql;
}

ReclassificationState &ReclassificationState::Get(ClientContext &context) {
	return *context.registered_state->GetOrCreate<ReclassificationState>("openivm_reclassification");
}

void ExecuteStagedDDL(ClientContext &context, const vector<Value> &parameters) {
	vector<string> ddl;
	ddl.reserve(parameters.size());
	for (auto &parameter : parameters) {
		ddl.push_back(parameter.GetValue<string>());
	}
	ExecuteDDL(context, ddl);
}

void ConfigureDDLExecutorResult(ParserExtensionPlanResult &result, DDLExecutionMode mode) {
	result.function = TableFunction("openivm_ddl_executor", {}, DDLExecutorExecuteFunction, DDLExecutorBindFunction,
	                                DDLExecutorInitFunction);
	result.function.name =
	    mode == DDLExecutionMode::CALLER_TRANSACTION ? OPENIVM_TRANSACTIONAL_DDL_FUNCTION : OPENIVM_STAGED_DDL_FUNCTION;
	result.requires_valid_transaction = true;
	result.return_type = StatementReturnType::QUERY_RESULT;
}

} // namespace duckdb
