#include "duckdb/transaction/meta_transaction.hpp"
#include "core/parser_ddl.hpp"

#include "core/metadata_location.hpp"
#include "core/lake_transaction.hpp"
#include "core/openivm_constants.hpp"
#include "core/openivm_debug.hpp"
#include "core/parser_create_mv_helpers.hpp"
#include "core/published_view.hpp"
#include "core/refresh_locks.hpp"
#include "core/refresh_metadata.hpp"
#include "core/scoped_optimizer_settings.hpp"
#include "core/separate_metadata.hpp"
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

struct CreateDeltaOperation {
	string delta_table;
	string data_table;
};

// False for a malformed payload.
bool ParseCreateDeltaOperation(const string &statement, CreateDeltaOperation &op) {
	auto fields = DecodeDDLFields(statement, OPENIVM_DDL_CREATE_DELTA_FROM_DATA_PREFIX);
	if (fields.size() != 2 || fields[0].empty() || fields[1].empty()) {
		return false;
	}
	op.delta_table = fields[0];
	op.data_table = fields[1];
	return true;
}

static string BuildDeltaSchemaDDL(const vector<pair<string, string>> &source_columns, const string &delta_table,
                                  const string &data_table) {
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
	return "create table if not exists " + delta_table + " (" + StringUtil::Join(columns, ", ") + ")";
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

string BuildCreateDeltaFromDataOperation(const string &delta_table, const string &data_table) {
	return EncodeDDLOperation(OPENIVM_DDL_CREATE_DELTA_FROM_DATA_PREFIX, {delta_table, data_table});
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

static TransactionProgram CompileLifecycle(ClientContext &context, const vector<LifecycleProgram> &programs) {
	TransactionProgram result;
	for (auto &program : programs) {
		if (program.creates_view) {
			MetadataLocator::ConcurrentCommit(context, "concurrent_commit_before_create");
		}
		ProgramStep step;
		step.sql = program.sql;
		step.disabled_optimizers = openivm::REFRESH_DISABLED_OPTIMIZERS;
		step.collation = program.collation;
		step.time_zone = program.time_zone;
		result.steps.push_back(std::move(step));
		if (!program.view_key.empty()) {
			ProgramStep finish;
			finish.expand = [key = program.view_key, location = program.location,
			                 created = program.creates_view](ClientContext &client) {
				LifecycleChanges::Get(client).Add(key);
				if (created) {
					LakeTransaction::RecordRefresh(client, location, key);
				}
				return vector<ProgramStep>();
			};
			result.steps.push_back(std::move(finish));
		}
		if (!program.location.catalog.empty() &&
		    !MetadataLocator::SpansDatabases(program.location, program.view_catalog)) {
			RefreshMetadata::AppendSchemaMove(context, result, program.location);
		}
	}
	result.has_side_effects = true;
	result.describe_error = DuplicateCreateMessage;
	return result;
}

// Ends the transaction that planned the statement, which wrote nothing: open, it can keep another database locked. What
// planning allocated and admitted for the statement stays until the programs published it or failed.
class SuspendedPlanningTransaction {
public:
	explicit SuspendedPlanningTransaction(ClientContext &context)
	    : context(context), mutation_guard(context), locks(TransactionalMVLockState::Get(context)),
	      allocations(locks.TakeSourceDeltaAllocations()), publication_locks(locks.TakeSourcePublicationLocks()) {
		context.transaction.Rollback(nullptr);
	}
	~SuspendedPlanningTransaction() {
		locks.CleanupSourceDeltaAllocations(allocations);
		context.transaction.BeginTransaction();
	}

private:
	ClientContext &context;
	MutationLockGuard mutation_guard;
	TransactionalMVLockState &locks;
	vector<RefreshMetadata::DeltaSource> allocations;
	vector<unique_ptr<SourceAdmissionGuard>> publication_locks;
};

// A dedicated session owns exactly one compiled program. Never accept SQL from
// a table function argument as generated work: it may bind on a lake connection.
struct PendingLifecycle : ClientContextState {
	TransactionProgram program;
};

// Runs each program in a transaction of its own: no single one can write all their databases. A program that stops the
// sequence leaves the earlier ones done, each of them complete.
static void RunInOwnTransactions(ClientContext &context, const vector<LifecycleProgram> &programs) {
	SuspendedPlanningTransaction suspended(context);
	for (auto &program : programs) {
		LifecycleLeaseState::Get(context).Require();
		SessionConnection con(context);
		auto separate =
		    program.separate == SeparateMetadata::Commit::NONE
		        ? nullptr
		        : SeparateMetadata::Attach(*con.context, program.view_catalog, program.view_key, program.separate);
		auto pending = make_shared_ptr<PendingLifecycle>();
		pending->program = CompileLifecycle(*con.context, {program});
		con.context->registered_state->Insert(EXECUTE_LIFECYCLE_FUNCTION, pending);
		SeparateMetadata::Run(con, separate, "FROM system.main." + string(EXECUTE_LIFECYCLE_FUNCTION) + "()");
	}
}

unique_ptr<LogicalOperator> BindLifecycleProgram(Binder &binder, vector<LifecycleProgram> programs,
                                                 bool own_transactions) {
	if (own_transactions && !OwnsTransaction(binder.context)) {
		throw NotImplementedException("This statement cannot run inside an explicit transaction or a refresh hook: it "
		                              "writes to more than one database, which DuckDB cannot do in one transaction, so "
		                              "it would commit on its own. Run it in autocommit mode");
	}
	return BindTransactionProgram(binder, binder.GenerateTableIndex(),
	                              [programs = std::move(programs), own_transactions](ClientContext &context) {
		                              if (own_transactions) {
			                              RunInOwnTransactions(context, programs);
			                              return TransactionProgram();
		                              }
		                              return CompileLifecycle(context, programs);
	                              });
}

TableFunction ExecuteLifecycleFunction() {
	TableFunction function(EXECUTE_LIFECYCLE_FUNCTION, {}, nullptr);
	function.bind_operator = [](ClientContext &context, TableFunctionBindInput &input, TableIndex bind_index,
	                            vector<Identifier> &return_names) -> unique_ptr<LogicalOperator> {
		return_names.emplace_back("Success");
		return BindTransactionProgram(*input.binder, bind_index, [](ClientContext &client) {
			auto pending = client.registered_state->Get<PendingLifecycle>(EXECUTE_LIFECYCLE_FUNCTION);
			if (!pending) {
				throw InvalidInputException("openivm_execute_lifecycle requires a staged lifecycle program");
			}
			client.registered_state->Remove(EXECUTE_LIFECYCLE_FUNCTION);
			if (auto separate = SeparateMetadata::TryGet(client)) {
				separate->Wrap(client, pending->program);
			}
			return std::move(pending->program);
		});
	};
	return function;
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
		        Value(operation.data_table).ToSQLString() + ")"};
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
	TableFunction function("openivm_create_delta_from_data", {LogicalType::VARCHAR, LogicalType::VARCHAR}, nullptr);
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
		auto ddl = BuildDeltaSchemaDDL(columns, delta_table, data_table);
		auto parser = Parser::GetBuiltinParser();
		parser.ParseQuery(ddl);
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
		if (statement.empty() || StringUtil::StartsWith(statement, OPENIVM_DDL_COLLATION_PREFIX) ||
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

// The post-bind hook replaces the plan of this function (BindMaterializedViewLifecycle).
TableFunction TransactionalDDLFunction(shared_ptr<TransactionalDDLInfo> info) {
	TableFunction function(OPENIVM_TRANSACTIONAL_DDL_FUNCTION, {}, nullptr,
	                       [](ClientContext &, TableFunctionBindInput &, vector<LogicalType> &return_types,
	                          vector<Identifier> &names) -> unique_ptr<FunctionData> {
		                       names.emplace_back("MATERIALIZED VIEW CREATION");
		                       return_types.emplace_back(LogicalType::BOOLEAN);
		                       return make_uniq<TableFunctionData>();
	                       });
	function.function_info = std::move(info);
	return function;
}

} // namespace duckdb
