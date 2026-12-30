#include "core/lake_transaction.hpp"

#include "core/metadata_rows.hpp"
#include "core/parser_create_mv_helpers.hpp"
#include "core/metadata_writes.hpp"
#include "core/published_view.hpp"
#include "core/openivm_constants.hpp"
#include "core/openivm_debug.hpp"
#include "core/refresh_locks.hpp"
#include "core/separate_metadata.hpp"
#include "core/scoped_optimizer_settings.hpp"
#include "core/sql_utils.hpp"
#include "core/transaction_program.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/connection_manager.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/query_node/delete_query_node.hpp"
#include "duckdb/parser/query_node/insert_query_node.hpp"
#include "duckdb/parser/query_node/merge_query_node.hpp"
#include "duckdb/parser/query_node/update_query_node.hpp"
#include "duckdb/parser/statement/alter_statement.hpp"
#include "duckdb/parser/statement/copy_statement.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/parser/statement/delete_statement.hpp"
#include "duckdb/parser/statement/drop_statement.hpp"
#include "duckdb/parser/statement/explain_statement.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/statement/merge_into_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/statement/update_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/bound_constraint.hpp"
#include "duckdb/planner/extension_callback.hpp"
#include "duckdb/planner/operator/logical_execute.hpp"
#include "duckdb/planner/operator/logical_explain.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/database_size.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/transaction/local_storage.hpp"
#include "duckdb/transaction/meta_transaction.hpp"

namespace duckdb {

namespace {

constexpr const char *STATE = "openivm_lake_transaction";
// DuckLake marks its connections with this state and copies the extension settings of its caller to them.
constexpr const char *DUCKLAKE_CONNECTION_STATE = "ducklake_internal_connection";
constexpr const char *CONNECTION_SETTING = "openivm_connection_id";
constexpr const char *METADATA_PREFIX = "__ducklake_metadata_";
constexpr DatabaseModificationType LAKE_WRITE = DatabaseModificationType::INSERT_DATA |
                                                DatabaseModificationType::UPDATE_DATA |
                                                DatabaseModificationType::DELETE_DATA;

// DuckLake's open metadata connections, by the connection they work for and the database they write.
class LakeConnections : public ObjectCacheEntry {
public:
	static string ObjectType() {
		return "openivm_lake_connections";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		return optional_idx(); // Never evicted.
	}
	atomic<bool> binder_failed {false};

	static LakeConnections &Get(DatabaseInstance &db) {
		return *db.GetObjectCache().GetOrCreate<LakeConnections>(ObjectType());
	}

	void Add(idx_t caller, const string &catalog, ClientContext &lake) {
		lock_guard<mutex> guard(lock);
		for (auto entry = connections.begin(); entry != connections.end();) {
			entry = entry->second.expired() ? connections.erase(entry) : std::next(entry);
		}
		connections[{caller, StringUtil::Lower(catalog)}] = lake.shared_from_this();
	}
	shared_ptr<ClientContext> Find(idx_t caller, const string &catalog) {
		lock_guard<mutex> guard(lock);
		auto entry = connections.find({caller, StringUtil::Lower(catalog)});
		auto lake = entry == connections.end() ? nullptr : entry->second.lock();
		return lake && lake->transaction.HasActiveTransaction() ? lake : nullptr;
	}

private:
	mutex lock;
	map<pair<idx_t, string>, weak_ptr<ClientContext>> connections;
};

// The binder of a function that can already write while it is bound, even for PREPARE, EXPLAIN or an empty result.
// Its wrapper sees the resolved function and its actual argument before that happens. A plan walk is too late.
struct WrappedBinder : TableFunctionInfo {
	explicit WrappedBinder(const TableFunction &function) : bind(function.bind), bind_operator(function.bind_operator) {
	}
	table_function_bind_t bind;
	table_function_bind_operator_t bind_operator;
};

// DuckLake flushes file deletions.
static unique_ptr<LogicalOperator> BindFlush(ClientContext &context, TableFunctionBindInput &input, TableIndex index,
                                             vector<Identifier> &names) {
	if (!input.inputs[0].IsNull()) {
		auto lake = DatabaseManager::Get(context).GetDatabase(context, Identifier(StringValue::Get(input.inputs[0])));
		if (lake && lake->GetCatalog().GetCatalogType() == "ducklake") {
			LakeTransaction::RecordBindWrite(context, *lake);
		}
	}
	return input.info->Cast<WrappedBinder>().bind_operator(context, input, index, names);
}

// Binds its query, which can be such a flush, and runs it on a connection of its own.
static unique_ptr<FunctionData> BindSerializedSQL(ClientContext &context, TableFunctionBindInput &input,
                                                  vector<LogicalType> &types, vector<Identifier> &names) {
	RejectIndependentExecution(context, input.table_function.GetName());
	return input.info->Cast<WrappedBinder>().bind(context, input, types, names);
}

class LakeConnectionCallback : public ExtensionCallback {
public:
	// LOAD ducklake AS x gives the extension and its functions the name x.
	void OnExtensionLoaded(DatabaseInstance &db, const string &name) override {
		try {
			WrapBinder(db, name, "ducklake_flush_inlined_data", nullptr, BindFlush);
			WrapBinder(db, name, "json_execute_serialized_sql", BindSerializedSQL, nullptr);
		} catch (std::exception &) {
			// DuckDB marks the extension loaded before calling us. A later bind
			// must not silently proceed with the original, unguarded function.
			LakeConnections::Get(db).binder_failed = true;
			throw;
		}
	}

	void OnConnectionOpened(ClientContext &context) override {
		context.registered_state->GetOrCreate<LakeTransaction>(STATE);
		LakeTransaction::Identify(context);
	}

private:
	void WrapBinder(DatabaseInstance &db, const string &extension, const string &name, table_function_bind_t bind,
	                table_function_bind_operator_t bind_operator) {
		// Publish a new catalog entry. Bound statements can still reference the original overload.
		lock_guard<mutex> guard(lock);
		auto &catalog = Catalog::GetSystemCatalog(db);
		auto transaction = CatalogTransaction::GetSystemTransaction(db);
		auto &schema = catalog.GetSchema(transaction, Identifier::DefaultSchema());
		auto found = schema.GetEntry(transaction, CatalogType::TABLE_FUNCTION_ENTRY, Identifier(name));
		if (!found || found->extension_name != Identifier(extension)) {
			return;
		}
		auto &entry = found->Cast<TableFunctionCatalogEntry>();
		auto &function = *entry.functions.GetFunctionByOffset(0);
		if (function.bind == bind && function.bind_operator == bind_operator) {
			return;
		}
		if (entry.functions.Size() != 1 || !function.bind != !bind || !function.bind_operator != !bind_operator ||
		    function.function_info) {
			throw NotImplementedException("Unsupported binder of %s", name);
		}
		auto copy = function;
		copy.function_info = make_shared_ptr<WrappedBinder>(function);
		copy.bind = bind;
		copy.bind_operator = bind_operator;
		CreateTableFunctionInfo info(std::move(copy));
		info.extension_name = entry.extension_name;
		info.descriptions = entry.descriptions;
		info.on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
		catalog.CreateFunction(transaction, info);
	}

	mutex lock;
};

optional_ptr<TableCatalogEntry> FindTable(ClientContext &context, const QualifiedName &name) {
	return SqlUtils::TryGetTable(context, name.Catalog().GetIdentifierName(), name.Schema().GetIdentifierName(),
	                             name.Name().GetIdentifierName());
}

} // namespace

LakeTransaction &LakeTransaction::Get(ClientContext &context) {
	return *context.registered_state->GetOrCreate<LakeTransaction>(STATE);
}

void LakeTransaction::Register(DatabaseInstance &db) {
	auto &config = DBConfig::GetConfig(db);
	config.AddExtensionOption(CONNECTION_SETTING, "internal: the connection that DuckLake's own connection works for",
	                          LogicalType::UBIGINT, Value());
	auto callback = make_shared_ptr<LakeConnectionCallback>();
	// The connection that loads OpenIVM is open already.
	for (auto &context : ConnectionManager::Get(db).GetConnectionList()) {
		callback->OnConnectionOpened(*context);
	}
	// Either extension can load first. Register before checking so a concurrent load cannot be missed.
	ExtensionCallback::Register(config, callback);
	for (auto &name : ExtensionManager::Get(db).GetExtensions()) {
		callback->OnExtensionLoaded(db, name);
	}
}

void LakeTransaction::RequireBinders(ClientContext &context) {
	if (LakeConnections::Get(*context.db).binder_failed) {
		throw NotImplementedException("OpenIVM could not install its transaction guards for a loaded extension");
	}
}

bool LakeTransaction::IsLakeConnection(ClientContext &context) {
	return context.registered_state->Get<ClientContextState>(DUCKLAKE_CONNECTION_STATE) != nullptr;
}

void LakeTransaction::Identify(ClientContext &context) {
	ExtensionOption option;
	if (DBConfig::GetConfig(context).TryGetExtensionOption(CONNECTION_SETTING, option)) {
		context.config.user_settings.SetUserSetting(option.setting_index.GetIndex(),
		                                            Value::UBIGINT(context.GetConnectionId()));
	}
}

string LakeTransaction::MetadataCatalog(DatabaseInstance &db, const string &lake) {
	auto &databases = DatabaseManager::Get(db);
	auto database = databases.GetDatabase(Identifier(lake));
	if (!database || database->GetCatalog().GetCatalogType() != "ducklake") {
		return "";
	}
	auto metadata = databases.GetDatabase(Identifier(METADATA_PREFIX + database->GetName().GetIdentifierName()));
	return metadata && metadata->GetCatalog().IsDuckCatalog() ? metadata->GetName().GetIdentifierName() : "";
}

bool LakeTransaction::IsMetadataCatalog(DatabaseInstance &db, const string &catalog) {
	return StringUtil::CIStartsWith(catalog, METADATA_PREFIX) &&
	       !MetadataCatalog(db, catalog.substr(strlen(METADATA_PREFIX))).empty();
}

bool LakeTransaction::KeepsMetadataOf(const string &catalog, const string &lake) {
	return StringUtil::CIEquals(catalog, METADATA_PREFIX + lake);
}

ClientContext &LakeTransaction::For(ClientContext &caller, const string &catalog, bool join) {
	if (IsLakeConnection(caller) || !IsMetadataCatalog(*caller.db, catalog)) {
		return caller;
	}
	auto lake = catalog.substr(strlen(METADATA_PREFIX));
	if (!MetadataLocator::ReadOnlyDatabase(caller, {catalog, lake}).empty()) {
		// Nothing in it changes, so there is no transaction to share.
		return caller;
	}
	auto &connections = LakeConnections::Get(*caller.db);
	auto connection = connections.Find(caller.GetConnectionId(), catalog);
	if (!connection && !join) {
		return caller;
	}
	if (!connection) {
		// DuckLake opens its connection with the first metadata query of a transaction.
		Catalog::GetCatalog(caller, Identifier(lake)).GetDatabaseSize(caller);
		connection = connections.Find(caller.GetConnectionId(), catalog);
	}
	if (!connection) {
		throw NotImplementedException(
		    "OpenIVM cannot join the transaction of DuckLake catalog '%s': either it used the lake before OpenIVM was "
		    "loaded, or this DuckLake version does not identify its metadata connection",
		    lake);
	}
	return *connection;
}

static QualifiedName WrittenObject(const SQLStatement &statement) {
	optional_ptr<const TableRef> table;
	switch (statement.type) {
	case StatementType::INSERT_STATEMENT:
		return statement.Cast<InsertStatement>().node->qualified_name;
	case StatementType::CREATE_STATEMENT:
		return statement.Cast<CreateStatement>().info->GetQualifiedName();
	case StatementType::ALTER_STATEMENT:
		return statement.Cast<AlterStatement>().info->GetQualifiedName();
	case StatementType::DROP_STATEMENT:
		return statement.Cast<DropStatement>().info->GetQualifiedName();
	case StatementType::UPDATE_STATEMENT:
		table = statement.Cast<UpdateStatement>().node->table.get();
		break;
	case StatementType::DELETE_STATEMENT:
		table = statement.Cast<DeleteStatement>().node->table.get();
		break;
	case StatementType::MERGE_INTO_STATEMENT:
		table = statement.Cast<MergeIntoStatement>().node->target.get();
		break;
	case StatementType::COPY_STATEMENT:
		if (statement.Cast<CopyStatement>().info->is_from) {
			return statement.Cast<CopyStatement>().info->GetQualifiedName();
		}
		break;
	default:
		break;
	}
	return table && table->type == TableReferenceType::BASE_TABLE ? table->Cast<BaseTableRef>().GetQualifiedName()
	                                                              : QualifiedName();
}

// Whether a query reads metadata at most: tables of `separate` when set, else of one lake's metadata database. An empty
// `catalog` is set to the latter. Generated statements qualify every table, so a name without a catalog is a CTE.
static bool ReadsOnlyMetadata(SQLStatement &query, string &catalog,
                              optional_ptr<const SeparateMetadata> separate = nullptr) {
	bool other = false;
	SqlUtils::VisitSourceReferences(
	    query,
	    [&](BaseTableRef &table) {
		    auto name = table.GetQualifiedName().Catalog().GetIdentifierName();
		    if (catalog.empty() && StringUtil::CIStartsWith(name, METADATA_PREFIX)) {
			    catalog = name;
		    }
		    other |= !name.empty() &&
		             (separate ? !separate->Contains(table.GetQualifiedName()) : !StringUtil::CIEquals(catalog, name));
	    },
	    &other);
	return !other;
}

static void EvaluateOutsideReads(unique_ptr<ParsedExpression> &expression, string &catalog,
                                 optional_ptr<const SeparateMetadata> separate,
                                 const LakeTransaction::Evaluate &evaluate) {
	if (!expression) {
		return;
	}
	if (expression->GetExpressionClass() == ExpressionClass::SUBQUERY &&
	    !ReadsOnlyMetadata(*expression->Cast<SubqueryExpression>().Subquery(), catalog, separate)) {
		expression = ConstantExpression::FromValue(evaluate("SELECT " + expression->ToString()));
		return;
	}
	ParsedExpressionIterator::EnumerateChildren(*expression, [&](unique_ptr<ParsedExpression> &child) {
		EvaluateOutsideReads(child, catalog, separate, evaluate);
	});
}

bool LakeTransaction::TryExecute(ClientContext &caller, SQLStatement &statement, const Evaluate &evaluate,
                                 unique_ptr<QueryResult> &result) {
	auto target = WrittenObject(statement);
	const bool reads = statement.type == StatementType::SELECT_STATEMENT;
	auto catalog = target.Catalog().GetIdentifierName();
	if (reads && !ReadsOnlyMetadata(statement, catalog)) {
		return false;
	}
	auto separate = SeparateMetadata::TryGet(caller);
	if (separate && !separate->Contains(target)) {
		separate = nullptr;
	}
	auto &lake = For(caller, catalog);
	if (&lake == &caller && !separate) {
		return false;
	}
	auto evaluate_in = [&](unique_ptr<ParsedExpression> &expression) {
		EvaluateOutsideReads(expression, catalog, separate.get(), evaluate);
	};
	switch (statement.type) {
	case StatementType::INSERT_STATEMENT:
		ParsedExpressionIterator::EnumerateQueryNodeChildren(*statement.Cast<InsertStatement>().node, evaluate_in);
		break;
	case StatementType::UPDATE_STATEMENT:
		ParsedExpressionIterator::EnumerateQueryNodeChildren(*statement.Cast<UpdateStatement>().node, evaluate_in);
		break;
	case StatementType::DELETE_STATEMENT:
		ParsedExpressionIterator::EnumerateQueryNodeChildren(*statement.Cast<DeleteStatement>().node, evaluate_in);
		break;
	default:
		break;
	}
	if (separate) {
		separate->Defer(statement.Copy());
		return true;
	}
	// Generated SELECTs and INSERT ... SELECT can depend on other registries
	// just like ReadMetadata. Only track OpenIVM tables, never DuckLake's own.
	SqlUtils::VisitSourceReferences(statement, [&](BaseTableRef &ref) {
		const auto &name = ref.GetQualifiedName();
		auto &tables = MetadataTableNames();
		if (StringUtil::CIEquals(name.Catalog().GetIdentifierName(), catalog) &&
		    std::find(tables.begin(), tables.end(), name.Name().GetIdentifierName()) != tables.end()) {
			RecordRead(caller, lake, name);
		}
	});
	const bool exists = statement.type == StatementType::CREATE_STATEMENT && FindTable(lake, target);
	if (!reads && !exists && !target.Name().empty()) {
		RecordWrite(caller, lake, target);
	}
	result = lake.Query(statement.Copy(), QueryParameters());
	if (result->HasError()) {
		result->ThrowError();
	}
	return true;
}

// A later node needs to see this statement's completed nodes immediately. On a
// recoverable error discard just this statement's evidence, never earlier work.
LakeTransaction &LakeTransaction::TouchLake(ClientContext &caller, ClientContext &lake) {
	auto &state = Get(lake);
	Get(caller).written_lakes.emplace(
	    &lake, StatementLake {lake.shared_from_this(), state.refreshed.size(), state.metadata_tables.size()});
	return state;
}

LakeTransaction::MetadataTable &LakeTransaction::Observe(ClientContext &lake, const QualifiedName &table) {
	for (auto &entry : metadata_tables) {
		if (entry.name == table) {
			return entry;
		}
	}
	metadata_tables.push_back({table, ReadTable(lake, table), {}, Observation::READ, nullptr});
	return metadata_tables.back();
}

void LakeTransaction::RecordRead(ClientContext &caller, ClientContext &lake, const QualifiedName &table) {
	if (&lake != &caller && Get(caller).declares_writes) {
		TouchLake(caller, lake).Observe(lake, table);
	}
}

void LakeTransaction::RecordWrite(ClientContext &caller, ClientContext &lake, const QualifiedName &table) {
	if (&lake == &caller) {
		return;
	}
	TouchLake(caller, lake).Observe(lake, table).state = Observation::PENDING;
	// DuckLake commits this with the lake, so it is a write to the lake. DuckDB refuses one elsewhere, before or after.
	auto name = table.Catalog().GetIdentifierName().substr(strlen(METADATA_PREFIX));
	RegisterProgramWrite(caller, Catalog::GetCatalog(caller, Identifier(name)).GetAttached(), LAKE_WRITE);
}

void LakeTransaction::RecordRefresh(ClientContext &caller, const MetadataLocation &location, const string &view_name,
                                    OnPublication publish) {
	auto &lake = For(caller, location.catalog);
	if (&lake != &caller) {
		auto &state = TouchLake(caller, lake);
		state.refreshed.emplace_back(location, view_name);
		if (caller.transaction.IsAutoCommit() && state.refreshed.size() == 1) {
			state.on_publication = std::move(publish);
		}
	}
}

// The functions of DuckLake that do not change a lake. Any other one counts as a write.
static bool OnlyReadsLake(const string &function) {
	static const unordered_set<string> READERS = {"ducklake_current_snapshot",
	                                              "ducklake_last_committed_snapshot",
	                                              "ducklake_list_files",
	                                              "ducklake_options",
	                                              "ducklake_scan",
	                                              "ducklake_set_commit_message",
	                                              "ducklake_settings",
	                                              "ducklake_snapshots",
	                                              "ducklake_table_changes",
	                                              "ducklake_table_deletions",
	                                              "ducklake_table_info",
	                                              "ducklake_table_insertions"};
	return READERS.count(function);
}

static void FindTableCatalogs(LogicalOperator &op, set<string> &catalogs) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		if (auto table = op.Cast<LogicalGet>().GetTable()) {
			catalogs.insert(table->ParentCatalog().GetName().GetIdentifierName());
		}
	}
	for (auto &child : op.children) {
		FindTableCatalogs(*child, catalogs);
	}
}

// Whether a statement only plans another one.
static bool OnlyPlans(LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_PREPARE:
		return true;
	case LogicalOperatorType::LOGICAL_EXPLAIN:
		return op.Cast<LogicalExplain>().explain_type != ExplainType::EXPLAIN_ANALYZE;
	case LogicalOperatorType::LOGICAL_EXECUTE: {
		auto &statement = op.Cast<LogicalExecute>().prepared->unbound_statement;
		return statement && statement->type == StatementType::EXPLAIN_STATEMENT &&
		       statement->Cast<ExplainStatement>().explain_type != ExplainType::EXPLAIN_ANALYZE;
	}
	default:
		return false;
	}
}

// Include every surviving call that may write a lake, even under a conditional operator.
static void FindUndeclaredWrites(ClientContext &context, LogicalOperator &op, set<string> &lakes) {
	if (OnlyPlans(op)) {
		return;
	}
	if (op.type == LogicalOperatorType::LOGICAL_EXTENSION_OPERATOR &&
	    StringUtil::StartsWith(op.GetName(), "DUCKLAKE_")) {
		// Rewrites the files of the tables it reads.
		FindTableCatalogs(op, lakes);
		return;
	}
	if (op.type == LogicalOperatorType::LOGICAL_GET && !op.Cast<LogicalGet>().parameters.empty()) {
		auto &get = op.Cast<LogicalGet>();
		auto name = StringUtil::Lower(get.function.GetName().GetIdentifierName());
		auto option = get.named_parameters.find(Identifier("dry_run"));
		const bool dry_run = option != get.named_parameters.end() && !option->second.IsNull() &&
		                     option->second.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>();
		if (StringUtil::StartsWith(name, "ducklake_") && !dry_run && !OnlyReadsLake(name)) {
			// Their first argument is the lake.
			auto lake = DatabaseManager::Get(context).GetDatabase(context, Identifier(get.parameters[0].ToString()));
			if (lake && lake->GetCatalog().GetCatalogType() == "ducklake") {
				lakes.insert(lake->GetName().GetIdentifierName());
			}
		}
	}
	for (auto &child : op.children) {
		FindUndeclaredWrites(context, *child, lakes);
	}
}

static set<string> FindUndeclaredWrites(ClientContext &context, LogicalOperator &plan) {
	set<string> lakes;
	FindUndeclaredWrites(context, plan, lakes);
	return lakes;
}

// A bind-time write belongs to the transaction even under PREPARE, EXPLAIN or LIMIT 0. Keep it out of
// planned_writes, which RecordOptimized can prune and StatementBegin resets. DeclareWrites must see it
// even if the first refresh comes in a later statement of this transaction.
void LakeTransaction::RecordBindWrite(ClientContext &caller, AttachedDatabase &database) {
	if (ScopedViewCompilation::IsActive(caller)) {
		throw NotImplementedException("The query of a materialized view cannot flush DuckLake data");
	}
	auto &state = Get(caller);
	state.other_writes = true;
	if (state.declares_writes) {
		RegisterProgramWrite(caller, database, LAKE_WRITE);
	} else {
		// Until OpenIVM joins, leave an ordinary transaction alone. This evidence outlives the plan.
		state.undeclared_writes.insert(database.GetName().GetIdentifierName());
	}
}

void LakeTransaction::RecordStatement(ClientContext &caller, LogicalOperator &plan, StatementProperties &properties) {
	const bool only_plans = OnlyPlans(plan);
	if (only_plans && RunsTransactionProgram(caller)) {
		// DuckDB would count what it explains as written.
		properties.modified_databases.clear();
	}
	// DuckDB plans the statement inside a PREPARE or EXECUTE first, and the statement itself last.
	auto &state = Get(caller);
	state.planned = properties;
	state.planned_writes = {};
	if (only_plans) {
		return;
	}
	for (auto &modified : properties.modified_databases) {
		// Temporary tables are no sources, and can join any transaction.
		if (modified.first != Identifier(TEMP_CATALOG)) {
			state.planned_writes.declared = true;
			break;
		}
	}
	state.planned_writes.undeclared = FindUndeclaredWrites(caller, plan);
}

void LakeTransaction::RecordOptimized(ClientContext &caller, LogicalOperator &plan,
                                      const StatementProperties &properties) {
	auto &state = Get(caller);
	if (state.planned.get() != &properties) {
		return; // Another plan, which OpenIVM or DuckDB made for the statement.
	}
	state.planned = nullptr;
	auto &lakes = state.planned_writes.undeclared;
	if (lakes.empty()) {
		return;
	}
	auto left = FindUndeclaredWrites(caller, plan);
	for (auto lake = lakes.begin(); lake != lakes.end();) {
		lake = left.count(*lake) ? std::next(lake) : lakes.erase(lake);
	}
}

void LakeTransaction::RecordPlanned(ClientContext &caller, StatementProperties &properties) {
	auto &state = Get(caller);
	if (!state.declares_writes) {
		return;
	}
	for (auto &lake : state.planned_writes.undeclared) {
		properties.RegisterDBModify(Catalog::GetCatalog(caller, Identifier(lake)), caller, LAKE_WRITE);
	}
	if (RunsTransactionProgram(caller)) {
		// It runs right away, and the next step of the program can depend on it.
		state.other_writes |= state.planned_writes.Any();
	}
}

bool LakeTransaction::CanRequestRebind() {
	// Never does, but DuckDB calls OnFinalizePrepare only then.
	return declares_writes;
}

RebindQueryInfo LakeTransaction::OnFinalizePrepare(ClientContext &context, PreparedStatementData &prepared,
                                                   PreparedStatementMode mode) {
	RecordPlanned(context, prepared.properties);
	return RebindQueryInfo::DO_NOT_REBIND;
}

void LakeTransaction::RejectWrites(ClientContext &context, LogicalOperator &plan) {
	auto lakes = FindUndeclaredWrites(context, plan);
	if (!lakes.empty()) {
		throw NotImplementedException("The query of a materialized view cannot call a function that writes to a lake, "
		                              "here '%s'",
		                              *lakes.begin());
	}
}

void LakeTransaction::DeclareWrites(ClientContext &caller) {
	RequireBinders(caller);
	auto &state = Get(caller);
	auto &transaction = MetaTransaction::Get(caller);
	if (!state.seen_from_start) {
		for (auto &database : transaction.OpenedTransactions()) {
			if (database.get().GetCatalog().GetCatalogType() == "ducklake") {
				state.undeclared_writes.insert(database.get().GetName().GetIdentifierName());
			}
		}
		state.other_writes = true;
		state.seen_from_start = true;
	}
	state.declares_writes = true;
	for (auto &lake : state.undeclared_writes) {
		transaction.ModifyDatabase(Catalog::GetCatalog(caller, Identifier(lake)).GetAttached(), LAKE_WRITE);
	}
	state.undeclared_writes.clear();
}

bool LakeTransaction::MayHaveChanged(ClientContext &caller, const string &lake, const MetadataLocation &location,
                                     const string &source_view) {
	auto written = MetaTransaction::Get(caller).ModifiedDatabase();
	if (!written || !StringUtil::CIEquals(written->GetName().GetIdentifierName(), lake)) {
		return false;
	}
	auto &refreshed = Get(For(caller, location.catalog)).refreshed;
	return Get(caller).other_writes || std::any_of(refreshed.begin(), refreshed.end(),
	                                               [&](const auto &view) { return view.second == source_view; });
}

void LakeTransaction::TransactionBegin(MetaTransaction &transaction, ClientContext &context) {
	other_writes = declares_writes = false;
	undeclared_writes.clear();
	seen_from_start = true;
	// DuckDB lets a transaction write these two next to one database, and commits the databases in reverse order of
	// their first use. As the first, they commit only after a lake, which can refuse, did.
	transaction.GetTransaction(Catalog::GetSystemCatalog(context).GetAttached());
	transaction.GetTransaction(*ClientData::Get(context).temporary_objects);
	if (!IsLakeConnection(context) || context.transaction.IsAutoCommit()) {
		return;
	}
	Value caller;
	if (context.TryGetCurrentSetting(CONNECTION_SETTING, caller) && !caller.IsNull()) {
		auto id = caller.GetValue<idx_t>();
		auto &path = ClientData::Get(context).catalog_search_path->GetDefault();
		LakeConnections::Get(*context.db).Add(id, path.GetCatalog().GetIdentifierName(), context);
		// It works for the caller, so its locks are the caller's, from its first write on.
		for (auto &connection : ConnectionManager::Get(context).GetConnectionList()) {
			if (connection->GetConnectionId() == id) {
				TransactionalMVLockState::Get(context).SetMutationOwner(
				    TransactionalMVLockState::Get(*connection).GetMutationOwner());
			}
		}
	}
	// DuckLake uses a connection for one lake transaction, so another one repeats a commit that failed.
	retried = !metadata_tables.empty();
	recorded = false;
}

void LakeTransaction::TransactionCommit(MetaTransaction &, ClientContext &context) {
	if (recorded && on_publication && refreshed.size() == 1) {
		// Cache admission is best-effort. The durable commit has already succeeded.
		try {
			on_publication(context, commit_snapshot);
		} catch (const std::exception &ex) {
			OPENIVM_DEBUG_PRINT("[DuckLake] Skipped caching publication: %s\n", ex.what());
		}
		on_publication = {};
	}
}

void LakeTransaction::QueryBegin(ClientContext &context) {
	if (retried) {
		retried = false;
		Restore(context);
	}
}

void LakeTransaction::StatementBegin(ClientContext &context) {
	// Also what the client only planned since the last statement.
	planned_writes = {};
	planned = nullptr;
}

void LakeTransaction::StatementEnd(ClientContext &context, optional_ptr<ErrorData> error) {
	// Also after an error: the transaction can go on, with what the statement wrote until then.
	undeclared_writes.insert(planned_writes.undeclared.begin(), planned_writes.undeclared.end());
	other_writes |= planned_writes.Any();
	planned_writes = {};
	// An autocommit statement commits right after this, and an explicit COMMIT is a later statement. So DuckLake starts
	// to commit when all images are complete.
	for (auto &written : written_lakes) {
		auto lake = written.second.connection.lock();
		if (!lake || !lake->transaction.HasActiveTransaction()) {
			continue;
		}
		auto &state = Get(*lake);
		// Only now do we know all writes by the enclosing statement.
		if (other_writes || (error && error->HasError())) {
			state.on_publication = {};
		}
		if (error && error->HasError()) {
			state.refreshed.resize(written.second.refresh_start);
			state.metadata_tables.resize(written.second.metadata_start);
			continue;
		}
		try {
			state.CompleteImages(*lake);
		} catch (std::exception &ex) {
			// Only a retry needs the images, and it refuses an incomplete one.
			OPENIVM_DEBUG_PRINT("[LAKE] Could not copy a metadata table: %s\n", ex.what());
		}
	}
	written_lakes.clear();
	if (error && error->HasError()) {
		return;
	}
	if (!refreshed.empty() && !recorded && context.transaction.HasActiveTransaction()) {
		ReadOwnCommit(context);
	}
}

// The transaction-local row in ducklake_snapshot_changes identifies this commit attempt. Never infer it from
// DuckLake's SQL text (which can include arbitrary commit messages) or another connection's latest snapshot.
// On retry restore the metadata images and read the new attempt's row. Never run user hooks again for a retry.
void LakeTransaction::ReadOwnCommit(ClientContext &context) {
	auto &path = ClientData::Get(context).catalog_search_path->GetDefault();
	auto &table = SqlUtils::GetTable(context, path.GetCatalog().GetIdentifierName(),
	                                 path.GetSchema().GetIdentifierName(), "ducklake_snapshot_changes");
	vector<StorageIndex> columns;
	const vector<LogicalType> types {LogicalType::BIGINT, LogicalType::VARCHAR};
	for (auto name : {"snapshot_id", "changes_made"}) {
		auto &column = table.GetColumn(Identifier(name));
		if (column.Type() != types[columns.size()]) {
			throw NotImplementedException("OpenIVM does not support this version of DuckLake: %s.%s is a %s",
			                              table.name.GetIdentifierName(), name, column.Type().ToString());
		}
		columns.emplace_back(column.StorageOid());
	}
	auto &storage = table.GetStorage();
	auto &local = DuckTransaction::Get(context, table.catalog).GetLocalStorage();
	const auto added = local.AddedRows(storage);
	if (added == 0) {
		return; // DuckLake is not committing yet.
	}
	if (added != 1) {
		throw NotImplementedException(
		    "OpenIVM does not support this version of DuckLake: a commit adds %llu rows to %s", added,
		    table.name.GetIdentifierName());
	}
	TableScanState scan;
	scan.Initialize(columns, context, nullptr);
	local.InitializeScan(storage, scan.local_state, nullptr);
	DataChunk rows;
	rows.Initialize(Allocator::Get(context), types);
	local.Scan(scan.local_state, columns, rows);
	if (rows.size() != 1 || rows.GetValue(0, 0).IsNull()) {
		throw NotImplementedException("OpenIVM does not support this version of DuckLake: a commit has no id in %s",
		                              table.name.GetIdentifierName());
	}
	auto changes = rows.GetValue(1, 0);
	RecordOwnChanges(context, rows.GetValue(0, 0), changes.IsNull() ? string() : StringValue::Get(changes));
	MetadataLocator::ConcurrentCommit(context, "concurrent_commit_after_own_changes");
	MetadataLocator::FailPoint(context, "after_own_changes");
	commit_snapshot = rows.GetValue(0, 0).GetValue<int64_t>();
	recorded = true;
}

// Reads the ids of the changed tables from DuckLake's list of changes: kind:id for what existed before and
// kind:"schema"."name" for what is new, separated by commas. False when some of it is unknown.
static bool ReadChangedTables(const string &changes, unordered_set<string> &ids) {
	static const unordered_set<string> TABLE_CHANGES = {"inserted_into_table", "deleted_from_table", "inlined_insert",
	                                                    "inlined_delete",      "inline_flush",       "flushed_inlined",
	                                                    "altered_table",       "dropped_table",      "compacted_table",
	                                                    "merge_adjacent",      "rewrite_delete"};
	static const unordered_set<string> OTHER_CHANGES = {
	    "created_schema", "created_table", "created_view", "created_scalar_macro", "created_table_macro",
	    "dropped_schema", "dropped_view",  "altered_view", "dropped_scalar_macro", "dropped_table_macro"};
	for (idx_t start = 0, end; start < changes.size(); start = end + 1) {
		bool quoted = false;
		for (end = start; end < changes.size() && (quoted || changes[end] != ','); end++) {
			quoted ^= changes[end] == '"';
		}
		auto change = changes.substr(start, end - start);
		auto colon = change.find(':');
		auto kind = change.substr(0, colon);
		if (OTHER_CHANGES.count(kind)) {
			continue;
		}
		auto id = colon == string::npos ? string() : change.substr(colon + 1);
		if (!TABLE_CHANGES.count(kind) || id.empty() ||
		    !std::all_of(id.begin(), id.end(), StringUtil::CharacterIsDigit)) {
			return false;
		}
		ids.insert(std::move(id));
	}
	return true;
}

// A view stores the lake snapshot up to which it includes each source. The one it read lacks the changes of its own
// transaction. When such a source is a view that was refreshed before it and not again, the commit is that snapshot:
// only OpenIVM writes views, and it holds the mutation gate. For any other source no snapshot fits, because the commit
// can also hold rows that another commit, or a later statement of this transaction, added after the refresh. So the
// next refresh of the view recomputes it.
void LakeTransaction::RecordOwnChanges(ClientContext &context, const Value &snapshot, const string &changes) {
	unordered_set<string> changed;
	const bool known = ReadChangedTables(changes, changed);
	unordered_map<string, idx_t> last_refresh;
	for (idx_t i = 0; i < refreshed.size(); i++) {
		last_refresh[refreshed[i].second] = i;
	}
	// A lake has one registry.
	auto &location = refreshed[0].first;
	const auto lake = location.catalog.substr(strlen(METADATA_PREFIX));
	vector<pair<string, string>> affected;
	auto &sources = SqlUtils::GetTable(context, location.catalog, location.schema, openivm::DELTA_TABLES_TABLE);
	ScanNativeTable(context, sources, {"view_name", "table_name", "catalog_type", "source_catalog", "source_table_id"},
	                nullptr, [&](DataChunk &rows) {
		                for (idx_t row = 0; row < rows.size(); row++) {
			                auto view_name = rows.GetValue(0, row).ToString();
			                auto source_catalog = rows.GetValue(3, row);
			                auto id = rows.GetValue(4, row);
			                // Table ids of another lake mean nothing here, and this transaction does not write it.
			                if (last_refresh.count(view_name) && rows.GetValue(2, row).ToString() == "ducklake" &&
			                    (source_catalog.IsNull() || StringUtil::CIEquals(source_catalog.ToString(), lake)) &&
			                    (!known || id.IsNull() || changed.count(id.ToString()))) {
				                affected.emplace_back(std::move(view_name), rows.GetValue(1, row).ToString());
			                }
		                }
	                });
	for (auto &source : affected) {
		auto &view_name = source.first;
		auto parent = last_refresh.find(PublishedSourceViewName(source.second));
		if (parent != last_refresh.end() && parent->second < last_refresh.at(view_name)) {
			MetadataUpdate::Source(view_name, source.second).Set("last_snapshot_id", snapshot).Apply(context, location);
			continue;
		}
		OPENIVM_DEBUG_PRINT("[LAKE] %s includes changes of its own transaction\n", view_name.c_str());
		MetadataUpdate::View(view_name).Set("refresh_in_progress", Value::BOOLEAN(true)).Apply(context, location);
	}
}

LakeTransaction::TableImage LakeTransaction::ReadTable(ClientContext &context, const QualifiedName &name) {
	TableImage image;
	if (auto table = FindTable(context, name)) {
		image.oid = table->oid;
		image.timestamp = table->timestamp.load();
		image.rows = make_uniq<ColumnDataCollection>(Allocator::DefaultAllocator(), table->GetTypes());
		ScanNativeTable(context, *table, PhysicalColumnNames(*table), nullptr,
		                [&](DataChunk &rows) { image.rows->Append(rows); });
	}
	return image;
}

void LakeTransaction::CompleteImages(ClientContext &context) {
	for (auto &written : metadata_tables) {
		if (written.state != Observation::PENDING) {
			continue;
		}
		written.after = ReadTable(context, written.name);
		if (!written.after.rows) {
			continue; // A dropped registry cannot be replayed as row changes.
		}
		if (!written.before.rows && !written.created) {
			written.created = FindTable(context, written.name)->GetInfo();
		}
		written.state = Observation::COMPLETE;
	}
}

// A retry must validate everything it read, even rows it did not change. Use typed binary values:
// SQL equality and result-test comparisons can hide differences such as trailing spaces or signed zeros.
using RowCounts = unordered_map<string, idx_t>;

static string RowKey(MemoryStream &stream, DataChunk &rows, idx_t row, idx_t columns) {
	stream.Rewind();
	for (idx_t column = 0; column < columns; column++) {
		BinarySerializer::Serialize(rows.GetValue(column, row), stream);
	}
	return string(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
}

static RowCounts CountRows(MemoryStream &stream, ColumnDataCollection &image) {
	RowCounts counts;
	for (auto &chunk : image.Chunks()) {
		for (idx_t i = 0; i < chunk.size(); i++) {
			counts[RowKey(stream, chunk, i, image.ColumnCount())]++;
		}
	}
	return counts;
}

static bool TakeRow(RowCounts &counts, const string &key) {
	auto it = counts.find(key);
	if (it == counts.end()) {
		return false;
	}
	if (!--it->second) {
		counts.erase(it);
	}
	return true;
}

static void MetadataConflict() {
	throw TransactionException("Another transaction changed the OpenIVM metadata of this lake after this "
	                           "transaction started to read it; run the transaction again");
}

// DuckDB runs no statement in this callback. Use the same native storage operations as normal registry edits.
// Keep the original table, indexes and unchanged rows. A failed check aborts the entire commit attempt.
void LakeTransaction::Restore(ClientContext &context) {
	MemoryStream stream;
	for (auto &written : metadata_tables) {
		auto &before = written.before;
		auto &after = written.after;
		auto entry = FindTable(context, written.name);
		if (written.state == Observation::PENDING) {
			throw TransactionException(
			    "Cannot restore incomplete OpenIVM metadata on a DuckLake retry; retry the transaction");
		}
		if (bool(entry) != bool(before.rows) ||
		    (entry && (entry->oid != before.oid || entry->timestamp.load() != before.timestamp))) {
			MetadataConflict();
		}
		if (!entry && written.state == Observation::READ) {
			continue;
		}
		auto &catalog = Catalog::GetCatalog(context, written.name.Catalog());
		if (!entry) {
			if (TransactionalMVLockState::IsOwnershipRegistry(written.name.Name().GetIdentifierName())) {
				TransactionalMVLockState::Get(context).MarkOwnershipMetadataWrite();
			}
			RegisterProgramWrite(context, catalog.GetAttached(),
			                     DatabaseModificationType::CREATE_CATALOG_ENTRY |
			                         DatabaseModificationType::INSERT_DATA);
			CreateSchemaInfo schema;
			schema.SetQualifiedName(QualifiedName(written.name.Catalog(), written.name.Schema(), Identifier()));
			schema.on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
			catalog.CreateSchema(context, schema);
			catalog.CreateTable(context, unique_ptr_cast<CreateInfo, CreateTableInfo>(written.created->Copy()));
			auto &table = FindTable(context, written.name)->Cast<DuckTableEntry>();
			auto constraints = Binder::CreateBinder(context)->BindConstraints(table);
			table.GetStorage().LocalAppend(table, context, *after.rows, constraints, nullptr);
			continue;
		}
		auto &table = entry->Cast<DuckTableEntry>();
		auto expected = CountRows(stream, *before.rows);
		auto columns = before.rows->ColumnCount();
		auto validate = [&](DataChunk &rows, idx_t row) {
			auto key = RowKey(stream, rows, row, columns);
			if (!TakeRow(expected, key)) {
				MetadataConflict();
			}
			return key;
		};
		RowCounts pending;
		if (written.state == Observation::READ) {
			// Compare directly against the new snapshot, without copying it.
			ScanNativeTable(context, table, PhysicalColumnNames(table), nullptr, [&](DataChunk &rows) {
				for (idx_t row = 0; row < rows.size(); row++) {
					validate(rows, row);
				}
			});
		} else {
			if (before.oid != after.oid || before.timestamp != after.timestamp ||
			    table.GetColumns().LogicalColumnCount() != table.GetColumns().PhysicalColumnCount() ||
			    std::any_of(table.GetConstraints().begin(), table.GetConstraints().end(),
			                [](const unique_ptr<Constraint> &c) { return c->type == ConstraintType::FOREIGN_KEY; })) {
				throw TransactionException(
				    "Cannot restore OpenIVM metadata with schema changes or dependent columns on a "
				    "DuckLake retry; retry the transaction");
			}
			pending = CountRows(stream, *after.rows);
			DeleteRegistryRows(context, table,
			                   [&](DataChunk &rows, idx_t row) { return !TakeRow(pending, validate(rows, row)); });
		}
		if (!expected.empty()) {
			MetadataConflict();
		}
		if (pending.empty()) {
			continue;
		}
		RegisterProgramWrite(context, catalog.GetAttached(), DatabaseModificationType::INSERT_DATA);
		auto constraints = Binder::CreateBinder(context)->BindConstraints(table);
		for (auto &chunk : after.rows->Chunks()) {
			SelectionVector selection(chunk.size());
			idx_t count = 0;
			for (idx_t i = 0; i < chunk.size(); i++) {
				if (TakeRow(pending, RowKey(stream, chunk, i, columns))) {
					selection.set_index(count++, i);
				}
			}
			if (count) {
				chunk.Slice(selection, count);
				table.GetStorage().LocalAppend(table, context, chunk, constraints);
			}
		}
	}
	OPENIVM_DEBUG_PRINT("[LAKE] Restored %zu metadata tables after a concurrent lake commit\n", metadata_tables.size());
}

} // namespace duckdb
