#ifndef OPENIVM_PARSER_DDL_HPP
#define OPENIVM_PARSER_DDL_HPP

#include "core/separate_metadata.hpp"
#include "duckdb.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/parser/parser_extension.hpp"

#include <unordered_set>

namespace duckdb {

struct DropInfo;
class Binder;
class LogicalOperator;

static constexpr const char *OPENIVM_DDL_PROFILE_PREFIX = "openivm_profile:";
static constexpr const char *OPENIVM_DDL_PROFILE_RECORD_PREFIX = "openivm_profile_record:";
// The default_collation a CREATE program was planned under; its executors pin it instead of the live default.
static constexpr const char *OPENIVM_DDL_COLLATION_PREFIX = "openivm_creation_collation:";
// The TimeZone a CREATE program was planned and recorded under; its executors pin it, with the Gregorian calendar.
static constexpr const char *OPENIVM_DDL_TIMEZONE_PREFIX = "openivm_creation_timezone:";
static constexpr const char *OPENIVM_DDL_CREATE_DELTA_FROM_DATA_PREFIX = "openivm_create_delta_from_data:";
static constexpr const char *OPENIVM_TRANSACTIONAL_DDL_FUNCTION = "openivm_transactional_ddl";
static constexpr const char *EXECUTE_LIFECYCLE_FUNCTION = "openivm_execute_lifecycle";

// Retained by the extension statement's table-function plan until post-bind.
struct TransactionalDDLInfo : TableFunctionInfo {
	string view_key;
	string view_catalog;
	string metadata_catalog;
	string metadata_schema;
	SeparateMetadata::Commit separate = SeparateMetadata::Commit::NONE;
};

// The statements of a CREATE, ALTER or DROP that belong in one transaction, and the settings its planning recorded.
struct LifecycleProgram {
	explicit LifecycleProgram(string sql = string(), Value collation = Value(), Value time_zone = Value())
	    : sql(std::move(sql)), collation(std::move(collation)), time_zone(std::move(time_zone)) {
	}

	string sql;
	Value collation;
	Value time_zone;
	// The view, when its metadata is in another database than the rest that the program writes.
	SeparateMetadata::Commit separate = SeparateMetadata::Commit::NONE;
	string view_catalog;
	string view_key;
};

// The keys of the views this transaction created, replaced or dropped. For these the transaction's own metadata is
// current; for any other view the committed metadata is.
class LifecycleChanges : public ClientContextState {
public:
	static LifecycleChanges &Get(ClientContext &context);
	static optional_ptr<LifecycleChanges> TryGet(ClientContext &context);

	void Add(const string &view_key) {
		view_keys.insert(view_key);
	}
	bool Contains(const string &view_key) const {
		return view_keys.count(view_key) != 0;
	}

	void TransactionCommit(MetaTransaction &transaction, ClientContext &context) override {
		view_keys.clear();
	}
	void TransactionRollback(MetaTransaction &transaction, ClientContext &context) override {
		view_keys.clear();
	}

private:
	unordered_set<string> view_keys;
};

TableFunction TransactionalDDLFunction(shared_ptr<TransactionalDDLInfo> info);
string RenderTransactionalDDL(ClientContext &context, const vector<Value> &parameters, const string &metadata_catalog,
                              const string &metadata_schema);
// The caller-transaction SQL for one compiled lifecycle statement (excluding profile
// markers, which RenderTransactionalDDL handles itself).
vector<string> RenderTransactionalStatement(const string &statement, const string &metadata_catalog,
                                            const string &metadata_schema);
// Executor operations carry tab-separated fields, escaped so names may contain tabs.
string EncodeDDLOperation(const char *prefix, const vector<string> &fields);
string BuildCreateDeltaFromDataOperation(const string &delta_table, const string &data_table);
// Whether DROP of this catalog type runs through an OpenIVM drop executor.
bool HasDropExecutor(CatalogType type);
// The executor call for a TABLE, VIEW or SCHEMA drop.
string BuildDropStatement(const DropInfo &drop_info);
// The collation a program's OPENIVM_DDL_COLLATION_PREFIX entry records; NULL when it has none.
Value ProgramCreationCollation(const vector<Value> &parameters);
// The TimeZone a program's OPENIVM_DDL_TIMEZONE_PREFIX entry records; NULL when it has none.
Value ProgramCreationTimeZone(const vector<Value> &parameters);
// Runs the programs in the caller's transaction, or each in a transaction of its own.
unique_ptr<LogicalOperator> BindLifecycleProgram(Binder &binder, vector<LifecycleProgram> programs,
                                                 bool own_transactions);
TableFunction ExecuteLifecycleFunction();
TableFunction DropEntryFunction(CatalogType type);
TableFunction CreateDeltaFromDataFunction();

} // namespace duckdb

#endif // OPENIVM_PARSER_DDL_HPP
