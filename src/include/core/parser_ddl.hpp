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
static constexpr const char *OPENIVM_DDL_CREATE_DELTA_FROM_DATA_PREFIX = "openivm_create_delta_from_data:";
static constexpr const char *OPENIVM_TRANSACTIONAL_DDL_FUNCTION = "openivm_transactional_ddl";
static constexpr const char *EXECUTE_LIFECYCLE_FUNCTION = "openivm_execute_lifecycle";

// The statements of a CREATE, ALTER or DROP that belong in one transaction, and the settings its planning recorded.
struct LifecycleProgram {
	explicit LifecycleProgram(string sql = string()) : sql(std::move(sql)) {
	}

	string sql;
	Value collation;
	Value time_zone;
	// Only CREATE populates a view and can advance its source watermarks.
	MetadataLocation location;
	bool creates_view = false;
	SeparateMetadata::Commit separate = SeparateMetadata::Commit::NONE;
	string view_catalog;
	string view_key;
};

// Retained until post-bind. Each execution gets its own copy with the rendered SQL.
struct TransactionalDDLInfo : TableFunctionInfo {
	LifecycleProgram program;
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
vector<string> RenderTransactionalStatement(const string &statement);
// Executor operations carry tab-separated fields, escaped so names may contain tabs.
string EncodeDDLOperation(const char *prefix, const vector<string> &fields);
string BuildCreateDeltaFromDataOperation(const string &delta_table, const string &data_table);
// Whether DROP of this catalog type runs through an OpenIVM drop executor.
bool HasDropExecutor(CatalogType type);
// The executor call for a TABLE, VIEW or SCHEMA drop.
string BuildDropStatement(const DropInfo &drop_info);
// Runs the programs in the caller's transaction, or each in a transaction of its own.
unique_ptr<LogicalOperator> BindLifecycleProgram(Binder &binder, vector<LifecycleProgram> programs,
                                                 bool own_transactions);
TableFunction ExecuteLifecycleFunction();
TableFunction DropEntryFunction(CatalogType type);
TableFunction CreateDeltaFromDataFunction();

} // namespace duckdb

#endif // OPENIVM_PARSER_DDL_HPP
