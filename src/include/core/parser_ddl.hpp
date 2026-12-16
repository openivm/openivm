#ifndef OPENIVM_PARSER_DDL_HPP
#define OPENIVM_PARSER_DDL_HPP

#include "duckdb.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/parser/parser_extension.hpp"

#include <unordered_set>

namespace duckdb {

struct DropInfo;
struct CompiledProgram;
class Binder;
class LogicalOperator;
class ScalarFunction;

static constexpr const char *OPENIVM_DDL_CLEANUP_PREFIX = "openivm_cleanup:";
static constexpr const char *OPENIVM_DDL_PROFILE_PREFIX = "openivm_profile:";
static constexpr const char *OPENIVM_DDL_PROFILE_RECORD_PREFIX = "openivm_profile_record:";
static constexpr const char *OPENIVM_DDL_PROFILE_TABLE_PREFIX = "openivm_profile_table:";
// The default_collation a CREATE program was planned under; its executors pin it instead of the live default.
static constexpr const char *OPENIVM_DDL_COLLATION_PREFIX = "openivm_creation_collation:";
// The Calendar a CREATE with a constant-zone timezone() was planned under (#383); the caller-transaction program pins
// it over every step, so the zone guard and the population query read the same value.
static constexpr const char *OPENIVM_DDL_CALENDAR_PREFIX = "openivm_creation_calendar:";
static constexpr const char *OPENIVM_DDL_CREATE_DELTA_FROM_DATA_PREFIX = "openivm_create_delta_from_data:";
static constexpr const char *OPENIVM_DDL_SNAPSHOT_PUBLICATION_PREFIX = "openivm_snapshot_publication:";
static constexpr const char *OPENIVM_DDL_RECLASSIFICATION_PUBLISH = "openivm_reclassification_publish";
// One statement of a staged program to archive, as compiled. Executor operations
// above are archived as the SQL they executed.
static constexpr const char *OPENIVM_DDL_ARCHIVE_STATEMENT_PREFIX = "openivm_archive_statement:";
// Archives the preceding archive statements; the payload describes the program.
static constexpr const char *OPENIVM_DDL_ARCHIVE_WRITE_PREFIX = "openivm_archive_write:";
static constexpr const char *OPENIVM_TRANSACTIONAL_DDL_FUNCTION = "openivm_transactional_ddl";
static constexpr const char *OPENIVM_STAGED_DDL_FUNCTION = "openivm_staged_ddl";
static constexpr const char *OPENIVM_RECORD_SOURCE_WATERMARK_FUNCTION = "openivm_record_source_watermark";

// Retained by the extension statement's table-function plan until post-bind.
struct TransactionalDDLInfo : TableFunctionInfo {
	string view_key;
	string metadata_catalog;
	string metadata_schema;
};

enum class DDLExecutionMode : uint8_t { CALLER_TRANSACTION, STAGED_CROSS_CATALOG };

struct ReclassificationState : ClientContextState {
	static ReclassificationState &Get(ClientContext &context);
	bool publication_started = false;
};

// Where the DDL executor writes a staged program's compiled-SQL archive.
enum class DDLArchiveMode : uint8_t {
	// In the executor's open metadata transaction, which commits with the program.
	CURRENT_TRANSACTION,
	// In a dedicated metadata transaction; a failure runs the program's cleanup.
	OWN_TRANSACTION,
	// In a dedicated metadata transaction after the program's effects committed and no
	// cleanup applies; a failure is reported as committed but not archived.
	AFTER_COMMIT
};

// Native lifecycle statements are rendered into a caller-transaction SQL
// program. Helper connections cannot observe that program's uncommitted
// metadata, so retain the metadata operations on the caller context and replay
// them into temporary shadow tables when a later lifecycle/refresh statement
// in the same transaction needs to compile.
class TransactionalMVMetadataState : public ClientContextState {
public:
	explicit TransactionalMVMetadataState(ClientContext &context);
	static TransactionalMVMetadataState &Get(ClientContext &context);
	static optional_ptr<TransactionalMVMetadataState> TryGet(ClientContext &context);

	void Register(ClientContext &context, const vector<Value> &parameters, const string &view_name,
	              const string &metadata_catalog, const string &metadata_schema);
	void RegisterSQL(const string &sql, const string &view_name);
	void IncludeView(const string &view_name);
	void RegisterViewDrop(const string &view_name);
	bool HasPendingViewDrop(const string &view_name) const;
	void Apply(Connection &connection) const;
	// Include locations created in this transaction, which durable discovery cannot see.
	vector<pair<string, string>> MetadataLocations() const;

	void TransactionCommit(MetaTransaction &transaction, ClientContext &context) override;
	void TransactionRollback(MetaTransaction &transaction, ClientContext &context) override;

private:
	void Clear();

	ClientContext &owner;
	vector<string> statements;
	unordered_set<string> view_names;
	unordered_set<string> dropped_views;
};

void ConfigureDDLExecutorResult(ParserExtensionPlanResult &result,
                                DDLExecutionMode mode = DDLExecutionMode::STAGED_CROSS_CATALOG);
string RenderTransactionalDDL(ClientContext &context, const vector<Value> &parameters, const string &metadata_catalog,
                              const string &metadata_schema);
// The caller-transaction SQL for one compiled lifecycle statement (excluding profile
// and cleanup markers, which RenderTransactionalDDL handles itself).
vector<string> RenderTransactionalStatement(const string &statement, const string &metadata_catalog,
                                            const string &metadata_schema);
void ExecuteStagedDDL(ClientContext &context, const vector<Value> &parameters);
// Executor operations carry tab-separated fields, escaped so names may contain tabs.
string EncodeDDLOperation(const char *prefix, const vector<string> &fields);
string BuildCreateDeltaFromDataOperation(const string &delta_table, const string &data_table, bool replace);
// Executor operations that archive `program` as committed in the metadata catalog/schema.
vector<string> BuildArchiveProgramOperation(const CompiledProgram &program, DDLArchiveMode mode,
                                            const string &metadata_catalog, const string &metadata_schema);
string BuildSourceWatermarkUpdate(const string &metadata_table, const string &view_name, const string &source_name,
                                  const string &watermark, const string &refresh_timestamp, bool record);
ScalarFunction SourceWatermarkFunction();
// Whether DROP of this catalog type runs through an OpenIVM drop executor.
bool HasDropExecutor(CatalogType type);
// The executor call for a TABLE, VIEW or SCHEMA drop.
string BuildDropStatement(const DropInfo &drop_info);
// The collation a program's OPENIVM_DDL_COLLATION_PREFIX entry records; NULL when it has none.
Value ProgramCreationCollation(const vector<Value> &parameters);
// The Calendar a program's OPENIVM_DDL_CALENDAR_PREFIX entry records; NULL when it has none.
Value ProgramCreationCalendar(const vector<Value> &parameters);
unique_ptr<LogicalOperator> BindLifecycleProgram(ClientContext &context, Binder &binder, const string &program,
                                                 const Value &creation_collation = Value(),
                                                 const Value &creation_calendar = Value());
unique_ptr<LogicalOperator> BindLifecycleProgram(ClientContext &context, Binder &binder, TableIndex bind_index,
                                                 const string &program, bool staged);
TableFunction DropEntryFunction(CatalogType type);
TableFunction CreateDeltaFromDataFunction();

} // namespace duckdb

#endif // OPENIVM_PARSER_DDL_HPP
