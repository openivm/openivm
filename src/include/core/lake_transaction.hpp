#ifndef OPENIVM_LAKE_TRANSACTION_HPP
#define OPENIVM_LAKE_TRANSACTION_HPP

#include "core/metadata_location.hpp"
#include "duckdb.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/parser/parsed_data/create_info.hpp"
#include "duckdb/parser/qualified_name.hpp"

namespace duckdb {

class LogicalOperator;
class SQLStatement;
struct StatementProperties;

// OpenIVM metadata that lives in the DuckDB database in which a DuckLake keeps its own metadata.
//
// DuckLake commits a lake transaction by committing one transaction of a connection of its own to that database.
// OpenIVM writes on that connection, so its metadata commits or rolls back with the lake, and never by itself.
//
// This state is registered on every connection. It acts on those that DuckLake opened for a transaction: it makes them
// findable by the connection that uses the lake, and handles DuckLake's retries. When another lake commit came first,
// DuckLake rolls its metadata back and writes it again over that commit, reusing its data files. It does not know
// OpenIVM's rows, so they are put back here. All handling of concurrent lake commits is in this class.
class LakeTransaction : public ClientContextState {
public:
	static void Register(DatabaseInstance &db);
	// A failed extension load callback can leave the unguarded function registered.
	static void RequireBinders(ClientContext &context);
	// Whether DuckLake opened this connection, for a transaction of its caller.
	static bool IsLakeConnection(ClientContext &context);
	// Settings copied from another connection must not carry its identity.
	static void Identify(ClientContext &context);

	// The database that keeps the metadata of an attached lake, when OpenIVM can keep its own there: a writable
	// DuckDB database. Empty otherwise.
	static string MetadataCatalog(DatabaseInstance &db, const string &lake);
	static bool IsMetadataCatalog(DatabaseInstance &db, const string &catalog);
	// Whether `catalog` is the metadata database of `lake`, so that one transaction commits both.
	static bool KeepsMetadataOf(const string &catalog, const string &lake);
	// Where `caller` reads and writes `catalog`: DuckLake's connection when that is the metadata database of a lake,
	// else `caller` itself. DuckLake keeps the connection for as long as the transaction of `caller` lasts. Without
	// `join`, a lake that the transaction did not use yet stays unused.
	static ClientContext &For(ClientContext &caller, const string &catalog, bool join = true);
	// Runs a generated statement on DuckLake's connection when it writes metadata in a lake, or reads nothing else, and
	// holds it back, without a result, when it writes the SeparateMetadata of `caller`.
	// What such a write reads from other databases comes from `evaluate`, which runs a query in the transaction of
	// `caller`. False when the statement is one for `caller`.
	using Evaluate = std::function<Value(const string &query)>;
	static bool TryExecute(ClientContext &caller, SQLStatement &statement, const Evaluate &evaluate,
	                       unique_ptr<QueryResult> &result);
	// A registry can determine the work of a refresh even when the program only reads it.
	static void RecordRead(ClientContext &caller, ClientContext &lake, const QualifiedName &table);
	// OpenIVM is about to write `table` on `lake`, which For() returned to `caller`.
	static void RecordWrite(ClientContext &caller, ClientContext &lake, const QualifiedName &table);
	// The data steps of CREATE or refresh finished. Later steps may now read their output.
	using OnPublication = std::function<void(ClientContext &, int64_t)>;
	static void RecordRefresh(ClientContext &caller, const MetadataLocation &location, const string &view_name,
	                          OnPublication publish = {});
	// Binding itself can flush inlined deletions. That write survives even if no operator runs.
	static void RecordBindWrite(ClientContext &caller, AttachedDatabase &database);
	// A statement of the user is planned in the transaction of `caller`, by itself or in a hook. This finds what it
	// writes. DuckLake's functions write to a lake without telling DuckDB.
	static void RecordStatement(ClientContext &caller, LogicalOperator &plan, StatementProperties &properties);
	// The plan of that statement after optimization, with the same `properties`. Only execution-time writes can be
	// eliminated by optimization, for instance an import under WHERE false or LIMIT 0.
	static void RecordOptimized(ClientContext &caller, LogicalOperator &plan, const StatementProperties &properties);
	// That statement is planned, and runs with these properties. Once OpenIVM takes part in the transaction, this adds
	// the lakes that DuckLake's functions in it write, so that DuckDB refuses a second database before it runs.
	static void RecordPlanned(ClientContext &caller, StatementProperties &properties);
	// Throws when the query of a view, or a statement that contains it, calls a function that writes to a lake.
	static void RejectWrites(ClientContext &context, LogicalOperator &plan);
	// OpenIVM takes part in the transaction of `caller` from here on. Tells DuckDB which lakes it wrote before.
	static void DeclareWrites(ClientContext &caller);
	// Whether the transaction of `caller` may have changed a source in `lake`, which DuckLake's change feed lacks. When
	// it only refreshed views there, that is a source `source_view` that is one of them, with metadata at `location`.
	static bool MayHaveChanged(ClientContext &caller, const string &lake, const MetadataLocation &location,
	                           const string &source_view);

	void QueryBegin(ClientContext &context) override;
	void StatementBegin(ClientContext &context) override;
	void StatementEnd(ClientContext &context, optional_ptr<ErrorData> error) override;
	void TransactionBegin(MetaTransaction &transaction, ClientContext &context) override;
	void TransactionCommit(MetaTransaction &transaction, ClientContext &context) override;
	bool CanRequestRebind() override;
	RebindQueryInfo OnFinalizePrepare(ClientContext &context, PreparedStatementData &prepared,
	                                  PreparedStatementMode mode) override;

private:
	// A metadata table as one transaction sees it, without rows when the table does not exist.
	struct TableImage {
		// Native catalog version, including changes to defaults, constraints and column names.
		idx_t oid = 0;
		transaction_t timestamp = 0;
		unique_ptr<ColumnDataCollection> rows;
	};
	// Validate the original snapshot on retry. Only a table that OpenIVM actually
	// wrote has an after-image, captured when the caller's statement finished.
	enum class Observation { READ, PENDING, COMPLETE };
	struct MetadataTable {
		QualifiedName name;
		TableImage before;
		TableImage after;
		Observation state = Observation::READ;
		// Only a table created by the transaction needs a definition on retry.
		unique_ptr<CreateInfo> created;
	};
	MetadataTable &Observe(ClientContext &lake, const QualifiedName &table);
	static LakeTransaction &Get(ClientContext &context);
	static TableImage ReadTable(ClientContext &context, const QualifiedName &name);
	void CompleteImages(ClientContext &context);
	void Restore(ClientContext &context);
	void ReadOwnCommit(ClientContext &context);
	void RecordOwnChanges(ClientContext &context, const Value &snapshot, const string &changes);

	// About the transaction of a connection that DuckLake opened: the metadata tables it used and the views it
	// refreshed, in order. Both outlive a failed commit attempt.
	vector<MetadataTable> metadata_tables;
	vector<pair<MetadataLocation, string>> refreshed;
	// About one attempt to commit it: whether the images must be put back first, and whether the metadata has the
	// changes that the attempt commits.
	bool retried = false;
	bool recorded = false;
	// Optional optimization facts about one isolated refresh. Only the successful
	// attempt can identify the snapshot to which they belong.
	OnPublication on_publication;
	int64_t commit_snapshot = -1;

	// About the transaction of a connection that uses lakes: the connections whose images its statement outdated.
	struct StatementLake {
		weak_ptr<ClientContext> connection;
		idx_t refresh_start;
		idx_t metadata_start;
	};
	unordered_map<ClientContext *, StatementLake> written_lakes;
	static LakeTransaction &TouchLake(ClientContext &caller, ClientContext &lake);
	// Whether a statement of the user may have changed the database that the transaction modifies. DuckDB also counts a
	// database as modified by an EXPLAIN of a write, or by the metadata of a refresh.
	bool other_writes = false;
	// DuckDB already tracks the declared targets. Keep the names only for writes we need to register.
	struct Writes {
		bool declared = false;
		set<string> undeclared;

		bool Any() const {
			return declared || !undeclared.empty();
		}
	};
	Writes planned_writes;
	// The properties of that statement until it is optimized.
	optional_ptr<const StatementProperties> planned;
	// The lakes that finished statements wrote without DuckDB knowing.
	set<string> undeclared_writes;
	// Whether OpenIVM takes part in the transaction, so that DuckDB is told of each write.
	bool declares_writes = false;
	// False for a transaction that was already open when OpenIVM was loaded.
	bool seen_from_start = false;
};

} // namespace duckdb

#endif // OPENIVM_LAKE_TRANSACTION_HPP
