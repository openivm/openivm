#ifndef OPENIVM_LAKE_TRANSACTION_HPP
#define OPENIVM_LAKE_TRANSACTION_HPP

#include "core/metadata_location.hpp"
#include "duckdb.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/parser/parsed_data/create_info.hpp"
#include "duckdb/parser/qualified_name.hpp"

namespace duckdb {

class SQLStatement;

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
	// The transaction of `caller` creates or refreshes a view with its metadata at `location`.
	static void RecordRefresh(ClientContext &caller, const MetadataLocation &location, const string &view_name);
	// Whether the transaction of `caller` did that for one of `views`.
	static bool RefreshedAny(ClientContext &caller, const MetadataLocation &location, const vector<string> &views);

	void QueryBegin(ClientContext &context) override;
	void TransactionBegin(MetaTransaction &transaction, ClientContext &context) override;

private:
	// A table as this transaction leaves it; without `info` the transaction dropped it.
	struct TableImage {
		QualifiedName name;
		unique_ptr<CreateInfo> info;
		unique_ptr<ColumnDataCollection> rows;
	};
	void Capture(ClientContext &context);
	void Restore(ClientContext &context);
	void RequireRecompute(ClientContext &context, const string &commit);

	// The tables that OpenIVM wrote in this transaction, and the views it refreshed.
	vector<QualifiedName> written;
	vector<pair<MetadataLocation, string>> refreshed;
	vector<TableImage> images;
	bool retried = false;
};

} // namespace duckdb

#endif // OPENIVM_LAKE_TRANSACTION_HPP
