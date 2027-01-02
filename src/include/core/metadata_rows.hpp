#ifndef METADATA_ROWS_HPP
#define METADATA_ROWS_HPP

#include "duckdb.hpp"

namespace duckdb {

struct MetadataLocation;
class TableCatalogEntry;
class TableFilterSet;

// A read of one metadata table: rows whose key columns equal the given strings byte for byte.
struct MetadataRead {
	string table;
	// Empty reads every column except `skipped_column`.
	vector<string> columns;
	vector<pair<string, string>> keys;
	string skipped_column = "";
	// Reads the table of this location instead of the one `con` selected.
	optional_ptr<const MetadataLocation> location = nullptr;
};

struct MetadataRows {
	vector<string> names;
	vector<vector<Value>> rows;
	// Set when the table or one of the columns could not be read.
	ErrorData error;
};

vector<string> PhysicalColumnNames(TableCatalogEntry &table, const string &skip = "");
void AppendMetadataKeys(const vector<pair<string, string>> &keys, vector<string> &columns, TableFilterSet &filters);

// Scans a native table in the transaction of `context`, including that transaction's own changes.
void ScanNativeTable(ClientContext &context, TableCatalogEntry &table, const vector<string> &columns,
                     optional_ptr<TableFilterSet> filters, const std::function<void(DataChunk &)> &consume,
                     bool append_row_id = false);
// Same snapshot, but stop as soon as a chunk satisfies the predicate.
bool ScanNativeTableUntil(ClientContext &context, TableCatalogEntry &table, const vector<string> &columns,
                          optional_ptr<TableFilterSet> filters, const std::function<bool(DataChunk &)> &matches,
                          bool append_row_id = false);

// Reads metadata tables in one snapshot. A connection that reads through another transaction
// (RefreshMetadata::ReadThroughTransaction) scans native tables there; any other in its own. Native tables are scanned
// directly, without planning a statement; tables of a remote metadata catalog are queried.
vector<MetadataRows> ReadMetadata(Connection &con, const vector<MetadataRead> &reads);
MetadataRows ReadMetadata(Connection &con, const MetadataRead &read);
// For callers already in a transaction. Requires an explicit native location and never plans SQL.
MetadataRows ReadMetadata(ClientContext &context, const MetadataRead &read);

} // namespace duckdb

#endif
