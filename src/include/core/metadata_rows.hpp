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

// Reads metadata tables of `location` in one snapshot. Native tables are scanned in the transaction of `context`,
// including its own changes, without planning a statement. A statement cannot run a query in its own transaction, so
// the tables of a remote metadata catalog are queried on a connection of its own, which reads what is committed.
vector<MetadataRows> ReadMetadata(ClientContext &context, const MetadataLocation &location,
                                  const vector<MetadataRead> &reads);
MetadataRows ReadMetadata(ClientContext &context, const MetadataLocation &location, const MetadataRead &read);
// Whether ReadMetadata would find the table.
bool MetadataTableExists(ClientContext &context, const MetadataLocation &location, const string &table);

} // namespace duckdb

#endif
