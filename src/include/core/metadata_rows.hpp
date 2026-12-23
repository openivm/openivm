#ifndef METADATA_ROWS_HPP
#define METADATA_ROWS_HPP

#include "duckdb.hpp"

namespace duckdb {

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

// Scans a native table in the transaction of `context`, including that transaction's own changes.
void ScanNativeTable(ClientContext &context, TableCatalogEntry &table, const vector<string> &columns,
                     optional_ptr<TableFilterSet> filters, const std::function<void(DataChunk &)> &consume);

// Reads metadata tables in one snapshot, each resolved like an unqualified name in a query on `con`. Native tables are
// scanned directly, without planning a statement; tables of a remote metadata catalog are queried.
vector<MetadataRows> ReadMetadata(Connection &con, const vector<MetadataRead> &reads);
MetadataRows ReadMetadata(Connection &con, const MetadataRead &read);

} // namespace duckdb

#endif
