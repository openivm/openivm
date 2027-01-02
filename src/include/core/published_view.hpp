#pragma once

#include "core/metadata_location.hpp"
#include "core/sql_utils.hpp"
#include "duckdb.hpp"
#include "sql_dialect.hpp"

namespace duckdb {

// The public relation is a stable scan boundary. Its schema contains only user
// columns, independent of the maintenance plan's helper columns and filters.
string PublishedViewName(const string &view_name);
string PublishedSourceViewName(string source_name);
// Older versions `pinned` the view to a lake snapshot, because its data and metadata committed separately.
bool IsSnapshotPublication(ClientContext &context, const string &catalog, const string &schema, const string &view_name,
                           bool *pinned = nullptr);
bool SharesNativePublicationStorage(ClientContext &context, const string &catalog, const string &schema,
                                    const string &view_name);
string BuildPublishViewSQL(const string &view_name, const string &prefix, const string &query,
                           const vector<string> &columns, const vector<LogicalType> &column_types, bool ducklake,
                           const string &metadata_table, const vector<string> &scope_columns,
                           const string &timestamp_sql, SqlDialect dialect = SqlDialect::DUCKDB,
                           const string &appended_rows = "", const string &scope_rows = "",
                           const vector<string> &delta_metadata_tables = {}, bool consumers_absent = false,
                           bool direct_native_refresh = false, const RowIdentity &identity = {},
                           const string &previous_rows = "");
// Whether any view consumes the visible delta in catalog.schema.
bool PublishedDeltaHasConsumers(ClientContext &context, const string &view_name, const string &catalog,
                                const string &schema);
string BuildSharedProjectionDeltaSQL(const string &view_name, const string &prefix, const string &appended_rows,
                                     const vector<string> &publication_columns, const string &metadata_table,
                                     const vector<string> &delta_metadata_tables, const string &net_table,
                                     const string &timestamp_sql, bool consumers_absent, bool net_has_ordinal = false);

} // namespace duckdb
