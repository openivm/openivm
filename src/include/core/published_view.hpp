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
void WarnSnapshotHistoryDeletion(ClientContext &context, LogicalOperator &plan);
bool IsSnapshotPublication(ClientContext &context, const string &catalog, const string &schema,
                           const string &view_name);
// Whether that view is pinned to a snapshot because its metadata commits separately from the lake.
bool IsPinnedPublication(ClientContext &context, const string &catalog, const string &schema, const string &view_name);
bool SharesNativePublicationStorage(ClientContext &context, const string &catalog, const string &schema,
                                    const string &view_name);
string BuildSnapshotPublicationSQL(Connection &con, const string &catalog, const string &published,
                                   const string &data_table, const string &query);
string BuildPublishViewSQL(const string &view_name, const string &prefix, const string &query,
                           const vector<string> &columns, const vector<LogicalType> &column_types, bool ducklake,
                           const string &metadata_table, const vector<string> &scope_columns = {},
                           const string &timestamp_sql = "", SqlDialect dialect = SqlDialect::DUCKDB,
                           const string &appended_rows = "", const string &scope_rows = "",
                           const vector<string> &delta_metadata_tables = {}, bool consumers_absent = false,
                           bool direct_native_refresh = false, const RowIdentity &identity = {},
                           const string &previous_rows = "");
// Whether any view consumes the visible delta in catalog.schema.
bool PublishedDeltaHasConsumers(Connection &con, const string &view_name, const string &catalog, const string &schema);
string BuildSharedProjectionDeltaSQL(const string &view_name, const string &prefix, const string &appended_rows,
                                     const vector<string> &publication_columns, const string &metadata_table,
                                     const vector<string> &delta_metadata_tables, const string &net_table,
                                     bool consumers_absent);

} // namespace duckdb
