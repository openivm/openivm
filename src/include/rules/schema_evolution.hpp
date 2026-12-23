#pragma once

#include "duckdb.hpp"

namespace duckdb {

// The display name of a materialized view that reads this source column, or "".
string FirstMVReferencingColumn(ClientContext &context, const string &source_catalog, const string &source_schema,
                                const string &table_name, const string &col_name);
// Rewrites the metadata of the views over this source, in the caller's transaction where DuckDB allows it.
void RenameColumnInDependentViews(ClientContext &context, const string &source_catalog, const string &source_schema,
                                  const string &table_name, const string &old_name, const string &new_name);

} // namespace duckdb
