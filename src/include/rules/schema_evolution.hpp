#pragma once

#include "duckdb.hpp"

namespace duckdb {

struct AlterTableInfo;

// Run immediately before DuckDB alters a tracked source, in the executing transaction.
void AlterSourceDelta(ClientContext &context, AlterTableInfo &alter, const string &catalog, const string &schema,
                      const string &table, const TableCatalogEntry &delta);

} // namespace duckdb
