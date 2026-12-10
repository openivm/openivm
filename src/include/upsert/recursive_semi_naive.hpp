#pragma once

#include "duckdb.hpp"
#include "upsert/refresh_compiler.hpp"

namespace duckdb {

//! True when `sql` is `WITH RECURSIVE c AS (base UNION step) SELECT * FROM c` where the step reads `c` once,
//! base and step are inner joins of tables with filters and projections only (no aggregates, windows,
//! subqueries, DISTINCT, ORDER BY or LIMIT), so the closure grows monotonically with its inputs.
bool IsSemiNaiveRecursiveView(ClientContext &context, const string &sql);

//! The INSERT that adds to `data_table` every fact derived from rows inserted into the sources since the
//! last refresh (semi-naive evaluation). `specs` must name every source the query reads; `columns` are
//! the data table's columns and `types` their types, which every new fact is cast to before it is compared
//! with the stored closure. Returns an empty string when the query or sources are out of scope.
string BuildRecursiveSemiNaiveInsertSQL(const string &view_query_sql, const vector<GroupRecomputeDeltaSpec> &specs,
                                        const string &data_table, const vector<string> &columns,
                                        const vector<LogicalType> &types);

} // namespace duckdb
