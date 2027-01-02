#ifndef OPENIVM_DELTA_HELPERS_HPP
#define OPENIVM_DELTA_HELPERS_HPP

#include "core/refresh_metadata.hpp"
#include "delta/delta_plan_fragment.hpp"
#include "duckdb.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

namespace duckdb {

class Optimizer;

// One source's delta metadata for the view being compiled, read once per compile.
struct DeltaSourceState {
	bool watermark_loaded = false;
	string watermark_error; // set when the metadata query failed
	Value last_update;      // NULL when no watermark is recorded
	string delta_key;       // the delta's metadata table_name
	optional_ptr<TableCatalogEntry> delta_entry;
	bool has_last_snapshot = false; // DuckLake: last applied snapshot
	int64_t last_snapshot = -1;
	int64_t insert_only_through = -1; // Verified append bound for projection rows or LEFT JOIN keys.
};

// Per-compile memo keyed by source table, so join terms do not re-read metadata for every term and leaf.
using DeltaSourceCache = unordered_map<const TableCatalogEntry *, DeltaSourceState>;

// The view's last_update watermark (and delta key) for source, memoized in cache.
DeltaSourceState &LoadDeltaWatermark(RefreshMetadata &metadata, const string &view_name, TableCatalogEntry &source,
                                     DeltaSourceCache &cache);

// The DuckLake snapshot `view_name` last applied from `table`, memoized in state.
int64_t LoadDuckLakeLastSnapshot(RefreshMetadata &metadata, const string &view_name, TableCatalogEntry &table,
                                 DeltaSourceState &state);

// An empty relation of `types`, whose last column is the multiplicity.
//! Replaces with TRUE each predicate under `op` that reads the NULL-padded side of an outer join below it. A delta
//! row such a predicate rejects can still change which rows of its scope key the view holds, so a scope-key delta
//! must keep it.
void RelaxNullPaddedFilters(LogicalOperator &op);

DeltaPlanFragment EmptyDeltaResult(Binder &binder, const vector<LogicalType> &types);

// A projection of input's columns (types already resolved) plus a constant INTEGER multiplicity, under a fresh index.
unique_ptr<LogicalOperator> AppendConstantMultiplicity(Binder &binder, unique_ptr<LogicalOperator> input,
                                                       int32_t weight);

// A grouping key that separates values SQL equality merges but projections can observe (signed zeros, collated
// strings, interval components, nested floats), or nullptr when equality is already identity.
unique_ptr<Expression> MakeValueIdentityExpression(ClientContext &context, Optimizer &optimizer,
                                                   unique_ptr<Expression> value);

// Consolidate a signed relation (multiplicity last) to one row per distinct tuple, by value identity, with its net
// non-zero weight, projected under output_table_index with the INTEGER weight last.
DeltaPlanFragment CompactDeltaNode(ClientContext &context, Binder &binder, unique_ptr<LogicalOperator> delta_node,
                                   TableIndex output_table_index, ColumnBinding mul_binding);

// `weight <comparison> 0` over a multiplicity column, e.g. to tell zero-weight marker rows from weighted rows.
unique_ptr<Expression> CompareWeightToZero(ExpressionType comparison, const LogicalType &mul_type,
                                           ColumnBinding mul_binding);

// Restore the SQL arguments that DuckLake plan serialization omits.
void PopulateDuckLakeChangeScanParameters(LogicalGet &get);

DeltaPlanFragment CreateDeltaGetNode(ClientContext &context, RefreshMetadata &metadata, Binder &binder,
                                     LogicalGet *old_get, const string &view_name, DeltaSourceCache *cache = nullptr,
                                     bool honor_source_projection = false);

} // namespace duckdb

#endif // OPENIVM_DELTA_HELPERS_HPP
