#include "match/view_catalog_index.hpp"

#include "core/metadata_rows.hpp"
#include "core/refresh_metadata.hpp"
#include "core/sql_utils.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/table_filter_set.hpp"

namespace duckdb {
namespace openivm {

// Require one registered dependency and the same physical delta used by write capture.
// Compare against this dependency's cursor in the same snapshot as the publication.
static bool HasCleanSource(ClientContext &context, const MetadataLocation &location, const string &view_name,
                           const string &source) {
	auto deltas = ReadMetadata(context, {DELTA_TABLES_TABLE,
	                                     {"table_name", "catalog_type", "source_catalog", "source_schema",
	                                      "delta_schema", "delta_table_name", "last_update"},
	                                     {{"view_name", view_name}},
	                                     "",
	                                     location});
	if (deltas.error.HasError() || deltas.rows.size() != 1) {
		return false;
	}
	auto &row = deltas.rows.front();
	if (row[0].ToString() != SqlUtils::DeltaName(source) || row[1].ToString() != "duckdb" ||
	    row[2].ToString() != location.catalog || row[3].ToString() != DEFAULT_SCHEMA ||
	    (!row[4].IsNull() && row[4].ToString() != DEFAULT_SCHEMA)) {
		return false;
	}
	auto delta = RefreshMetadata::FindSourceDelta(context, location.catalog, DEFAULT_SCHEMA, source);
	auto name = row[5].IsNull() ? row[0].ToString() : row[5].ToString();
	if (!delta || delta->ParentSchema().name != DEFAULT_SCHEMA || delta->name.GetIdentifierName() != name) {
		return false;
	}
	return RefreshMetadata::NativeDeltaHasNoPendingRows(context, *delta, row[6]);
}

optional<ViewCandidate> ViewCatalogIndex::FindExact(ClientContext &context, const CanonicalPlanResult &key) {
	auto location = RefreshMetadata::ResolveLocalLocation(context, key.source->catalog);
	if (!location) {
		return {};
	}
	auto views = SqlUtils::TryGetTable(context, location->catalog, location->schema, VIEWS_TABLE);
	if (!views || !views->IsDuckTable()) {
		return {};
	}
	const vector<string> columns {"signature_hash", "canonical_plan_blob", "view_name",          "view_sql_name",
	                              "view_catalog",   "view_schema",         "refresh_in_progress"};
	for (auto &column : columns) {
		if (!views->ColumnExists(Identifier(column))) {
			return {};
		}
	}
	if (views->GetColumn("signature_hash").Type() != LogicalType::UBIGINT ||
	    views->GetColumn("canonical_plan_blob").Type() != LogicalType::BLOB ||
	    views->GetColumn("refresh_in_progress").Type() != LogicalType::BOOLEAN) {
		return {};
	}
	// The hash is a storage filter only. Neither a collision nor a NULL key can authorize a rewrite.
	TableFilterSet filters;
	filters.PushFilter(ProjectionIndex(0), ExpressionFilter::CreateComparisonFilter(
	                                           ExpressionType::COMPARE_EQUAL, Value::UBIGINT(key.signature_hash)));
	optional<ViewCandidate> candidate;
	ScanNativeTableUntil(context, *views, columns, &filters, [&](DataChunk &rows) {
		for (idx_t i = 0; i < rows.size(); ++i) {
			auto blob = rows.GetValue(1, i);
			auto busy = rows.GetValue(6, i);
			if (blob.IsNull() || StringValue::Get(blob) != key.canonical_blob || busy.IsNull() ||
			    busy.GetValue<bool>() || rows.GetValue(4, i).ToString() != location->catalog ||
			    rows.GetValue(5, i).ToString() != DEFAULT_SCHEMA || rows.GetValue(2, i).IsNull() ||
			    rows.GetValue(3, i).IsNull()) {
				continue;
			}
			// Another exact publication may have advanced further on this shared delta.
			auto view_name = rows.GetValue(2, i).ToString();
			if (!HasCleanSource(context, *location, view_name, key.source->name.GetIdentifierName())) {
				continue;
			}
			candidate = ViewCandidate {std::move(view_name), rows.GetValue(3, i).ToString()};
			return true;
		}
		return false;
	});
	return candidate;
}

} // namespace openivm
} // namespace duckdb
