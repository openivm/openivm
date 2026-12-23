#include "core/metadata_rows.hpp"

#include "core/openivm_debug.hpp"
#include "core/sql_utils.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/transaction/duck_transaction.hpp"

namespace duckdb {

void ScanNativeTable(ClientContext &context, TableCatalogEntry &table, const vector<string> &columns,
                     optional_ptr<TableFilterSet> filters, const std::function<void(DataChunk &)> &consume) {
	vector<StorageIndex> column_ids;
	vector<LogicalType> types;
	for (auto &name : columns) {
		auto &column = table.GetColumn(Identifier(name));
		column_ids.emplace_back(column.StorageOid());
		types.push_back(column.Type());
	}
	auto &transaction = DuckTransaction::Get(context, table.catalog);
	auto &storage = table.GetStorage();
	TableScanState scan;
	storage.InitializeScan(context, transaction, scan, column_ids, filters);
	DataChunk rows;
	rows.Initialize(Allocator::Get(context), types);
	while (true) {
		rows.Reset();
		storage.Scan(transaction, rows, scan);
		if (rows.size() == 0) {
			return;
		}
		consume(rows);
	}
}

// Returns false when the table is not native or lacks a requested column; a query then reads it or explains why not.
static bool TryScanMetadata(ClientContext &context, const MetadataRead &read, MetadataRows &result) {
	EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, QualifiedName(Identifier(INVALID_CATALOG),
	                                                               Identifier(INVALID_SCHEMA), Identifier(read.table)));
	auto entry = Catalog::GetEntry(context, lookup, OnEntryNotFound::RETURN_NULL);
	if (!entry || entry->type != CatalogType::TABLE_ENTRY) {
		return false;
	}
	auto &table = entry->Cast<TableCatalogEntry>();
	if (!table.catalog.IsDuckCatalog()) {
		return false;
	}
	auto scanned = read.columns;
	if (scanned.empty()) {
		for (auto &column : table.GetColumns().Physical()) {
			auto name = column.Name().GetIdentifierName();
			if (!StringUtil::CIEquals(name, read.skipped_column)) {
				scanned.push_back(std::move(name));
			}
		}
	}
	const auto returned = scanned.size();
	TableFilterSet filters;
	for (auto &key : read.keys) {
		filters.PushFilter(ProjectionIndex(scanned.size()),
		                   ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value(key.second)));
		scanned.push_back(key.first);
	}
	for (auto &name : scanned) {
		if (!table.ColumnExists(Identifier(name))) {
			return false;
		}
	}
	result.names.assign(scanned.begin(), scanned.begin() + NumericCast<int64_t>(returned));
	// A filter set must hold at least one filter.
	ScanNativeTable(context, table, scanned, read.keys.empty() ? nullptr : &filters, [&](DataChunk &chunk) {
		for (idx_t row = 0; row < chunk.size(); row++) {
			vector<Value> values;
			for (idx_t column = 0; column < returned; column++) {
				values.push_back(chunk.GetValue(column, row));
			}
			result.rows.push_back(std::move(values));
		}
	});
	return true;
}

static MetadataRows QueryMetadata(Connection &con, const MetadataRead &read) {
	string projection = "*";
	if (!read.columns.empty()) {
		vector<string> columns;
		for (auto &column : read.columns) {
			columns.push_back(SqlUtils::QuoteIdentifier(column));
		}
		projection = StringUtil::Join(columns, ", ");
	} else if (!read.skipped_column.empty()) {
		projection = "COLUMNS(lambda c: c <> " + Value(read.skipped_column).ToSQLString() + ")";
	}
	auto sql = "SELECT " + projection + " FROM " + read.table;
	for (idx_t i = 0; i < read.keys.size(); i++) {
		sql += string(i ? " AND " : " WHERE ") + SqlUtils::QuoteIdentifier(read.keys[i].first) +
		       " COLLATE \"binary\" = " + Value(read.keys[i].second).ToSQLString();
	}
	MetadataRows result;
	auto rows = con.Query(sql);
	if (rows->HasError()) {
		result.error = rows->GetErrorObject();
		return result;
	}
	for (idx_t column = 0; column < rows->ColumnCount(); column++) {
		result.names.push_back(rows->ColumnName(column).GetIdentifierName());
	}
	for (auto &row : rows->Collection().Rows()) {
		vector<Value> values;
		for (idx_t column = 0; column < result.names.size(); column++) {
			values.push_back(row.GetValue(column));
		}
		result.rows.push_back(std::move(values));
	}
	return result;
}

vector<MetadataRows> ReadMetadata(Connection &con, const vector<MetadataRead> &reads) {
	vector<MetadataRows> results(reads.size());
	bool scanned = true;
	con.context->RunFunctionInTransaction([&]() {
		for (idx_t i = 0; i < reads.size() && scanned; i++) {
			scanned = TryScanMetadata(*con.context, reads[i], results[i]);
		}
	});
	if (scanned) {
		return results;
	}
	OPENIVM_DEBUG_PRINT("[METADATA] Reading %s with a query\n", reads[0].table.c_str());
	const bool own_transaction = reads.size() > 1 && con.IsAutoCommit() && !con.HasActiveTransaction();
	if (own_transaction) {
		con.BeginTransaction();
	}
	for (idx_t i = 0; i < reads.size(); i++) {
		results[i] = QueryMetadata(con, reads[i]);
	}
	if (own_transaction) {
		con.Rollback();
	}
	return results;
}

MetadataRows ReadMetadata(Connection &con, const MetadataRead &read) {
	return std::move(ReadMetadata(con, vector<MetadataRead> {read})[0]);
}

} // namespace duckdb
