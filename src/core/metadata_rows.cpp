#include "core/metadata_rows.hpp"

#include "core/lake_transaction.hpp"
#include "core/openivm_debug.hpp"
#include "core/refresh_metadata.hpp"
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

vector<string> PhysicalColumnNames(TableCatalogEntry &table, const string &skip) {
	vector<string> names;
	for (auto &column : table.GetColumns().Physical()) {
		auto &name = column.Name().GetIdentifierName();
		if (!StringUtil::CIEquals(name, skip)) {
			names.push_back(name);
		}
	}
	return names;
}

void AppendMetadataKeys(const vector<pair<string, string>> &keys, vector<string> &columns, TableFilterSet &filters) {
	for (auto &key : keys) {
		filters.PushFilter(ProjectionIndex(columns.size()),
		                   ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value(key.second)));
		columns.push_back(key.first);
	}
}

void ScanNativeTable(ClientContext &context, TableCatalogEntry &table, const vector<string> &columns,
                     optional_ptr<TableFilterSet> filters, const std::function<void(DataChunk &)> &consume,
                     bool append_row_id) {
	ScanNativeTableUntil(
	    context, table, columns, filters,
	    [&](DataChunk &chunk) {
		    consume(chunk);
		    return false;
	    },
	    append_row_id);
}

bool ScanNativeTableUntil(ClientContext &context, TableCatalogEntry &table, const vector<string> &columns,
                          optional_ptr<TableFilterSet> filters, const std::function<bool(DataChunk &)> &matches,
                          bool append_row_id) {
	vector<StorageIndex> column_ids;
	vector<LogicalType> types;
	for (auto &name : columns) {
		auto &column = table.GetColumn(Identifier(name));
		column_ids.emplace_back(column.StorageOid());
		types.push_back(column.Type());
	}
	if (append_row_id) {
		column_ids.emplace_back(COLUMN_IDENTIFIER_ROW_ID);
		types.push_back(LogicalType::ROW_TYPE);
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
			return false;
		}
		if (matches(rows)) {
			return true;
		}
	}
}

// Reserve CATALOG for confirmed absence. ReadRefreshHooks tolerates a missing registry in older metadata,
// but treating a wrong object type or missing column as absence would silently skip a registered hook.
static bool TryScanMetadata(ClientContext &context, const QualifiedName &name, const MetadataRead &read,
                            MetadataRows &result) {
	EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, name);
	auto entry = Catalog::GetEntry(context, lookup, OnEntryNotFound::RETURN_NULL);
	if (entry && (entry->type != CatalogType::TABLE_ENTRY || !entry->ParentCatalog().IsDuckCatalog())) {
		result.error = ErrorData(ExceptionType::BINDER, name.ToString() + " is not a native metadata table");
		return false;
	}
	if (!entry) {
		result.error = ErrorData(ExceptionType::CATALOG, "Table with name " + name.ToString() + " does not exist!");
		return false;
	}
	auto &table = entry->Cast<TableCatalogEntry>();
	result.names = read.columns.empty() ? PhysicalColumnNames(table, read.skipped_column) : read.columns;
	auto scanned = result.names;
	TableFilterSet filters;
	AppendMetadataKeys(read.keys, scanned, filters);
	for (auto &name : scanned) {
		if (!table.ColumnExists(Identifier(name))) {
			result.error = ErrorData(ExceptionType::BINDER,
			                         "Table \"" + read.table + "\" does not have a column named \"" + name + "\"");
			return false;
		}
	}
	// A filter set must hold at least one filter.
	ScanNativeTable(context, table, scanned, read.keys.empty() ? nullptr : &filters, [&](DataChunk &chunk) {
		for (idx_t row = 0; row < chunk.size(); row++) {
			vector<Value> values;
			for (idx_t column = 0; column < result.names.size(); column++) {
				values.push_back(chunk.GetValue(column, row));
			}
			result.rows.push_back(std::move(values));
		}
	});
	return true;
}

MetadataRows ReadMetadata(ClientContext &context, const MetadataRead &read) {
	if (!read.location || !read.location->IsNative()) {
		throw InternalException("A transaction-local metadata read requires a native location");
	}
	QualifiedName name(Identifier(read.location->catalog), Identifier(read.location->schema), Identifier(read.table));
	MetadataRows result;
	TryScanMetadata(context, name, read, result);
	return result;
}

static MetadataRows QueryMetadata(Connection &con, const QualifiedName &name, const MetadataRead &read) {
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
	auto sql = "SELECT " + projection + " FROM " + name.ToString();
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
	auto transaction = RefreshMetadata::TransactionRead(con);
	vector<QualifiedName> names;
	bool native = true;
	for (auto &read : reads) {
		auto location = read.location ? *read.location : RefreshMetadata::CurrentLocation(con);
		native = native && location.IsNative();
		names.emplace_back(Identifier(location.catalog), Identifier(location.schema), Identifier(read.table));
	}
	if (transaction && native) {
		for (idx_t i = 0; i < reads.size(); i++) {
			// An error stays an error: a query on `con` would see the committed table, not this transaction's.
			auto &context = LakeTransaction::For(*transaction, names[i].Catalog().GetIdentifierName());
			TryScanMetadata(context, names[i], reads[i], results[i]);
			if (!results[i].error.HasError() || results[i].error.Type() == ExceptionType::CATALOG) {
				LakeTransaction::RecordRead(*transaction, context, names[i]);
			}
		}
		return results;
	}
	bool scanned = true;
	con.context->RunFunctionInTransaction([&]() {
		for (idx_t i = 0; i < reads.size() && scanned; i++) {
			scanned = TryScanMetadata(*con.context, names[i], reads[i], results[i]);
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
		results[i] = QueryMetadata(con, names[i], reads[i]);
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
