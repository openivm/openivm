#include "core/metadata_rows.hpp"

#include "core/lake_transaction.hpp"
#include "core/metadata_location.hpp"
#include "core/openivm_debug.hpp"
#include "core/refresh_locks.hpp"
#include "core/sql_utils.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/database_manager.hpp"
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
			return;
		}
		consume(rows);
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

// Whether the tables of a catalog are in another system, which only a query can read. The attached database says so:
// a location built from names alone does not know its type. A catalog that is not attached is left to the scan, which
// reports it.
static bool IsRemoteCatalog(ClientContext &context, const string &catalog) {
	auto database = DatabaseManager::Get(context).GetDatabase(Identifier(catalog));
	return database && !database->GetCatalog().IsDuckCatalog();
}

vector<MetadataRows> ReadMetadata(ClientContext &context, const MetadataLocation &location,
                                  const vector<MetadataRead> &reads) {
	vector<MetadataRows> results(reads.size());
	auto name = [&](const MetadataRead &read) {
		return QualifiedName(Identifier(location.catalog), Identifier(location.schema), Identifier(read.table));
	};
	if (IsRemoteCatalog(context, location.catalog)) {
		// A query reads them on a connection of its own, because a statement cannot run inside the transaction of
		// `context`.
		OPENIVM_DEBUG_PRINT("[METADATA] Reading %s with a query\n", reads.empty() ? "" : reads[0].table.c_str());
		HelperConnection con(context);
		if (reads.size() > 1) {
			con.BeginTransaction();
		}
		for (idx_t i = 0; i < reads.size(); i++) {
			results[i] = QueryMetadata(con, name(reads[i]), reads[i]);
		}
		return results;
	}
	SqlUtils::RunInTransaction(context, [&](ClientContext &) {
		auto &reader = LakeTransaction::For(context, location.catalog);
		for (idx_t i = 0; i < reads.size(); i++) {
			// An error stays an error: a query would plan a statement, and could not run in this transaction.
			auto table = name(reads[i]);
			TryScanMetadata(reader, table, reads[i], results[i]);
			if (!results[i].error.HasError() || results[i].error.Type() == ExceptionType::CATALOG) {
				LakeTransaction::RecordRead(context, reader, table);
			}
		}
	});
	return results;
}

MetadataRows ReadMetadata(ClientContext &context, const MetadataLocation &location, const MetadataRead &read) {
	return std::move(ReadMetadata(context, location, vector<MetadataRead> {read})[0]);
}

bool MetadataTableExists(ClientContext &context, const MetadataLocation &location, const string &table) {
	if (IsRemoteCatalog(context, location.catalog)) {
		// Asked on a connection of its own, as ReadMetadata does.
		HelperConnection con(context);
		return bool(con.TableInfo(Identifier(location.catalog), Identifier(location.schema), Identifier(table)));
	}
	bool exists = false;
	try {
		SqlUtils::RunInTransaction(context, [&](ClientContext &) {
			// A lake that the transaction did not use yet stays unused.
			auto entry = SqlUtils::TryGetEntry(LakeTransaction::For(context, location.catalog, false),
			                                   CatalogType::TABLE_ENTRY, location.catalog, location.schema, table);
			exists = entry && entry->type == CatalogType::TABLE_ENTRY;
		});
	} catch (std::exception &) {
		// A location that cannot be reached has no table to read.
	}
	return exists;
}

} // namespace duckdb
