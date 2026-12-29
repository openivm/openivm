#include "core/metadata_writes.hpp"

#include "core/lake_transaction.hpp"
#include "core/metadata_location.hpp"
#include "core/openivm_constants.hpp"
#include "core/openivm_debug.hpp"
#include "core/refresh_metadata.hpp"
#include "core/refresh_locks.hpp"
#include "duckdb/storage/table/append_state.hpp"
#include "duckdb/storage/table/delete_state.hpp"
#include "duckdb/transaction/local_storage.hpp"
#include "core/transaction_program.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/planner/bound_constraint.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/storage/table/update_state.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/common/enums/database_modification_type.hpp"

namespace duckdb {

MetadataValue MetadataValue::Expression(string sql) {
	D_ASSERT(!sql.empty());
	MetadataValue result((Value()));
	result.expression = std::move(sql);
	return result;
}

MetadataValue MetadataValue::OptionalText(const string &text) {
	return text.empty() ? Value() : Value(text);
}

string MetadataValue::ToSQL(SqlDialect dialect) const {
	if (!IsConstant()) {
		return expression;
	}
	return !constant.IsNull() && constant.type().id() == LogicalTypeId::VARCHAR
	           ? DialectQuoteString(StringValue::Get(constant), dialect)
	           : constant.ToSQLString();
}

static string KeysSQL(const MetadataKeys &keys, SqlDialect dialect) {
	D_ASSERT(!keys.empty());
	return StringUtil::Join(keys, keys.size(), " AND ", [&](const pair<string, string> &key) {
		return RefreshMetadata::ViewKeyPredicate(key.second, key.first, dialect);
	});
}

MetadataUpdate MetadataUpdate::View(const string &view_name) {
	return {openivm::VIEWS_TABLE, {{"view_name", view_name}}};
}

MetadataUpdate MetadataUpdate::Source(const string &view_name, const string &source_name) {
	return {openivm::DELTA_TABLES_TABLE, {{"view_name", view_name}, {"table_name", source_name}}};
}

MetadataUpdate &MetadataUpdate::Set(string column, MetadataValue value) {
	assignments.emplace_back(std::move(column), std::move(value));
	return *this;
}

string MetadataUpdate::ToSQL(const string &target, SqlDialect dialect) const {
	D_ASSERT(!assignments.empty());
	return "UPDATE " + target + " SET " +
	       StringUtil::Join(assignments, assignments.size(), ", ",
	                        [&](const pair<string, MetadataValue> &assignment) {
		                        return assignment.first + " = " + assignment.second.ToSQL(dialect);
	                        }) +
	       " WHERE " + KeysSQL(keys, dialect);
}

string MetadataUpdate::ToSQL(const MetadataLocation &location) const {
	return ToSQL(location.Table(table));
}

void MetadataUpdate::Apply(ClientContext &caller, const MetadataLocation &location) const {
	auto &context = LakeTransaction::For(caller, location.catalog);
	D_ASSERT(location.IsNative());
	auto &entry = SqlUtils::GetTable(context, location.catalog, location.schema, table);
	LakeTransaction::RecordWrite(caller, context,
	                             QualifiedName(entry.catalog.GetName(), entry.schema.name, entry.name));
	auto &storage = entry.GetStorage();
	auto &transaction = DuckTransaction::Get(context, entry.catalog);
	vector<StorageIndex> scanned;
	vector<LogicalType> scanned_types;
	TableFilterSet filters;
	for (auto &key : keys) {
		auto &column = entry.GetColumn(Identifier(key.first));
		filters.PushFilter(ProjectionIndex(scanned.size()),
		                   ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL, Value(key.second)));
		scanned.emplace_back(column.StorageOid());
		scanned_types.push_back(column.Type());
	}
	scanned.emplace_back(COLUMN_IDENTIFIER_ROW_ID);
	scanned_types.push_back(LogicalType::ROW_TYPE);
	TableScanState scan;
	storage.InitializeScan(context, transaction, scan, scanned, &filters);
	DataChunk row;
	row.Initialize(Allocator::Get(context), scanned_types);
	storage.Scan(transaction, row, scan);
	if (row.size() != 1) {
		throw CatalogException("Cannot update %s: expected one row for '%s', found %llu", location.Table(table),
		                       keys[0].second, row.size());
	}

	vector<PhysicalIndex> columns;
	vector<LogicalType> types;
	vector<Value> constants;
	for (auto &assignment : assignments) {
		auto &column = entry.GetColumn(Identifier(assignment.first));
		D_ASSERT(assignment.second.IsConstant());
		columns.push_back(column.Physical());
		types.push_back(column.Type());
		constants.push_back(assignment.second.constant.DefaultCastAs(column.Type()));
	}
	DataChunk values;
	values.Initialize(Allocator::Get(context), types);
	values.SetCardinalityUnsafe(1);
	for (idx_t column = 0; column < constants.size(); column++) {
		values.data[column].SetValue(0, constants[column]);
	}
	Vector row_ids(LogicalType::ROW_TYPE);
	row_ids.SetValue(0, row.GetValue(keys.size(), 0));
	RegisterProgramWrite(context, entry.catalog.GetAttached(), DatabaseModificationType::UPDATE_DATA);
	vector<unique_ptr<BoundConstraint>> constraints;
	auto state = storage.InitializeUpdate(entry, context, constraints);
	storage.Update(*state, context, entry.Cast<DuckTableEntry>(), row_ids, columns, values);
	OPENIVM_DEBUG_PRINT("[METADATA] Updated %s of %s\n", table.c_str(), keys[0].second.c_str());
}

string MetadataDelete::ToSQL(const string &target, SqlDialect dialect) const {
	return "DELETE FROM " + target + " WHERE " + KeysSQL(keys, dialect);
}

string MetadataDelete::ToSQL(const MetadataLocation &location) const {
	return ToSQL(location.Table(table));
}

void MetadataInsert::Add(Row row) {
	D_ASSERT(rows.empty() || rows[0].size() == row.size());
	rows.push_back(std::move(row));
}

string MetadataInsert::ToSQL(const string &target) const {
	D_ASSERT(!rows.empty());
	auto columns = StringUtil::Join(rows[0], rows[0].size(), ", ",
	                                [](const pair<string, MetadataValue> &column) { return column.first; });
	auto values = StringUtil::Join(rows, rows.size(), ", ", [](const Row &row) {
		return "(" +
		       StringUtil::Join(
		           row, row.size(), ", ",
		           [](const pair<string, MetadataValue> &column) { return column.second.ToSQL(SqlDialect::DUCKDB); }) +
		       ")";
	});
	return "INSERT INTO " + target + " (" + columns + ") VALUES " + values;
}

vector<string> MetadataInsert::ReplaceSQL(const MetadataLocation &location, const MetadataKeys &replaced) const {
	auto insert = ToSQL(table);
	if (location.catalog_type.empty() || location.IsNative()) {
		return {"INSERT OR REPLACE" + insert.substr(string("INSERT").size())};
	}
	return {MetadataDelete {table, replaced}.ToSQL(), insert};
}

// Registry deletions must participate in the caller's snapshot, rollback and
// local uniqueness bookkeeping, including DROP -> CREATE in one transaction.
void DeleteRegistryRows(ClientContext &context, TableCatalogEntry &entry,
                        const std::function<bool(DataChunk &, idx_t)> &matches) {
	if (TransactionalMVLockState::IsOwnershipRegistry(entry.name.GetIdentifierName())) {
		TransactionalMVLockState::Get(context).MarkOwnershipMetadataWrite();
	}
	auto &storage = entry.GetStorage();
	auto &transaction = DuckTransaction::Get(context, entry.catalog);
	vector<StorageIndex> columns;
	auto types = entry.GetTypes();
	for (idx_t i = 0; i < types.size(); i++) {
		columns.emplace_back(i);
	}
	columns.emplace_back(COLUMN_IDENTIFIER_ROW_ID);
	types.push_back(LogicalType::ROW_TYPE);
	TableScanState scan;
	storage.InitializeScan(context, transaction, scan, columns);
	DataChunk rows;
	rows.Initialize(Allocator::Get(context), types);
	vector<unique_ptr<BoundConstraint>> constraints;
	auto state = storage.InitializeDelete(entry, context, constraints);
	while (true) {
		rows.Reset();
		storage.Scan(transaction, rows, scan);
		if (!rows.size()) {
			break;
		}
		Vector row_ids(LogicalType::ROW_TYPE);
		DataChunk deleted;
		deleted.Initialize(Allocator::Get(context), entry.GetTypes());
		idx_t count = 0;
		for (idx_t row = 0; row < rows.size(); row++) {
			if (matches(rows, row)) {
				row_ids.SetValue(count, rows.GetValue(types.size() - 1, row));
				for (idx_t column = 0; column + 1 < types.size(); column++) {
					deleted.data[column].SetValue(count, rows.GetValue(column, row));
				}
				count++;
			}
		}
		if (count) {
			RegisterProgramWrite(context, entry.catalog.GetAttached(), DatabaseModificationType::DELETE_DATA);
			LocalAppendState append_state;
			storage.InitializeLocalStorage(append_state, entry.Cast<DuckTableEntry>(), context, constraints);
			deleted.SetCardinalityUnsafe(count);
			LocalStorage::Get(context, entry.catalog).GetStorage(storage)->AppendToDeleteIndexes(row_ids, deleted);
			storage.Delete(*state, context, entry.Cast<DuckTableEntry>(), row_ids, count);
		}
	}
}

} // namespace duckdb
