#include "core/metadata_json.hpp"
#include "core/refresh_metadata.hpp"

#include "core/openivm_debug.hpp"
#include "core/parser_create_mv_helpers.hpp"
#include "core/parser_ddl.hpp"
#include "core/parser_sql_extractors.hpp"
#include "core/refresh_locks.hpp"
#include "core/sql_utils.hpp"
#include "core/published_view.hpp"
#include "duckdb/common/encryption_state.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception/transaction_exception.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "rules/column_hider.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/main/appender.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/planner/bound_constraint.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/table_filter.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/storage/table/delete_state.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include <algorithm>
#include <tuple>
#include <functional>
#include <sstream>
#include <map>
#include <set>
#include <unordered_set>

namespace duckdb {

// Returns the value as a string, or `fallback` when it is NULL.
static string StringOr(const Value &value, const string &fallback) {
	return value.IsNull() ? fallback : value.ToString();
}

namespace {

// The metadata location a helper connection selected. Nested helpers reuse its schema,
// so one operation never splits its metadata reads and writes across schemas.
class MetadataLocationState : public ClientContextState {
public:
	MetadataLocation location;
};

constexpr const char *METADATA_LOCATION_STATE = "openivm_metadata_location";

optional_ptr<MetadataLocationState> TryGetLocationState(ClientContext &context) {
	return context.registered_state->Get<MetadataLocationState>(METADATA_LOCATION_STATE);
}

vector<string> CatalogSchemas(ClientContext &context, Catalog &catalog) {
	vector<string> schemas;
	// ScanSchemas holds the schema CatalogSet lock while invoking its callback.
	// Collect names only; resolving entries inside the callback reacquires that
	// same lock, even when looking up a table in another schema of this catalog.
	catalog.ScanSchemas(context,
	                    [&](SchemaCatalogEntry &schema) { schemas.push_back(schema.name.GetIdentifierName()); });
	std::sort(schemas.begin(), schemas.end());
	return schemas;
}

// Catalog versions describe structural visibility, including transaction-local DDL.
// Cache names only: ownership rows must still be read in the caller's snapshot.
class MetadataSchemaInventory : public ObjectCacheEntry {
public:
	explicit MetadataSchemaInventory(vector<string> schemas) : schemas(std::move(schemas)) {
	}
	static string ObjectType() {
		return "openivm_metadata_schemas";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		idx_t size = sizeof(*this) + schemas.capacity() * sizeof(string);
		for (auto &schema : schemas) {
			size += schema.capacity();
		}
		return size;
	}
	const vector<string> schemas;
};

vector<string> FindMetadataSchemas(ClientContext &context, Catalog &catalog, const string &table) {
	auto version = catalog.IsDuckCatalog() ? catalog.GetCatalogVersion(context) : optional_idx();
	auto &cache = context.db->GetObjectCache();
	// Different live snapshots must not evict each other on every helper lookup.
	// Each immutable version has its own entry in DuckDB's memory-bounded LRU.
	auto key = MetadataSchemaInventory::ObjectType() + ":" + to_string(catalog.GetOid()) + ":" + table + ":" +
	           (version.IsValid() ? to_string(version.GetIndex()) : "");
	if (version.IsValid()) {
		auto cached = cache.Get<MetadataSchemaInventory>(key);
		if (cached) {
			return cached->schemas;
		}
	}
	vector<string> schemas;
	for (auto &schema : CatalogSchemas(context, catalog)) {
		if (catalog.GetEntry<TableCatalogEntry>(context,
		                                        QualifiedName(catalog.GetName(), Identifier(schema), Identifier(table)),
		                                        OnEntryNotFound::RETURN_NULL)) {
			schemas.push_back(schema);
		}
	}
	if (version.IsValid()) {
		cache.Put(key, make_shared_ptr<MetadataSchemaInventory>(schemas));
	}
	OPENIVM_DEBUG_PRINT("[METADATA] Discovered %zu schemas for %s in %s\n", schemas.size(), table.c_str(),
	                    catalog.GetName().c_str());
	return schemas;
}

bool SchemaExists(Connection &con, const string &catalog, const string &schema) {
	bool exists = false;
	con.context->RunFunctionInTransaction([&]() {
		exists = Catalog::GetSchema(*con.context, Identifier(catalog), Identifier(schema),
		                            OnEntryNotFound::RETURN_NULL) != nullptr;
	});
	return exists;
}

void SelectMetadataLocation(Connection &con, const MetadataLocation &location) {
	string selected;
	// The equivalent of USE catalog.schema, without planning a statement per helper connection.
	con.context->RunFunctionInTransaction([&]() {
		selected = Catalog::GetSchema(*con.context, Identifier(location.catalog), Identifier(location.schema),
		                              OnEntryNotFound::RETURN_NULL)
		               ? location.schema
		               : string(DEFAULT_SCHEMA);
		try {
			ClientData::Get(*con.context)
			    .catalog_search_path->Set(CatalogSearchEntry(Identifier(location.catalog), Identifier(selected)),
			                              CatalogSetPathType::SET_SCHEMA);
		} catch (std::exception &ex) {
			ErrorData error(ex);
			throw CatalogException("OpenIVM could not select metadata catalog: %s", error.RawMessage());
		}
	});
	con.context->registered_state->GetOrCreate<MetadataLocationState>(METADATA_LOCATION_STATE)->location = location;
	OPENIVM_DEBUG_PRINT("[METADATA] Selected %s.%s for metadata schema '%s'\n", location.catalog.c_str(),
	                    selected.c_str(), location.schema.c_str());
}

string SelectMetadataSchema(const vector<string> &schemas, const string &catalog, const string &preferred) {
	for (auto &schema : schemas) {
		if (StringUtil::CIEquals(schema, preferred)) {
			return schema;
		}
	}
	if (schemas.size() > 1) {
		throw CatalogException("OpenIVM metadata exists in schemas %s of catalog '%s'; set openivm_metadata_schema "
		                       "to the schema that should hold it",
		                       StringUtil::Join(schemas, ", "), catalog);
	}
	if (schemas.size() == 1) {
		// Existing metadata stays authoritative until PrepareMetadataSchema moves it.
		return schemas[0];
	}
	return preferred.empty() ? string(DEFAULT_SCHEMA) : preferred;
}

vector<string> TransactionMetadataSchemas(ClientContext &context, const string &catalog_name) {
	vector<string> schemas;
	if (context.transaction.IsAutoCommit() || !context.transaction.HasActiveTransaction()) {
		return schemas;
	}
	// Replay already pins the location used by this transaction's lifecycle statements.
	// A changed setting must not send later reads or writes to a second registry.
	if (auto state = TransactionalMVMetadataState::TryGet(context)) {
		for (auto &location : state->MetadataLocations()) {
			if (StringUtil::CIEquals(location.first, catalog_name)) {
				schemas.push_back(location.second);
			}
		}
	}
	if (schemas.empty()) {
		// The caller can also see metadata created without a replay record. A fresh
		// helper cannot discover these uncommitted schemas or registry tables.
		auto &catalog = Catalog::GetCatalog(context, Identifier(catalog_name));
		schemas = FindMetadataSchemas(context, catalog, openivm::VIEWS_TABLE);
	}
	return schemas;
}

// Compilation may USE the source schema after selecting its metadata location.
// Ownership reads must retain that location, including its transaction replay.
string MetadataOwnershipTable(Connection &con, const string &table) {
	if (con.TableInfo(Identifier(TEMP_CATALOG), Identifier(DEFAULT_SCHEMA), Identifier(table))) {
		return SqlUtils::FullName(TEMP_CATALOG, DEFAULT_SCHEMA, table);
	}
	return RefreshMetadata::MetadataTable(con, table);
}

// Owners and consumers can be registered outside the selected metadata catalog.
// Inspect the complete inventory, including locations created in this transaction.
bool AnyMetadataOwnership(Connection &con, const string &table,
                          optional_ptr<TransactionalMVMetadataState> transaction_state,
                          const std::function<bool(Connection &, const MetadataLocation &, const string &)> &matches) {
	auto current = RefreshMetadata::CurrentLocation(con);
	auto locations = MetadataLocator::All(con, table);
	auto include_location = [&](const MetadataLocation &candidate) {
		if (std::none_of(locations.begin(), locations.end(),
		                 [&](const MetadataLocation &location) { return location.Matches(candidate); })) {
			locations.push_back(candidate);
		}
	};
	if (transaction_state) {
		for (auto &location : transaction_state->MetadataLocations()) {
			include_location({location.first, location.second});
		}
	} else if (con.TableInfo(Identifier(table))) {
		include_location(current);
	}
	// Replay replaces TEMP shadows. Keep it on a separate helper so ownership
	// checks never change the compiler's selected location or transaction snapshot.
	unique_ptr<Connection> replay;
	if (transaction_state) {
		replay = make_uniq<Connection>(*con.context->db);
	}
	for (auto &location : locations) {
		auto target = SqlUtils::FullName(location.catalog, location.schema, table);
		auto reader = &con;
		if (replay) {
			RefreshMetadata::UseLocation(*replay, location);
			transaction_state->Apply(*replay);
			reader = replay.get();
			target = MetadataOwnershipTable(*reader, table);
		} else if (location.Matches(current)) {
			target = MetadataOwnershipTable(*reader, table);
		}
		if (matches(*reader, location, target)) {
			return true;
		}
	}
	return false;
}

} // namespace

string RefreshMetadata::ConfiguredMetadataSchema(ClientContext &context) {
	return SqlUtils::GetStringSetting(context, openivm::METADATA_SCHEMA_SETTING);
}

vector<string> RefreshMetadata::FindMetadataSchemas(Connection &con, const string &catalog, const string &table) {
	vector<string> schemas;
	con.context->RunFunctionInTransaction([&]() {
		schemas =
		    duckdb::FindMetadataSchemas(*con.context, Catalog::GetCatalog(*con.context, Identifier(catalog)), table);
	});
	return schemas;
}

string RefreshMetadata::ResolveMetadataSchema(Connection &con, const string &catalog, const string &preferred) {
	return SelectMetadataSchema(FindMetadataSchemas(con, catalog, openivm::VIEWS_TABLE), catalog, preferred);
}

MetadataLocation RefreshMetadata::ResolveLocation(ClientContext &context, Connection &con, const string &view_catalog) {
	auto location = MetadataLocator::Resolve(context, con, view_catalog);
	auto transaction_schemas = TransactionMetadataSchemas(context, location.catalog);
	if (!transaction_schemas.empty()) {
		location.schema = SelectMetadataSchema(transaction_schemas, location.catalog, location.schema);
	}
	return location;
}

MetadataLocation RefreshMetadata::UseCatalog(ClientContext &context, Connection &con, const string &view_catalog) {
	TransactionalMVLockState::ShareMutationOwner(context, *con.context);
	auto location = ResolveLocation(context, con, view_catalog);
	SelectMetadataLocation(con, location);
	return location;
}

void RefreshMetadata::UseSameLocation(ClientContext &context, Connection &con) {
	TransactionalMVLockState::ShareMutationOwner(context, *con.context);
	auto state = TryGetLocationState(context);
	if (!state || state->location.catalog.empty()) {
		UseCatalog(context, con);
		return;
	}
	SelectMetadataLocation(con, state->location);
}

void RefreshMetadata::UseLocation(Connection &con, const MetadataLocation &location) {
	SelectMetadataLocation(con, location);
}

MetadataLocation RefreshMetadata::CurrentLocation(Connection &con) {
	auto state = TryGetLocationState(*con.context);
	if (state && !state->location.catalog.empty()) {
		return state->location;
	}
	auto session = SqlUtils::SessionDefaultLocation(*con.context);
	return MetadataLocator::At(con, session.catalog, session.schema);
}

string RefreshMetadata::MetadataTable(Connection &con, const string &table) {
	auto location = CurrentLocation(con);
	return SqlUtils::FullName(location.catalog, location.schema, table);
}

void RefreshMetadata::PrepareMetadataSchema(ClientContext &context, const string &view_catalog, bool create_schema) {
	auto configured = ConfiguredMetadataSchema(context);
	// Explicit transactions keep using the existing location; their CREATE program
	// creates a missing schema transactionally.
	if (configured.empty() || !context.transaction.IsAutoCommit()) {
		return;
	}
	Connection con(*context.db);
	// Metadata INSERTs still enter the maintenance optimizer on this helper.
	TransactionalMVLockState::ShareMutationOwner(context, *con.context);
	MutationLockGuard guard(context);
	auto location = MetadataLocator::Resolve(context, con, view_catalog);
	MetadataLocator::RequireWritable(location, "move metadata schema");
	auto catalog = location.catalog;
	auto current =
	    location.IsNative()
	        ? FindMetadataSchemas(con, catalog, openivm::VIEWS_TABLE)
	        : (con.TableInfo(Identifier(catalog), Identifier(location.schema), Identifier(openivm::VIEWS_TABLE))
	               ? vector<string> {location.schema}
	               : vector<string> {});
	bool configured_holds_views = false;
	for (auto &schema : current) {
		configured_holds_views = configured_holds_views || StringUtil::CIEquals(schema, configured);
	}
	if (current.size() > 1) {
		if (configured_holds_views) {
			// The configured schema is authoritative; never merge another view registry into it.
			return;
		}
		throw CatalogException("OpenIVM metadata exists in schemas %s of catalog '%s'; set openivm_metadata_schema "
		                       "to one of them",
		                       StringUtil::Join(current, ", "), catalog);
	}
	string legacy = current.empty() || configured_holds_views ? "" : current[0];
	if (legacy.empty() && (configured_holds_views || create_schema) &&
	    !StringUtil::CIEquals(configured, DEFAULT_SCHEMA)) {
		// Tables created outside a view registry (at LOAD, or before a first CREATE inside an
		// explicit transaction) still belong with the metadata, including declared RELY FKs.
		for (auto &table : MetadataTableNames()) {
			if (con.TableInfo(Identifier(catalog), Identifier(DEFAULT_SCHEMA), Identifier(table))) {
				legacy = DEFAULT_SCHEMA;
				break;
			}
		}
	}
	if (legacy.empty() && (configured_holds_views || !create_schema || SchemaExists(con, catalog, configured))) {
		return;
	}
	auto run = [&](const string &sql) {
		SqlUtils::QueryOrThrow(con, sql, "%s");
	};
	auto drop_table = [&](const string &schema, const string &table) {
		con.context->RunFunctionInTransaction([&]() {
			DropInfo drop;
			drop.type = CatalogType::TABLE_ENTRY;
			drop.SetCatalog(Identifier(catalog));
			drop.SetSchema(Identifier(schema));
			drop.SetName(Identifier(table));
			Catalog::GetCatalog(*con.context, Identifier(catalog)).DropEntry(*con.context, drop);
		});
	};
	OPENIVM_DEBUG_PRINT("[METADATA] Moving metadata of %s from '%s' to '%s'\n", catalog.c_str(), legacy.c_str(),
	                    configured.c_str());
	con.BeginTransaction();
	try {
		run("CREATE SCHEMA IF NOT EXISTS " + SqlUtils::QuoteIdentifier(catalog) + "." +
		    SqlUtils::QuoteIdentifier(configured));
		for (auto &table : legacy.empty() ? vector<string>() : MetadataTableNames()) {
			auto source = con.TableInfo(Identifier(catalog), Identifier(legacy), Identifier(table));
			if (!source) {
				continue;
			}
			auto source_name = SqlUtils::FullName(catalog, legacy, table);
			auto target_name = SqlUtils::FullName(catalog, configured, table);
			run(CreateMetadataTableSQL(table, target_name, !location.IsNative()));
			auto target = con.TableInfo(Identifier(catalog), Identifier(configured), Identifier(table));
			if (!target) {
				throw CatalogException("could not create %s", target_name);
			}
			run("INSERT INTO " + target_name + " BY NAME SELECT * FROM " + source_name);
			// This migration owns the old control table. SQL DROP would re-enter
			// source cleanup while both registries exist in this transaction, and
			// discovery would mistake that intermediate state for ambiguity. Use
			// the native catalog operation, as metadata replay does for its shadows.
			// The preceding INSERT registered this catalog's write transaction;
			// native dependency checks and rollback still apply to the drop.
			drop_table(legacy, table);
			OPENIVM_DEBUG_PRINT("[METADATA] Moved control table %s to %s\n", source_name.c_str(), target_name.c_str());
		}
		if (!location.IsNative() && !legacy.empty() && !StringUtil::CIEquals(legacy, configured)) {
			// Publish the redirect with the copied metadata, in the same remote transaction.
			// Remove a previous redirect when moving back to an earlier schema.
			for (auto &schema : {configured, legacy}) {
				if (con.TableInfo(Identifier(catalog), Identifier(schema),
				                  Identifier(openivm::METADATA_REDIRECT_TABLE))) {
					drop_table(schema, openivm::METADATA_REDIRECT_TABLE);
				}
			}
			auto redirect = SqlUtils::FullName(catalog, legacy, openivm::METADATA_REDIRECT_TABLE);
			run("CREATE TABLE " + redirect + " (metadata_schema VARCHAR NOT NULL)");
			run("INSERT INTO " + redirect + " VALUES (" + Value(configured).ToSQLString() + ")");
		}
		if (con.TableInfo(Identifier(catalog), Identifier(DEFAULT_SCHEMA),
		                  Identifier(openivm::METADATA_MARKER_TABLE))) {
			run("UPDATE " + SqlUtils::FullName(catalog, DEFAULT_SCHEMA, openivm::METADATA_MARKER_TABLE) +
			    " SET metadata_schema = " + Value(configured).ToSQLString() +
			    " WHERE metadata_catalog = " + Value(catalog).ToSQLString());
		}
		con.Commit();
	} catch (std::exception &ex) {
		ErrorData error(ex);
		try {
			con.Rollback();
		} catch (std::exception &) {
		}
		throw CatalogException("OpenIVM could not move its metadata in catalog '%s' from schema '%s' to '%s': %s",
		                       catalog, legacy.empty() ? string(DEFAULT_SCHEMA) : legacy, configured,
		                       error.RawMessage());
	}
}

vector<MetadataLocation> RefreshMetadata::MetadataLocations(ClientContext &context, const string &table) {
	vector<MetadataLocation> locations;
	for (auto &database : DatabaseManager::Get(context).GetDatabases(context)) {
		auto &catalog = database->GetCatalog();
		if (catalog.GetCatalogType() != "duckdb" || catalog.IsSystemCatalog() || catalog.IsTemporaryCatalog()) {
			continue;
		}
		for (auto &schema : duckdb::FindMetadataSchemas(context, catalog, table)) {
			locations.push_back({catalog.GetName().GetIdentifierName(), schema});
		}
	}
	Connection con(*context.db);
	for (auto &location : MetadataLocator::All(con, table)) {
		auto existing = std::find_if(locations.begin(), locations.end(),
		                             [&](const MetadataLocation &known) { return known.Matches(location); });
		if (existing == locations.end()) {
			locations.push_back(location);
		} else {
			*existing = location;
		}
	}
	return locations;
}

vector<string> RefreshMetadata::MetadataTables(Connection &con, const string &table) {
	vector<string> tables;
	for (auto &location : MetadataLocator::All(con, table)) {
		tables.push_back(SqlUtils::FullName(location.catalog, location.schema, table));
	}
	return tables;
}

// The compiler's helper connection cannot observe the caller's uncommitted metadata.
// Read through the caller's storage transaction and shadow only the compiler's reads.
void RefreshMetadata::SnapshotTransaction(ClientContext &context) {
	// A schema created by the caller may not exist in this helper's snapshot.
	// Its USE falls back to main, but the recorded metadata owner remains exact.
	auto location = CurrentLocation(con);
	const auto &catalog = location.catalog;
	const auto &schema = location.schema;
	if (!location.IsNative()) {
		// Remote metadata has no DuckDB storage to scan. Explicit transactions that would
		// write it next to MV data are rejected, so committed rows are the exact state.
		return;
	}
	for (auto name :
	     {openivm::VIEWS_TABLE, openivm::DELTA_TABLES_TABLE, openivm::MV_DEPS_TABLE, "openivm_refresh_hooks"}) {
		auto entry = SqlUtils::TryGetTable(context, catalog, schema, name);
		if (!entry) {
			continue;
		}
		vector<StorageIndex> column_ids;
		vector<string> columns;
		for (auto &column : entry->GetColumns().Physical()) {
			column_ids.emplace_back(column.StorageOid());
			columns.push_back(SqlUtils::QuoteIdentifier(column.Name()) + " " + column.Type().ToString());
		}
		SqlUtils::QueryOrThrow(con,
		                       "CREATE OR REPLACE TEMP TABLE " + SqlUtils::QuoteIdentifier(name) + " (" +
		                           StringUtil::Join(columns, ", ") + ")",
		                       "Cannot snapshot transaction metadata: %s");
		auto &transaction = DuckTransaction::Get(context, entry->catalog);
		auto &storage = entry->GetStorage();
		TableScanState scan;
		storage.InitializeScan(context, transaction, scan, column_ids);
		DataChunk rows;
		rows.Initialize(Allocator::Get(context), entry->GetTypes());
		Appender appender(con, TEMP_CATALOG, DEFAULT_SCHEMA, name);
		while (true) {
			rows.Reset();
			storage.Scan(transaction, rows, scan);
			if (rows.size() == 0) {
				break;
			}
			appender.AppendDataChunk(rows);
		}
		appender.Close();
	}
	OPENIVM_DEBUG_PRINT("[METADATA] Snapshotted caller transaction in %s\n", catalog.c_str());
}

string RefreshMetadata::GetViewSQLName(const string &view_key) {
	auto name = ReadViewString(view_key, "view_sql_name");
	return name.empty() ? view_key : name;
}

unordered_map<string, QualifiedName> RefreshMetadata::GetPublicViewNames(const vector<string> &view_keys) {
	unordered_map<string, QualifiedName> names;
	vector<string> keys;
	for (const auto &key : view_keys) {
		// The attempt already read the names of its DuckLake parents when
		// resolving the physical table pins. Other registries still need SQL.
		auto live = CachedValue(key, "parent_has_query");
		if (!live) {
			keys.push_back(Value(key).ToSQLString());
		} else if (!live->IsNull() && live->GetValue<bool>()) {
			names.emplace(key, QualifiedName(Identifier(ReadViewString(key, "view_catalog")),
			                                 Identifier(ReadViewString(key, "view_schema")),
			                                 Identifier(GetViewSQLName(key))));
		}
	}
	if (keys.empty()) {
		return names;
	}
	auto rows =
	    SqlUtils::QueryOrThrow(con,
	                           "SELECT view_name, view_catalog, view_schema, view_sql_name FROM " +
	                               string(openivm::VIEWS_TABLE) + " WHERE view_name COLLATE \"binary\" IN (" +
	                               StringUtil::Join(keys, ", ") + ") AND sql_string IS NOT NULL AND sql_string <> ''",
	                           "Cannot resolve materialized view source names: %s");
	for (auto &row : rows->Collection().GetRows()) {
		auto key = row.GetValue(0).ToString();
		auto part = [&](idx_t i, const string &fallback) {
			auto v = row.GetValue(i);
			return Identifier(v.IsNull() || v.GetValue<string>().empty() ? fallback : v.GetValue<string>());
		};
		names.emplace(key, QualifiedName(part(1, ""), part(2, ""), part(3, key)));
	}
	return names;
}

string RefreshMetadata::FindViewKey(const string &catalog, const string &schema, const string &name, bool strict,
                                    optional_ptr<StoredViewLocation> stored) {
	auto columns = stored ? "view_name, view_catalog, view_schema" : "view_name";
	auto result = con.Query(
	    "SELECT " + string(columns) + " FROM " + string(openivm::VIEWS_TABLE) + " WHERE " +
	    SqlUtils::IdentifierEqualsSQL("COALESCE(view_sql_name, view_name)", Value(name).ToSQLString()) + " AND " +
	    SqlUtils::IdentifierEqualsSQL("COALESCE(view_catalog, " + Value(catalog).ToSQLString() + ")",
	                                  Value(catalog).ToSQLString()) +
	    " AND " + SqlUtils::IdentifierEqualsSQL("COALESCE(view_schema, 'main')", Value(schema).ToSQLString()));
	if (result->HasError()) {
		if (!strict) {
			return "";
		}
		// Only a metadata location without a views table confirms that no materialized view has this name.
		auto location = CurrentLocation(con);
		if (!con.TableInfo(Identifier(location.catalog), Identifier(location.schema),
		                   Identifier(openivm::VIEWS_TABLE))) {
			return "";
		}
		result->ThrowError();
	}
	if (!result->RowCount()) {
		return "";
	}
	if (result->RowCount() != 1) {
		throw CatalogException("Ambiguous materialized view '%s'", SqlUtils::FullName(catalog, schema, name));
	}
	if (stored) {
		stored->catalog_name = StringOr(result->Collection().GetValue(1, 0), catalog);
		stored->schema_name = StringOr(result->Collection().GetValue(2, 0), schema);
	}
	return result->Collection().GetValue(0, 0).ToString();
}

// Returns the lowercase hex encoding of the lowercased identifier's bytes.
static string HexEncodeLower(const string &identifier) {
	auto lower = StringUtil::Lower(identifier);
	string encoded(lower.size() * 2, '\0');
	CryptoHash::ToHex(const_data_ptr_cast(lower.data()), lower.size(), encoded.data());
	return encoded;
}

string RefreshMetadata::KeyDisplayName(const string &view_key) {
	static const string PREFIX = "__openivm_mv_";
	if (!StringUtil::StartsWith(view_key, PREFIX) || !StringUtil::EndsWith(view_key, "_")) {
		return view_key;
	}
	auto parts = StringUtil::Split(view_key.substr(PREFIX.size(), view_key.size() - PREFIX.size() - 1), '_');
	if (parts.size() != 3) {
		return view_key;
	}
	vector<string> decoded;
	for (auto &part : parts) {
		if (part.size() % 2 != 0) {
			return view_key;
		}
		string text;
		for (idx_t i = 0; i < part.size(); i += 2) {
			auto nibble = [](char c) {
				return c >= '0' && c <= '9' ? c - '0' : c >= 'a' && c <= 'f' ? c - 'a' + 10 : -1;
			};
			auto high = nibble(part[i]);
			auto low = nibble(part[i + 1]);
			if (high < 0 || low < 0) {
				return view_key;
			}
			text += static_cast<char>((high << 4) | low);
		}
		decoded.push_back(std::move(text));
	}
	return decoded[1] + "." + decoded[2];
}

string RefreshMetadata::AllocateViewKey(const string &catalog, const string &schema, const string &name) {
	auto existing = FindViewKey(catalog, schema, name);
	if (!existing.empty()) {
		return existing;
	}
	// Allocation must not depend on other CREATEs having committed their metadata.
	// Encode all identifier bytes, including separators, to avoid schema/name collisions.
	string key = "__openivm_mv_";
	for (auto &part : {catalog, schema, name}) {
		key += HexEncodeLower(part) + "_";
	}
	return key;
}

string RefreshMetadata::ResolveViewName(const string &view_name, const string &catalog, const string &schema) {
	// Public names resolve by location; internal graph edges already contain storage keys.
	auto exact =
	    con.Query("SELECT view_name FROM " + string(openivm::VIEWS_TABLE) + " WHERE " + ViewKeyPredicate(view_name));
	if (exact->HasError()) {
		return view_name;
	}
	if (!catalog.empty() && !schema.empty()) {
		auto preferred = FindViewKey(catalog, schema, view_name);
		if (!preferred.empty()) {
			return preferred;
		}
	}
	auto matches =
	    con.Query("SELECT view_name FROM " + string(openivm::VIEWS_TABLE) + " WHERE " +
	              SqlUtils::IdentifierEqualsSQL("COALESCE(view_sql_name, view_name)", Value(view_name).ToSQLString()));
	if (!matches->HasError() && matches->RowCount() > 1) {
		throw CatalogException("Ambiguous materialized view '%s'; use catalog.schema.view", view_name);
	}
	if (!matches->HasError() && matches->RowCount() == 1) {
		return matches->Collection().GetValue(0, 0).ToString();
	}
	return exact->RowCount() == 1 ? exact->Collection().GetValue(0, 0).ToString() : view_name;
}

bool RefreshMetadata::IsBaseTable(const string &table_name) {
	auto result = SqlUtils::QueryOrThrow<InvalidInputException>(
	    con, "SELECT 1 FROM " + string(openivm::VIEWS_TABLE) + " WHERE " + ViewKeyPredicate(table_name),
	    "Could not read IVM metadata table '%s' for '%s': %s", openivm::VIEWS_TABLE, table_name);
	return result->RowCount() == 0;
}

namespace {

// Written while a refresh runs, so never served from a ViewRecord loaded at its start.
bool IsVolatileViewColumn(const string &column) {
	for (auto name :
	     {"refresh_in_progress", "pending_after_hook", "refresh_epoch", "refresh_interval", "last_update"}) {
		if (StringUtil::CIEquals(column, name)) {
			return true;
		}
	}
	return false;
}

bool IsVolatileDeltaColumn(const string &column) {
	return StringUtil::CIEquals(column, "pending_row_estimate") || StringUtil::CIEquals(column, "pending_estimate_ts");
}

constexpr const char *RECORD_DELTAS_COLUMN = "openivm_record_deltas";
constexpr const char *PLANNING_VIEW_STATE = "openivm_planning_view";
constexpr const char *PLANNING_HELPER_STATE = "openivm_planning_helper";

class PlanningViewState : public ClientContextState {
public:
	shared_ptr<const RefreshMetadata::ViewRecord> record;
};

class PlanningHelperState : public ClientContextState {};

} // namespace

shared_ptr<RefreshMetadata::ViewRecord> RefreshMetadata::LoadView(const string &view_name) {
	view_record.reset();
	pinned_tables.clear();
	// One statement for the row and its sources. canonical_plan_blob is matcher-only and can be large. The
	// aggregate is named in the system catalog, which a macro of that name cannot shadow.
	auto result = con.Query("SELECT COLUMNS(lambda c: c <> 'canonical_plan_blob'), (SELECT system.main.list(d ORDER BY "
	                        "d.table_name) FROM " +
	                        string(openivm::DELTA_TABLES_TABLE) + " d WHERE " +
	                        ViewKeyPredicate(view_name, "d.view_name") + ") AS " + RECORD_DELTAS_COLUMN + " FROM " +
	                        string(openivm::VIEWS_TABLE) + " v WHERE " + ViewKeyPredicate(view_name, "v.view_name"));
	if (result->HasError()) {
		// Callers check the record's sources and refresh marker; an unreadable record must not read as an empty one.
		throw InvalidInputException("Could not read IVM metadata for materialized view '%s': %s",
		                            KeyDisplayName(view_name), result->GetError());
	}
	if (result->RowCount() != 1) {
		OPENIVM_DEBUG_PRINT("[METADATA] No view record for %s: not registered\n", view_name.c_str());
		return nullptr;
	}
	auto record = make_shared_ptr<ViewRecord>();
	record->view_name = view_name;
	// One materialization for the row: Collection().GetValue rescans the result per call.
	auto rows = result->Collection().GetRows();
	auto &row = rows[0];
	for (idx_t column = 0; column + 1 < result->ColumnCount(); column++) {
		record->view[result->ColumnName(column).GetIdentifierName()] = row.GetValue(column);
	}
	auto deltas = row.GetValue(result->ColumnCount() - 1);
	if (!deltas.IsNull()) {
		for (auto &delta : ListValue::GetChildren(deltas)) {
			auto &fields = StructType::GetChildTypes(delta.type());
			auto &values = StructValue::GetChildren(delta);
			case_insensitive_map_t<Value> row;
			for (idx_t field = 0; field < fields.size(); field++) {
				row[fields[field].first.GetIdentifierName()] = values[field];
			}
			record->deltas.push_back(std::move(row));
		}
	}
	OPENIVM_DEBUG_PRINT("[METADATA] Loaded view record for %s (%zu columns, %zu sources)\n", view_name.c_str(),
	                    record->view.size(), record->deltas.size());
	view_record = record;
	return record;
}

void RefreshMetadata::InvalidateView() {
	// Every holder of the record (the refresh attempt, SQL generation, planning) stops serving it.
	if (view_record) {
		view_record->invalidated = true;
	}
}

void RefreshMetadata::UseView(shared_ptr<const ViewRecord> record) {
	pinned_tables.clear();
	view_record = std::move(record);
}

void RefreshMetadata::RegisterPlanningView(ClientContext &context, shared_ptr<const ViewRecord> record) {
	context.registered_state->GetOrCreate<PlanningViewState>(PLANNING_VIEW_STATE)->record = std::move(record);
}

shared_ptr<const RefreshMetadata::ViewRecord> RefreshMetadata::PlanningView(ClientContext &context,
                                                                            const string &view_name) {
	auto state = context.registered_state->Get<PlanningViewState>(PLANNING_VIEW_STATE);
	if (!state || !state->record || state->record->view_name != view_name) {
		return nullptr;
	}
	return state->record;
}

bool RefreshMetadata::TransactionMayHoldMetadata(ClientContext &context) {
	return !context.transaction.IsAutoCommit() &&
	       !context.registered_state->Get<PlanningHelperState>(PLANNING_HELPER_STATE);
}

void RefreshMetadata::MarkPlanningHelper(ClientContext &context) {
	context.registered_state->GetOrCreate<PlanningHelperState>(PLANNING_HELPER_STATE);
}

const RefreshMetadata::ViewRecord *RefreshMetadata::Record(const string &view_name) const {
	return view_record && !view_record->invalidated && view_record->view_name == view_name ? view_record.get()
	                                                                                       : nullptr;
}

optional<Value> RefreshMetadata::CachedValue(const string &view_name, const string &column, const string *delta) const {
	auto lookup = [&](const case_insensitive_map_t<Value> &row) -> optional<Value> {
		auto entry = row.find(column);
		if (entry == row.end()) {
			return {};
		}
		return entry->second;
	};
	auto record = Record(view_name);
	if (!record && !delta && view_record && !snapshot_context && !view_record->invalidated) {
		auto parent = view_record->parent_locations.find(view_name);
		if (parent != view_record->parent_locations.end()) {
			return lookup(parent->second);
		}
	}
	if (!record || (delta ? IsVolatileDeltaColumn(column) : IsVolatileViewColumn(column))) {
		return {};
	}
	if (!delta) {
		return lookup(record->view);
	}
	for (auto &row : record->deltas) {
		auto name = row.find("table_name");
		if (name == row.end()) {
			return {};
		}
		if (!name->second.IsNull() && name->second.ToString() == *delta) {
			return lookup(row);
		}
	}
	return Value();
}

Value RefreshMetadata::GetPublishedQuery(const string &view_name) {
	return ReadViewValue(view_name, "published_query", true);
}

Value RefreshMetadata::ReadViewValue(const string &view_name, const string &column, bool optional_column) {
	if (auto cached = CachedValue(view_name, column)) {
		return *cached;
	}
	auto result = con.Query("SELECT " + SqlUtils::QuoteIdentifier(column) + " FROM " + string(openivm::VIEWS_TABLE) +
	                        " WHERE " + ViewKeyPredicate(view_name));
	if (result->HasError() && !optional_column) {
		throw InvalidInputException("Could not read IVM metadata column '%s' for materialized view '%s': %s", column,
		                            KeyDisplayName(view_name), result->GetError());
	}
	return result->HasError() || result->RowCount() == 0 ? Value() : result->Collection().GetValue(0, 0);
}

string RefreshMetadata::ReadViewString(const string &view_name, const string &column) {
	return StringOr(ReadViewValue(view_name, column), "");
}

bool RefreshMetadata::ReadViewBool(const string &view_name, const string &column) {
	auto value = ReadViewValue(view_name, column);
	return !value.IsNull() && value.GetValue<bool>();
}

Value RefreshMetadata::ReadDeltaValue(const string &view_name, const string &table_name, const string &column) {
	if (auto cached = CachedValue(view_name, column, &table_name)) {
		return *cached;
	}
	auto result = SqlUtils::QueryOrThrow<InvalidInputException>(
	    con,
	    "SELECT " + SqlUtils::QuoteIdentifier(column) + " FROM " + string(openivm::DELTA_TABLES_TABLE) + " WHERE " +
	        DeltaSourceKeyPredicate(view_name, table_name),
	    "Could not read IVM metadata column '%s' for materialized view '%s' and table '%s': %s", column,
	    KeyDisplayName(view_name), table_name);
	return result->RowCount() == 0 ? Value() : result->Collection().GetValue(0, 0);
}

Value RefreshMetadata::GetFullRefreshPlan(const string &view_name) {
	return ReadViewValue(view_name, "full_refresh_plan", true);
}

Value RefreshMetadata::GetCreationSearchPath(const string &view_name) const {
	return CachedValue(view_name, "creation_search_path").value_or(Value());
}

string RefreshMetadata::GetViewQuery(const string &view_name) {
	return ReadViewString(view_name, "sql_string");
}

string RefreshMetadata::GetViewQuery(const string &view_name, Value &search_path) {
	auto sql = CachedValue(view_name, "sql_string");
	auto path = CachedValue(view_name, "creation_search_path");
	if (sql && path) {
		search_path = *path;
		return StringOr(*sql, "");
	}
	auto definition = con.Query("SELECT sql_string, creation_search_path FROM " + string(openivm::VIEWS_TABLE) +
	                            " WHERE " + ViewKeyPredicate(view_name));
	if (!definition->HasError() && definition->RowCount() == 1) {
		search_path = definition->Collection().GetValue(1, 0);
		return StringOr(definition->Collection().GetValue(0, 0), "");
	}
	return GetViewQuery(view_name);
}

RefreshType RefreshMetadata::GetViewType(const string &view_name) {
	if (auto type = CachedValue(view_name, "type")) {
		return ParseViewType(view_name, *type);
	}
	auto result =
	    con.Query("SELECT type FROM " + string(openivm::VIEWS_TABLE) + " WHERE " + ViewKeyPredicate(view_name));
	if (result->HasError()) {
		// Read the locus without CurrentLocation, which can itself fail and mask this error.
		auto locus = con.Query("SELECT current_database(), current_schema()");
		auto locus_text = !locus->HasError() && locus->RowCount() > 0
		                      ? " (connection locus " + locus->Collection().GetValue(0, 0).ToString() + "." +
		                            locus->Collection().GetValue(1, 0).ToString() + ")"
		                      : "";
		throw ParserException("Could not read IVM metadata for materialized view '%s'%s: %s", KeyDisplayName(view_name),
		                      locus_text, result->GetError());
	}
	if (result->RowCount() == 0) {
		auto location = CurrentLocation(con);
		throw CatalogException("Materialized view '%s' does not exist in IVM metadata; check view_sql_name, "
		                       "view_catalog and view_schema in %s",
		                       KeyDisplayName(view_name), location.Table(openivm::VIEWS_TABLE));
	}
	return ParseViewType(view_name, result->Collection().GetValue(0, 0));
}

RefreshType RefreshMetadata::ParseViewType(const string &view_name, const Value &type_value) {
	if (type_value.IsNull()) {
		throw InvalidInputException("Invalid refresh type NULL in IVM metadata for materialized view '%s'",
		                            KeyDisplayName(view_name));
	}
	auto raw_type = type_value.GetValue<int64_t>();
	if (!IsValidRefreshTypeOrdinal(raw_type)) {
		throw InvalidInputException("Invalid refresh type %s in IVM metadata for materialized view '%s'",
		                            std::to_string(raw_type), KeyDisplayName(view_name));
	}
	return static_cast<RefreshType>(raw_type);
}

bool RefreshMetadata::IsRefreshInProgress(const string &view_name) {
	return ReadViewBool(view_name, "refresh_in_progress");
}

bool RefreshMetadata::HasMinMax(const string &view_name) {
	return ReadViewBool(view_name, "has_minmax");
}

bool RefreshMetadata::HasLeftJoin(const string &view_name) {
	return ReadViewBool(view_name, "has_left_join");
}

bool RefreshMetadata::HasJoin(const string &view_name) {
	auto value = ReadViewValue(view_name, "has_join");
	if (value.IsNull()) {
		return HasLeftJoin(view_name) || HasFullOuter(view_name);
	}
	return value.GetValue<bool>();
}

bool RefreshMetadata::HasFullOuter(const string &view_name) {
	return ReadViewBool(view_name, "has_full_outer");
}

string RefreshMetadata::GetFullOuterJoinCols(const string &view_name) {
	return ReadViewString(view_name, "full_outer_join_cols");
}

vector<string> RefreshMetadata::GetDeltaTables(const string &view_name) {
	if (auto record = Record(view_name)) {
		vector<string> tables;
		for (auto &row : record->deltas) {
			tables.push_back(row.at("table_name").ToString());
		}
		return tables;
	}
	auto result = SqlUtils::QueryOrThrow<InvalidInputException>(
	    con,
	    "SELECT table_name FROM " + string(openivm::DELTA_TABLES_TABLE) + " WHERE " + ViewKeyPredicate(view_name) +
	        " ORDER BY table_name",
	    "Could not read IVM delta table metadata for materialized view '%s': %s", view_name);
	vector<string> tables;
	for (size_t i = 0; i < result->RowCount(); i++) {
		tables.push_back(result->Collection().GetValue(0, i).ToString());
	}
	return tables;
}

string RefreshMetadata::GetLastUpdate(const string &view_name, const string &table_name) {
	return StringOr(GetLastUpdateValue(view_name, table_name), "");
}

Value RefreshMetadata::GetLastUpdateValue(const string &view_name, const string &table_name) {
	return ReadDeltaValue(view_name, table_name, "last_update");
}

vector<MetadataLocation> RefreshMetadata::MetadataLocations(Connection &con) {
	return MetadataLocator::All(con);
}

string RefreshMetadata::SourceTableName(const string &key, const string &catalog, const string &schema) {
	if (!StringUtil::CIStartsWith(key, SqlUtils::QualifiedPrefix(catalog, schema))) {
		return key;
	}
	return SqlUtils::ParseQualifiedIdentifier(key).back();
}

string RefreshMetadata::SourcePredicate(const string &table, const string &catalog, const string &schema,
                                        SqlDialect dialect) {
	return SourcePredicate(table, catalog, schema, catalog, schema, dialect);
}

string RefreshMetadata::SourcePredicate(const string &table, const string &catalog, const string &schema,
                                        const string &legacy_catalog, const string &legacy_schema, SqlDialect dialect) {
	auto name = SourceTableName(table, catalog, schema);
	// Match both legacy bare keys and qualified keys with catalog identifier rules.
	return "(" + SqlUtils::IdentifierEqualsSQL("table_name", DialectQuoteString(name, dialect)) + " OR " +
	       SqlUtils::IdentifierEqualsSQL("table_name",
	                                     DialectQuoteString(SqlUtils::FullName(catalog, schema, name), dialect)) +
	       ") AND " +
	       SqlUtils::IdentifierEqualsSQL("COALESCE(source_catalog, " + DialectQuoteString(legacy_catalog, dialect) +
	                                         ")",
	                                     DialectQuoteString(catalog, dialect)) +
	       " AND " +
	       SqlUtils::IdentifierEqualsSQL("COALESCE(source_schema, " + DialectQuoteString(legacy_schema, dialect) + ")",
	                                     DialectQuoteString(schema, dialect));
}

string RefreshMetadata::InternalSourceDeltaName(const string &source_schema, const string &table) {
	// Hex-encode the schema like view keys: the separator can then never be ambiguous.
	return string(openivm::DELTA_PREFIX) + HexEncodeLower(source_schema) + "_" + table;
}

string RefreshMetadata::SourceDeltaTableName(const string &source_schema, const string &table,
                                             const string &delta_schema) {
	if (delta_schema.empty() || StringUtil::CIEquals(delta_schema, source_schema)) {
		return SqlUtils::DeltaName(table);
	}
	return InternalSourceDeltaName(source_schema, table);
}

// Legacy rows derive the physical name; new rows store it because a colocated
// delta may already occupy the preferred name of a moved source.
static void SetSourceDelta(const string &delta_key, const string &schema, const string &delta_schema,
                           const string &stored_name, string &delta_schema_name, string &delta_table_name) {
	delta_schema_name = delta_schema.empty() ? schema : delta_schema;
	static const string prefix(openivm::DELTA_PREFIX);
	auto base = StringUtil::StartsWith(delta_key, prefix) ? delta_key.substr(prefix.size()) : delta_key;
	delta_table_name =
	    stored_name.empty() ? RefreshMetadata::SourceDeltaTableName(schema, base, delta_schema) : stored_name;
}

// LOCAL reads the source catalog's routing table; REGISTERED reads every metadata registry.
enum class SourceDeltaLookup { LOCAL, REGISTERED };

static optional_ptr<TableCatalogEntry> FindSourceDeltaImpl(ClientContext &context, const string &catalog,
                                                           const string &schema, const string &table,
                                                           SourceDeltaLookup lookup) {
	// OpenIVM's own companion deltas are created before dependency rows exist.
	// They always stay beside their reserved internal relation.
	if (IncrementalTableNames::IsMaintenanceTable(table)) {
		return SqlUtils::TryGetTable(context, catalog, schema, SqlUtils::DeltaName(table));
	}
	optional_ptr<TableCatalogEntry> delta;
	unordered_map<string, unordered_set<string>> delta_owners;
	auto consume = [&](const vector<Value> &values, const string &metadata_catalog) {
		auto value = [&](idx_t field, const string &fallback) {
			return StringOr(values[field], fallback);
		};
		auto source_catalog = value(1, metadata_catalog);
		auto source_schema = value(2, DEFAULT_SCHEMA);
		if (!StringUtil::CIEquals(catalog, source_catalog)) {
			return;
		}
		auto delta_key = RefreshMetadata::SourceTableName(value(0, ""), source_catalog, source_schema);
		string delta_schema, delta_name;
		SetSourceDelta(delta_key, source_schema, value(3, ""), value(4, ""), delta_schema, delta_name);
		auto physical_key = StringUtil::Lower(SqlUtils::FullName(catalog, delta_schema, delta_name));
		delta_owners[physical_key].insert(
		    StringUtil::Lower(SqlUtils::FullName(source_catalog, source_schema, delta_key)));
		if (!StringUtil::CIEquals(schema, source_schema) ||
		    !StringUtil::CIEquals(delta_key, SqlUtils::DeltaName(table))) {
			return;
		}
		auto candidate = SqlUtils::TryGetTable(context, catalog, delta_schema, delta_name);
		if (candidate) {
			if (delta && delta.get() != candidate.get()) {
				throw CatalogException("OpenIVM found multiple internal deltas for source '%s'",
				                       SqlUtils::FullName(catalog, schema, table));
			}
			delta = candidate;
		}
	};
	// Read native ownership through the caller's snapshot, including uncommitted
	// CREATE/DROP. Remote ownership has no DuckDB storage and is read as SQL.
	vector<MetadataLocation> locations;
	if (lookup == SourceDeltaLookup::REGISTERED) {
		locations = RefreshMetadata::MetadataLocations(context, openivm::DELTA_TABLES_TABLE);
	} else {
		locations.emplace_back(catalog, DEFAULT_SCHEMA);
	}
	const auto registry =
	    lookup == SourceDeltaLookup::LOCAL ? openivm::SOURCE_DELTA_MAP_TABLE : openivm::DELTA_TABLES_TABLE;
	for (auto &location : locations) {
		auto &metadata_catalog = Catalog::GetCatalog(context, Identifier(location.catalog));
		auto entry = metadata_catalog.GetEntry<TableCatalogEntry>(
		    context, QualifiedName(metadata_catalog.GetName(), Identifier(location.schema), Identifier(registry)),
		    OnEntryNotFound::RETURN_NULL);
		if (!entry) {
			continue;
		}
		vector<StorageIndex> columns;
		vector<LogicalType> types;
		vector<optional_idx> positions;
		vector<string> projection;
		for (auto name : {"table_name", "source_catalog", "source_schema", "delta_schema", "delta_table_name"}) {
			if (entry->ColumnExists(name)) {
				positions.emplace_back(columns.size());
				auto &column = entry->GetColumn(name);
				columns.emplace_back(column.StorageOid());
				types.push_back(column.Type());
				projection.push_back(SqlUtils::QuoteIdentifier(name));
			} else {
				positions.emplace_back();
				projection.push_back("NULL::VARCHAR");
			}
		}
		vector<Value> values(5);
		if (!metadata_catalog.IsDuckCatalog()) {
			Connection reader(*context.db);
			auto rows = SqlUtils::QueryOrThrow(
			    reader, "SELECT " + StringUtil::Join(projection, ", ") + " FROM " + location.Table(registry),
			    "OpenIVM could not read source delta ownership: %s");
			for (idx_t row = 0; row < rows->RowCount(); row++) {
				for (idx_t field = 0; field < values.size(); field++) {
					values[field] = rows->Collection().GetValue(field, row);
				}
				consume(values, location.catalog);
			}
			continue;
		}
		auto &transaction = DuckTransaction::Get(context, entry->catalog);
		auto &storage = entry->GetStorage();
		TableScanState scan;
		TableFilterSet filters;
		if (lookup == SourceDeltaLookup::LOCAL) {
			// The durable routing table has one normalized key per source and a
			// UNIQUE physical target. Validate ownership at publication; writes
			// only need their own row, in the caller's MVCC snapshot.
			filters.PushFilter(
			    ProjectionIndex(positions[0].GetIndex()),
			    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL,
			                                             Value(StringUtil::Lower(SqlUtils::DeltaName(table)))));
			filters.PushFilter(ProjectionIndex(positions[2].GetIndex()),
			                   ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_EQUAL,
			                                                            Value(StringUtil::Lower(schema))));
		}
		// DuckDB 2.0 requires a non-null TableFilterSet to contain at least one
		// filter. Registered ownership scans intentionally read all rows.
		storage.InitializeScan(context, transaction, scan, columns,
		                       lookup == SourceDeltaLookup::LOCAL ? &filters : nullptr);
		DataChunk rows;
		rows.Initialize(Allocator::Get(context), types);
		while (true) {
			rows.Reset();
			storage.Scan(transaction, rows, scan);
			if (!rows.size()) {
				break;
			}
			for (idx_t row = 0; row < rows.size(); row++) {
				for (idx_t field = 0; field < values.size(); field++) {
					values[field] =
					    positions[field].IsValid() ? rows.GetValue(positions[field].GetIndex(), row) : Value();
				}
				consume(values, location.catalog);
			}
		}
	}
	if (delta) {
		auto physical_key = StringUtil::Lower(SqlUtils::FullName(catalog, delta->schema.name, delta->name));
		if (delta_owners.at(physical_key).size() != 1) {
			throw CatalogException("OpenIVM delta '%s' is assigned to multiple sources; cannot reuse it for '%s'",
			                       SqlUtils::FullName(catalog, delta->schema.name, delta->name),
			                       SqlUtils::FullName(catalog, schema, table));
		}
	}
	if (!delta) {
		delta = TransactionalMVLockState::Get(context).FindDeferredSourceDelta(catalog, schema, table);
	}
	return delta;
}

optional_ptr<TableCatalogEntry> RefreshMetadata::FindSourceDelta(ClientContext &context, const string &catalog,
                                                                 const string &schema, const string &table) {
	return FindSourceDeltaImpl(context, catalog, schema, table, SourceDeltaLookup::LOCAL);
}

optional_ptr<TableCatalogEntry> RefreshMetadata::FindRegisteredSourceDelta(ClientContext &context,
                                                                           const string &catalog, const string &schema,
                                                                           const string &table) {
	return FindSourceDeltaImpl(context, catalog, schema, table, SourceDeltaLookup::REGISTERED);
}

// Registry deletions must participate in the caller's snapshot, rollback and
// local uniqueness bookkeeping, including DROP -> CREATE in one transaction.
static void DeleteRegistryRows(ClientContext &context, TableCatalogEntry &entry,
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
			MetaTransaction::Get(context).ModifyDatabase(entry.catalog.GetAttached(),
			                                             DatabaseModificationType::DELETE_DATA);
			LocalAppendState append_state;
			storage.InitializeLocalStorage(append_state, entry.Cast<DuckTableEntry>(), context, constraints);
			deleted.SetCardinalityUnsafe(count);
			LocalStorage::Get(context, entry.catalog).GetStorage(storage)->AppendToDeleteIndexes(row_ids, deleted);
			storage.Delete(*state, context, entry.Cast<DuckTableEntry>(), row_ids, count);
		}
	}
}

string RefreshMetadata::SourceDeltaMappingDDL(const string &catalog, const string &schema, const string &table,
                                              const string &delta_schema, const string &delta_table,
                                              bool collated_identifiers) {
	auto mapping = SqlUtils::FullName(catalog, DEFAULT_SCHEMA, openivm::SOURCE_DELTA_MAP_TABLE);
	auto ddl = "CREATE TABLE IF NOT EXISTS " + mapping +
	           " (source_schema VARCHAR NOT NULL, table_name VARCHAR NOT NULL, delta_schema VARCHAR NOT NULL, "
	           "delta_table_name VARCHAR NOT NULL, PRIMARY KEY (source_schema, table_name), "
	           "UNIQUE (delta_schema, delta_table_name)); ";
	auto values = "VALUES (" + Value(StringUtil::Lower(schema)).ToSQLString() + ", " +
	              Value(StringUtil::Lower(SqlUtils::DeltaName(table))).ToSQLString() + ", " +
	              Value(delta_schema).ToSQLString() + ", " + Value(delta_table).ToSQLString() + ")";
	if (!collated_identifiers) {
		return ddl + "INSERT INTO " + mapping + " " + values +
		       " ON CONFLICT (source_schema, table_name) DO UPDATE SET delta_schema = excluded.delta_schema, "
		       "delta_table_name = excluded.delta_table_name";
	}
	// The registry stores folded identifiers, which are still distinct under byte-wise equality.
	// An ON CONFLICT target would inherit the session collation on existing registry tables.
	return ddl + "MERGE INTO " + mapping + " AS m USING (" + values +
	       ") AS s(source_schema, table_name, delta_schema, delta_table_name)"
	       " ON m.source_schema COLLATE \"binary\" = s.source_schema AND m.table_name COLLATE \"binary\" = s.table_name"
	       " WHEN MATCHED THEN UPDATE SET delta_schema = s.delta_schema, delta_table_name = s.delta_table_name"
	       " WHEN NOT MATCHED THEN INSERT BY NAME";
}

void RefreshMetadata::RemoveSourceDeltaMapping(ClientContext &context, const string &catalog, const string &schema,
                                               const string &name, bool drop_schema) {
	auto mapping = SqlUtils::TryGetTable(context, catalog, DEFAULT_SCHEMA, openivm::SOURCE_DELTA_MAP_TABLE);
	if (!mapping) {
		return;
	}
	DeleteRegistryRows(context, *mapping, [&](DataChunk &rows, idx_t row) {
		// Non-cascading source DROP retains the delta and its consumers.
		return (drop_schema && StringUtil::CIEquals(rows.GetValue(0, row).ToString(), schema)) ||
		       (StringUtil::CIEquals(rows.GetValue(2, row).ToString(), schema) &&
		        (drop_schema || StringUtil::CIEquals(rows.GetValue(3, row).ToString(), name)));
	});
}

optional_ptr<TableCatalogEntry> RefreshMetadata::FindSourceDeltaForMutation(ClientContext &context,
                                                                            const string &catalog, const string &schema,
                                                                            const string &table) {
	auto local = FindSourceDelta(context, catalog, schema, table);
	// Admission protects publication, but does not advance an explicit
	// transaction's snapshot. Reconcile a fresh committed read with its own writes
	// before allocating a delta or deciding whether native DML needs capture.
	Connection committed(*context.db);
	optional_ptr<TableCatalogEntry> delta = local;
	committed.context->RunFunctionInTransaction([&]() {
		auto existing = FindSourceDelta(*committed.context, catalog, schema, table);
		if (!existing) {
			// Caller-created native deltas have no committed ownership yet. A
			// committed delta visible only in the caller's old snapshot instead
			// lost its final owner: publishing it would reference a dropped table.
			if (local && local->catalog.IsDuckCatalog() &&
			    local->timestamp != DuckTransaction::Get(context, local->catalog).GetTransactionId()) {
				// Shared allocation precedes publication. A failed CREATE can retire
				// its allocation while this writer waits on publication admission.
				// Only an old snapshot with an actual consumer must be retried.
				if (!FindRegisteredSourceDelta(context, catalog, schema, table)) {
					delta = nullptr;
					return;
				}
				throw TransactionException("OpenIVM source delta ownership changed for '%s'; retry the transaction",
				                           SqlUtils::FullName(catalog, schema, table));
			}
			return;
		}
		// A prior DROP/REPLACE in this transaction may have removed the last
		// consumer and its delta. The helper still sees that committed identity;
		// keep the caller's new ownership (or allocate anew) only when its own
		// successful DROP explains the difference, never for a stale snapshot.
		if (TransactionalMVLockState::Get(context).HasDroppedSourceDelta(
		        catalog, existing->schema.name.GetIdentifierName(), existing->name.GetIdentifierName())) {
			OPENIVM_DEBUG_PRINT("[DELTA OWNERSHIP] Ignoring locally removed committed source delta %s\n",
			                    SqlUtils::FullName(catalog, existing->schema.name, existing->name).c_str());
			return;
		}
		if (local &&
		    (!StringUtil::CIEquals(local->schema.name.GetIdentifierName(), existing->schema.name.GetIdentifierName()) ||
		     !StringUtil::CIEquals(local->name.GetIdentifierName(), existing->name.GetIdentifierName()))) {
			throw TransactionException("OpenIVM source delta ownership changed for '%s'; retry the transaction",
			                           SqlUtils::FullName(catalog, schema, table));
		}
		// Return an entry belonging to the caller's transaction, never the helper's.
		delta = Catalog::GetEntry<TableCatalogEntry>(
		    context, QualifiedName(Identifier(catalog), Identifier(existing->schema.name), Identifier(existing->name)),
		    OnEntryNotFound::RETURN_NULL);
		// A concurrent DROP/recreate may use the same physical name. Reject the
		// old allocation, while retaining catalog changes made by this caller.
		if (!delta || (delta->catalog.IsDuckCatalog() && delta->oid != existing->oid &&
		               delta->timestamp != DuckTransaction::Get(context, delta->catalog).GetTransactionId())) {
			throw TransactionException("OpenIVM source delta for '%s' is not visible; retry the transaction",
			                           SqlUtils::FullName(catalog, schema, table));
		}
		OPENIVM_DEBUG_PRINT("[DELTA OWNERSHIP] Reconciled committed source delta %s\n",
		                    SqlUtils::FullName(catalog, delta->schema.name, delta->name).c_str());
	});
	return delta;
}

string RefreshMetadata::SourceOwnerPredicate(const string &table, const string &catalog, const string &schema,
                                             bool ducklake, const string &legacy_catalog) {
	// The catalog type keeps a native `openivm_delta_<name>` key and a DuckLake source
	// that happens to use that name from being mistaken for each other.
	if (ducklake) {
		return SourcePredicate(table, catalog, schema, legacy_catalog, DEFAULT_SCHEMA) +
		       " AND catalog_type = 'ducklake'";
	}
	return SourcePredicate(SqlUtils::DeltaName(table), catalog, schema, legacy_catalog, DEFAULT_SCHEMA) +
	       " AND COALESCE(catalog_type, 'duckdb') <> 'ducklake'";
}

RefreshMetadata::SourceLocation RefreshMetadata::GetSourceLocation(const string &view_name, const string &table_name,
                                                                   const string &fallback_catalog,
                                                                   const string &fallback_schema) {
	SourceLocation loc;
	auto catalog = CachedValue(view_name, "source_catalog", &table_name);
	auto schema = CachedValue(view_name, "source_schema", &table_name);
	auto delta_schema = CachedValue(view_name, "delta_schema", &table_name);
	auto delta_name = CachedValue(view_name, "delta_table_name", &table_name);
	if (!catalog || !schema || !delta_schema || !delta_name) {
		auto result = SqlUtils::QueryOrThrow<InvalidInputException>(
		    con,
		    "SELECT source_catalog, source_schema, delta_schema, delta_table_name FROM " +
		        string(openivm::DELTA_TABLES_TABLE) + " WHERE " + DeltaSourceKeyPredicate(view_name, table_name),
		    "Could not read IVM source location for materialized view '%s' and table '%s': %s", view_name, table_name);
		auto get = [&](idx_t i) {
			return result->RowCount() ? result->Collection().GetValue(i, 0) : Value();
		};
		catalog = get(0);
		schema = get(1);
		delta_schema = get(2);
		delta_name = get(3);
	}
	loc.catalog_name = StringOr(*catalog, fallback_catalog);
	loc.schema_name = StringOr(*schema, fallback_schema);
	loc.table_name = SourceTableName(table_name, loc.catalog_name, loc.schema_name);
	SetSourceDelta(loc.table_name, loc.schema_name, StringOr(*delta_schema, ""), StringOr(*delta_name, ""),
	               loc.delta_schema_name, loc.delta_table_name);
	return loc;
}

string RefreshMetadata::GetInternalSchema(const string &view_name) {
	return ReadViewString(view_name, "internal_schema");
}

Value RefreshMetadata::GetDefaultCollation(const string &view_name) {
	auto collation = ReadViewValue(view_name, "default_collation", true);
	if (collation.IsNull() && GetViewType(view_name) == RefreshType::WINDOW_PARTITION) {
		// DuckLake window views can predate the general collation column and still store their creation collation.
		return GetWindowCreationCollation(view_name);
	}
	return collation;
}

Value RefreshMetadata::GetCreationTimeZone(const string &view_name) {
	return ReadViewValue(view_name, "creation_timezone", true);
}

Value RefreshMetadata::GetRefreshCollation(const string &view_name, ClientContext &caller) {
	auto collation = GetDefaultCollation(view_name);
	if (!collation.IsNull()) {
		return collation;
	}
	if (GetViewType(view_name) == RefreshType::WINDOW_PARTITION) {
		optional<bool> requires_result_diff;
		bool recovered = false;
		GetWindowPartitionColumns(view_name, &requires_result_diff, &recovered);
		if (!requires_result_diff || recovered) {
			// Legacy window SQL can omit its original binary COLLATE and ran under the helper's default.
			return Value(Settings::Get<DefaultCollationSetting>(DBConfig::GetConfig(caller)));
		}
	}
	return Value(Settings::Get<DefaultCollationSetting>(caller));
}

RefreshMetadata::StoredViewLocation RefreshMetadata::GetInternalLocation(const string &view_name,
                                                                         const string &fallback_catalog,
                                                                         const string &fallback_schema) {
	auto location = GetStoredViewLocation(view_name, fallback_catalog, fallback_schema);
	auto internal_schema = GetInternalSchema(view_name);
	if (!internal_schema.empty()) {
		location.schema_name = internal_schema;
	}
	return location;
}

RefreshMetadata::StoredViewLocation RefreshMetadata::GetStoredViewLocation(const string &view_name,
                                                                           const string &fallback_catalog,
                                                                           const string &fallback_schema) {
	auto catalog = CachedValue(view_name, "view_catalog");
	auto schema = CachedValue(view_name, "view_schema");
	if (!catalog || !schema) {
		auto result = SqlUtils::QueryOrThrow<InvalidInputException>(
		    con,
		    "SELECT view_catalog, view_schema FROM " + string(openivm::VIEWS_TABLE) + " WHERE " +
		        ViewKeyPredicate(view_name),
		    "Could not read IVM stored location for materialized view '%s': %s", view_name);
		catalog = result->RowCount() ? result->Collection().GetValue(0, 0) : Value();
		schema = result->RowCount() ? result->Collection().GetValue(1, 0) : Value();
	}
	StoredViewLocation loc {StringOr(catalog.value_or(Value()), fallback_catalog),
	                        StringOr(schema.value_or(Value()), fallback_schema)};
	if (loc.catalog_name.empty()) {
		loc.catalog_name = SqlUtils::CurrentDatabase(con);
	}
	if (loc.schema_name.empty()) {
		loc.schema_name = DEFAULT_SCHEMA;
	}
	return loc;
}

bool RefreshMetadata::IsMaterializedViewDelta(const DeltaSource &source,
                                              optional_ptr<TransactionalMVMetadataState> transaction_state) {
	auto table_name = SourceTableName(source.table_name, source.catalog_name, source.schema_name);
	if (!SqlUtils::IsDelta(table_name)) {
		return false;
	}
	auto owner = PublishedSourceViewName(table_name);
	auto matches = [&](Connection &reader, const MetadataLocation &location, const string &views_table) {
		// An MV owns its deltas even when no child consumes them.
		auto result = SqlUtils::QueryOrThrow(
		    reader,
		    "SELECT 1 FROM " + views_table + " WHERE " + ViewKeyPredicate(owner) + " AND " +
		        SqlUtils::IdentifierEqualsSQL("COALESCE(view_catalog, " + Value(location.catalog).ToSQLString() + ")",
		                                      Value(source.catalog_name).ToSQLString()) +
		        " AND " +
		        SqlUtils::IdentifierEqualsSQL("COALESCE(internal_schema, view_schema, " +
		                                          Value(source.schema_name).ToSQLString() + ")",
		                                      Value(source.schema_name).ToSQLString()),
		    "Cannot resolve delta owner for '%s': %s", source.table_name);
		OPENIVM_DEBUG_PRINT("[DELTA OWNERSHIP] Checked MV owner in %s with transaction replay=%d\n",
		                    views_table.c_str(), transaction_state ? 1 : 0);
		return result->RowCount() != 0;
	};
	return AnyMetadataOwnership(con, openivm::VIEWS_TABLE, transaction_state, matches);
}

vector<RefreshMetadata::DeltaSource> RefreshMetadata::GetDeltaSources(const string &view_name,
                                                                      const string &fallback_catalog,
                                                                      const string &fallback_schema) {
	static const vector<string> COLUMNS = {"table_name",    "catalog_type", "source_catalog",
	                                       "source_schema", "delta_schema", "delta_table_name"};
	vector<DeltaSource> sources;
	auto append = [&](auto get) {
		DeltaSource source;
		source.table_name = get(0).ToString();
		source.catalog_type = StringOr(get(1), "duckdb");
		source.catalog_name = StringOr(get(2), fallback_catalog);
		source.schema_name = StringOr(get(3), fallback_schema);
		auto delta_schema = StringOr(get(4), "");
		auto delta_name = StringOr(get(5), "");
		SetSourceDelta(SourceTableName(source.table_name, source.catalog_name, source.schema_name), source.schema_name,
		               delta_schema, delta_name, source.delta_schema_name, source.delta_table_name);
		sources.push_back(std::move(source));
	};
	if (auto record = Record(view_name)) {
		for (auto &row : record->deltas) {
			if (!std::all_of(COLUMNS.begin(), COLUMNS.end(), [&](const string &name) { return row.count(name); })) {
				break;
			}
			append([&](idx_t i) -> const Value & { return row.at(COLUMNS[i]); });
		}
		if (sources.size() == record->deltas.size()) {
			return sources;
		}
		sources.clear();
	}
	auto result = SqlUtils::QueryOrThrow<InvalidInputException>(
	    con,
	    "SELECT " + StringUtil::Join(COLUMNS, ", ") + " FROM " + string(openivm::DELTA_TABLES_TABLE) + " WHERE " +
	        ViewKeyPredicate(view_name) + " ORDER BY table_name",
	    "Could not read IVM delta source metadata for materialized view '%s': %s", view_name);
	for (auto &row : result->Collection().GetRows()) {
		append([&](idx_t i) { return row.GetValue(i); });
	}
	return sources;
}

bool RefreshMetadata::HasSourceDeltaConsumers(Connection &con, const DeltaSource &source,
                                              optional_ptr<TransactionalMVMetadataState> transaction_state,
                                              const unordered_map<string, string> &excluded_consumers) {
	auto matches = [&](Connection &reader, const MetadataLocation &location, const string &target) {
		auto table = location.Table(openivm::DELTA_TABLES_TABLE);
		auto query = "SELECT count(*) FROM " + target + " WHERE " +
		             SourcePredicate(source.table_name, source.catalog_name, source.schema_name, location.catalog,
		                             DEFAULT_SCHEMA);
		auto consumers = excluded_consumers.find(table);
		if (consumers != excluded_consumers.end() && !consumers->second.empty()) {
			query += " AND view_name NOT IN (" + consumers->second + ")";
		}
		auto remaining = SqlUtils::QueryOrThrow(
		    reader, query, "OpenIVM could not verify delta-table consumers for '%s': %s", source.table_name);
		OPENIVM_DEBUG_PRINT("[DELTA OWNERSHIP] Checked %s with transaction replay=%d\n", table.c_str(),
		                    transaction_state ? 1 : 0);
		return remaining->Collection().GetValue(0, 0).GetValue<int64_t>() != 0;
	};
	return AnyMetadataOwnership(con, openivm::DELTA_TABLES_TABLE, transaction_state, matches);
}

string RefreshMetadata::ResolveDeltaQualifiedName(const string &view_name, const string &delta_table_name,
                                                  const string &fallback_catalog, const string &fallback_schema) {
	auto loc = GetSourceLocation(view_name, delta_table_name, fallback_catalog, fallback_schema);
	if (loc.catalog_name.empty()) {
		return SqlUtils::QuoteIdentifier(loc.delta_table_name);
	}
	auto schema = loc.delta_schema_name.empty() ? string("main") : loc.delta_schema_name;
	return SqlUtils::FullName(loc.catalog_name, schema, loc.delta_table_name);
}

RefreshMetadata::DeltaChangeStats RefreshMetadata::GetStandardDeltaChangeStats(const string &delta_table_sql,
                                                                               const string &last_update) {
	DeltaChangeStats stats;
	if (last_update.empty()) {
		return stats;
	}
	auto result = con.Query("SELECT COUNT(*), SUM(CASE WHEN " + string(openivm::MULTIPLICITY_COL) +
	                        " < 0 THEN 1 ELSE 0 END) FROM " + delta_table_sql + " WHERE " +
	                        SqlUtils::DeltaSinceWatermarkSQL(last_update));
	// This reads delta data, not metadata. Callers treat !ok conservatively (pending changes and deletes),
	// so an unreadable delta table never makes a refresh skip work.
	if (result->HasError() || result->RowCount() == 0 || result->Collection().GetValue(0, 0).IsNull()) {
		return stats;
	}
	stats.ok = true;
	stats.total = result->Collection().GetValue(0, 0).GetValue<int64_t>();
	if (!result->Collection().GetValue(1, 0).IsNull()) {
		stats.deletes = result->Collection().GetValue(1, 0).GetValue<int64_t>();
	}
	return stats;
}

vector<RefreshMetadata::DeltaChangeStats>
RefreshMetadata::GetStandardDeltaChangeStats(const vector<pair<string, string>> &deltas_and_watermarks) {
	vector<DeltaChangeStats> stats(deltas_and_watermarks.size());
	// One UNION ALL of per-delta aggregates keyed by position: it plans far faster than a scalar subquery
	// per delta, and unlike a grouped union it never hashes the pending rows of large deltas.
	vector<string> counts;
	for (idx_t i = 0; i < deltas_and_watermarks.size(); i++) {
		auto &delta = deltas_and_watermarks[i];
		if (delta.second.empty()) {
			continue;
		}
		counts.push_back("SELECT " + std::to_string(i) + "::BIGINT, COUNT(*)::BIGINT, COUNT(*) FILTER (WHERE " +
		                 string(openivm::MULTIPLICITY_COL) + " < 0)::BIGINT FROM " + delta.first + " WHERE " +
		                 SqlUtils::DeltaSinceWatermarkSQL(delta.second));
	}
	auto result = counts.size() > 1 ? con.Query(StringUtil::Join(counts, "\nUNION ALL\n")) : nullptr;
	vector<bool> answered(deltas_and_watermarks.size(), false);
	if (result && !result->HasError()) {
		auto &collection = result->Collection();
		for (idx_t row = 0; row < collection.Count(); row++) {
			auto index = collection.GetValue(0, row).GetValue<int64_t>();
			stats[index].ok = true;
			stats[index].total = collection.GetValue(1, row).GetValue<int64_t>();
			stats[index].deletes = collection.GetValue(2, row).GetValue<int64_t>();
			answered[index] = true;
		}
	}
	for (idx_t i = 0; i < deltas_and_watermarks.size(); i++) {
		auto &delta = deltas_and_watermarks[i];
		if (!delta.second.empty() && !answered[i]) {
			// One unreadable delta must not make the others unverified.
			stats[i] = GetStandardDeltaChangeStats(delta.first, delta.second);
		}
	}
	return stats;
}

static string InformationSchemaRelationFilter(const string &catalog_name, const string &schema_name,
                                              const string &table_name) {
	string filter = SqlUtils::IdentifierEqualsSQL("table_name", Value(table_name).ToSQLString());
	if (!catalog_name.empty()) {
		filter += " AND " + SqlUtils::IdentifierEqualsSQL("table_catalog", Value(catalog_name).ToSQLString());
	}
	if (!schema_name.empty()) {
		filter += " AND " + SqlUtils::IdentifierEqualsSQL("table_schema", Value(schema_name).ToSQLString());
	}
	return filter;
}

vector<string> RefreshMetadata::GetTableColumns(const string &catalog_name, const string &schema_name,
                                                const string &table_name) {
	vector<string> columns;
	// The catalog answers directly; information_schema.columns lists every column of every table first.
	bool resolved = false;
	try {
		con.context->RunFunctionInTransaction([&]() {
			auto entry = SqlUtils::TryGetEntry(*con.context, CatalogType::TABLE_ENTRY,
			                                   catalog_name.empty() ? INVALID_CATALOG : catalog_name,
			                                   schema_name.empty() ? INVALID_SCHEMA : schema_name, table_name);
			if (entry && entry->type == CatalogType::TABLE_ENTRY) {
				for (auto &column : entry->Cast<TableCatalogEntry>().GetColumns().Logical()) {
					columns.push_back(column.GetName().GetIdentifierName());
				}
				resolved = true;
			}
		});
	} catch (std::exception &) {
		columns.clear();
	}
	if (resolved) {
		return columns;
	}
	auto result = con.Query("SELECT column_name FROM information_schema.columns WHERE " +
	                        InformationSchemaRelationFilter(catalog_name, schema_name, table_name) +
	                        " ORDER BY ordinal_position");
	if (result->HasError()) {
		return columns;
	}
	for (idx_t i = 0; i < result->RowCount(); i++) {
		columns.push_back(result->Collection().GetValue(0, i).ToString());
	}
	return columns;
}

bool RefreshMetadata::TableColumnsMatch(const string &catalog_name, const string &schema_name, const string &table_name,
                                        const vector<string> &expected) {
	auto actual = GetTableColumns(catalog_name, schema_name, table_name);
	return actual.size() == expected.size() &&
	       std::equal(actual.begin(), actual.end(), expected.begin(),
	                  [](const string &a, const string &b) { return StringUtil::CIEquals(a, b); });
}

vector<string> RefreshMetadata::GetUpstreamViews(const string &view_name) {
	// Walk upstream: for view V, find its delta tables. If a delta table is "delta_X"
	// and X is a registered MV, then X is an upstream dependency. Recurse.
	vector<string> result;
	unordered_set<string> visited;

	std::function<void(const string &)> collect = [&](const string &vn) {
		auto delta_tables = GetDeltaTables(vn);
		for (auto &dt : delta_tables) {
			// Extract source MV name from delta table name.
			// Standard: "delta_<source>", DuckLake: "openivm_data_<source>"
			string source;
			static const string delta_prefix(openivm::DELTA_PREFIX);
			static const string data_prefix(openivm::DATA_TABLE_PREFIX);
			if (dt.size() > delta_prefix.size() && dt.substr(0, delta_prefix.size()) == delta_prefix) {
				source = dt.substr(delta_prefix.size());
			} else if (dt.size() > data_prefix.size() && dt.substr(0, data_prefix.size()) == data_prefix) {
				source = dt.substr(data_prefix.size());
			}
			source = PublishedSourceViewName(source.empty() ? dt : source);
			if (!source.empty() && !IsBaseTable(source) && visited.find(source) == visited.end()) {
				visited.insert(source);
				collect(source); // recurse deeper first (ancestors before descendants)
				result.push_back(source);
			}
		}
	};
	collect(view_name);
	return result; // topological order: ancestors first
}

static vector<string> GetDownstreamViewsInternal(Connection &con, const string &view_name, bool throw_on_error) {
	// Find all reachable views that depend on delta_<view_name> or openivm_data_<view_name> as a source.
	// DuckLake chained MVs use openivm_data_* (data table) instead of delta_* (delta table).
	//
	// The returned order must be topological over the reachable downstream DAG. Reverse postorder DFS keeps
	// fanout branches before their fan-in children.
	vector<string> result;
	unordered_set<string> visited;

	std::function<void(const string &)> collect = [&](const string &vn) {
		string delta_name = SqlUtils::DeltaName(vn);
		string data_name = IncrementalTableNames::DataTableName(vn);
		auto dependents = con.Query(
		    "SELECT DISTINCT view_name FROM " + string(openivm::DELTA_TABLES_TABLE) + " WHERE table_name = '" +
		    SqlUtils::EscapeValue(delta_name) + "' OR table_name = '" + SqlUtils::EscapeValue(data_name) +
		    "' OR table_name = '" + SqlUtils::EscapeValue(PublishedViewName(vn)) + "' OR table_name = '" +
		    SqlUtils::EscapeValue(SqlUtils::DeltaName(PublishedViewName(vn))) + "' ORDER BY view_name");
		if (dependents->HasError()) {
			if (throw_on_error) {
				throw CatalogException("Cannot resolve downstream consumers for '%s': %s", view_name,
				                       dependents->GetError());
			}
			return;
		}
		for (size_t i = 0; i < dependents->RowCount(); i++) {
			string dep = dependents->Collection().GetValue(0, i).ToString();
			if (dep != view_name && visited.insert(dep).second) {
				collect(dep);
				result.push_back(dep);
			}
		}
	};
	collect(view_name);
	std::reverse(result.begin(), result.end());
	OPENIVM_DEBUG_PRINT("[CASCADE] View '%s' has %zu downstream refresh nodes\n", view_name.c_str(), result.size());
	return result; // topological order: downstream parents before fan-in children
}

vector<string> RefreshMetadata::GetDownstreamViews(const string &view_name) {
	return GetDownstreamViewsInternal(con, view_name, false);
}

vector<string> RefreshMetadata::GetDownstreamViewsStrict(const string &view_name) {
	return GetDownstreamViewsInternal(con, view_name, true);
}

vector<string> RefreshMetadata::CascadeOrder(const string &view_name, const string &cascade_mode) {
	vector<string> order;
	if (cascade_mode == "upstream" || cascade_mode == "both") {
		order = GetUpstreamViews(view_name);
	}
	order.push_back(view_name);
	if (cascade_mode == "downstream" || cascade_mode == "both") {
		auto downstream = GetDownstreamViews(view_name);
		order.insert(order.end(), downstream.begin(), downstream.end());
	}
	return order;
}

vector<string> RefreshMetadata::GetPipelineRefreshOrder(const vector<string> &targets, const string &cascade_mode) {
	if (cascade_mode != "off" && cascade_mode != "upstream" && cascade_mode != "downstream" && cascade_mode != "both") {
		throw InvalidInputException("refresh_pipeline: unknown cascade mode '%s'", cascade_mode);
	}
	struct Node {
		vector<string> parents;
		vector<string> children;
		idx_t pending = 0;
	};
	std::map<string, Node> graph;
	auto views = SqlUtils::QueryOrThrow(con, "SELECT view_name FROM " + string(openivm::VIEWS_TABLE),
	                                    "refresh_pipeline: cannot read materialized views: %s");
	// Read rows in order: GetValue(column, i) finds row i from the start of the collection each time,
	// so indexing every row costs quadratic time on large metadata (#358).
	for (auto &row : views->Collection().Rows()) {
		graph.emplace(row.GetValue(0).ToString(), Node());
	}
	std::set<string> selected;
	for (auto &target : targets) {
		if (graph.find(target) == graph.end()) {
			throw CatalogException("refresh_pipeline: materialized view '%s' does not exist", target);
		}
		selected.insert(target);
	}
	// Read the same source metadata used by single-view cascades, not the optional matcher edges.
	// A child reads the parent's internal tables, which may live in the parent's internal schema.
	// Each parent's four internal table names are listed first so the join is on equality: an OR of
	// the four conditions can't be hashed, and compares every view with every source row (#358).
	auto edges = SqlUtils::QueryOrThrow(
	    con,
	    "SELECT DISTINCT p.view_name, d.view_name FROM (SELECT *, unnest(['" + string(openivm::DELTA_PREFIX) +
	        "' || view_name, '" + string(openivm::DATA_TABLE_PREFIX) + "' || view_name, '" +
	        string(openivm::VISIBLE_TABLE_PREFIX) + "' || view_name, '" + string(openivm::DELTA_PREFIX) +
	        string(openivm::VISIBLE_TABLE_PREFIX) + "' || view_name]) AS openivm_owned_table FROM " +
	        string(openivm::VIEWS_TABLE) + ") p JOIN " + string(openivm::DELTA_TABLES_TABLE) +
	        " d ON d.table_name = p.openivm_owned_table"
	        " AND (d.source_catalog IS NULL OR p.view_catalog IS NULL OR " +
	        SqlUtils::IdentifierEqualsSQL("d.source_catalog", "p.view_catalog") + ")" +
	        " AND (d.source_schema IS NULL OR p.view_schema IS NULL OR " +
	        SqlUtils::IdentifierEqualsSQL("d.source_schema", "COALESCE(p.internal_schema, p.view_schema)") + ")",
	    "refresh_pipeline: cannot read dependencies: %s");
	for (auto &row : edges->Collection().Rows()) {
		auto parent = row.GetValue(0).ToString();
		auto child = row.GetValue(1).ToString();
		if (graph.find(child) == graph.end()) {
			throw CatalogException("refresh_pipeline: dependency refers to missing materialized view '%s'", child);
		}
		graph.at(parent).children.push_back(child);
		graph.at(child).parents.push_back(parent);
	}
	auto expand = [&](bool upstream) {
		vector<string> queue(selected.begin(), selected.end());
		for (idx_t i = 0; i < queue.size(); i++) {
			auto &node = graph.at(queue[i]);
			for (auto &next : upstream ? node.parents : node.children) {
				if (selected.insert(next).second) {
					queue.push_back(next);
				}
			}
		}
	};
	if (cascade_mode == "downstream" || cascade_mode == "both") {
		expand(false);
	}
	// Both completes the dependencies of the downstream selection, including co-parents.
	if (cascade_mode == "upstream" || cascade_mode == "both") {
		expand(true);
	}
	std::set<string> ready;
	for (auto &name : selected) {
		auto &node = graph.at(name);
		for (auto &parent : node.parents) {
			node.pending += selected.count(parent);
		}
		if (node.pending == 0) {
			ready.insert(name);
		}
	}
	vector<string> order;
	while (!ready.empty()) {
		auto name = *ready.begin();
		ready.erase(ready.begin());
		order.push_back(name);
		for (auto &child : graph.at(name).children) {
			if (selected.count(child) && --graph.at(child).pending == 0) {
				ready.insert(child);
			}
		}
	}
	if (order.size() != selected.size()) {
		throw InvalidInputException("refresh_pipeline: selected dependencies contain a cycle");
	}
	OPENIVM_DEBUG_PRINT("[PIPELINE] Selected %zu views for %zu targets (mode=%s)\n", order.size(), targets.size(),
	                    cascade_mode.c_str());
	return order;
}

bool RefreshMetadata::HasDownstreamViews(const string &view_name, bool include_published,
                                         optional_ptr<TransactionalMVMetadataState> transaction_state) {
	auto internal = GetInternalLocation(view_name);
	// Use a single cheap filter for both qualified and legacy names. As in
	// IdentifierEqualsSQL, lower() is only a prefilter: Unicode case folding
	// and session collations must not widen DuckDB's identifier equality.
	case_insensitive_set_t names;
	auto add_source = [&](const string &source) {
		auto name = SourceTableName(source, internal.catalog_name, internal.schema_name);
		names.insert(name);
		names.insert(SqlUtils::FullName(internal.catalog_name, internal.schema_name, name));
	};
	add_source(SqlUtils::DeltaName(view_name));
	if (include_published) {
		auto published = PublishedViewName(view_name);
		add_source(published);
		add_source(SqlUtils::DeltaName(published));
	}
	vector<string> candidates;
	for (auto &name : names) {
		candidates.push_back("system.main.lower(" + Value(name).ToSQLString() + ")");
	}
	auto matches = [&](Connection &reader, const MetadataLocation &location, const string &target) {
		auto result = SqlUtils::QueryOrThrow(reader,
		                                     "SELECT table_name, source_catalog, source_schema FROM " + target +
		                                         " WHERE system.main.lower(table_name) COLLATE \"binary\" IN (" +
		                                         StringUtil::Join(candidates, ", ") + ")",
		                                     "Cannot resolve downstream consumers for '%s': %s", view_name);
		bool downstream = false;
		for (auto &row : result->Collection().Rows()) {
			if (names.count(row.GetValue(0).ToString()) &&
			    StringUtil::CIEquals(StringOr(row.GetValue(1), location.catalog), internal.catalog_name) &&
			    StringUtil::CIEquals(StringOr(row.GetValue(2), DEFAULT_SCHEMA), internal.schema_name)) {
				downstream = true;
				break;
			}
		}
		OPENIVM_DEBUG_PRINT("[DELTA OWNERSHIP] Downstream consumers for %s in %s: %d\n", view_name.c_str(),
		                    target.c_str(), downstream);
		return downstream;
	};
	return AnyMetadataOwnership(con, openivm::DELTA_TABLES_TABLE, transaction_state, matches);
}

static constexpr char VIEW_LIST_JSON_PREFIX[] = "json:";
static constexpr char WINDOW_COLUMN_LIST_PREFIX[] = "json:{\"window_columns\":";

string RefreshMetadata::SerializeViewList(const vector<string> &values) {
	// Keep the original spelling of ordinary lists for readers of openivm_views.
	// Use a tagged array whenever commas cannot distinguish names from separators.
	for (auto &value : values) {
		if (value.find(',') != string::npos || StringUtil::StartsWith(value, VIEW_LIST_JSON_PREFIX)) {
			return VIEW_LIST_JSON_PREFIX + SqlUtils::JsonArray(values);
		}
	}
	return StringUtil::Join(values, ",");
}

static vector<string> DecodeViewList(const string &text) {
	if (StringUtil::StartsWith(text, VIEW_LIST_JSON_PREFIX)) {
		return SqlUtils::ParseColumnList(text.substr(sizeof(VIEW_LIST_JSON_PREFIX) - 1));
	}
	vector<string> values;
	std::istringstream stream(text);
	string token;
	while (std::getline(stream, token, ',')) {
		if (!token.empty()) {
			values.push_back(token);
		}
	}
	return values;
}

vector<string> RefreshMetadata::ReadViewList(const string &view_name, const string &column) {
	return DecodeViewList(ReadViewString(view_name, column));
}

vector<string> RefreshMetadata::GetGroupColumns(const string &view_name) {
	auto text = ReadViewString(view_name, "group_columns");
	// A window view stores partition mappings here, which are not GROUP BY keys.
	return StringUtil::StartsWith(text, WINDOW_COLUMN_LIST_PREFIX) ? vector<string>() : DecodeViewList(text);
}

string RefreshMetadata::SerializeWindowColumn(const string &output, const string &source, bool tagged) {
	if (tagged || output.find('=') != string::npos || IsTaggedWindowColumn(output)) {
		return VIEW_LIST_JSON_PREFIX + SqlUtils::JsonArray({output, source});
	}
	return output + "=" + source;
}

bool RefreshMetadata::IsTaggedWindowColumn(const string &spec) {
	return StringUtil::StartsWith(spec, VIEW_LIST_JSON_PREFIX);
}

static pair<string, string> ParseLegacyWindowColumn(const string &spec) {
	auto separator = spec.find('=');
	return separator == string::npos ? make_pair(spec, spec)
	                                 : make_pair(spec.substr(0, separator), spec.substr(separator + 1));
}

pair<string, string> RefreshMetadata::ParseWindowColumn(const string &spec) {
	if (StringUtil::StartsWith(spec, VIEW_LIST_JSON_PREFIX)) {
		auto columns = SqlUtils::ParseColumnList(spec.substr(sizeof(VIEW_LIST_JSON_PREFIX) - 1));
		if (columns.size() != 2) {
			throw InvalidInputException("Invalid OpenIVM window column metadata: %s", spec);
		}
		return {std::move(columns[0]), std::move(columns[1])};
	}
	return ParseLegacyWindowColumn(spec);
}

string RefreshMetadata::SerializeWindowColumns(const vector<string> &columns, optional<bool> requires_result_diff,
                                               bool recovered, const Value &creation_collation) {
	if (requires_result_diff) {
		auto result = WINDOW_COLUMN_LIST_PREFIX + SqlUtils::JsonArray(columns) + ",\"requires_result_diff\":\"" +
		              (*requires_result_diff ? "true" : "false") + "\"";
		if (recovered) {
			result += ",\"recovered\":\"true\"";
		}
		if (!creation_collation.IsNull()) {
			result += ",\"creation_collation\":" + SqlUtils::JsonQuote(creation_collation.ToString());
		}
		return result + "}";
	}
	for (const auto &spec : columns) {
		if (StringUtil::StartsWith(spec, VIEW_LIST_JSON_PREFIX)) {
			// Identify the format at the list level. A legacy column name can
			// itself have exactly the same spelling as an encoded mapping.
			return WINDOW_COLUMN_LIST_PREFIX + SqlUtils::JsonArray(columns) + "}";
		}
	}
	return SerializeViewList(columns);
}

vector<string> RefreshMetadata::ReadWindowColumns(const string &view_name, const string &column,
                                                  optional<bool> *requires_result_diff, bool *recovered) {
	auto text = ReadViewString(view_name, column);
	if (requires_result_diff) {
		requires_result_diff->reset();
	}
	if (recovered) {
		string flag;
		*recovered = StringUtil::StartsWith(text, WINDOW_COLUMN_LIST_PREFIX) &&
		             MetadataJson::ExtractJsonString(text, "recovered", flag) && flag == "true";
	}
	if (StringUtil::StartsWith(text, WINDOW_COLUMN_LIST_PREFIX)) {
		vector<string> columns;
		if (!MetadataJson::ExtractJsonStringArray(text, "window_columns", columns)) {
			throw InvalidInputException("Invalid OpenIVM window column list for view '%s'", view_name);
		}
		if (requires_result_diff) {
			string flag;
			if (MetadataJson::ExtractJsonString(text, "requires_result_diff", flag)) {
				*requires_result_diff = (flag != "false");
			}
		}
		return columns;
	}
	auto columns = DecodeViewList(text);
	for (auto &spec : columns) {
		if (StringUtil::StartsWith(spec, VIEW_LIST_JSON_PREFIX)) {
			auto legacy = ParseLegacyWindowColumn(spec);
			spec = SerializeWindowColumn(legacy.first, legacy.second);
		}
	}
	return columns;
}

vector<string> RefreshMetadata::GetWindowPartitionColumns(const string &view_name, optional<bool> *requires_result_diff,
                                                          bool *recovered) {
	return ReadWindowColumns(view_name, "group_columns", requires_result_diff, recovered);
}

Value RefreshMetadata::GetWindowCreationCollation(const string &view_name) {
	auto text = ReadViewString(view_name, "group_columns");
	string collation;
	if (StringUtil::StartsWith(text, WINDOW_COLUMN_LIST_PREFIX) &&
	    MetadataJson::ExtractJsonString(text, "creation_collation", collation)) {
		return Value(std::move(collation));
	}
	return Value();
}

vector<string> RefreshMetadata::GetWindowOrderColumns(const string &view_name) {
	return ReadWindowColumns(view_name, "window_order_columns");
}

vector<string> RefreshMetadata::GetAggregateTypes(const string &view_name) {
	return ReadViewList(view_name, "aggregate_types");
}

string RefreshMetadata::GetHavingPredicate(const string &view_name) {
	return ReadViewString(view_name, "having_predicate");
}

string RefreshMetadata::GetGroupRecomputeAffectedQuery(const string &view_name) {
	return ReadViewString(view_name, "group_recompute_affected_query");
}

GroupRecomputeAffectedMode RefreshMetadata::GetGroupRecomputeAffectedMode(const string &view_name) {
	auto text = ReadViewString(view_name, "group_recompute_affected_mode");
	for (idx_t i = 0; i < std::size(GROUP_RECOMPUTE_MODE_NAMES); i++) {
		if (StringUtil::CIEquals(text, GROUP_RECOMPUTE_MODE_NAMES[i])) {
			return static_cast<GroupRecomputeAffectedMode>(i);
		}
	}
	return GroupRecomputeAffectedMode::CURRENT_DIFF;
}

int64_t RefreshMetadata::GetRefreshInterval(const string &view_name) {
	auto value = ReadViewValue(view_name, "refresh_interval");
	return value.IsNull() ? -1 : value.GetValue<int64_t>();
}

vector<RefreshMetadata::ScheduledView> RefreshMetadata::GetScheduledViews() {
	// Scheduler metadata belongs to native catalogs or an explicit metadata location.
	// Scanning duckdb_tables() also opens external catalogs, taking DuckLake/SQLite
	// read locks while a foreground refresh may be committing its writes.
	string query;
	for (auto &location : MetadataLocator::All(con, openivm::VIEWS_TABLE)) {
		auto catalog_literal = "'" + SqlUtils::EscapeValue(location.catalog) + "'";
		auto schema_literal = "'" + SqlUtils::EscapeValue(location.schema) + "'";
		if (!query.empty()) {
			query += " UNION ALL ";
		}
		query += "SELECT v.view_name, COALESCE(v.view_catalog, " + catalog_literal +
		         "), "
		         "COALESCE(v.view_schema, 'main'), v.refresh_interval, "
		         "(SELECT MIN(d.last_update) FROM " +
		         location.Table(openivm::DELTA_TABLES_TABLE) + " d WHERE d.view_name = v.view_name), " +
		         catalog_literal + ", " + schema_literal + ", COALESCE(v.view_sql_name, v.view_name) FROM " +
		         location.Table(openivm::VIEWS_TABLE) + " v WHERE v.refresh_interval IS NOT NULL";
	}
	if (query.empty()) {
		return {};
	}
	// The daemon prunes saved errors only after it has a complete inventory.
	auto result = SqlUtils::QueryOrThrow(con, query, "Cannot enumerate scheduled materialized views: %s");
	vector<ScheduledView> views;
	auto &rows = result->Collection();
	for (size_t i = 0; i < result->RowCount(); i++) {
		ScheduledView sv;
		sv.metadata_catalog = rows.GetValue(5, i).ToString();
		sv.metadata_schema = rows.GetValue(6, i).ToString();
		sv.view_name = rows.GetValue(0, i).ToString();
		sv.catalog_name = StringOr(rows.GetValue(1, i), "");
		sv.schema_name = StringOr(rows.GetValue(2, i), DEFAULT_SCHEMA);
		sv.interval_seconds = rows.GetValue(3, i).GetValue<int64_t>();
		sv.last_update = StringOr(rows.GetValue(4, i), "");
		sv.display_name = sv.schema_name + "." + rows.GetValue(7, i).ToString();
		views.push_back(sv);
	}
	std::sort(views.begin(), views.end(), [](const ScheduledView &left, const ScheduledView &right) {
		return std::tie(left.metadata_catalog, left.metadata_schema, left.view_name) <
		       std::tie(right.metadata_catalog, right.metadata_schema, right.view_name);
	});
	return views;
}

string RefreshMetadata::BuildDeltaConsumersSQL(const string &target, const string &metadata_key,
                                               const string &delta_metadata_table,
                                               const vector<string> &delta_metadata_tables,
                                               const string &source_catalog, const string &source_schema,
                                               SqlDialect dialect) {
	string qtarget = target.find('.') == string::npos ? SqlUtils::QuoteIdentifier(target) : target;
	auto metadata_table = delta_metadata_table.empty() ? string(openivm::DELTA_TABLES_TABLE) : delta_metadata_table;
	auto consumers = "SELECT last_update FROM " + metadata_table +
	                 " WHERE table_name = " + DialectQuoteString(metadata_key, dialect);
	auto parts = SqlUtils::ParseQualifiedIdentifier(qtarget);
	if (parts.size() == 3) {
		// Consumers are keyed by the source, which an internal-schema delta does not reveal.
		auto predicate = source_catalog.empty() ? SourcePredicate(parts[2], parts[0], parts[1], dialect)
		                                        : SourcePredicate(metadata_key, source_catalog, source_schema, dialect);
		consumers = "SELECT last_update FROM " + metadata_table + " WHERE " + predicate;
		for (auto &other : delta_metadata_tables) {
			if (!StringUtil::CIEquals(other, metadata_table)) {
				consumers += " UNION ALL SELECT last_update FROM " + other + " WHERE " + predicate;
			}
		}
	}
	return consumers;
}

string RefreshMetadata::BuildDeltaCleanupSQL(const string &target, const string &metadata_key,
                                             const string &delta_metadata_table, vector<string> *deferred_cleanup,
                                             const vector<string> &delta_metadata_tables, const string &source_catalog,
                                             const string &source_schema, const string &data_catalog,
                                             bool join_consumers, SqlDialect dialect) {
	string qtarget = target.find('.') == string::npos ? SqlUtils::QuoteIdentifier(target) : target;
	auto consumers = BuildDeltaConsumersSQL(qtarget, metadata_key, delta_metadata_table, delta_metadata_tables,
	                                        source_catalog, source_schema, dialect);
	// Rows no consumer still needs: all of them without consumers, else those before the minimum watermark.
	auto sql =
	    join_consumers
	        ? "DELETE FROM " + qtarget + " AS openivm_d USING (SELECT COUNT(*) AS n, MIN(last_update) AS m FROM (" +
	              consumers + ") consumers) openivm_c WHERE openivm_c.n = 0 OR openivm_d." +
	              string(openivm::TIMESTAMP_COL) + " < openivm_c.m;\n"
	        : "DELETE FROM " + qtarget + " WHERE NOT EXISTS (" + consumers + ") OR " + string(openivm::TIMESTAMP_COL) +
	              " < (SELECT MIN(last_update) FROM (" + consumers + ") consumers);\n";
	auto parts = SqlUtils::ParseQualifiedIdentifier(qtarget);
	if (deferred_cleanup && parts.size() == 3) {
		auto metadata_table = delta_metadata_table.empty() ? string(openivm::DELTA_TABLES_TABLE) : delta_metadata_table;
		auto metadata_parts = SqlUtils::ParseQualifiedIdentifier(metadata_table);
		// Inline cleanup must write the database the refresh's data transaction writes; a
		// source delta stored next to separately placed metadata is in another one.
		bool outside_data = !data_catalog.empty() && !StringUtil::CIEquals(parts[0], data_catalog);
		if ((metadata_parts.size() == 3 && !StringUtil::CIEquals(parts[0], metadata_parts[0])) || outside_data) {
			// Only housekeeping crosses the native write boundary. MV state and its
			// watermark commit together; cleanup reads the committed consumer minimum.
			deferred_cleanup->push_back(std::move(sql));
			return "";
		}
	}
	return sql;
}

// --- DuckLake support ---

string RefreshMetadata::GetCatalogType(const string &view_name, const string &table_name) {
	return StringOr(ReadDeltaValue(view_name, table_name, "catalog_type"), "duckdb");
}

bool RefreshMetadata::IsDuckLakeTable(const string &view_name, const string &table_name) {
	return GetCatalogType(view_name, table_name) == "ducklake";
}

bool RefreshMetadata::IsDuckLakeCatalog(const string &catalog_name) {
	return MetadataLocator::IsCatalogType(con, catalog_name, "ducklake");
}

bool RefreshMetadata::IsNativeCatalog(const string &catalog_name) {
	return MetadataLocator::IsNativeCatalog(con, catalog_name);
}

// Bind and read DuckLake's snapshot function directly so the query pragma can use
// the caller's transaction without re-entering the locked SQL query interface.
static int64_t GetTransactionalDuckLakeSnapshot(ClientContext &context, const string &catalog_name,
                                                const char *function_name = "ducklake_current_snapshot") {
	auto &entry = Catalog::GetEntry<TableFunctionCatalogEntry>(
	    context, QualifiedName(Identifier(SYSTEM_CATALOG), Identifier(DEFAULT_SCHEMA), Identifier(function_name)));
	BoundTableFunction function(*entry.functions.GetFunctionByOffset(0));
	vector<Value> arguments {Value(catalog_name)};
	named_argument_map_t named_arguments;
	vector<LogicalType> input_types, result_types;
	vector<Identifier> input_names, result_names;
	TableFunctionRef ref;
	TableFunctionBindInput bind_input(arguments, named_arguments, input_types, input_names,
	                                  function.function_info.get(), nullptr, function, ref);
	auto bind_data = function.bind(context, bind_input, result_types, result_names);
	TableFunctionInitInput init_input(bind_data.get(), vector<column_t> {0}, {}, nullptr);
	auto global_state = function.init_global(context, init_input);
	TableFunctionInput scan_input(bind_data.get(), nullptr, global_state.get());
	DataChunk result;
	result.Initialize(Allocator::Get(context), result_types);
	function.function(context, scan_input, result);
	return result.size() == 0 || result.GetValue(0, 0).IsNull() ? -1 : result.GetValue(0, 0).GetValue<int64_t>();
}

int64_t ReadDuckLakeRefreshSnapshot(Connection &con, const string &catalog_name, bool prefer_committed) {
	// Bind directly on the same connection as the SQL form. Every check needs its
	// own read, including the check for concurrent writes after the refresh.
	int64_t snapshot = -1;
	con.context->RunFunctionInTransaction([&] {
		if (prefer_committed) {
			snapshot = GetTransactionalDuckLakeSnapshot(*con.context, catalog_name, "ducklake_last_committed_snapshot");
		}
		if (snapshot < 0) {
			snapshot = GetTransactionalDuckLakeSnapshot(*con.context, catalog_name);
		}
	});
	return snapshot;
}

int64_t RefreshMetadata::GetDuckLakeSourceSnapshot(const string &catalog_name) {
	if (view_record && !snapshot_context && !view_record->invalidated) {
		auto pin = view_record->source_snapshots.find(catalog_name);
		if (pin != view_record->source_snapshots.end() && pin->second >= 0) {
			return pin->second;
		}
	}
	return GetCurrentDuckLakeSnapshot(catalog_name);
}

int64_t RefreshMetadata::GetCurrentDuckLakeSnapshot(const string &catalog_name) {
	if (catalog_name.empty()) {
		return -1;
	}
	if (snapshot_context) {
		return GetTransactionalDuckLakeSnapshot(*snapshot_context, catalog_name);
	}
	auto result = SqlUtils::QueryOrThrow<InvalidInputException>(
	    con, "SELECT id FROM system.main.ducklake_current_snapshot(" + Value(catalog_name).ToSQLString() + ")",
	    "Could not read current snapshot of catalog '%s': %s", catalog_name);
	if (result->RowCount() == 0 || result->Collection().GetValue(0, 0).IsNull()) {
		return -1;
	}
	return result->Collection().GetValue(0, 0).GetValue<int64_t>();
}

int64_t RefreshMetadata::GetLastSnapshotId(const string &view_name, const string &table_name) {
	auto value = ReadDeltaValue(view_name, table_name, "last_snapshot_id");
	return value.IsNull() ? -1 : value.GetValue<int64_t>();
}

string RefreshMetadata::DuckLakeSQLiteCatalog(Connection &con, const string &catalog_name) {
	auto name = "__ducklake_metadata_" + catalog_name;
	auto db = DatabaseManager::Get(*con.context->db).GetDatabase(Identifier(name));
	return db && db->GetCatalog().GetCatalogType() == "sqlite" ? name : string();
}

static string DuckLakeTablesAt(const string &catalog_name, const string &schema_name, const string &snapshot_expr) {
	string catalog_prefix = SqlUtils::QuoteIdentifier("__ducklake_metadata_" + catalog_name) + ".";
	string schema_filter = schema_name.empty() ? "main" : schema_name;
	auto visible = [&](const string &alias) {
		return alias + ".begin_snapshot <= " + snapshot_expr + " AND (" + alias + ".end_snapshot IS NULL OR " + alias +
		       ".end_snapshot > " + snapshot_expr + ")";
	};
	return catalog_prefix + "ducklake_table t JOIN " + catalog_prefix +
	       "ducklake_schema s ON t.schema_id = s.schema_id WHERE " + visible("t") + " AND " + visible("s") + " AND " +
	       SqlUtils::IdentifierEqualsSQL("s.schema_name", Value(schema_filter).ToSQLString());
}

static string BuildDuckLakeTableAtSQL(const string &catalog_name, const string &schema_name, const string &table_name,
                                      const string &snapshot_expr, const char *projection) {
	return string("SELECT ") + projection + " FROM " + DuckLakeTablesAt(catalog_name, schema_name, snapshot_expr) +
	       " AND " + SqlUtils::IdentifierEqualsSQL("t.table_name", Value(table_name).ToSQLString()) +
	       " ORDER BY t.table_id DESC LIMIT 1";
}

static string LookupDuckLakeTableVersions(Connection &con, const string &catalog_name, const string &schema_name,
                                          const vector<string> &table_names, int64_t snapshot_id) {
	auto at = to_string(snapshot_id);
	auto sqlite = RefreshMetadata::DuckLakeSQLiteCatalog(con, catalog_name);
	vector<string> requested;
	if (!sqlite.empty()) {
		// Push name and validity tests into SQLite. Its NOCASE only folds ASCII, just like catalog lookup.
		// Bind user names as data, and keep each caller's spelling in case sources differ only in case.
		vector<string> params;
		for (auto &table : table_names) {
			requested.push_back("(?)");
			params.push_back(Value(table).ToSQLString());
		}
		params.push_back(Value(schema_name.empty() ? "main" : schema_name).ToSQLString());
		auto query = "WITH p(requested) AS (VALUES " + StringUtil::Join(requested, ", ") +
		             ") SELECT t.table_id, t.begin_snapshot, p.requested FROM p JOIN main.ducklake_table t "
		             "ON t.table_name = p.requested COLLATE NOCASE JOIN main.ducklake_schema s USING (schema_id) "
		             "WHERE s.schema_name = ? COLLATE NOCASE AND t.begin_snapshot <= " +
		             at + " AND (t.end_snapshot IS NULL OR t.end_snapshot > " + at + ") AND s.begin_snapshot <= " + at +
		             " AND (s.end_snapshot IS NULL OR s.end_snapshot > " + at + ") ORDER BY t.table_id DESC";
		return "SELECT table_id::BIGINT, begin_snapshot::BIGINT, requested FROM system.main.sqlite_query(" +
		       Value(sqlite).ToSQLString() + ", " + Value(query).ToSQLString() + ", params = row(" +
		       StringUtil::Join(params, ", ") + "))";
	}
	if (table_names.size() == 1) {
		return BuildDuckLakeTableAtSQL(catalog_name, schema_name, table_names.front(), at,
		                               "t.table_id, t.begin_snapshot");
	}
	for (auto &table : table_names) {
		requested.push_back("(" + Value(table).ToSQLString() + ")");
	}
	return "SELECT t.table_id, t.begin_snapshot, p.requested FROM (VALUES " + StringUtil::Join(requested, ", ") +
	       ") p(requested), " + DuckLakeTablesAt(catalog_name, schema_name, at) + " AND " +
	       SqlUtils::IdentifierEqualsSQL("t.table_name", "p.requested") + " ORDER BY t.table_id DESC";
}

void RefreshMetadata::PrefetchDuckLakeTableIds(const string &catalog_name, const string &schema_name,
                                               const vector<string> &table_names, int64_t snapshot_id) {
	if (table_names.size() < 2 || snapshot_id < 0 || !view_record || snapshot_context || view_record->invalidated) {
		return;
	}
	auto result = con.Query(LookupDuckLakeTableVersions(con, catalog_name, schema_name, table_names, snapshot_id));
	if (result->HasError()) {
		return;
	}
	for (auto &row : result->Collection().GetRows()) {
		if (row.GetValue(0).IsNull() || row.GetValue(1).IsNull()) {
			continue;
		}
		auto key = SqlUtils::FullName(catalog_name, schema_name, row.GetValue(2).ToString());
		// First match wins, just like ORDER BY table_id DESC LIMIT 1 in the individual lookup.
		pinned_tables.emplace(key, DuckLakeTableVersion {row.GetValue(0).GetValue<int64_t>(),
		                                                 row.GetValue(1).GetValue<int64_t>(), snapshot_id});
	}
}

RefreshMetadata::DuckLakeTableVersion RefreshMetadata::ReadDuckLakeTableAt(const string &catalog_name,
                                                                           const string &schema_name,
                                                                           const string &table_name,
                                                                           int64_t snapshot_id) {
	if (catalog_name.empty() || table_name.empty() || snapshot_id < 0) {
		return {};
	}
	auto name = SqlUtils::FullName(catalog_name, schema_name, table_name);
	if (view_record && !snapshot_context && !view_record->invalidated) {
		auto version = pinned_tables.find(name);
		if (version != pinned_tables.end() && version->second.snapshot == snapshot_id) {
			return version->second;
		}
	}
	auto result = con.Query(LookupDuckLakeTableVersions(con, catalog_name, schema_name, {table_name}, snapshot_id));
	if (result->HasError() || result->RowCount() == 0 || result->Collection().GetValue(0, 0).IsNull()) {
		return {};
	}
	DuckLakeTableVersion current {result->Collection().GetValue(0, 0).GetValue<int64_t>(),
	                              result->Collection().GetValue(1, 0).GetValue<int64_t>(), snapshot_id};
	if (view_record && !snapshot_context && !view_record->invalidated) {
		pinned_tables[name] = current;
	}
	return current;
}

RefreshMetadata::DuckLakeSourceIdentity
RefreshMetadata::ResolveDuckLakeSourceIdentity(const string &view_name, const string &table_name,
                                               const string &catalog_name, const string &schema_name,
                                               int64_t last_snapshot_id, int64_t current_snapshot_id) {
	DuckLakeSourceIdentity identity;
	// The leased refresh has already loaded this row. Only an exact source
	// match may reuse it: older metadata also permits bare table names.
	auto stored_id = CachedValue(view_name, "source_table_id", &table_name);
	auto catalog = CachedValue(view_name, "source_catalog", &table_name);
	auto schema = CachedValue(view_name, "source_schema", &table_name);
	if (stored_id && catalog && schema && !catalog->IsNull() && !schema->IsNull() &&
	    catalog->ToString() == catalog_name && schema->ToString() == schema_name) {
		identity.stored_table_id = stored_id->IsNull() ? -1 : stored_id->GetValue<int64_t>();
	} else {
		auto result = SqlUtils::QueryOrThrow<InvalidInputException>(
		    con,
		    "SELECT source_table_id FROM " + string(openivm::DELTA_TABLES_TABLE) + " WHERE " +
		        ViewKeyPredicate(view_name) + " AND " + SourcePredicate(table_name, catalog_name, schema_name),
		    "Could not read source_table_id for '%s' of materialized view '%s': %s", table_name, view_name);
		if (result->RowCount() > 0 && !result->Collection().GetValue(0, 0).IsNull()) {
			identity.stored_table_id = result->Collection().GetValue(0, 0).GetValue<int64_t>();
		}
	}
	auto source_name = SourceTableName(table_name, catalog_name, schema_name);
	auto current = ReadDuckLakeTableAt(catalog_name, schema_name, source_name, current_snapshot_id);
	identity.current_table_id = current.table_id;
	identity.begin_snapshot = current.begin_snapshot;
	identity.resolved = identity.current_table_id >= 0;
	if (identity.resolved) {
		auto previous_id = identity.stored_table_id;
		if (previous_id < 0 || (previous_id == current.table_id && current.begin_snapshot > last_snapshot_id)) {
			// An older build could store the replacement ID before refreshing. A
			// table version that starts after the watermark cannot verify that ID.
			previous_id = last_snapshot_id == current_snapshot_id
			                  ? current.table_id
			                  : GetDuckLakeTableIdAt(catalog_name, schema_name, source_name, last_snapshot_id);
		}
		identity.changed = previous_id != identity.current_table_id;
		OPENIVM_DEBUG_PRINT("[DuckLake] Probed source identity for %s.%s: %lld -> %lld\n", view_name.c_str(),
		                    table_name.c_str(), static_cast<long long>(previous_id),
		                    static_cast<long long>(identity.current_table_id));
	}
	return identity;
}

int64_t RefreshMetadata::GetDuckLakeTableIdAt(const string &catalog_name, const string &schema_name,
                                              const string &table_name, int64_t snapshot_id) {
	return ReadDuckLakeTableAt(catalog_name, schema_name, table_name, snapshot_id).table_id;
}

string RefreshMetadata::BuildDuckLakeTableIdAtSQL(const string &catalog_name, const string &schema_name,
                                                  const string &table_name, const string &snapshot_expr) {
	return BuildDuckLakeTableAtSQL(catalog_name, schema_name, table_name, snapshot_expr, "t.table_id");
}

string RefreshMetadata::ViewKeyPredicate(const string &view_name, const string &column, SqlDialect dialect) {
	return column + (dialect == SqlDialect::DUCKDB ? " COLLATE \"binary\"" : "") + " = " +
	       DialectQuoteString(view_name, dialect);
}

string RefreshMetadata::DeltaSourceKeyPredicate(const string &view_name, const string &table_name, SqlDialect dialect) {
	return ViewKeyPredicate(view_name, "view_name", dialect) + " AND table_name" +
	       (dialect == SqlDialect::DUCKDB ? " COLLATE \"binary\"" : "") + " = " +
	       DialectQuoteString(table_name, dialect);
}

string RefreshMetadata::BuildDuckLakeRefreshMetadataSQL(const string &view_name, const vector<string> &table_names,
                                                        const string &snapshot_expr, const string &delta_metadata_table,
                                                        const string &source_table_id_expr, SqlDialect dialect) {
	auto metadata_table = delta_metadata_table.empty() ? string(openivm::DELTA_TABLES_TABLE) : delta_metadata_table;
	string predicate;
	if (table_names.size() == 1) {
		predicate = DeltaSourceKeyPredicate(view_name, table_names.front(), dialect);
	} else {
		D_ASSERT(!table_names.empty() && source_table_id_expr.empty() && dialect == SqlDialect::DUCKDB);
		auto names = StringUtil::Join(table_names, table_names.size(), ", ",
		                              [&](const string &name) { return DialectQuoteString(name, dialect); });
		predicate = ViewKeyPredicate(view_name) + " AND table_name COLLATE \"binary\" IN (" + names + ")";
	}
	string identity_assignment = source_table_id_expr.empty() ? "" : ", source_table_id = " + source_table_id_expr;
	return "UPDATE " + metadata_table + " SET last_snapshot_id = " + snapshot_expr + identity_assignment +
	       ", last_update = " + string(openivm::UTC_NOW_SQL) + ", last_refresh_ts = " + string(openivm::UTC_NOW_SQL) +
	       " WHERE " + predicate + ";\n";
}

void RefreshMetadata::UpdateDuckLakeRefreshMetadata(const string &view_name, const vector<string> &table_names,
                                                    int64_t snapshot_id, int64_t source_table_id) {
	InvalidateView();
	auto result = con.Query(BuildDuckLakeRefreshMetadataSQL(view_name, table_names, to_string(snapshot_id), "",
	                                                        source_table_id < 0 ? "" : to_string(source_table_id)));
	if (result->HasError()) {
		throw Exception(ExceptionType::EXECUTOR, "Cannot update DuckLake refresh metadata: " + result->GetError());
	}
}

// --- Refresh history (learned cost model) ---

void RefreshMetadata::RecordRefreshHistory(const string &view_name, const string &method,
                                           double incremental_compute_est, double incremental_upsert_est,
                                           double recompute_compute_est, double recompute_replace_est,
                                           int64_t actual_duration_ms, idx_t max_history) {
	// The execution connection can still be using the definition's creation search path.
	auto history_table = CurrentLocation(con).Table(openivm::HISTORY_TABLE);
	// Remote metadata catalogs do not apply DuckDB column defaults; supply the key explicitly.
	auto result = con.Query("INSERT INTO " + history_table +
	                        " (view_name, refresh_timestamp, method, incremental_compute_est, incremental_upsert_est,"
	                        " recompute_compute_est, recompute_replace_est, actual_duration_ms)"
	                        " VALUES ('" +
	                        SqlUtils::EscapeValue(view_name) + "', CAST(current_timestamp AS TIMESTAMP), '" +
	                        SqlUtils::EscapeValue(method) + "', " + to_string(incremental_compute_est) + ", " +
	                        to_string(incremental_upsert_est) + ", " + to_string(recompute_compute_est) + ", " +
	                        to_string(recompute_replace_est) + ", " + to_string(actual_duration_ms) + ")");
	if (result->HasError()) {
		OPENIVM_DEBUG_PRINT("[HISTORY] Failed to record: %s\n", result->GetError().c_str());
		return;
	}

	// Prune old entries beyond the window
	con.Query("DELETE FROM " + history_table + " WHERE view_name = '" + SqlUtils::EscapeValue(view_name) +
	          "' AND refresh_timestamp NOT IN (SELECT refresh_timestamp FROM " + history_table +
	          " WHERE view_name = '" + SqlUtils::EscapeValue(view_name) + "' ORDER BY refresh_timestamp DESC LIMIT " +
	          to_string(max_history) + ")");
}

vector<RefreshMetadata::RefreshHistoryEntry> RefreshMetadata::GetRefreshHistory(const string &view_name,
                                                                                const string &method, idx_t limit) {
	// Select the cost components for the given method:
	// - 'full': use recompute_compute_est, recompute_replace_est
	// - 'incremental' / 'group_recompute' / 'window_partition' (anything else):
	//   use incremental_compute_est, incremental_upsert_est. The cost model writes the chosen
	//   strategy's compute/upsert cost into those columns at refresh time, so the
	//   regression learns weights specific to whichever non-full path the view uses.
	bool is_full = (method == "full");
	string col1 = is_full ? "recompute_compute_est" : "incremental_compute_est";
	string col2 = is_full ? "recompute_replace_est" : "incremental_upsert_est";

	auto history_table = CurrentLocation(con).Table(openivm::HISTORY_TABLE);
	auto result =
	    con.Query("SELECT " + col1 + ", " + col2 + ", actual_duration_ms FROM " + history_table +
	              " WHERE view_name = '" + SqlUtils::EscapeValue(view_name) + "' AND method = '" +
	              SqlUtils::EscapeValue(method) + "' ORDER BY refresh_timestamp ASC LIMIT " + to_string(limit));

	vector<RefreshHistoryEntry> entries;
	if (result->HasError() || result->RowCount() == 0) {
		return entries;
	}
	for (idx_t i = 0; i < result->RowCount(); i++) {
		RefreshHistoryEntry entry;
		entry.compute_est = result->Collection().GetValue(0, i).GetValue<double>();
		entry.upsert_est = result->Collection().GetValue(1, i).GetValue<double>();
		entry.actual_ms = result->Collection().GetValue(2, i).GetValue<double>();
		entries.push_back(entry);
	}
	return entries;
}

// --- JSON metadata: each struct lists its fields once; MetadataJson::Write/Read serialize them. ---
using MetadataJson::Presence;

template <class IO>
static void Fields(IO &io, typename IO::template Field<DerivedAggregateOutput> &m) {
	io.Str("column", m.output_column);
	io.Str("expression", m.expression_sql);
}

template <class IO>
static void Fields(IO &io, typename IO::template Field<AggregateInput> &m) {
	io.Str("column", m.output_column);
	io.Str("aggregate", m.aggregate_type);
}

template <class IO>
static void Fields(IO &io, typename IO::template Field<RefreshMetadata::GroupRecomputeSourceOccurrence> &m) {
	io.Str("table", m.table_name);
	io.Index("count", m.count);
	io.Str("source_key", m.source_key, Presence::OPTIONAL);
	io.Str("exact_sum_input", m.exact_sum_input, Presence::OMIT_EMPTY);
	if (!m.exact_sum_input.empty()) {
		io.Arr("additional_keys", m.additional_keys, Presence::OPTIONAL);
	}
}

template <class IO>
static void Fields(IO &io, typename IO::template Field<RefreshMetadata::DistinctAuxMeta> &m) {
	io.Str("aux_table", m.aux_table);
	io.Arr("cols", m.cols);
	io.Arr("source_exprs", m.source_exprs, Presence::OPTIONAL);
	io.Str("source", m.source);
	io.Str("filter", m.filter, Presence::OPTIONAL); // empty without a WHERE clause
	io.Str("sum_arg", m.sum_arg);
	io.Str("sum_out", m.sum_out);
	io.Str("sum_input_expr", m.sum_input_expr, Presence::OPTIONAL);
	io.Str("selected_input_sql", m.selected_input_sql, Presence::OPTIONAL);
	io.Arr("selected_input_columns", m.selected_input_columns, Presence::OPTIONAL);
	io.Arr("selected_source_columns", m.selected_source_columns, Presence::OPTIONAL);
	io.Arr("selected_group_collations", m.selected_group_collations, Presence::OPTIONAL);
	io.Arr("sign_columns", m.sign_columns, Presence::OPTIONAL);
	io.Arr("selected_identity_exprs", m.selected_identity_exprs, Presence::OPTIONAL);
	io.Bool("representative_input", m.representative_input, Presence::OPTIONAL);
	io.Str("selected_view_sql", m.selected_view_sql, Presence::OPTIONAL);
	io.Str("post_filter", m.post_filter, Presence::OPTIONAL);
}

template <class IO>
static void Fields(IO &io, typename IO::template Field<RefreshMetadata::CountDistinctAuxMeta> &m) {
	io.Str("aux_table", m.aux_table);
	io.Str("source", m.source);
	io.Arr("group_cols", m.group_cols);
	io.Arr("group_source_exprs", m.group_source_exprs, Presence::OPTIONAL);
	io.Str("distinct_col", m.distinct_col);
	io.Str("distinct_expr", m.distinct_expr);
	io.Str("output_col", m.output_col);
	io.Str("filter", m.filter, Presence::OPTIONAL);
}

template <class IO>
static void Fields(IO &io, typename IO::template Field<RefreshMetadata::SemiAntiAuxMeta> &m) {
	io.Str("aux_table", m.aux_table);
	io.Enum("join_type", m.join_type, SEMI_ANTI_JOIN_TYPE_NAMES);
	io.Str("left_table", m.left_table);
	io.Bool("derived_left", m.derived_left, Presence::OPTIONAL);
	io.Bool("left_nonlinear", m.left_nonlinear, Presence::OPTIONAL);
	io.Str("left_scope_col", m.left_scope_col, Presence::OPTIONAL);
	io.Arr("left_scope_cols", m.left_scope_cols, Presence::OPTIONAL);
	io.Str("left_scope_collation", m.left_scope_collation, Presence::OPTIONAL);
	io.Str("left_alias", m.left_alias);
	io.Str("right_table", m.right_table);
	io.Bool("derived_right", m.derived_right, Presence::OPTIONAL);
	io.Bool("right_nonlinear", m.right_nonlinear, Presence::OPTIONAL);
	io.Bool("distinct_output", m.distinct_output, Presence::OPTIONAL);
	io.Str("right_alias", m.right_alias);
	io.Str("predicate", m.predicate);
	io.Str("post_filter", m.post_filter, Presence::OPTIONAL);
	io.Str("right_filter", m.right_filter, Presence::OPTIONAL);
	io.Bool("null_aware", m.null_aware, Presence::OPTIONAL);
	io.Str("null_aware_left_col", m.null_aware_left_col, Presence::OPTIONAL);
	io.Str("null_aware_right_expr", m.null_aware_right_expr, Presence::OPTIONAL);
	io.Arr("left_cols", m.left_cols);
	io.Arr("left_exprs", m.left_exprs, Presence::OPTIONAL);
	io.Arr("output_cols", m.output_cols);
}

template <class IO>
static void Fields(IO &io, typename IO::template Field<RefreshMetadata::WindowPartitionLineageOp> &m) {
	io.Enum("k", m.kind, WINDOW_LINEAGE_KIND_NAMES);
	io.Str("out", m.output_col);
	io.Str("source", m.source);
	io.Str("source_col", m.source_col);
	io.Str("source_cast", m.source_cast, Presence::OMIT_EMPTY);
	io.Str("null_fallback_col", m.null_fallback_col, Presence::OMIT_EMPTY);
	if (m.kind == WindowLineageKind::LOOKUP) {
		io.Str("lookup", m.lookup);
		io.Str("lookup_col", m.lookup_col);
		io.Str("lookup_out", m.lookup_out);
		io.Str("lookup_cast", m.lookup_cast, Presence::OMIT_EMPTY);
		io.Str("lookup_out_cast", m.lookup_out_cast, Presence::OMIT_EMPTY);
		io.Bool("null_safe", m.null_safe, Presence::OMIT_EMPTY);
	} else {
		io.Str("order_col", m.order_col, Presence::OMIT_EMPTY);
		io.Str("order_out", m.order_out, Presence::OMIT_EMPTY);
	}
}

template <class IO>
static void Fields(IO &io, typename IO::template Field<RefreshMetadata::ProjectionKeyLineage> &m) {
	io.Tag("k", "projection_key");
	io.Str("out", m.output_col);
	io.Str("key_source", m.key_source);
	io.Index("key_occ", m.key_occurrence);
	io.Str("key_col", m.key_col);
}

template <class IO>
static void Fields(IO &io, typename IO::template Field<RefreshMetadata::ProjectionKeyLineageArm> &m) {
	io.Str("source", m.source);
	io.Index("occ", m.occurrence);
	io.Str("source_col", m.source_col);
}

template <class IO>
static void Fields(IO &io, typename IO::template Field<RefreshMetadata::ProjectionKeyLineageStep> &m) {
	io.Str("table", m.table);
	io.Index("occ", m.occurrence);
	io.Str("lookup_col", m.lookup_col);
	io.Str("lookup_out", m.lookup_out);
}

template <class IO>
static void Fields(IO &io, typename IO::template Field<RefreshMetadata::LeftJoinKeySource> &m) {
	io.Tag("k", "left_join_key_source");
	io.Str("table", m.table);
	io.Index("occ", m.occurrence);
	io.Str("column", m.column);
	io.Str("cast_type", m.cast_type, Presence::OPTIONAL);
	io.Bool("cardinality_transition_check_safe", m.cardinality_transition_check_safe, Presence::OPTIONAL);
	io.Arr("identity_columns", m.identity_columns, Presence::OPTIONAL);
}

template <class IO>
static void Fields(IO &io, typename IO::template Field<RefreshMetadata::LeftJoinKeySource::LookupPatch> &m) {
	io.Str("table", m.table);
	io.Arr("view_keys", m.view_keys);
	io.Arr("lookup_keys", m.lookup_keys);
	io.Arr("columns", m.columns);
	io.Arr("expressions", m.expressions);
}

template <class IO>
static void Fields(IO &io, typename IO::template Field<RefreshMetadata::FullOuterScopeInput> &m) {
	io.Str("table", m.table);
	io.Index("occ", m.occurrence);
	io.Index("presence_index", m.presence_index);
}

template <class IO>
static void Fields(IO &io, typename IO::template Field<RefreshMetadata::LeftJoinNullableSources> &m) {
	io.Tag("k", "left_join_nullable");
	io.Bool("complete", m.complete, Presence::OPTIONAL);
	io.Arr("tables", m.tables, Presence::OPTIONAL);
}

template <class IO>
static void Fields(IO &io, typename IO::template Field<RefreshMetadata::FilteredGroupCountAuxMeta> &m) {
	io.Tag("kind", "filtered_group_count");
	io.Str("aux_table", m.aux_table);
	io.Str("source", m.source);
	io.Str("group_col", m.group_col);
	io.Str("sum_col", m.sum_col);
	io.Str("source_group_expr", m.source_group_expr, Presence::OPTIONAL);
	io.Str("source_sum_expr", m.source_sum_expr, Presence::OPTIONAL);
	io.Str("output_col", m.output_col);
	io.Str("op", m.comparison_op);
	io.Str("threshold", m.threshold_sql);
	io.Str("filter", m.filter, Presence::OPTIONAL);
}

template <class IO>
static void Fields(IO &io, typename IO::template Field<RefreshMetadata::LeftJoinSecondaryMeta> &m) {
	io.Tag("kind", "leftjoin_secondary");
	io.Str("sql", m.sql);
	io.Arr("preserved_cols", m.preserved_cols);
	io.Arr("inner_tables", m.inner_tables);
	io.Arr("inner_keys", m.inner_keys);
}

template <class T>
static vector<string> WriteEach(const vector<T> &values) {
	vector<string> objects;
	for (auto &value : values) {
		objects.push_back(MetadataJson::Write(value));
	}
	return objects;
}

// Keep usable entries even when the array is incomplete. Callers that need
// proof of a complete lineage must also check the return value.
template <class T, class VALID>
static bool ReadEach(const string &json, const string &key, vector<T> &values, VALID valid) {
	bool complete;
	for (auto &object : MetadataJson::ExtractJsonObjectsFromArray(json, key, complete)) {
		T value;
		if (MetadataJson::Read(object, value) && valid(value)) {
			values.push_back(std::move(value));
		} else {
			complete = false;
		}
	}
	return complete;
}

template <class T>
static bool ReadLineagePath(const string &json, const string &key, vector<T> &values) {
	if (!ReadEach(json, key, values, [](const T &) { return true; })) {
		values.clear();
	}
	return !values.empty();
}

// One entry of the lineage_json `items` array, selected by its "k".
static string ReadRefreshLineageEntry(const string &json, const string &kind) {
	for (auto &object : MetadataJson::ExtractJsonObjectsFromArray(json, "items")) {
		string object_kind;
		if (MetadataJson::ExtractJsonString(object, "k", object_kind) && object_kind == kind) {
			return object;
		}
	}
	return "";
}

vector<RefreshMetadata::GroupRecomputeSourceOccurrence>
RefreshMetadata::GetGroupRecomputeSourceOccurrences(const string &view_name) {
	vector<GroupRecomputeSourceOccurrence> occurrences;
	auto json = ReadViewString(view_name, "group_recompute_source_occurrences_json");
	for (auto &object : MetadataJson::ExtractJsonObjectsFromArray(json, "sources")) {
		GroupRecomputeSourceOccurrence occurrence;
		if (MetadataJson::Read(object, occurrence) && !occurrence.table_name.empty()) {
			occurrences.push_back(std::move(occurrence));
		}
	}
	return occurrences;
}

string
RefreshMetadata::GroupRecomputeSourceOccurrencesToJson(const vector<GroupRecomputeSourceOccurrence> &occurrences) {
	MetadataJson::Writer writer;
	writer.Objects("sources", WriteEach(occurrences));
	return writer.Finish();
}

DerivedAggregateOutputInfo RefreshMetadata::GetDerivedAggregateOutputs(const string &view_name) {
	DerivedAggregateOutputInfo info;
	const auto json = ReadViewString(view_name, "derived_aggregate_outputs_json");
	const bool has_complete_prefix = StringUtil::StartsWith(json, "{\"complete\":true,\"outputs\":[");
	if (!has_complete_prefix && !StringUtil::StartsWith(json, "{\"complete\":false,\"outputs\":[")) {
		return info;
	}
	bool outputs_ok = ReadEach(json, "outputs", info.outputs, [](const DerivedAggregateOutput &output) {
		return !output.output_column.empty() && !output.expression_sql.empty();
	});
	bool inputs_ok = ReadEach(json, "inputs", info.inputs, [](const AggregateInput &input) {
		return !input.output_column.empty() && !input.aggregate_type.empty();
	});
	info.complete = has_complete_prefix && outputs_ok && StringUtil::EndsWith(json, "]}") &&
	                (inputs_ok || json.find("\"inputs\"") == string::npos);
	return info;
}

string RefreshMetadata::DerivedAggregateOutputsToJson(const DerivedAggregateOutputInfo &info) {
	MetadataJson::Writer writer;
	writer.Raw("complete", info.complete ? "true" : "false");
	writer.Objects("outputs", WriteEach(info.outputs));
	if (!info.inputs.empty()) {
		writer.Objects("inputs", WriteEach(info.inputs));
	}
	return writer.Finish();
}

bool RefreshMetadata::GetDistinctAuxMeta(const string &view_name, DistinctAuxMeta &out) {
	auto json = ReadViewString(view_name, "distinct_aux_meta_json");
	if (!MetadataJson::Read(json, out)) {
		return false;
	}
	if (!out.selected_input_sql.empty() && (out.selected_input_columns.empty() || out.selected_source_columns.empty() ||
	                                        out.selected_source_columns.size() > out.cols.size())) {
		return false;
	}
	if (!out.selected_group_collations.empty() &&
	    out.selected_group_collations.size() != out.selected_source_columns.size()) {
		return false;
	}
	if (out.representative_input && MetadataJson::FindValue(json, "selected_group_collations") == string::npos) {
		out.selected_group_collations =
		    ReadDistinctRepresentativeCollations(GetViewQuery(view_name), out.selected_source_columns.size());
		if (!out.selected_group_collations.empty()) {
			out.repair_representative_collations = true;
			out.selected_input_sql = "SELECT " + out.RepresentativeKeys({}, true) + " FROM openivm_topk_candidates";
		}
	}
	for (auto &object : MetadataJson::ExtractJsonObjectsFromArray(json, "group_inputs")) {
		DerivedAggregateOutput input;
		if (!MetadataJson::Read(object, input)) {
			return false;
		}
		out.group_inputs.push_back(std::move(input));
	}
	return true;
}

string RefreshMetadata::DistinctAuxMetaToJson(const DistinctAuxMeta &meta) {
	MetadataJson::Writer writer;
	Fields(writer, meta);
	writer.Objects("group_inputs", WriteEach(meta.group_inputs));
	return writer.Finish();
}

template <>
string RefreshMetadata::ToJson(const LeftJoinKeySource &meta) {
	MetadataJson::Writer writer;
	Fields(writer, meta);
	if (!meta.patches.empty()) {
		writer.Objects("patches", WriteEach(meta.patches));
	}
	return writer.Finish();
}

template <class T>
string RefreshMetadata::ToJson(const T &meta) {
	return MetadataJson::Write(meta);
}
template string RefreshMetadata::ToJson(const CountDistinctAuxMeta &);
template string RefreshMetadata::ToJson(const SemiAntiAuxMeta &);
template string RefreshMetadata::ToJson(const LeftJoinNullableSources &);
template string RefreshMetadata::ToJson(const FilteredGroupCountAuxMeta &);
template string RefreshMetadata::ToJson(const LeftJoinSecondaryMeta &);

bool RefreshMetadata::GetCountDistinctAuxMeta(const string &view_name, CountDistinctAuxMeta &out) {
	return MetadataJson::Read(ReadViewString(view_name, "count_distinct_aux_meta_json"), out);
}

bool RefreshMetadata::GetSemiAntiAuxMeta(const string &view_name, SemiAntiAuxMeta &out) {
	return MetadataJson::Read(ReadViewString(view_name, "semi_anti_aux_meta_json"), out);
}

bool RefreshMetadata::WindowPartitionLineage::IsProven(const string &column) const {
	return proven_columns && std::any_of(proven_columns->begin(), proven_columns->end(),
	                                     [&](const string &proven) { return StringUtil::CIEquals(column, proven); });
}

bool RefreshMetadata::GetWindowPartitionLineage(const string &view_name, WindowPartitionLineage &out) {
	out = WindowPartitionLineage();
	auto json = ReadRefreshLineageEntry(ReadViewString(view_name, "lineage_json"), "window_partition");
	if (MetadataJson::FindValue(json, "proven_columns") != string::npos) {
		out.proven_columns.emplace();
		if (!MetadataJson::ExtractJsonStringArray(json, "proven_columns", *out.proven_columns)) {
			out.proven_columns->clear();
		}
	}
	if (!MetadataJson::ExtractJsonStringArray(json, "coalesce_columns", out.coalesce_columns)) {
		out.coalesce_columns.clear();
	}
	MetadataJson::ExtractJsonString(json, "coalesce_preserved_source", out.coalesce_preserved_source);
	idx_t proof_version = 0;
	MetadataJson::Reader(json).Index("input_delta_proof_version", proof_version, MetadataJson::Presence::OPTIONAL);
	out.input_delta_proven = proof_version == 2;
	MetadataJson::Reader(json).Bool("keyed_sources", out.keyed_sources, MetadataJson::Presence::OPTIONAL);
	WindowGlobalRank rank;
	bool ranked_groups = MetadataJson::ExtractJsonString(json, "group_rank_col", rank.rank_col) &&
	                     MetadataJson::ExtractJsonStringArray(json, "group_rank_order", rank.group_order) &&
	                     !rank.group_order.empty() &&
	                     MetadataJson::ExtractJsonString(json, "group_rank_sum", out.exact_sum_input);
	if ((ranked_groups || MetadataJson::ExtractJsonString(json, "rank_col", rank.rank_col)) &&
	    MetadataJson::ExtractJsonString(json, "rank_key", rank.key_col)) {
		MetadataJson::Reader reader(json);
		reader.Bool("rank_try_cast", rank.try_cast, MetadataJson::Presence::OPTIONAL);
		reader.Bool("rank_descending", rank.descending, MetadataJson::Presence::OPTIONAL);
		reader.Bool("rank_nulls_first", rank.nulls_first, MetadataJson::Presence::OPTIONAL);
		out.global_rank = std::move(rank);
	}
	bool derived = ReadLineagePath(json, "derived_keys", out.derived_keys) ||
	               ReadLineagePath(json, "nullable_derived_keys", out.derived_keys);
	if (MetadataJson::ExtractJsonString(json, "window_group_sum", out.exact_sum_input)) {
		return !out.exact_sum_input.empty() && ReadLineagePath(json, "summed_ops", out.ops);
	}
	return ReadLineagePath(json, "ops", out.ops) || derived;
}

string RefreshMetadata::WindowPartitionLineageToJson(const WindowPartitionLineage &lineage) {
	MetadataJson::Writer writer;
	writer.Tag("k", "window_partition");
	// A reader without the sum check must not use these partition keys.
	if (!lineage.global_rank && !lineage.exact_sum_input.empty()) {
		writer.Str("window_group_sum", lineage.exact_sum_input);
		writer.Objects("summed_ops", WriteEach(lineage.ops));
	} else {
		writer.Objects("ops", WriteEach(lineage.ops));
	}
	writer.Bool("input_delta_proven", lineage.input_delta_proven, MetadataJson::Presence::OMIT_EMPTY);
	if (lineage.input_delta_proven) {
		// Earlier proofs did not check whether a pre-cutoff aggregate could observe row order.
		writer.Index("input_delta_proof_version", 2);
	}
	writer.Bool("keyed_sources", lineage.keyed_sources, MetadataJson::Presence::OMIT_EMPTY);
	if (lineage.proven_columns) {
		writer.Arr("proven_columns", *lineage.proven_columns);
	}
	if (!lineage.coalesce_columns.empty()) {
		writer.Arr("coalesce_columns", lineage.coalesce_columns);
		writer.Str("coalesce_preserved_source", lineage.coalesce_preserved_source);
	}
	if (!lineage.derived_keys.empty()) {
		// Older readers cannot account for both branches of a COALESCE partition.
		auto name = lineage.derived_keys.front().null_fallback_col.empty() ? "derived_keys" : "nullable_derived_keys";
		writer.Objects(name, WriteEach(lineage.derived_keys));
	}
	if (lineage.global_rank) {
		// Older engines must never interpret multiple groups per key as one winner.
		if (!lineage.global_rank->group_order.empty()) {
			writer.Str("group_rank_col", lineage.global_rank->rank_col);
			writer.Arr("group_rank_order", lineage.global_rank->group_order);
			writer.Str("group_rank_sum", lineage.exact_sum_input);
		} else {
			writer.Str("rank_col", lineage.global_rank->rank_col);
		}
		writer.Str("rank_key", lineage.global_rank->key_col);
		writer.Bool("rank_try_cast", lineage.global_rank->try_cast);
		writer.Bool("rank_descending", lineage.global_rank->descending);
		writer.Bool("rank_nulls_first", lineage.global_rank->nulls_first);
	}
	return writer.Finish();
}

bool RefreshMetadata::GetProjectionKeyLineage(const string &view_name, ProjectionKeyLineage &out) {
	auto json = ReadRefreshLineageEntry(ReadViewString(view_name, "lineage_json"), "projection_key");
	if (!MetadataJson::Read(json, out)) {
		return false;
	}
	for (auto &object : MetadataJson::ExtractJsonObjectsFromArray(json, "arms")) {
		ProjectionKeyLineageArm arm;
		if (!MetadataJson::Read(object, arm)) {
			return false;
		}
		// Older arms store each step as "table|occurrence|lookup_col|lookup_out".
		vector<string> steps;
		if (MetadataJson::ExtractJsonStringArray(object, "steps", steps)) {
			for (auto &step_text : steps) {
				auto parts = StringUtil::Split(step_text, '|');
				ProjectionKeyLineageStep step;
				if (parts.size() != 4 || !MetadataJson::ParseIndex(parts[1], step.occurrence)) {
					return false;
				}
				step.table = std::move(parts[0]);
				step.lookup_col = std::move(parts[2]);
				step.lookup_out = std::move(parts[3]);
				arm.steps.push_back(std::move(step));
			}
		} else if (!ReadLineagePath(object, "path", arm.steps)) {
			return false;
		}
		out.arms.push_back(std::move(arm));
	}
	return !out.arms.empty();
}

string RefreshMetadata::ProjectionKeyLineageToJson(const ProjectionKeyLineage &lineage) {
	vector<string> arms;
	for (auto &arm : lineage.arms) {
		MetadataJson::Writer arm_writer;
		Fields(arm_writer, arm);
		if (std::any_of(arm.steps.begin(), arm.steps.end(), [](const ProjectionKeyLineageStep &step) {
			    return step.table.find('|') != string::npos || step.lookup_col.find('|') != string::npos ||
			           step.lookup_out.find('|') != string::npos;
		    })) {
			arm_writer.Objects("path", WriteEach(arm.steps));
		} else {
			vector<string> steps;
			for (auto &step : arm.steps) {
				steps.push_back(step.table + "|" + to_string(step.occurrence) + "|" + step.lookup_col + "|" +
				                step.lookup_out);
			}
			arm_writer.Arr("steps", steps);
		}
		arms.push_back(arm_writer.Finish());
	}
	MetadataJson::Writer writer;
	Fields(writer, lineage);
	writer.Objects("arms", arms);
	return writer.Finish();
}

bool RefreshMetadata::GetLeftJoinKeySource(const string &view_name, LeftJoinKeySource &out) {
	auto json = ReadRefreshLineageEntry(ReadViewString(view_name, "lineage_json"), "left_join_key_source");
	if (!MetadataJson::Read(json, out)) {
		return false;
	}
	ReadLineagePath(json, "patches", out.patches);
	return true;
}

vector<RefreshMetadata::FullOuterScope> RefreshMetadata::GetFullOuterScopes(const string &view_name) {
	vector<FullOuterScope> scopes;
	auto json = ReadRefreshLineageEntry(ReadViewString(view_name, "lineage_json"), "full_outer_scopes");
	if (json.empty()) {
		return scopes;
	}
	for (auto &object : MetadataJson::ExtractJsonObjectsFromArray(json, "scopes")) {
		FullOuterScope scope;
		bool complete = true;
		for (idx_t side = 0; side < 2; side++) {
			auto &source = side == 0 ? scope.left : scope.right;
			string prefix = side == 0 ? "left_" : "right_";
			complete = complete && MetadataJson::ExtractJsonString(object, prefix + "key", source.key_column) &&
			           MetadataJson::ExtractJsonString(object, prefix + "presence", source.presence_column);
			for (auto &input_json : MetadataJson::ExtractJsonObjectsFromArray(object, prefix + "inputs")) {
				FullOuterScopeInput input;
				complete = MetadataJson::Read(input_json, input) && complete;
				source.inputs.push_back(std::move(input));
			}
			complete = complete && !source.inputs.empty();
		}
		if (complete) {
			scopes.push_back(std::move(scope));
		}
	}
	return scopes;
}

string RefreshMetadata::FullOuterScopesToJson(const vector<FullOuterScope> &scopes) {
	vector<string> objects;
	for (auto &scope : scopes) {
		vector<string> fields;
		for (idx_t side = 0; side < 2; side++) {
			auto &source = side == 0 ? scope.left : scope.right;
			string prefix = side == 0 ? "left_" : "right_";
			fields.push_back(SqlUtils::JsonQuote(prefix + "key") + ":" + SqlUtils::JsonQuote(source.key_column));
			fields.push_back(SqlUtils::JsonQuote(prefix + "presence") + ":" +
			                 SqlUtils::JsonQuote(source.presence_column));
			auto inputs = WriteEach(source.inputs);
			fields.push_back(SqlUtils::JsonQuote(prefix + "inputs") + ":[" + StringUtil::Join(inputs, ",") + "]");
		}
		objects.push_back("{" + StringUtil::Join(fields, ",") + "}");
	}
	return "{\"k\":\"full_outer_scopes\",\"scopes\":[" + StringUtil::Join(objects, ",") + "]}";
}

bool RefreshMetadata::GetLeftJoinNullableSources(const string &view_name, LeftJoinNullableSources &out) {
	return MetadataJson::Read(ReadRefreshLineageEntry(ReadViewString(view_name, "lineage_json"), "left_join_nullable"),
	                          out);
}

bool RefreshMetadata::GetFilteredGroupCountAuxMeta(const string &view_name, FilteredGroupCountAuxMeta &out) {
	return MetadataJson::Read(ReadViewString(view_name, "aggregate_decomposition_json"), out);
}

// Metadata written before the side lists were JSON arrays fails to parse; refresh then group-recomputes.
bool RefreshMetadata::GetLeftJoinSecondaryMeta(const string &view_name, LeftJoinSecondaryMeta &out) {
	return MetadataJson::Read(ReadViewString(view_name, "leftjoin_secondary_meta_json"), out);
}

string RefreshMetadata::DistinctAuxMeta::InternalColumn(const string &name) const {
	string result = name;
	auto matches = [&](const string &column) {
		return StringUtil::CIEquals(column, result);
	};
	while (std::any_of(cols.begin(), cols.end(), matches) ||
	       std::any_of(selected_input_columns.begin(), selected_input_columns.end(), matches)) {
		result += '_';
	}
	return result;
}

string RefreshMetadata::DistinctAuxMeta::RepresentativeKey(idx_t index, const string &alias) const {
	auto value = (alias.empty() ? "" : alias + ".") + SqlUtils::QuoteIdentifier(selected_source_columns[index]);
	if (!selected_group_collations.empty() && !selected_group_collations[index].empty()) {
		value += " COLLATE " + SqlUtils::QuoteIdentifier(selected_group_collations[index]);
	}
	return value;
}

string RefreshMetadata::DistinctAuxMeta::RepresentativeKeys(const string &alias, bool project) const {
	vector<string> keys;
	for (idx_t i = 0; i < selected_source_columns.size(); i++) {
		auto key = RepresentativeKey(i, alias);
		if (project && !selected_group_collations.empty() && !selected_group_collations[i].empty()) {
			key += " AS " + SqlUtils::QuoteIdentifier(selected_source_columns[i]);
		}
		keys.push_back(std::move(key));
	}
	return StringUtil::Join(keys, ", ");
}

string RefreshMetadata::DistinctAuxMeta::RepresentativeMatch(const string &left, const string &right) const {
	vector<string> terms;
	for (idx_t i = 0; i < selected_source_columns.size(); i++) {
		terms.push_back(RepresentativeKey(i, left) + " IS NOT DISTINCT FROM " + RepresentativeKey(i, right));
	}
	return StringUtil::Join(terms, " AND ");
}

vector<pair<string, string>> RefreshMetadata::DistinctSignCountColumns(const DistinctAuxMeta &meta) {
	vector<pair<string, string>> result;
	for (idx_t index = 0; index < meta.cols.size(); index++) {
		if (std::find(meta.sign_columns.begin(), meta.sign_columns.end(), meta.cols[index]) !=
		    meta.sign_columns.end()) {
			result.emplace_back(meta.cols[index], meta.InternalColumn("openivm_aux_sign_count_" + to_string(index)));
		}
	}
	return result;
}

vector<string> RefreshMetadata::ExpectedDistinctAuxColumns(const DistinctAuxMeta &meta) {
	auto expected = meta.cols;
	expected.push_back(meta.InternalColumn("_count"));
	if (meta.representative_input) {
		expected.push_back(meta.InternalColumn("openivm_selected"));
	}
	for (auto &entry : DistinctSignCountColumns(meta)) {
		expected.push_back(entry.second);
	}
	return expected;
}

vector<string> RefreshMetadata::ExpectedCountDistinctAuxColumns(const CountDistinctAuxMeta &meta) {
	auto expected = meta.group_cols;
	expected.push_back(meta.distinct_col);
	expected.push_back("_count");
	return expected;
}

vector<string> RefreshMetadata::ExpectedFilteredGroupCountAuxColumns(const FilteredGroupCountAuxMeta &meta) {
	return vector<string> {meta.group_col, "openivm_sum"};
}

vector<string> RefreshMetadata::ExpectedSemiAntiAuxColumns(const SemiAntiAuxMeta &meta) {
	auto expected = meta.left_cols;
	expected.push_back("_left_count");
	expected.push_back("_match_count");
	if (meta.null_aware && meta.join_type == SemiAntiJoinType::ANTI) {
		expected.push_back("_right_count");
		expected.push_back("_right_null_count");
	}
	return expected;
}

string RefreshMetadata::SemiAntiRightStatsTable(const SemiAntiAuxMeta &meta) {
	if (!meta.null_aware || meta.join_type != SemiAntiJoinType::ANTI || meta.null_aware_left_col.empty() ||
	    meta.null_aware_right_expr.empty()) {
		return "";
	}
	// A right filter or NOT IN expression that reads the left tuple gives every tuple its own counts.
	for (auto *text : {&meta.right_filter, &meta.null_aware_right_expr}) {
		if (text->empty()) {
			continue;
		}
		bool correlated = false;
		for (auto &expression : Parser::GetBuiltinParser().ParseExpressionList(*text)) {
			ParsedExpressionIterator::VisitExpression<ColumnRefExpression>(
			    *expression, [&](const ColumnRefExpression &column) {
				    correlated = correlated ||
				                 (column.ColumnNames().size() >= 2 &&
				                  StringUtil::CIEquals(column.ColumnNames()[0].GetIdentifierName(), meta.left_alias));
			    });
		}
		if (correlated) {
			return "";
		}
	}
	return meta.aux_table + "_rstats";
}

vector<string> RefreshMetadata::GetAuxiliaryTables(const string &view_name) {
	vector<string> tables;
	DistinctAuxMeta distinct;
	if (GetDistinctAuxMeta(view_name, distinct)) {
		tables.push_back(distinct.aux_table);
		if (!distinct.SelectionTable().empty()) {
			tables.push_back(distinct.SelectionTable());
		}
	}
	CountDistinctAuxMeta count_distinct;
	if (GetCountDistinctAuxMeta(view_name, count_distinct)) {
		tables.push_back(count_distinct.aux_table);
	}
	FilteredGroupCountAuxMeta filtered;
	if (GetFilteredGroupCountAuxMeta(view_name, filtered)) {
		tables.push_back(filtered.aux_table);
	}
	SemiAntiAuxMeta semi;
	if (GetSemiAntiAuxMeta(view_name, semi)) {
		tables.push_back(semi.aux_table);
		tables.push_back(StaleAuxTableName(semi.aux_table));
		auto stats = SemiAntiRightStatsTable(semi);
		if (!stats.empty()) {
			tables.push_back(stats);
			tables.push_back(StaleAuxTableName(stats));
		}
	}
	return tables;
}

bool RefreshMetadata::AuxStateNeedsRepair(const string &view_name, const string &catalog_name,
                                          const string &schema_name) {
	DistinctAuxMeta distinct;
	if (GetDistinctAuxMeta(view_name, distinct)) {
		if (distinct.repair_representative_collations ||
		    !TableColumnsMatch(catalog_name, schema_name, distinct.aux_table, ExpectedDistinctAuxColumns(distinct)) ||
		    (!distinct.SelectionTable().empty() &&
		     !TableColumnsMatch(catalog_name, schema_name, distinct.SelectionTable(),
		                        distinct.selected_input_columns))) {
			return true;
		}
	}
	CountDistinctAuxMeta count_distinct;
	if (GetCountDistinctAuxMeta(view_name, count_distinct) &&
	    !TableColumnsMatch(catalog_name, schema_name, count_distinct.aux_table,
	                       ExpectedCountDistinctAuxColumns(count_distinct))) {
		return true;
	}
	FilteredGroupCountAuxMeta filtered;
	if (GetFilteredGroupCountAuxMeta(view_name, filtered) &&
	    !TableColumnsMatch(catalog_name, schema_name, filtered.aux_table,
	                       ExpectedFilteredGroupCountAuxColumns(filtered))) {
		return true;
	}
	SemiAntiAuxMeta semi;
	return GetSemiAntiAuxMeta(view_name, semi) &&
	       (!TableColumnsMatch(catalog_name, schema_name, semi.aux_table, ExpectedSemiAntiAuxColumns(semi)) ||
	        (!SemiAntiRightStatsTable(semi).empty() &&
	         !TableColumnsMatch(catalog_name, schema_name, SemiAntiRightStatsTable(semi),
	                            {"_right_count", "_right_null_count"})));
}

} // namespace duckdb
