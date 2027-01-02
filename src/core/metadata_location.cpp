#include "core/metadata_location.hpp"
#include "core/metadata_rows.hpp"
#include "core/refresh_metadata.hpp"
#include "core/transaction_program.hpp"

#include "core/openivm_constants.hpp"
#include "core/lake_transaction.hpp"
#include "core/openivm_debug.hpp"
#include "core/refresh_locks.hpp"
#include "core/separate_metadata.hpp"
#include "core/sql_utils.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/database_manager.hpp"

#include <atomic>
#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <random>
#include <thread>
#include <unordered_map>
#include <unordered_set>

namespace duckdb {

static constexpr const char *NATIVE_CATALOG_TYPE = "duckdb";
static constexpr const char *POSTGRES_CATALOG_TYPE = "postgres";

bool MetadataLocation::IsNative() const {
	return StringUtil::CIEquals(catalog_type, NATIVE_CATALOG_TYPE);
}

string MetadataLocation::Prefix() const {
	return SqlUtils::QualifiedPrefix(catalog, schema);
}

string MetadataLocation::Table(const string &table_name) const {
	return SqlUtils::FullName(catalog, schema, table_name);
}

string MetadataLocation::DisplayName() const {
	return catalog + "." + schema;
}

bool MetadataLocation::Matches(const MetadataLocation &other) const {
	return StringUtil::CIEquals(catalog, other.catalog) && StringUtil::CIEquals(schema, other.schema);
}

SimulatedCrashException::SimulatedCrashException(const string &point)
    : Exception(ExceptionType::IO, "OpenIVM test fail point '" + point + "' simulated a process crash") {
}

namespace {

AttachedCatalog Describe(AttachedDatabase &database) {
	AttachedCatalog info;
	info.found = true;
	info.name = database.GetName().GetIdentifierName();
	info.type = database.GetCatalog().GetCatalogType();
	info.read_only = database.IsReadOnly();
	return info;
}

// What duckdb_databases() reports for user-visible databases, without planning a query:
// catalog resolution runs on every helper connection of a refresh and CREATE.
bool IsUserVisible(AttachedDatabase &database) {
	return !database.IsSystem() && !database.IsTemporary() && database.GetVisibility() != AttachVisibility::HIDDEN;
}

AttachedCatalog DescribeCatalog(Connection &con, const string &catalog) {
	if (catalog.empty()) {
		return AttachedCatalog();
	}
	// Attached-database names compare case-insensitively (ASCII), like catalog lookup.
	auto database = DatabaseManager::Get(*con.context->db).GetDatabase(Identifier(catalog));
	if (!database || !(IsUserVisible(*database) || LakeTransaction::IsMetadataCatalog(*con.context->db, catalog))) {
		return AttachedCatalog();
	}
	return Describe(*database);
}

// Whether metadata outside the lake, where older versions kept it, has views of `lake`.
bool RegistersViewsOf(Connection &con, const MetadataLocation &location, const string &lake) {
	auto views = ReadMetadata(con, {openivm::VIEWS_TABLE, {"view_catalog"}, {}, "", location});
	return std::any_of(views.rows.begin(), views.rows.end(),
	                   [&](const vector<Value> &row) { return StringUtil::CIEquals(row[0].ToString(), lake); });
}

void RequireSupportedType(const AttachedCatalog &info) {
	if (StringUtil::CIEquals(info.type, NATIVE_CATALOG_TYPE) ||
	    StringUtil::CIEquals(info.type, POSTGRES_CATALOG_TYPE)) {
		return;
	}
	throw NotImplementedException(
	    "OpenIVM metadata catalog '%s' has type '%s'. Supported metadata catalogs are attached native DuckDB "
	    "databases and PostgreSQL databases attached with the postgres extension (TYPE postgres).",
	    info.name, info.type);
}

MetadataLocation FromCatalog(const AttachedCatalog &info, const string &schema, bool explicit_placement,
                             bool configured) {
	MetadataLocation location;
	location.catalog = info.name;
	location.schema = schema;
	location.catalog_type = info.type;
	location.read_only = info.read_only;
	location.explicit_placement = explicit_placement;
	location.configured = configured;
	return location;
}

// A marker records which metadata location owns the OpenIVM objects of a native catalog.
bool ReadMarker(Connection &con, const string &catalog, MetadataLocation &out) {
	auto info = DescribeCatalog(con, catalog);
	if (!info.found || !StringUtil::CIEquals(info.type, NATIVE_CATALOG_TYPE)) {
		return false;
	}
	if (!con.TableInfo(Identifier(info.name), Identifier(DEFAULT_SCHEMA), Identifier(openivm::METADATA_MARKER_TABLE))) {
		return false;
	}
	auto marker = SqlUtils::FullName(info.name, DEFAULT_SCHEMA, openivm::METADATA_MARKER_TABLE);
	auto rows = SqlUtils::QueryOrThrow(con, "SELECT metadata_catalog, metadata_schema FROM " + marker,
	                                   "OpenIVM could not read metadata location marker %s: %s", marker);
	if (rows->RowCount() != 1 || rows->Collection().GetValue(0, 0).IsNull() ||
	    rows->Collection().GetValue(1, 0).IsNull()) {
		throw CatalogException("OpenIVM metadata location marker %s must contain exactly one non-NULL row", marker);
	}
	auto target_catalog = rows->Collection().GetValue(0, 0).ToString();
	auto target_schema = rows->Collection().GetValue(1, 0).ToString();
	auto target = DescribeCatalog(con, target_catalog);
	if (!target.found) {
		throw CatalogException("OpenIVM metadata for materialized views in catalog '%s' is stored in %s.%s, which is "
		                       "not attached. ATTACH that database as '%s' before using these materialized views.",
		                       info.name, target_catalog, target_schema, target_catalog);
	}
	RequireSupportedType(target);
	if (!StringUtil::CIEquals(target.type, NATIVE_CATALOG_TYPE)) {
		unordered_set<string> visited;
		while (con.TableInfo(Identifier(target.name), Identifier(target_schema),
		                     Identifier(openivm::METADATA_REDIRECT_TABLE))) {
			if (!visited.insert(StringUtil::Lower(target_schema)).second) {
				throw CatalogException("OpenIVM metadata schema redirect cycle in catalog '%s'", target.name);
			}
			auto redirect = SqlUtils::QueryOrThrow(
			    con,
			    "SELECT metadata_schema FROM " +
			        SqlUtils::FullName(target.name, target_schema, openivm::METADATA_REDIRECT_TABLE),
			    "%s");
			if (redirect->RowCount() != 1 || redirect->Collection().GetValue(0, 0).IsNull()) {
				throw CatalogException("OpenIVM metadata redirect in '%s.%s' must contain one non-NULL schema",
				                       target.name, target_schema);
			}
			target_schema = redirect->Collection().GetValue(0, 0).ToString();
		}
	}
	out = FromCatalog(target,
	                  StringUtil::CIEquals(target.type, NATIVE_CATALOG_TYPE)
	                      ? RefreshMetadata::ResolveMetadataSchema(con, target.name, target_schema)
	                      : target_schema,
	                  true, false);
	OPENIVM_DEBUG_PRINT("[METADATA] Marker in %s selects %s\n", info.name.c_str(), out.DisplayName().c_str());
	return true;
}

} // namespace

MetadataLocation MetadataLocator::At(Connection &con, const string &catalog, const string &schema) {
	auto info = DescribeCatalog(con, catalog);
	if (!info.found) {
		throw CatalogException("OpenIVM metadata catalog '%s' is not attached", catalog);
	}
	RequireSupportedType(info);
	return FromCatalog(info, schema, true, false);
}

static MetadataLocation Locate(ClientContext &context, Connection &con, const string &view_catalog,
                               const string &configured_catalog, optional_ptr<MetadataLocation> old_location) {
	auto catalog = view_catalog.empty()
	                   ? ClientData::Get(context).catalog_search_path->GetDefault().GetCatalog().GetIdentifierName()
	                   : view_catalog;
	auto info = DescribeCatalog(con, catalog);
	if (!info.found || !StringUtil::CIEquals(info.type, NATIVE_CATALOG_TYPE)) {
		info = DescribeCatalog(con, MetadataLocator::PhysicalDefaultCatalog(DatabaseInstance::GetDatabase(context)));
	}
	MetadataLocation marked;
	bool has_marker = info.found && ReadMarker(con, info.name, marked);
	auto configured_schema = SqlUtils::GetStringSetting(context, openivm::METADATA_SCHEMA_SETTING);
	if (!configured_catalog.empty()) {
		if (has_marker && !StringUtil::CIEquals(marked.catalog, configured_catalog)) {
			throw CatalogException("OpenIVM metadata for catalog '%s' is recorded in %s, but openivm_metadata_catalog "
			                       "selects '%s'. Reset the setting or explicitly migrate the metadata catalog.",
			                       catalog, marked.DisplayName(), configured_catalog);
		}
		info = DescribeCatalog(con, configured_catalog);
	} else if (has_marker) {
		info = DescribeCatalog(con, marked.catalog);
	}
	if (!info.found) {
		throw CatalogException(
		    "OpenIVM metadata catalog '%s' is not attached. ATTACH it before using materialized views.",
		    configured_catalog);
	}
	RequireSupportedType(info);
	// A remote catalog is shared by independent deployments. Without this frontend's
	// marker, an explicitly selected schema is a new namespace, not a migration
	// request for another deployment's registry.
	if (!StringUtil::CIEquals(info.type, NATIVE_CATALOG_TYPE)) {
		auto schema =
		    has_marker ? marked.schema : (configured_schema.empty() ? string(DEFAULT_SCHEMA) : configured_schema);
		return FromCatalog(info, schema, true, !configured_catalog.empty());
	}
	auto preferred = configured_schema.empty() && has_marker ? marked.schema : configured_schema;
	auto location = FromCatalog(info, RefreshMetadata::ResolveMetadataSchema(con, info.name, preferred),
	                            has_marker || !configured_catalog.empty() || !configured_schema.empty(),
	                            !configured_catalog.empty());
	auto lake = LakeTransaction::MetadataCatalog(DatabaseInstance::GetDatabase(context), catalog);
	if (lake.empty() || has_marker || !configured_catalog.empty()) {
		return location;
	}
	auto schema = configured_schema.empty() ? openivm::LAKE_METADATA_SCHEMA : configured_schema;
	auto inside = FromCatalog(DescribeCatalog(con, lake), RefreshMetadata::ResolveMetadataSchema(con, lake, schema),
	                          false, false);
	if (RegistersViewsOf(con, location, catalog)) {
		if (old_location) {
			*old_location = location;
		} else if (!con.TableInfo(Identifier(lake), Identifier(inside.schema), Identifier(openivm::VIEWS_TABLE))) {
			return location;
		}
	}
	return inside;
}

MetadataLocation MetadataLocator::Resolve(ClientContext &context, Connection &con, const string &view_catalog,
                                          optional_ptr<MetadataLocation> old_location) {
	return Locate(context, con, view_catalog, SqlUtils::GetStringSetting(context, openivm::METADATA_CATALOG_SETTING),
	              old_location);
}

MetadataLocation MetadataLocator::Owner(ClientContext &context, Connection &con, const string &view_catalog) {
	return Locate(context, con, view_catalog, "", nullptr);
}

vector<MetadataLocation> MetadataLocator::All(Connection &con, const string &table, bool only_attached) {
	vector<MetadataLocation> result;
	auto find = [&](const std::function<void()> &resolve) {
		try {
			resolve();
		} catch (std::exception &ex) {
			if (!only_attached) {
				throw;
			}
			OPENIVM_DEBUG_PRINT("[METADATA] Skipping a location that cannot be reached: %s\n",
			                    ErrorData(ex).Message().c_str());
		}
	};
	auto add = [&](const MetadataLocation &location) {
		if (!std::any_of(result.begin(), result.end(),
		                 [&](const MetadataLocation &existing) { return existing.Matches(location); }) &&
		    con.TableInfo(Identifier(location.catalog), Identifier(location.schema), Identifier(table))) {
			result.push_back(location);
		}
	};
	find([&]() { add(Resolve(*con.context, con, "")); });
	// Source metadata lives in native catalogs. Enumerating external tables also
	// opens their metadata transactions and can block on unrelated DuckLake writes.
	auto catalogs = MetadataLocator::AttachedCatalogs(*con.context->db, NATIVE_CATALOG_TYPE);
	for (auto &lake : MetadataLocator::AttachedCatalogs(*con.context->db, "ducklake")) {
		auto metadata = LakeTransaction::MetadataCatalog(*con.context->db, lake.name);
		if (!metadata.empty()) {
			catalogs.push_back(DescribeCatalog(con, metadata));
		}
	}
	for (auto &info : catalogs) {
		find([&]() {
			MetadataLocation marked;
			if (ReadMarker(con, info.name, marked)) {
				add(marked);
			}
		});
		for (auto &schema : RefreshMetadata::FindMetadataSchemas(con, info.name, table)) {
			add(FromCatalog(info, schema, false, false));
		}
	}
	return result;
}

void MetadataLocator::ValidateExclusive(Connection &con, const MetadataLocation &location) {
	if (!location.configured) {
		return;
	}
	for (auto &other : All(con)) {
		if (other.Matches(location) ||
		    !con.TableInfo(Identifier(other.catalog), Identifier(other.schema), Identifier(openivm::VIEWS_TABLE))) {
			continue;
		}
		auto count = SqlUtils::QueryOrThrow(con, "SELECT count(*) FROM " + other.Table(openivm::VIEWS_TABLE),
		                                    "OpenIVM could not inspect metadata in %s: %s", other.DisplayName());
		auto registered = count->Collection().GetValue(0, 0).GetValue<int64_t>();
		if (registered > 0) {
			throw CatalogException(
			    "openivm_metadata_catalog/openivm_metadata_schema select %s, but %s materialized view(s) are already "
			    "registered in %s. OpenIVM keeps one database's metadata in one location: migrate those views (see "
			    "docs/internals/metadata-placement.md) or reset the settings.",
			    location.DisplayName(), to_string(registered), other.DisplayName());
		}
	}
}

void MetadataLocator::RequireWritable(const MetadataLocation &location, const string &operation) {
	if (location.read_only) {
		throw InvalidInputException("Cannot %s: OpenIVM metadata catalog '%s' is attached read-only. Reading "
		                            "materialized views does not need write access; reattach it read-write to change "
		                            "them.",
		                            operation, location.catalog);
	}
}

string MetadataLocator::ReadOnlyDatabase(ClientContext &context, const vector<string> &catalogs) {
	for (auto &catalog : catalogs) {
		auto database = catalog.empty() ? nullptr : DatabaseManager::Get(context).GetDatabase(Identifier(catalog));
		if (database && database->IsReadOnly()) {
			return catalog;
		}
	}
	return "";
}

bool MetadataLocator::SpansDatabases(const MetadataLocation &location, const string &data_catalog) {
	return !data_catalog.empty() && !StringUtil::CIEquals(location.catalog, data_catalog) &&
	       !LakeTransaction::KeepsMetadataOf(location.catalog, data_catalog);
}

void MetadataLocator::RejectExplicitTransaction(ClientContext &context, const MetadataLocation &location,
                                                const string &data_catalog, const string &operation) {
	if (OwnsTransaction(context) || !location.explicit_placement || !SpansDatabases(location, data_catalog)) {
		return;
	}
	throw TransactionException(
	    "%s cannot run inside an explicit transaction: OpenIVM metadata is stored in %s, outside database '%s', and "
	    "DuckDB cannot commit writes to both atomically. Run it in autocommit mode, where OpenIVM uses its "
	    "crash-safe refresh protocol, or keep the metadata in the same database as the materialized view.",
	    operation, location.DisplayName(), data_catalog);
}

vector<string> MetadataLocator::MarkerDDL(Connection &con, const MetadataLocation &location,
                                          const string &data_catalog) {
	if (!location.explicit_placement || data_catalog.empty() || !IsNativeCatalog(con, data_catalog) ||
	    StringUtil::CIEquals(location.catalog, data_catalog)) {
		return {};
	}
	// One statement, so the marker is never observed half-written.
	auto marker = SqlUtils::FullName(data_catalog, DEFAULT_SCHEMA, openivm::METADATA_MARKER_TABLE);
	return {"CREATE OR REPLACE TABLE " + marker + " AS SELECT " + Value(location.catalog).ToSQLString() +
	        "::VARCHAR AS metadata_catalog, " + Value(location.schema).ToSQLString() + "::VARCHAR AS metadata_schema"};
}

bool MetadataLocator::IsNativeCatalog(Connection &con, const string &catalog) {
	return IsCatalogType(con, catalog, NATIVE_CATALOG_TYPE);
}

bool MetadataLocator::IsCatalogType(Connection &con, const string &catalog, const string &type) {
	auto info = DescribeCatalog(con, catalog);
	return info.found && StringUtil::CIEquals(info.type, type);
}

vector<AttachedCatalog> MetadataLocator::AttachedCatalogs(DatabaseInstance &db, const string &type) {
	vector<AttachedCatalog> result;
	for (auto &database : DatabaseManager::Get(db).GetDatabases()) {
		if (IsUserVisible(*database) && StringUtil::CIEquals(database->GetCatalog().GetCatalogType(), type)) {
			result.push_back(Describe(*database));
		}
	}
	std::sort(result.begin(), result.end(),
	          [](const AttachedCatalog &left, const AttachedCatalog &right) { return left.name < right.name; });
	return result;
}

string MetadataLocator::PhysicalDefaultCatalog(DatabaseInstance &db) {
	Connection con(db);
	return DatabaseManager::GetDefaultDatabase(*con.context).GetIdentifierName();
}

int64_t MetadataLocator::LeaseSeconds(ClientContext &context) {
	Value value;
	if (context.TryGetCurrentSetting(Identifier(openivm::METADATA_LEASE_SETTING), value) && !value.IsNull()) {
		// A zero lease would expire before the first statement.
		return MaxValue<int64_t>(1, value.GetValue<int64_t>());
	}
	return 600;
}

bool MetadataLocator::TestPoint(ClientContext &context, const string &point) {
	return StringUtil::CIEquals(SqlUtils::GetStringSetting(context, openivm::TEST_FAIL_POINT_SETTING), point);
}

timestamp_t MetadataLocator::WallClock(ClientContext &context) {
	auto now = Timestamp::GetCurrentTimestamp();
	Value offset;
	if (context.TryGetCurrentSetting(Identifier(openivm::TEST_CLOCK_OFFSET_SETTING), offset) && !offset.IsNull()) {
		now.value += offset.GetValue<int64_t>() * Interval::MICROS_PER_SEC;
	}
	return now;
}

void MetadataLocator::ConcurrentCommit(ClientContext &context, const string &point) {
	if (!TestPoint(context, point)) {
		return;
	}
	Value sql;
	if (!context.TryGetCurrentSetting(Identifier(openivm::TEST_CONCURRENT_SQL_SETTING), sql) || sql.IsNull() ||
	    sql.ToString().empty()) {
		throw InvalidInputException("openivm_test_fail_point '%s' requires openivm_test_concurrent_sql", point);
	}
	HelperConnection writer(context);
	SqlUtils::QueryOrThrow<InvalidInputException>(writer, sql.ToString(), "openivm_test_concurrent_sql failed: %s");
}

void MetadataLocator::FailPoint(ClientContext &context, const string &point) {
	if (TestPoint(context, point)) {
		OPENIVM_DEBUG_PRINT("[METADATA] Fail point %s reached\n", point.c_str());
		if (auto metadata = SeparateMetadata::TryGet(context)) {
			metadata->Abandon();
		}
		throw SimulatedCrashException(point);
	}
}

namespace {

int64_t SteadyNowNs() {
	return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch())
	    .count();
}

// One client's row in the lease table of a PostgreSQL metadata catalog.
struct LeaseRow {
	string catalog;
	string table;
	string view_name;
	string owner;
	int64_t lease_seconds;
};

LeaseRow MakeLeaseRow(const MetadataLocation &location, const string &view_name, const string &owner,
                      int64_t lease_seconds) {
	return {location.catalog, location.Table(openivm::REFRESH_LEASE_TABLE), view_name, owner, lease_seconds};
}

// Lease times come from the PostgreSQL server clock, never from a client's: DuckDB
// evaluates now() locally, so every lease timestamp is read through postgres_query.
// All clients then compare and extend leases on one clock, and client clock skew cannot
// make a live lease look expired. Returns an error, or SQL literals for the server's
// current UTC time and that time plus the lease.
string ReadServerClock(Connection &con, const LeaseRow &row, string &server_now, string &lease_until) {
	auto remote_sql = "SELECT server_now, server_now + INTERVAL '" + to_string(row.lease_seconds) +
	                  " seconds' FROM (SELECT clock_timestamp() AT TIME ZONE 'UTC' AS server_now) server_clock";
	auto clock = con.Query("SELECT * FROM postgres_query(" + Value(row.catalog).ToSQLString() + ", " +
	                       Value(remote_sql).ToSQLString() + ")");
	if (clock->HasError()) {
		return "could not read the PostgreSQL server clock: " + clock->GetError();
	}
	if (clock->RowCount() != 1 || clock->Collection().GetValue(0, 0).IsNull() ||
	    clock->Collection().GetValue(1, 0).IsNull()) {
		return "the PostgreSQL server clock returned no time";
	}
	server_now = clock->Collection().GetValue(0, 0).DefaultCastAs(LogicalType::TIMESTAMP).ToSQLString();
	lease_until = clock->Collection().GetValue(1, 0).DefaultCastAs(LogicalType::TIMESTAMP).ToSQLString();
	return "";
}

// Extends the lease to the server clock (read after the caller's send time) plus the lease.
// Returns an error, or sets `owned` when exactly one row, this owner's, was extended.
string RenewLeaseRow(Connection &con, const LeaseRow &row, bool &owned) {
	owned = false;
	string server_now, lease_until;
	auto error = ReadServerClock(con, row, server_now, lease_until);
	if (!error.empty()) {
		return error;
	}
	auto renewed = con.Query("UPDATE " + row.table + " SET lease_until = " + lease_until + " WHERE view_name = " +
	                         Value(row.view_name).ToSQLString() + " AND owner = " + Value(row.owner).ToSQLString());
	if (renewed->HasError()) {
		return renewed->GetError();
	}
	owned = renewed->RowCount() == 1 && !renewed->Collection().GetValue(0, 0).IsNull() &&
	        renewed->Collection().GetValue(0, 0).GetValue<int64_t>() == 1;
	return "";
}

} // namespace

struct RefreshLease::Heartbeat {
	std::mutex lock;
	std::condition_variable wake;
	bool stop = false;
	std::atomic<bool> lost {false};
	// Steady-clock time (ns) after which this client stops writing data: the send time of
	// the last successful renewal plus two thirds of the lease. The server reads its clock
	// for lease_until after that send time, so on the server's clock the lease ends at
	// least a third of the lease after this deadline (assuming the two clocks advance at
	// comparable rates; their offsets do not matter).
	std::atomic<int64_t> deadline_ns {0};
	// Held by a renewal and by a fenced metadata transaction, so this client's own
	// heartbeat never writes the lease row concurrently with its fence.
	std::timed_mutex renew_lock;
	std::thread thread;

	void Stop() {
		{
			std::lock_guard<std::mutex> guard(lock);
			stop = true;
		}
		wake.notify_all();
		if (thread.joinable()) {
			thread.join();
		}
	}
};

namespace {

struct HeldLease {
	string token;
	int64_t lease_seconds = 0;
	idx_t depth = 0;
	bool abandoned = false;
	shared_ptr<RefreshLease::Heartbeat> heartbeat;
};

struct LeaseRegistry {
	std::mutex lock;
	std::unordered_map<string, HeldLease> held;
};

LeaseRegistry &Leases() {
	static LeaseRegistry registry;
	return registry;
}

} // namespace

RefreshLease::RefreshLease(ClientContext &context, const MetadataLocation &location_p, const string &view_name_p)
    : db(DatabaseInstance::GetDatabase(context)), location(location_p), view_name(view_name_p) {
	if (!location.explicit_placement || location.IsNative()) {
		return;
	}
	// Re-entrant within one database instance: hooks and cascades nest refreshes.
	key = to_string(reinterpret_cast<uintptr_t>(&db)) + "\n" + StringUtil::Lower(location.catalog) + "\n" +
	      StringUtil::Lower(location.schema) + "\n" + view_name;
	auto &registry = Leases();
	{
		std::lock_guard<std::mutex> guard(registry.lock);
		auto entry = registry.held.find(key);
		if (entry != registry.held.end()) {
			entry->second.depth++;
			token = entry->second.token;
			lease_seconds = entry->second.lease_seconds;
			heartbeat = entry->second.heartbeat;
			return;
		}
	}
	lease_seconds = MetadataLocator::LeaseSeconds(context);
	const int64_t lease_ns = lease_seconds * 1000000000LL;
	const int64_t usable_ns = lease_ns - lease_ns / 3;
	auto acquire_sent_ns = SteadyNowNs();
	std::random_device entropy;
	std::mt19937_64 generator((static_cast<uint64_t>(entropy()) << 32) ^ entropy() ^
	                          static_cast<uint64_t>(std::chrono::steady_clock::now().time_since_epoch().count()));
	auto candidate = "openivm-" + to_string(generator()) + "-" + to_string(generator());
	auto row = MakeLeaseRow(location, view_name, candidate, lease_seconds);
	auto view_literal = Value(view_name).ToSQLString();
	Connection con(db);
	con.BeginTransaction();
	string server_now, lease_until;
	auto clock_error = ReadServerClock(con, row, server_now, lease_until);
	if (!clock_error.empty()) {
		con.Query("ROLLBACK");
		throw IOException("Cannot acquire lifecycle/refresh lease for '%s': OpenIVM %s (metadata catalog %s)",
		                  view_name, clock_error, location.DisplayName());
	}
	// Both the expiry check and the new deadline are server times.
	auto result = con.Query("DELETE FROM " + row.table + " WHERE view_name = " + view_literal + " AND lease_until < " +
	                        server_now);
	if (!result->HasError()) {
		result = con.Query("INSERT INTO " + row.table + " (view_name, owner, lease_until) VALUES (" + view_literal +
		                   ", " + Value(candidate).ToSQLString() + ", " + lease_until + ")");
	}
	if (!result->HasError()) {
		result = con.Query("COMMIT");
	} else {
		con.Query("ROLLBACK");
	}
	if (result->HasError()) {
		string holder = "unknown";
		auto current = con.Query("SELECT lease_until FROM " + row.table + " WHERE view_name = " + view_literal);
		if (!current->HasError() && current->RowCount() > 0 && !current->Collection().GetValue(0, 0).IsNull()) {
			holder = current->Collection().GetValue(0, 0).ToString();
		}
		throw TransactionException("Materialized view '%s' is locked by another OpenIVM client sharing "
		                           "metadata catalog %s (lease held until %s UTC, PostgreSQL server time). Retry "
		                           "after that operation finishes or its lease expires "
		                           "(openivm_metadata_lease_seconds). Details: %s",
		                           view_name, location.DisplayName(), holder, result->GetError());
	}
	token = candidate;
	heartbeat = make_shared_ptr<Heartbeat>();
	heartbeat->deadline_ns = acquire_sent_ns + usable_ns;
	// Renew at a third of the lease, so a healthy holder's deadline stays at least a third
	// of the lease ahead.
	auto renew_every = std::chrono::milliseconds(MaxValue<int64_t>(1, lease_seconds * 1000 / 3));
	row.owner = token;
	auto database = db.shared_from_this();
	auto state = heartbeat.get();
	heartbeat->thread = std::thread([state, database, row, renew_every, usable_ns]() {
		while (true) {
			{
				std::unique_lock<std::mutex> guard(state->lock);
				if (state->wake.wait_for(guard, renew_every, [state]() { return state->stop; })) {
					return;
				}
			}
			if (state->lost) {
				return;
			}
			try {
				// Waits while a fenced metadata transaction of this client is open.
				std::lock_guard<std::timed_mutex> renewing(state->renew_lock);
				auto sent_ns = SteadyNowNs();
				Connection renew_con(*database);
				bool owned = false;
				auto error = RenewLeaseRow(renew_con, row, owned);
				if (!error.empty() || !owned) {
					OPENIVM_DEBUG_PRINT("[LEASE] Renewal failed: %s\n", error.empty() ? "not owned" : error.c_str());
					state->lost = true;
				} else {
					state->deadline_ns = sent_ns + usable_ns;
				}
			} catch (...) {
				state->lost = true;
			}
		}
	});
	std::lock_guard<std::mutex> guard(registry.lock);
	registry.held[key] = HeldLease {token, lease_seconds, 1, false, heartbeat};
	OPENIVM_DEBUG_PRINT("[LEASE] Acquired refresh lease for %s in %s\n", view_name.c_str(),
	                    location.DisplayName().c_str());
}

RefreshLease::~RefreshLease() {
	if (token.empty()) {
		return;
	}
	bool last = false;
	bool release = false;
	{
		auto &registry = Leases();
		std::lock_guard<std::mutex> guard(registry.lock);
		auto entry = registry.held.find(key);
		if (entry != registry.held.end() && --entry->second.depth == 0) {
			last = true;
			release = !entry->second.abandoned;
			registry.held.erase(entry);
		}
	}
	if (!last) {
		return;
	}
	if (heartbeat) {
		heartbeat->Stop();
	}
	if (!release) {
		return;
	}
	try {
		Connection con(db);
		auto result = con.Query("DELETE FROM " + location.Table(openivm::REFRESH_LEASE_TABLE) + " WHERE view_name = " +
		                        Value(view_name).ToSQLString() + " AND owner = " + Value(token).ToSQLString());
		if (result->HasError()) {
			OPENIVM_DEBUG_PRINT("[LEASE] Release failed: %s\n", result->GetError().c_str());
		}
	} catch (std::exception &ex) {
		// The lease expires on its own; never mask the refresh outcome.
		OPENIVM_DEBUG_PRINT("[LEASE] Release failed: %s\n", ex.what());
	}
}

bool RefreshLease::Expired() const {
	return heartbeat && (heartbeat->lost.load() || SteadyNowNs() >= heartbeat->deadline_ns.load());
}

void RefreshLease::Require(const string &display_name) const {
	if (token.empty() || !Expired()) {
		return;
	}
	throw TransactionException(
	    "IVM refresh of '%s' stopped before writing more materialized view data: its refresh lease in metadata "
	    "catalog %s was taken over or could not be renewed in time. Uncommitted data changes were rolled back; the "
	    "next refresh recomputes the view if earlier data statements committed.",
	    display_name, location.DisplayName());
}

string RefreshLease::Fence(Connection &con) const {
	if (token.empty()) {
		return "";
	}
	// Reading the row would not conflict with a takeover committing before this
	// transaction; writing it does (row lock, or a serialization failure).
	bool owned = false;
	auto error = RenewLeaseRow(con, MakeLeaseRow(location, view_name, token, lease_seconds), owned);
	if (!error.empty()) {
		return "OpenIVM could not confirm the refresh lease for '" + view_name + "': " + error;
	}
	if (!owned) {
		return "OpenIVM lost the refresh lease for '" + view_name + "' to another client, so it undid this change";
	}
	return "";
}

std::unique_lock<std::timed_mutex> RefreshLease::PauseRenewal() const {
	if (!heartbeat) {
		return std::unique_lock<std::timed_mutex>();
	}
	std::unique_lock<std::timed_mutex> pause(heartbeat->renew_lock, std::defer_lock);
	// A renewal hung on an unreachable server must not block the refresh indefinitely.
	// Without the pause a concurrent renewal can only make the fenced transaction fail
	// (a serialization failure), never commit stale watermarks.
	if (!pause.try_lock_for(std::chrono::seconds(MaxValue<int64_t>(1, lease_seconds / 3)))) {
		OPENIVM_DEBUG_PRINT("[LEASE] Fencing %s while a renewal is still pending\n", view_name.c_str());
	}
	return pause;
}

void RefreshLease::SimulateTakeover(bool notice_locally) {
	if (token.empty()) {
		return;
	}
	if (notice_locally) {
		heartbeat->lost = true;
	}
	// The new owner's lease has already expired, so the next client can recover at once.
	Connection con(db);
	SqlUtils::QueryOrThrow<IOException>(
	    con,
	    "UPDATE " + location.Table(openivm::REFRESH_LEASE_TABLE) +
	        " SET owner = 'openivm-simulated-takeover', lease_until = TIMESTAMP '2000-01-01' "
	        "WHERE view_name = " +
	        Value(view_name).ToSQLString() + " AND owner = " + Value(token).ToSQLString(),
	    "OpenIVM test takeover failed: %s");
}

void RefreshLease::Abandon() {
	if (token.empty()) {
		return;
	}
	auto &registry = Leases();
	std::lock_guard<std::mutex> guard(registry.lock);
	auto entry = registry.held.find(key);
	if (entry != registry.held.end()) {
		entry->second.abandoned = true;
	}
}

LifecycleLeaseState &LifecycleLeaseState::Get(ClientContext &context) {
	return *context.registered_state->GetOrCreate<LifecycleLeaseState>("openivm_lifecycle_leases");
}

optional_ptr<LifecycleLeaseState> LifecycleLeaseState::TryGet(ClientContext &context) {
	return context.registered_state->Get<LifecycleLeaseState>("openivm_lifecycle_leases").get();
}

LifecycleLeaseState::~LifecycleLeaseState() {
	QueryEnd();
}

string LifecycleLeaseState::SourceKey(const string &catalog, const string &schema, const string &table) {
	return "source:" +
	       SqlUtils::FullName(StringUtil::Lower(catalog), StringUtil::Lower(schema), StringUtil::Lower(table));
}

void LifecycleLeaseState::Acquire(ClientContext &context, const MetadataLocation &location, vector<string> view_names) {
	if (!location.explicit_placement || location.IsNative()) {
		return;
	}
	if (!mutation_guard) {
		// RefreshLease's re-entry is database-local; unrelated local queries must not
		// inherit each other's lease token while one DDL is still being planned.
		mutation_guard = make_uniq<MutationLockGuard>(context);
	}
	std::sort(view_names.begin(), view_names.end());
	for (auto &view_name : view_names) {
		auto key = StringUtil::Lower(location.Prefix()) + view_name;
		if (std::none_of(leases.begin(), leases.end(),
		                 [&](const pair<string, unique_ptr<RefreshLease>> &lease) { return lease.first == key; })) {
			leases.emplace_back(key, make_uniq<RefreshLease>(context, location, view_name));
		}
	}
	Require();
}

void LifecycleLeaseState::Require() const {
	for (auto &lease : leases) {
		lease.second->Require(lease.first);
	}
}

void LifecycleLeaseState::QueryEnd() {
	leases.clear();
	mutation_guard.reset();
}

} // namespace duckdb
