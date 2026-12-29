// Refresh daemon lifetime (#34): every database has its own daemon, and a database
// can be destroyed at any point of its daemon's cycle without the daemon touching it.
#include "duckdb.hpp"
#include "core/openivm_constants.hpp"
#include "duckdb/main/db_instance_cache.hpp"

#include <chrono>
#include <iostream>
#include <thread>

using namespace duckdb;
using std::chrono::steady_clock;

static void Execute(Connection &con, const string &sql) {
	auto result = con.Query(sql);
	if (result->HasError()) {
		throw InvalidInputException("Daemon lifetime SQL failed: %s; SQL: %s", result->GetError(), sql);
	}
}

static Value Scalar(Connection &con, const string &sql) {
	auto result = con.Query(sql);
	if (result->HasError()) {
		throw InvalidInputException("Daemon lifetime SQL failed: %s; SQL: %s", result->GetError(), sql);
	}
	return result->Collection().GetValue(0, 0);
}

// Bag equality of a materialized view and its query (EXCEPT ALL in both directions).
static bool BagEqual(Connection &con, const string &view, const string &query) {
	return Scalar(con, "SELECT NOT EXISTS (SELECT * FROM " + view + " EXCEPT ALL " + query + ") AND NOT EXISTS (" +
	                       query + " EXCEPT ALL SELECT * FROM " + view + ")")
	    .GetValue<bool>();
}

static void CheckBag(Connection &con, const string &view, const string &query) {
	if (!BagEqual(con, view, query)) {
		throw InvalidInputException("Materialized view %s differs from its query", view);
	}
}

static void Configure(Connection &con, const string &directory, bool fast_wake = true) {
	// The daemon reads settings through its own connection, so they must be global.
	Execute(con, "LOAD openivm; SET GLOBAL openivm_files_path=" + Value(directory).ToSQLString() + ";");
	if (fast_wake) {
		// The daemon setting is database-wide: plain SET reaches the daemon.
		Execute(con, "SET openivm_daemon_wake_seconds = 1;");
	}
}

static const char *AGG_QUERY = "SELECT k, SUM(v) AS s, COUNT(*) AS c FROM src GROUP BY k";
static const char *PROJ_QUERY = "SELECT id, v FROM src WHERE v > 10";

// Make the scheduled view due now instead of a minute after its last refresh.
static void MakeDue(Connection &con) {
	Execute(con, "UPDATE openivm_delta_tables SET last_update = " + string(openivm::UTC_NOW_SQL) +
	                 " - INTERVAL '2 minutes';");
}

// Many conflicting changes to the same rows, consolidated by one scheduled refresh.
static void ChangeSource(Connection &con, int round) {
	auto r = to_string(round);
	Execute(con, "INSERT INTO src SELECT i, i % 7, i * " + r +
	                 " FROM range(1000, 1200) t(i); "
	                 "UPDATE src SET v = v + " +
	                 r +
	                 " WHERE id % 3 = 0; "
	                 "DELETE FROM src WHERE id % 5 = 0; "
	                 "INSERT INTO src SELECT i, i % 7, " +
	                 r +
	                 " FROM range(0, 50) t(i); "
	                 "UPDATE src SET k = (k + 1) % 7 WHERE id % 11 = 0; "
	                 "DELETE FROM src WHERE id BETWEEN 1100 AND 1110;");
}

static void CreateScheduledView(Connection &con, const string &query) {
	Execute(con, "CREATE TABLE src(id INTEGER, k INTEGER, v BIGINT); "
	             "INSERT INTO src SELECT i, i % 7, i FROM range(0, 1000) t(i);");
	Execute(con, "CREATE MATERIALIZED VIEW mv REFRESH EVERY '1 minute' AS " + query + ";");
	CheckBag(con, "mv", query);
}

// Wait for the views' own daemons to refresh them on their periodic wake, without
// waking or restarting any daemon.
static void WaitForScheduledRefresh(vector<std::pair<Connection *, const char *>> views, const string &what) {
	auto deadline = steady_clock::now() + std::chrono::seconds(60);
	while (true) {
		bool all = true;
		for (auto &view : views) {
			all = BagEqual(*view.first, "mv", view.second) && all;
		}
		if (all) {
			return;
		}
		if (steady_clock::now() >= deadline) {
			throw InvalidInputException("Scheduled refresh never reached %s", what);
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(200));
	}
}

// Two databases in one process both keep their REFRESH EVERY views fresh, and closing
// one does not stop the other's daemon.
static void TestTwoDatabases(const string &directory) {
	std::cerr << "CASE two databases keep their own daemons" << std::endl;
	auto a = make_uniq<DuckDB>(nullptr);
	auto con_a = make_uniq<Connection>(*a);
	Configure(*con_a, directory);
	CreateScheduledView(*con_a, AGG_QUERY);
	// Loading OpenIVM in a second database must not take over the first one's scheduling.
	DuckDB b(nullptr);
	Connection con_b(b);
	Configure(con_b, directory);
	CreateScheduledView(con_b, PROJ_QUERY);
	ChangeSource(*con_a, 1);
	ChangeSource(con_b, 2);
	if (BagEqual(*con_a, "mv", AGG_QUERY) || BagEqual(con_b, "mv", PROJ_QUERY)) {
		throw InvalidInputException("The changes did not affect the views");
	}
	MakeDue(*con_a);
	MakeDue(con_b);
	WaitForScheduledRefresh({{con_a.get(), AGG_QUERY}, {&con_b, PROJ_QUERY}}, "both databases");

	// Closing the first database stops only its daemon.
	con_a.reset();
	a.reset();
	ChangeSource(con_b, 3);
	if (BagEqual(con_b, "mv", PROJ_QUERY)) {
		throw InvalidInputException("The changes did not affect the view");
	}
	MakeDue(con_b);
	WaitForScheduledRefresh({{&con_b, PROJ_QUERY}}, "the remaining database");
}

// A database whose daemon is idle closes promptly: its destructor wakes and joins the thread.
static void TestCloseIdle(const string &directory) {
	std::cerr << "CASE close a database with an idle daemon" << std::endl;
	for (int i = 0; i < 20; i++) {
		auto db = make_uniq<DuckDB>(directory + "/idle.db");
		{
			Connection con(*db);
			// Keep the 30-second wake: the daemon must be idle when the database closes.
			Configure(con, directory, false);
			if (i == 0) {
				CreateScheduledView(con, AGG_QUERY);
			}
			ChangeSource(con, i);
		}
		weak_ptr<DatabaseInstance> instance = db->instance;
		auto before = steady_clock::now();
		db.reset();
		if (!instance.expired()) {
			throw InvalidInputException("An idle daemon kept its database alive");
		}
		if (steady_clock::now() - before > std::chrono::seconds(5)) {
			throw InvalidInputException("Closing the database waited for the daemon's wake interval");
		}
	}
	DuckDB db(directory + "/idle.db");
	Connection con(db);
	Configure(con, directory);
	Execute(con, "PRAGMA refresh('mv');");
	CheckBag(con, "mv", AGG_QUERY);
}

// The owner closes the database while its daemon is refreshing. The daemon then holds the
// last reference, destroys the database on its own thread when the refresh ends, and stops.
static void TestCloseDuringRefresh(const string &directory) {
	std::cerr << "CASE close a database while its daemon refreshes" << std::endl;
	auto path = directory + "/busy.db";
	// Open through the instance cache, as client APIs do: it reopens a file only after the
	// previous instance's destructor has finished.
	DBInstanceCache cache;
	DBConfig config;
	weak_ptr<DatabaseInstance> instance;
	{
		auto db = cache.GetOrCreateInstance(path, config, true);
		auto con = make_uniq<Connection>(*db);
		// Only the explicit wake below may start the refresh.
		Configure(*con, directory, false);
		CreateScheduledView(*con, AGG_QUERY);
		// A large pending delta keeps the scheduled refresh running long enough to observe it.
		Execute(*con, "INSERT INTO src SELECT i, i % 100000, i FROM range(2000, 4000000) t(i); "
		              "UPDATE src SET v = v + 1 WHERE id % 2 = 0; DELETE FROM src WHERE id % 9 = 0;");
		MakeDue(*con);
		Execute(*con, "PRAGMA refresh_start_daemon;");
		auto deadline = steady_clock::now() + std::chrono::seconds(30);
		while (true) {
			auto status = con->Query("PRAGMA refresh_status('mv');");
			if (status->HasError()) {
				throw InvalidInputException(status->GetError());
			}
			if (status->Collection().GetValue(4, 0).ToString() == "refreshing") {
				break;
			}
			if (steady_clock::now() >= deadline) {
				throw InvalidInputException("The daemon never started refreshing");
			}
		}
		instance = db->instance;
		con.reset();
		db.reset();
	}
	// The daemon's cycle holds the last reference: the database is still open.
	if (instance.expired()) {
		throw InvalidInputException("The database closed before its daemon's refresh ended");
	}
	// It is destroyed on the daemon thread once the refresh ends, which also stops that daemon.
	auto deadline = steady_clock::now() + std::chrono::seconds(120);
	while (!instance.expired()) {
		if (steady_clock::now() >= deadline) {
			throw InvalidInputException("The daemon never released its closed database");
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(20));
	}
	auto reopened = cache.GetOrCreateInstance(path, config, true);
	Connection con(*reopened);
	Configure(con, directory);
	// The refresh in flight at close committed: the view is fresh without another refresh.
	CheckBag(con, "mv", AGG_QUERY);
}

// After the closes above, a new database's daemon keeps running and refreshing.
static void TestKeepRunning(const string &directory) {
	std::cerr << "CASE a later database keeps refreshing" << std::endl;
	DuckDB db(nullptr);
	Connection con(db);
	Configure(con, directory);
	CreateScheduledView(con, PROJ_QUERY);
	auto end = steady_clock::now() + std::chrono::seconds(5);
	for (int round = 1; steady_clock::now() < end; round++) {
		ChangeSource(con, round);
		MakeDue(con);
		Execute(con, "PRAGMA refresh_start_daemon;");
		auto deadline = steady_clock::now() + std::chrono::seconds(30);
		while (!BagEqual(con, "mv", PROJ_QUERY)) {
			if (steady_clock::now() >= deadline) {
				throw InvalidInputException("The later database's daemon did not refresh");
			}
			std::this_thread::sleep_for(std::chrono::milliseconds(20));
		}
	}
}

// SET openivm_disable_daemon after LOAD stops scheduled refresh; clearing it resumes it.
static void TestDisableAfterLoad(const string &directory) {
	std::cerr << "CASE openivm_disable_daemon after LOAD" << std::endl;
	DuckDB db(nullptr);
	Connection con(db);
	Configure(con, directory);
	if (!con.Query("SET SESSION openivm_daemon_wake_seconds = 1;")->HasError()) {
		throw InvalidInputException("A session-level daemon wake interval was accepted");
	}
	Execute(con, "SET openivm_disable_daemon = true;");
	CreateScheduledView(con, AGG_QUERY);
	ChangeSource(con, 1);
	MakeDue(con);
	// Several one-second wakes pass without a refresh.
	std::this_thread::sleep_for(std::chrono::milliseconds(3500));
	if (BagEqual(con, "mv", AGG_QUERY)) {
		throw InvalidInputException("A disabled daemon refreshed a view");
	}
	Execute(con, "SET openivm_disable_daemon = false;");
	WaitForScheduledRefresh({{&con, AGG_QUERY}}, "a re-enabled daemon");
}

// A due view whose refresh finds no source changes keeps its watermark. The daemon must still wait a full
// interval before refreshing it again, instead of refreshing it on every wake (#310).
static void TestEmptyRefreshWaitsForInterval(const string &directory) {
	std::cerr << "CASE an empty scheduled refresh waits a full interval" << std::endl;
	DuckDB db(nullptr);
	Connection con(db);
	Configure(con, directory);
	Execute(con, "SET GLOBAL openivm_profile_refresh = true;");
	CreateScheduledView(con, AGG_QUERY);
	auto refreshes = [&] {
		return Scalar(con, "SELECT count(DISTINCT refresh_id) FROM openivm_refresh_profile "
		                   "WHERE view_name = (SELECT view_name FROM openivm_views WHERE view_sql_name = 'mv')")
		    .GetValue<int64_t>();
	};
	auto before = refreshes();
	// Due by its watermark, with no pending changes.
	MakeDue(con);
	auto deadline = steady_clock::now() + std::chrono::seconds(30);
	while (refreshes() == before) {
		if (steady_clock::now() >= deadline) {
			throw InvalidInputException("The daemon never refreshed the due view");
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(100));
	}
	// Several one-second wakes pass; the one-minute interval has not.
	std::this_thread::sleep_for(std::chrono::milliseconds(4500));
	auto after = refreshes();
	if (after != before + 1) {
		throw InvalidInputException("Expected one scheduled refresh within the interval, saw %lld",
		                            static_cast<long long>(after - before));
	}
	// refresh_status agrees: the next refresh is about one interval after the daemon's refresh.
	auto status = con.Query("PRAGMA refresh_status('mv')");
	if (status->HasError()) {
		throw InvalidInputException(status->GetError());
	}
	auto next = status->Collection().GetValue(3, 0);
	if (next.IsNull() || Timestamp::GetEpochSeconds(next.GetValue<timestamp_t>()) <
	                         Timestamp::GetEpochSeconds(Timestamp::GetCurrentTimestamp()) + 50) {
		throw InvalidInputException("refresh_status reports the view as overdue: next_refresh %s", next.ToString());
	}
	CheckBag(con, "mv", AGG_QUERY);
	// Changes made now are picked up once the interval passes; make it due again to observe that.
	ChangeSource(con, 1);
	MakeDue(con);
	WaitForScheduledRefresh({{&con, AGG_QUERY}}, "changes after an empty refresh");
}

// A due parent's cascade also refreshes its due child. When neither has changes, the child keeps its watermark,
// so the daemon must start the child's interval too instead of refreshing it again alone on the next wake.
static void TestCascadedEmptyRefreshWaitsForInterval(const string &directory) {
	std::cerr << "CASE an empty cascaded refresh waits a full interval" << std::endl;
	DuckDB db(nullptr);
	Connection con(db);
	Configure(con, directory);
	Execute(con, "SET GLOBAL openivm_profile_refresh = true;");
	CreateScheduledView(con, PROJ_QUERY);
	const string child_query = "SELECT id % 7 AS k, COUNT(*) AS n FROM mv GROUP BY ALL";
	Execute(con, "CREATE MATERIALIZED VIEW child REFRESH EVERY '1 minute' AS " + child_query + ";");
	CheckBag(con, "child", child_query);
	auto refreshes = [&](const string &view) {
		return Scalar(con, "SELECT count(DISTINCT refresh_id) FROM openivm_refresh_profile WHERE view_name = "
		                   "(SELECT view_name FROM openivm_views WHERE view_sql_name = '" +
		                       view + "')")
		    .GetValue<int64_t>();
	};
	auto parent_before = refreshes("mv");
	auto child_before = refreshes("child");
	// Both views are due by their watermarks, with no pending changes.
	MakeDue(con);
	auto deadline = steady_clock::now() + std::chrono::seconds(30);
	while (refreshes("mv") == parent_before || refreshes("child") == child_before) {
		if (steady_clock::now() >= deadline) {
			throw InvalidInputException("The daemon did not refresh both due views");
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(100));
	}
	// Several one-second wakes pass; the one-minute interval has not.
	std::this_thread::sleep_for(std::chrono::milliseconds(4500));
	auto child_count = refreshes("child") - child_before;
	if (child_count != 1) {
		throw InvalidInputException("Expected one cascaded child refresh within the interval, saw %lld",
		                            static_cast<long long>(child_count));
	}
	if (refreshes("mv") != parent_before + 1) {
		throw InvalidInputException("Expected one scheduled parent refresh within the interval");
	}
	auto status = con.Query("PRAGMA refresh_status('child')");
	if (status->HasError()) {
		throw InvalidInputException(status->GetError());
	}
	auto next = status->Collection().GetValue(3, 0);
	if (next.IsNull() || Timestamp::GetEpochSeconds(next.GetValue<timestamp_t>()) <
	                         Timestamp::GetEpochSeconds(Timestamp::GetCurrentTimestamp()) + 50) {
		throw InvalidInputException("refresh_status reports the child as overdue: next_refresh %s", next.ToString());
	}
	CheckBag(con, "mv", PROJ_QUERY);
	CheckBag(con, "child", child_query);
	// Changes made now still reach both views once they are due.
	ChangeSource(con, 1);
	MakeDue(con);
	deadline = steady_clock::now() + std::chrono::seconds(60);
	while (!BagEqual(con, "mv", PROJ_QUERY) || !BagEqual(con, "child", child_query)) {
		if (steady_clock::now() >= deadline) {
			throw InvalidInputException("Scheduled refresh never reached changes after an empty cascade");
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(200));
	}
}

static void TestScheduledFailureStatus(const string &directory) {
	std::cerr << "CASE scheduled refresh failure and recovery are visible" << std::endl;
	DuckDB db(nullptr);
	Connection con(db);
	Configure(con, directory);
	CreateScheduledView(con, AGG_QUERY);
	Execute(con, "SELECT CASE WHEN (SELECT type FROM openivm_views WHERE view_sql_name='mv')=0 "
	             "THEN true ELSE error('Expected grouped incremental refresh') END; "
	             "CREATE TABLE hook_log(i INT); "
	             "INSERT INTO openivm_refresh_hooks "
	             "SELECT view_name, 'INSERT INTO hook_log SELECT error(''scheduled failure'')', 'after' "
	             "FROM openivm_views WHERE view_sql_name='mv';");
	auto status = [&] {
		auto result = con.Query("PRAGMA refresh_status('mv');");
		if (result->HasError()) {
			throw InvalidInputException(result->GetError());
		}
		if (result->ColumnCount() < 8 || result->GetNames()[7] != "last_error") {
			throw InvalidInputException("refresh_status did not return last_error");
		}
		return result;
	};
	if (!status()->Collection().GetValue(7, 0).IsNull()) {
		throw InvalidInputException("A fresh schedule reported a failure");
	}
	ChangeSource(con, 1);
	MakeDue(con);
	auto deadline = steady_clock::now() + std::chrono::seconds(30);
	while (true) {
		auto result = status();
		auto error = result->Collection().GetValue(7, 0);
		if (result->Collection().GetValue(4, 0).ToString() == "failed" && !error.IsNull() &&
		    error.ToString().find("scheduled failure") != string::npos) {
			break;
		}
		if (steady_clock::now() >= deadline) {
			throw InvalidInputException("The scheduler did not expose its refresh failure");
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(100));
	}
	if (BagEqual(con, "mv", AGG_QUERY)) {
		throw InvalidInputException("A failed after-hook committed the scheduled refresh");
	}
	Execute(con, "DELETE FROM openivm_refresh_hooks;");
	WaitForScheduledRefresh({{&con, AGG_QUERY}}, "the repaired schedule");
	deadline = steady_clock::now() + std::chrono::seconds(30);
	while (!status()->Collection().GetValue(7, 0).IsNull()) {
		if (steady_clock::now() >= deadline) {
			throw InvalidInputException("A successful scheduled refresh did not clear the error");
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(100));
	}
}

// Without all metadata the daemon cannot know the dependencies, so it refreshes nothing, but it has to say so. The
// caller of this program checks for the warning.
static void TestMissingMetadata(const string &directory) {
	std::cerr << "CASE the daemon reports that metadata is missing, and recovers" << std::endl;
	auto attach = [&](const string &name) {
		return "ATTACH " + Value(directory + "/missing_" + name + ".db").ToSQLString() + " AS " + name + "; ";
	};
	{
		DuckDB db(nullptr);
		Connection con(db);
		Configure(con, directory, false);
		Execute(con, attach("placed") + attach("control") +
		                 "USE placed; SET openivm_metadata_catalog = 'control'; CREATE TABLE t(i INT); "
		                 "CREATE MATERIALIZED VIEW placed_v AS SELECT i FROM t;");
	}
	DuckDB db(nullptr);
	Connection con(db);
	Configure(con, directory);
	CreateScheduledView(con, AGG_QUERY);
	Execute(con, attach("placed"));
	ChangeSource(con, 1);
	MakeDue(con);
	std::this_thread::sleep_for(std::chrono::seconds(3));
	if (BagEqual(con, "mv", AGG_QUERY)) {
		throw InvalidInputException("The daemon refreshed a view without the metadata of an attached database");
	}
	Execute(con, "DETACH placed;");
	WaitForScheduledRefresh({{&con, AGG_QUERY}}, "the view after the database without metadata was detached");
}

static void TestCascadeAcrossSchemas(const string &directory, bool child_first) {
	std::cerr << "CASE a cross-schema cascade runs the child hook once (child sorts first: " << child_first << ")"
	          << std::endl;
	DuckDB db(nullptr);
	Connection con(db);
	Configure(con, directory, false);
	const string parent = child_first ? "other.parent" : "main.parent";
	const string child = child_first ? "main.child" : "other.child";
	auto sql = R"(
SET GLOBAL openivm_disable_daemon = true;
SET GLOBAL openivm_skip_empty_deltas = false;
CREATE SCHEMA other;
CREATE TABLE src(id INTEGER, k INTEGER);
INSERT INTO src VALUES (1,1),(2,NULL);
CREATE MATERIALIZED VIEW {parent} REFRESH EVERY '1 minute' AS SELECT * FROM src;
CREATE MATERIALIZED VIEW {child} REFRESH EVERY '1 minute' AS SELECT k, COUNT(*) AS n FROM {parent} GROUP BY k;
CREATE MATERIALIZED VIEW other.zz_done REFRESH EVERY '1 minute' AS SELECT id FROM src;
SELECT CASE WHEN (SELECT list(type ORDER BY view_sql_name) FROM openivm_views) = [0,2,2]
            THEN true ELSE error('Unexpected scheduled view types') END;
CREATE TABLE hook_log(n INTEGER);
INSERT INTO openivm_refresh_hooks
SELECT view_name, 'INSERT INTO hook_log VALUES (1)', 'after'
FROM openivm_views WHERE view_sql_name = 'child';
INSERT INTO openivm_refresh_hooks
SELECT view_name, 'INSERT INTO hook_log VALUES (2)', 'after'
FROM openivm_views WHERE view_sql_name = 'zz_done';
BEGIN;
INSERT INTO src VALUES (3,1),(4,NULL),(5,5);
UPDATE src SET k=2 WHERE id=1;
DELETE FROM src WHERE id IN (2,5);
COMMIT;
)";
	Execute(con, StringUtil::Replace(StringUtil::Replace(sql, "{parent}", parent), "{child}", child));
	MakeDue(con);
	Execute(con, "PRAGMA refresh_start_daemon");
	// The daemon visits the independent "zz_done" schedule after the child.
	auto deadline = steady_clock::now() + std::chrono::seconds(30);
	while (!Scalar(con, "SELECT EXISTS (SELECT 1 FROM hook_log WHERE n=2)").GetValue<bool>()) {
		if (steady_clock::now() >= deadline) {
			throw InvalidInputException("The scheduler did not finish the cross-schema cascade");
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(100));
	}
	if (Scalar(con, "SELECT COUNT(*) FROM hook_log WHERE n=1").GetValue<int64_t>() != 1) {
		throw InvalidInputException("Expected exactly one execution of the cross-schema child hook");
	}
	CheckBag(con, parent, "SELECT * FROM src");
	CheckBag(con, child, "SELECT k, COUNT(*) AS n FROM src GROUP BY k");
	CheckBag(con, "other.zz_done", "SELECT id FROM src");
}

// A scheduled refresh binds the view's SQL on a daemon thread, which needs the stack DuckDB binds with on a
// client thread: 1,001 nested negations overflowed the daemon's 512 KB macOS thread stack. Windows gives
// every thread 1 MB, the client thread included, so DuckDB cannot bind this SQL there at all (#341).
static void TestDeepScheduledView(const string &directory) {
#ifndef _WIN32
	std::cerr << "CASE the daemon refreshes a view with deeply nested SQL" << std::endl;
	DuckDB db(nullptr);
	Connection con(db);
	Configure(con, directory);
	Execute(con, "SET GLOBAL max_expression_depth = 10000;");
	string value = "v";
	for (int depth = 0; depth < 1001; depth++) {
		value = "-(" + value + ")";
	}
	auto query = "SELECT id, " + value + " AS v FROM src";
	CreateScheduledView(con, query);
	Execute(con, "SELECT CASE WHEN (SELECT type FROM openivm_views WHERE view_sql_name='mv')=2 "
	             "THEN true ELSE error('Expected projection incremental refresh') END;");
	ChangeSource(con, 1);
	if (BagEqual(con, "mv", query)) {
		throw InvalidInputException("The changes did not affect the deep view");
	}
	MakeDue(con);
	WaitForScheduledRefresh({{&con, query.c_str()}}, "the deep view");
#endif
}

int main(int argc, char **argv) {
	if (argc != 2) {
		return 2;
	}
	try {
		TestDeepScheduledView(argv[1]);
		TestCascadeAcrossSchemas(argv[1], false);
		TestCascadeAcrossSchemas(argv[1], true);
		TestEmptyRefreshWaitsForInterval(argv[1]);
		TestCascadedEmptyRefreshWaitsForInterval(argv[1]);
		TestScheduledFailureStatus(argv[1]);
		TestMissingMetadata(argv[1]);
		TestCloseIdle(argv[1]);
		TestCloseDuringRefresh(argv[1]);
		TestKeepRunning(argv[1]);
		TestTwoDatabases(argv[1]);
		TestDisableAfterLoad(argv[1]);
		std::cout << "PASS" << std::endl;
	} catch (const std::exception &ex) {
		std::cerr << ex.what() << std::endl;
		return 1;
	}
}
