#include "duckdb.hpp"
#include "core/openivm_constants.hpp"
#include "core/sql_utils.hpp"
#include "duckdb/main/client_context.hpp"
#include "mutation_gate_test_access.hpp"

#include <chrono>
#include <future>
#include <iostream>
#include <thread>

using namespace duckdb;

static void Execute(Connection &con, const string &sql) {
	auto result = con.Query(sql);
	if (result->HasError()) {
		throw InvalidInputException("Concurrency SQL failed: %s; SQL: %s", result->GetError(), sql);
	}
}

static void CheckBag(Connection &con, const string &view, const string &expected) {
	Execute(con, "SELECT CASE WHEN EXISTS (SELECT * FROM " + view + " EXCEPT ALL " + expected + ") OR EXISTS (" +
	                 expected + " EXCEPT ALL SELECT * FROM " + view +
	                 ") THEN error('Concurrent refresh bag mismatch') ELSE true END;");
}

// The caller holds an explicit transaction's mutation gate. Release it only
// after the competing SQL has actually reached its blocked acquisition.
static void RunBlockedMutation(Connection &owner, Connection &waiter, const string &sql, const string &release,
                               const string &source = "", bool publication = false) {
	auto gate = RefreshLocks::AcquireGate(DatabaseInstance::GetDatabase(*owner.context));
	auto competing = std::async(std::launch::async, [&]() { Execute(waiter, sql); });
	try {
		MutationGateTestAccess::WaitForBlockedOwner(*gate, source, publication);
		Execute(owner, release);
	} catch (const std::exception &) {
		// Unblock the worker before its future is destroyed, including on a failed
		// wait assertion. The process runner also bounds deadlocks in either client.
		owner.Query("ROLLBACK;");
		throw;
	}
	competing.get();
}

static void Configure(Connection &con, const string &path) {
	Execute(con,
	        "LOAD openivm; SET openivm_disable_daemon=true; SET openivm_files_path=" + Value(path).ToSQLString() + ";");
}

static void TestWriterRefresh(const string &path, bool unrelated) {
	std::cerr << "CASE writer commit blocks " << (unrelated ? "unrelated" : "same-source") << " refresh" << std::endl;
	DuckDB db(nullptr);
	Connection owner(db), waiter(db);
	Configure(owner, path);
	Execute(owner, "CREATE TABLE a(id INTEGER, v INTEGER); INSERT INTO a VALUES (1,10); "
	               "CREATE TABLE b(id INTEGER, v INTEGER); INSERT INTO b VALUES (1,10),(2,20); "
	               "CREATE MATERIALIZED VIEW mv AS SELECT * FROM " +
	                   string(unrelated ? "b" : "a") + ";");
	if (unrelated) {
		// Track A too: its write must retain the gate even though MV reads B.
		Execute(owner, "CREATE MATERIALIZED VIEW tracked_a AS SELECT * FROM a; INSERT INTO b VALUES (3,30);");
	}
	Execute(owner, "BEGIN; INSERT INTO a VALUES (2,20);");
	RunBlockedMutation(owner, waiter, "PRAGMA refresh('mv');", "COMMIT;");
	CheckBag(waiter, "mv", "SELECT * FROM " + string(unrelated ? "b" : "a"));
}

static void TestWriterExpansion(const string &path, bool rollback) {
	std::cerr << "CASE writer " << (rollback ? "rollback before competing write" : "extends write set") << std::endl;
	DuckDB db(nullptr);
	Connection owner(db), waiter(db);
	Configure(owner, path);
	Execute(owner, "CREATE TABLE a(id INTEGER); CREATE TABLE b(id INTEGER); "
	               "INSERT INTO a VALUES (1); INSERT INTO b VALUES (1); "
	               "CREATE MATERIALIZED VIEW mv AS SELECT a.id a_id,b.id b_id FROM a JOIN b ON true;");
	Execute(owner, "BEGIN; INSERT INTO a VALUES (2);");
	const string query = "SELECT a.id,b.id FROM a JOIN b ON true";
	if (rollback) {
		Execute(waiter, "BEGIN;");
		RunBlockedMutation(owner, waiter, "INSERT INTO b VALUES (2);", "ROLLBACK;");
		Execute(waiter, "PRAGMA refresh('mv');");
		CheckBag(waiter, "mv", query);
		Execute(waiter, "ROLLBACK;");
		CheckBag(owner, "mv", query);
	} else {
		RunBlockedMutation(owner, waiter, "PRAGMA refresh('mv');", "INSERT INTO b VALUES (2); COMMIT;");
		CheckBag(waiter, "mv", query);
	}
}

static void TestRefreshRollback(const string &path) {
	std::cerr << "CASE refresh retains gate until rollback" << std::endl;
	DuckDB db(nullptr);
	Connection owner(db), waiter(db);
	Configure(owner, path);
	Execute(owner, "CREATE TABLE source(id INTEGER,v INTEGER); INSERT INTO source VALUES (1,10); "
	               "CREATE MATERIALIZED VIEW mv AS SELECT * FROM source; INSERT INTO source VALUES (2,20); "
	               "BEGIN;");
	Execute(owner, "PRAGMA refresh('mv');");
	CheckBag(owner, "mv", "SELECT * FROM source");
	RunBlockedMutation(owner, waiter, "PRAGMA refresh('mv');", "ROLLBACK;");
	CheckBag(waiter, "mv", "SELECT * FROM source");
}

// Issue #90: a query blocked on the mutation gate or a source admission must end
// on an interrupt or on max_execution_time, without leaking what it waited for.
// The holder's transaction stays open throughout and is rolled back on failure.
static void StopBlockedWaiter(Connection &owner, Connection &waiter, const string &sql, bool timeout,
                              const string &source = "", bool publication = false) {
	if (timeout) {
		Execute(waiter, "SET max_execution_time = 2000;");
	}
	auto gate = RefreshLocks::AcquireGate(DatabaseInstance::GetDatabase(*owner.context));
	auto started_waits = MutationGateTestAccess::StartedWaits(*gate);
	auto competing = std::async(std::launch::async, [&]() { return waiter.Query(sql); });
	try {
		if (timeout) {
			// The deadline may already have ended the wait; only its start is observable.
			MutationGateTestAccess::WaitForStartedWait(*gate, started_waits);
		} else {
			MutationGateTestAccess::WaitForBlockedOwner(*gate, source, publication);
			waiter.Interrupt();
		}
		if (competing.wait_for(std::chrono::seconds(10)) != std::future_status::ready) {
			throw InvalidInputException("Blocked waiter did not return after %s",
			                            timeout ? "its timeout" : "interrupt");
		}
	} catch (const std::exception &) {
		owner.Query("ROLLBACK;");
		throw;
	}
	auto result = competing.get();
	bool stopped = result->HasError() && result->GetErrorType() == ExceptionType::INTERRUPT &&
	               (!timeout || StringUtil::Contains(result->GetError(), "maximum execution time"));
	if (!stopped) {
		owner.Query("ROLLBACK;");
		throw InvalidInputException("Blocked waiter was not stopped by %s: %s", timeout ? "its timeout" : "interrupt",
		                            result->HasError() ? result->GetError() : string("succeeded"));
	}
	if (timeout) {
		Execute(waiter, "SET max_execution_time = 0;");
	}
}

static void TestInterruptedWait(const string &path, bool refresh, bool timeout) {
	std::cerr << "CASE " << (timeout ? "timeout" : "interrupt") << " blocked "
	          << (refresh ? "refresh" : "tracked write") << std::endl;
	DuckDB db(nullptr);
	Connection owner(db), waiter(db);
	Configure(owner, path);
	Execute(owner, "CREATE TABLE a(id INTEGER); CREATE TABLE b(id INTEGER); "
	               "INSERT INTO a VALUES (1); INSERT INTO b VALUES (1); "
	               "CREATE MATERIALIZED VIEW mv_a AS SELECT * FROM a; "
	               "CREATE MATERIALIZED VIEW mv_b AS SELECT * FROM b; INSERT INTO b VALUES (2);");
	Execute(owner, "BEGIN; INSERT INTO a VALUES (2);");
	StopBlockedWaiter(owner, waiter, refresh ? "PRAGMA refresh('mv_b');" : "INSERT INTO b VALUES (3);", timeout);
	// The holder keeps the gate and commits; the waiter then gets it.
	Execute(owner, "INSERT INTO a VALUES (3); DELETE FROM a WHERE id = 1; COMMIT;");
	Execute(waiter, "DELETE FROM b WHERE id = 1; INSERT INTO b VALUES (4), (1); UPDATE b SET id = 5 WHERE id = 2;");
	Execute(waiter, "PRAGMA refresh('mv_a');");
	Execute(waiter, "PRAGMA refresh('mv_b');");
	CheckBag(waiter, "mv_a", "SELECT * FROM a");
	CheckBag(waiter, "mv_b", "SELECT * FROM b");
}

// A CREATE publishes its untracked source while holding the global gate, so an open
// untracked write to that source blocks it. Stopping the CREATE must release both.
static void TestInterruptedPublication(const string &path, bool timeout) {
	std::cerr << "CASE " << (timeout ? "timeout" : "interrupt") << " blocked CREATE publication" << std::endl;
	DuckDB db(nullptr);
	Connection owner(db), waiter(db);
	Configure(owner, path);
	Execute(owner, "CREATE TABLE src(id INTEGER, v INTEGER); CREATE TABLE other(id INTEGER); "
	               "INSERT INTO src VALUES (1,10),(2,20),(2,21); INSERT INTO other VALUES (1);");
	Execute(owner, "BEGIN; INSERT INTO src VALUES (3,30);");
	const string view = "SELECT id, SUM(v) AS s, COUNT(*) AS c FROM src GROUP BY id";
	StopBlockedWaiter(owner, waiter, "CREATE MATERIALIZED VIEW mv_src AS " + view + ";", timeout,
	                  SqlUtils::FullName("memory", "main", "src"), true);
	// Nothing leaked: another CREATE and its refresh run while the writer is still open.
	Execute(waiter, "CREATE MATERIALIZED VIEW mv_other AS SELECT id, COUNT(*) AS c FROM other GROUP BY id;");
	Execute(waiter, "INSERT INTO other VALUES (1),(2); DELETE FROM other WHERE id = 1; UPDATE other SET id = 3;");
	Execute(waiter, "PRAGMA refresh('mv_other');");
	CheckBag(waiter, "mv_other", "SELECT id, COUNT(*) FROM other GROUP BY id");
	Execute(owner, "UPDATE src SET v = v + 1 WHERE id = 2; COMMIT;");
	Execute(waiter, "CREATE MATERIALIZED VIEW mv_src AS " + view + ";");
	Execute(waiter, "INSERT INTO src VALUES (4,40),(1,11); DELETE FROM src WHERE id = 2 AND v = 21; "
	                "UPDATE src SET v = v * 2 WHERE id IN (1,3); DELETE FROM src WHERE id = 4;");
	Execute(waiter, "PRAGMA refresh('mv_src');");
	CheckBag(waiter, "mv_src", view);
}

static void TestParentPublication(const string &path) {
	std::cerr << "CASE child waits for parent refresh publication" << std::endl;
	DuckDB db(nullptr);
	Connection owner(db), waiter(db);
	Configure(owner, path);
	Execute(owner, "SET openivm_cascade_refresh='off'; "
	               "CREATE TABLE source(id INTEGER,v INTEGER); INSERT INTO source VALUES (1,10); "
	               "CREATE MATERIALIZED VIEW parent AS SELECT * FROM source; "
	               "CREATE MATERIALIZED VIEW child AS SELECT SUM(v) total FROM parent; "
	               "INSERT INTO source VALUES (2,20); BEGIN;");
	Execute(owner, "PRAGMA refresh('parent');");
	CheckBag(owner, "parent", "SELECT * FROM source");
	RunBlockedMutation(owner, waiter, "PRAGMA refresh('child');", "COMMIT;");
	CheckBag(waiter, "parent", "SELECT * FROM source");
	CheckBag(waiter, "child", "SELECT SUM(v) FROM source");
}

static void TestRegistryMoveWaitsForHookEdit(const string &path) {
	std::cerr << "CASE registry move waits for an open hook edit" << std::endl;
	DuckDB db(nullptr);
	Connection owner(db), waiter(db);
	Configure(owner, path);
	Execute(owner, "CREATE TABLE source(i INTEGER); CREATE MATERIALIZED VIEW mv AS SELECT i FROM source; "
	               "INSERT INTO openivm_refresh_hooks SELECT view_name, 'SELECT 1', 'after' FROM openivm_views;");
	Execute(waiter, "SET openivm_metadata_schema='alt';");
	Execute(owner, "BEGIN; UPDATE openivm_refresh_hooks SET hook_sql = 'SELECT 2';");
	RunBlockedMutation(owner, waiter, "PRAGMA openivm_migrate_metadata('memory');", "COMMIT;",
	                   SqlUtils::FullName("memory", "main", "openivm_refresh_hooks"), true);
	CheckBag(waiter, "(SELECT hook_sql FROM alt.openivm_refresh_hooks)", "SELECT 'SELECT 2'");
}

static void TestDaemonHook(const string &path) {
	std::cerr << "CASE daemon hook completion" << std::endl;
	DuckDB db(nullptr);
	Connection con(db);
	Configure(con, path);
	Execute(con, "CREATE TABLE source(id INTEGER); CREATE TABLE hook_log(msg VARCHAR); "
	             "CREATE MATERIALIZED VIEW mv AS SELECT COUNT(*) n FROM source; "
	             "INSERT INTO source VALUES (1),(2);");
	Execute(con, "INSERT INTO openivm_refresh_hooks SELECT view_name, "
	             "'INSERT INTO hook_log VALUES(''daemon-hook ran'')', 'after' "
	             "FROM openivm_views WHERE view_sql_name='mv'; "
	             "UPDATE openivm_views SET refresh_interval=60 WHERE view_sql_name='mv'; "
	             "UPDATE openivm_delta_tables SET last_update=" +
	                 string(openivm::UTC_NOW_SQL) + " - INTERVAL '2 minutes';");
	Execute(con, "PRAGMA refresh_start_daemon;");
	auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
	while (true) {
		auto result = con.Query("SELECT count(*) FROM hook_log WHERE msg='daemon-hook ran';");
		if (result->HasError()) {
			throw InvalidInputException(result->GetError());
		}
		auto row = result->Fetch();
		auto count = row->GetValue(0, 0).GetValue<int64_t>();
		if (count > 1) {
			throw InvalidInputException("Scheduled refresh executed its hook more than once");
		}
		if (count == 1) {
			auto status = con.Query("PRAGMA refresh_status('mv');");
			if (status->HasError()) {
				throw InvalidInputException(status->GetError());
			}
			auto state = status->Fetch();
			if (state->GetValue(4, 0).ToString() == "idle") {
				break;
			}
		}
		if (std::chrono::steady_clock::now() >= deadline) {
			throw InvalidInputException("Scheduled refresh did not complete its hook");
		}
		std::this_thread::yield();
	}
	Execute(con, "UPDATE openivm_views SET refresh_interval=NULL WHERE view_sql_name='mv';");
	Execute(con, "SELECT CASE WHEN count(*)=1 THEN true ELSE error('Scheduled hook count differs') END FROM hook_log;");
	CheckBag(con, "mv", "SELECT COUNT(*) FROM source");
}

// A hook cannot restart the daemon whose cycle runs it: that cycle would wait for itself to end. The hook fails its
// refresh instead, and the daemon can still be stopped and started.
static void TestDaemonHookRestart(const string &path) {
	std::cerr << "CASE daemon hook restarts the daemon" << std::endl;
	DuckDB db(nullptr);
	Connection con(db);
	Configure(con, path);
	Execute(con, "CREATE TABLE source(id INTEGER); CREATE MATERIALIZED VIEW mv AS SELECT COUNT(*) n FROM source; "
	             "INSERT INTO source VALUES (1),(2);");
	Execute(con, "INSERT INTO openivm_refresh_hooks SELECT view_name, 'PRAGMA refresh_start_daemon', 'after' "
	             "FROM openivm_views WHERE view_sql_name='mv'; "
	             "UPDATE openivm_views SET refresh_interval=60 WHERE view_sql_name='mv'; "
	             "UPDATE openivm_delta_tables SET last_update=" +
	                 string(openivm::UTC_NOW_SQL) + " - INTERVAL '2 minutes';");
	// Starts a cycle and waits until the view has the given status and `reached` holds.
	auto wait_for = [&](const string &expected, const std::function<bool(DataChunk & status)> &reached) {
		Execute(con, "PRAGMA refresh_start_daemon;");
		auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
		while (true) {
			auto status = con.Query("PRAGMA refresh_status('mv');");
			if (status->HasError()) {
				throw InvalidInputException(status->GetError());
			}
			auto row = status->Fetch();
			if (row->GetValue(4, 0).ToString() == expected && reached(*row)) {
				return;
			}
			if (std::chrono::steady_clock::now() >= deadline) {
				throw InvalidInputException("Scheduled refresh did not become %s: it is %s with the error %s", expected,
				                            row->GetValue(4, 0).ToString(), row->GetValue(7, 0).ToString());
			}
			std::this_thread::yield();
		}
	};
	wait_for("failed", [](DataChunk &status) {
		return StringUtil::Contains(status.GetValue(7, 0).ToString(), "cannot be restarted inside a transaction");
	});
	// The refresh that ran the hook left nothing behind.
	CheckBag(con, "mv", "SELECT 0");
	Execute(con, "DELETE FROM openivm_refresh_hooks;");
	// Restarting joins the thread that ran the failed cycle. Without its hook the view is refreshed.
	wait_for("idle", [&](DataChunk &) {
		auto rows = con.Query("SELECT n FROM mv");
		return !rows->HasError() && rows->Fetch()->GetValue(0, 0).GetValue<int64_t>() == 2;
	});
	Execute(con, "UPDATE openivm_views SET refresh_interval=NULL WHERE view_sql_name='mv';");
	CheckBag(con, "mv", "SELECT COUNT(*) FROM source");
}

// An interrupt while a step of the refresh runs on several threads undoes the whole refresh, and the connection stays
// usable.
static void TestInterruptedRefresh(const string &path, idx_t threads, const string &mode, bool explicit_transaction) {
	std::cerr << "CASE interrupt running " << mode << "-hook threads=" << threads
	          << " explicit_transaction=" << explicit_transaction << std::endl;
	DuckDB db(nullptr);
	Connection con(db);
	Configure(con, path);
	Execute(con, "SET threads=" + to_string(threads) +
	                 "; CREATE TABLE source(i INTEGER); INSERT INTO source VALUES (1); CREATE TABLE audit(n BIGINT); "
	                 "CREATE MATERIALIZED VIEW mv AS SELECT count(*) n FROM source; INSERT INTO source VALUES (2); "
	                 "INSERT INTO openivm_refresh_hooks SELECT view_name, 'INSERT INTO audit VALUES (1); "
	                 "INSERT INTO audit SELECT count(*) FROM range(3000000) a(x), range(1000000) b(y) "
	                 "WHERE (x * y) % 7 = 3', '" +
	                 mode + "' FROM openivm_views;");
	if (explicit_transaction) {
		Execute(con, "BEGIN;");
	}
	auto refresh = std::async(std::launch::async, [&]() { return con.Query("PRAGMA refresh('mv');"); });
	// The hook runs for hours. Repeat the interrupt: one that arrives before the query starts has no effect.
	while (refresh.wait_for(std::chrono::milliseconds(500)) != std::future_status::ready) {
		con.Interrupt();
	}
	auto result = refresh.get();
	if (!result->HasError() || result->GetErrorType() != ExceptionType::INTERRUPT) {
		throw InvalidInputException("Running refresh was not interrupted: %s",
		                            result->HasError() ? result->GetError() : string("succeeded"));
	}
	if (explicit_transaction) {
		// DuckDB rolls an aborted transaction back on COMMIT, so nothing may be left below.
		con.Query("COMMIT;");
	}
	Execute(con, "SELECT CASE WHEN (SELECT n FROM mv)=1 AND (SELECT count(*) FROM audit)=0 THEN true "
	             "ELSE error('Interrupted refresh left changes') END;");
	Execute(con, "DELETE FROM openivm_refresh_hooks; PRAGMA refresh('mv');");
	CheckBag(con, "mv", "SELECT count(*) FROM source");
}

// A statement on a lake waits until the refresh of another view commits, and only then fixes its snapshot. With an
// older one it would work on metadata from before that refresh, and DuckLake would have to refuse its commit.
static void TestLakeSnapshotAfterWait(const string &path, const string &ducklake, const string &sql, idx_t views) {
	static idx_t lakes = 0;
	std::cerr << "CASE lake refresh blocks " << sql << std::endl;
	DBConfig config;
	config.SetOptionByName("allow_unsigned_extensions", true);
	DuckDB db(nullptr, &config);
	Connection owner(db), waiter(db);
	Configure(owner, path);
	const auto lake = path + "/lake" + to_string(lakes++);
	Execute(owner, "LOAD " + Value(ducklake).ToSQLString() + "; ATTACH " + Value("ducklake:" + lake).ToSQLString() +
	                   " AS dl (DATA_PATH " + Value(lake + "_files").ToSQLString() +
	                   "); CREATE SCHEMA dl.s; CREATE TABLE dl.t(i INTEGER); CREATE TABLE dl.s.u(i INTEGER); "
	                   "CREATE MATERIALIZED VIEW dl.a AS SELECT count(*) n FROM dl.t; "
	                   "CREATE MATERIALIZED VIEW dl.s.c AS SELECT count(*) n FROM dl.s.u; "
	                   "INSERT INTO dl.t VALUES (1); INSERT INTO dl.s.u VALUES (1);");
	Execute(owner, "BEGIN;");
	Execute(owner, "PRAGMA refresh('dl.a');");
	CheckBag(owner, "dl.a", "SELECT count(*) FROM dl.t");
	RunBlockedMutation(owner, waiter, sql, "COMMIT;");
	// Had the statement put back the old metadata, this refresh would apply the same row again.
	Execute(owner, "PRAGMA refresh('dl.a');");
	CheckBag(owner, "dl.a", "SELECT count(*) FROM dl.t");
	CheckBag(owner, "(SELECT count(*) FROM __ducklake_metadata_dl.openivm.openivm_views)",
	         "SELECT " + to_string(views));
}

int main(int argc, char **argv) {
	if (argc != 2 && argc != 3) {
		return 2;
	}
	try {
		TestWriterExpansion(argv[1], true);
		TestWriterRefresh(argv[1], false);
		TestParentPublication(argv[1]);
		TestWriterRefresh(argv[1], true);
		TestWriterExpansion(argv[1], false);
		TestRefreshRollback(argv[1]);
		for (bool explicit_transaction : {false, true}) {
			TestInterruptedRefresh(argv[1], 1, "after", explicit_transaction);
			TestInterruptedRefresh(argv[1], 8, "after", explicit_transaction);
			TestInterruptedRefresh(argv[1], 8, "before", explicit_transaction);
		}
		for (bool timeout : {false, true}) {
			TestInterruptedWait(argv[1], true, timeout);
			TestInterruptedWait(argv[1], false, timeout);
			TestInterruptedPublication(argv[1], timeout);
		}
		TestRegistryMoveWaitsForHookEdit(argv[1]);
		TestDaemonHook(argv[1]);
		TestDaemonHookRestart(argv[1]);
		if (argc == 3) {
			for (auto sql :
			     {"DROP MATERIALIZED VIEW dl.s.c;", "DROP VIEW IF EXISTS dl.s.c;", "DROP TABLE dl.s.u CASCADE;",
			      "DROP SCHEMA dl.s CASCADE;", "BEGIN; DROP MATERIALIZED VIEW dl.s.c; COMMIT;"}) {
				TestLakeSnapshotAfterWait(argv[1], argv[2], sql, 1);
			}
			for (auto sql : {"PRAGMA refresh('dl.s.c');", "ALTER MATERIALIZED VIEW dl.s.c SET REFRESH EVERY '1 hour';",
			                 "CREATE OR REPLACE MATERIALIZED VIEW dl.s.c AS SELECT sum(i) n FROM dl.s.u;"}) {
				TestLakeSnapshotAfterWait(argv[1], argv[2], sql, 2);
			}
			TestLakeSnapshotAfterWait(argv[1], argv[2], "CREATE MATERIALIZED VIEW dl.b AS SELECT sum(i) n FROM dl.t;",
			                          3);
		}
		std::cout << "PASS" << std::endl;
	} catch (const std::exception &ex) {
		std::cerr << ex.what() << std::endl;
		return 1;
	}
}
