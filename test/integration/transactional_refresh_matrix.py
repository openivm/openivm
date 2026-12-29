#!/usr/bin/env python3
"""Check transaction outcomes with a DuckDB CLI linked with OpenIVM and LOAD-able DuckLake.

Run from the checkout with python3 test/integration/transactional_refresh_matrix.py
Use --sql NAME to print a standalone repro. Run that SQL in an empty directory.
"""
import argparse
import json
import re
import subprocess
import tempfile
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Case:
    name: str
    sql: str
    rows: str  # Space-separated checkpoints. Columns use DuckDB's list separator.
    error: str = ""  # One expected error, matched against its diagnostic.


SETUP = """LOAD openivm;
LOAD ducklake;
SET openivm_disable_daemon = true;
SET openivm_skip_empty_deltas = true;
SET openivm_cascade_refresh = 'downstream';
"""
LAKE = "ATTACH 'a.db' AS dl (TYPE ducklake);\n"
OTHER = "ATTACH 'b.db' AS lb (TYPE ducklake);\n"
FILE = "COPY (SELECT 2 AS i) TO 'x.parquet' (FORMAT parquet);\n"
REGISTRY = "__ducklake_metadata_dl.openivm."
STOP = "SELECT error('matrix-stop')"
MESSAGE = "Commit Information for the snapshot is required"
CONFLICT = "already modified database"
EXTERNAL = "refresh hook cannot write to database"
REFRESH = "PRAGMA refresh('dl.a');\n"
DIRTY = "INSERT INTO dl.t VALUES (2);\n"
TMP = "CREATE TEMP TABLE tmp(i INT);\n"
WRITE_TMP = "INSERT INTO tmp VALUES (9)"
WRITE_OTHER = "INSERT INTO lb.audit VALUES (7)"
IMPORT = "FROM ducklake_add_data_files('lb','audit','x.parquet')"


def view(db):
    return f"""CREATE TABLE {db}.t(i INT);
INSERT INTO {db}.t VALUES (1);
CREATE TABLE {db}.audit(i INT);
CREATE MATERIALIZED VIEW {db}.a AS SELECT count(*) n FROM {db}.t;
"""


ONE = LAKE + view("dl")
TWO = ONE + OTHER + "CREATE TABLE lb.audit(i INT);\n"


def hook(body, mode="after", name="a", registry=REGISTRY):
    quoted = body.replace("'", "''")
    return f"""INSERT INTO {registry}openivm_refresh_hooks
SELECT view_name, '{quoted}', '{mode}'
FROM {registry}openivm_views WHERE view_sql_name = '{name}';
"""


def check(*expressions):
    return "SELECT 'CHECK', " + ", ".join(expressions) + ";\n"


def count(table):
    return f"(SELECT count(*) FROM {table})"


def value(table):
    return f"(SELECT n FROM {table})"


def require_message(db, enabled=True):
    return f"CALL {db}.set_option('require_commit_message', {str(enabled).lower()});\n"


MV = value("dl.a")
PENDING = f"(SELECT coalesce(pending_after_hook,false) FROM {REGISTRY}openivm_views WHERE view_sql_name='a')"
STATE = check(count("dl.audit"), count("lb.audit"), MV, PENDING)
REOPEN = "DETACH lb;\n" + OTHER


def basic_cases():
    for db, start, registry in [("memory", view("memory"), ""), ("dl", ONE, REGISTRY)]:
        refresh = f"PRAGMA refresh('{db}.a');\n"
        change = f"INSERT INTO {db}.t VALUES (2);\n"
        audit = f"INSERT INTO {db}.audit VALUES (1)"
        state = check(count(db + ".t"), value(db + ".a"), count(db + ".audit"))
        for end in ("COMMIT", "ROLLBACK"):
            sql = start + "BEGIN;\n" + change + refresh + state + change + refresh + state
            yield Case(
                f"repeat-{db}-{end}",
                sql + end + ";\n" + state,
                "2|2|0 3|3|0 " + ("3|3|0" if end == "COMMIT" else "1|1|0"),
            )
        for mode in ("before", "after", "replace"):
            for failure, last, error in [
                ("bind", "SELECT * FROM matrix_missing", "matrix_missing"),
                ("run", STOP, "matrix-stop"),
            ]:
                body = audit + "; " + last
                sql = start + hook(body, mode, registry=registry) + change
                yield Case(f"{failure}-{db}-{mode}", sql + refresh + state, "2|1|0", error)
            sql = start + hook(audit, mode, registry=registry) + change + "BEGIN;\n" + refresh
            yield Case(
                f"rollback-{db}-{mode}",
                sql + state + "ROLLBACK;\n" + state,
                ("2|1|1" if mode == "replace" else "2|2|1") + " 2|1|0",
            )
        child = f"CREATE MATERIALIZED VIEW {db}.c AS SELECT 10*n AS n FROM {db}.a;\n"
        failure = hook(audit + "; " + STOP, name="c", registry=registry)
        state = check(value(db + ".a"), value(db + ".c"), count(db + ".audit"))
        for label, run in [
            ("cascade", refresh),
            ("pipeline", f"PRAGMA refresh_pipeline('{db}.a','{db}.c');\n"),
        ]:
            sql = start + child + failure + change + run + state
            sql += f"UPDATE {registry}openivm_refresh_hooks SET hook_sql='{audit}';\n"
            yield Case(f"{label}-{db}-retry", sql + run + run + state, "1|10|0 2|20|1", "matrix-stop")
        sql = start + "BEGIN;\n" + child + change + refresh + check(value(db + ".c"))
        sql += "ROLLBACK;\n" + check(
            value(db + ".a"), f"(SELECT count(*) FROM {registry}openivm_views WHERE view_sql_name='c')"
        )
        yield Case(f"create-{db}-rollback", sql, "20 1|0")
        sql = (
            start
            + f"BEGIN;\nDROP MATERIALIZED VIEW {db}.a;\nROLLBACK;\n"
            + change
            + refresh
            + check(value(db + ".a"), count(db + ".audit"))
        )
        yield Case(f"drop-{db}-rollback", sql, "2|0")


def visibility_cases():
    start = LAKE + "CREATE TABLE dl.t(i INT);\nINSERT INTO dl.t VALUES(1);\n"
    create = "CREATE MATERIALIZED VIEW dl.a AS SELECT count(*) n FROM dl.t;\n"
    # The same public view and the same SQL, differing only in when CREATE commits.
    for label, ddl in [
        ("new", "BEGIN;\n" + create),
        ("committed", create + "BEGIN;\n"),
        (
            "recreated",
            "CREATE MATERIALIZED VIEW dl.a AS SELECT i AS old_col FROM dl.t;\n"
            "BEGIN;\nDROP MATERIALIZED VIEW dl.a;\n" + create,
        ),
    ]:
        sql = start + ddl + check(MV) + DIRTY + REFRESH + check(MV) + "COMMIT;\n"
        yield Case("lookup-" + label, sql + check(MV), "1 2 2")
    sql = (
        ONE
        + DIRTY
        + hook(
            "CREATE MATERIALIZED VIEW dl.x AS SELECT count(*) n FROM dl.t; "
            "INSERT INTO dl.t VALUES(3); PRAGMA refresh('dl.x')"
        )
        + REFRESH
    )
    yield Case("lookup-nested", sql + check(value("dl.x"), MV), "3|2")
    # A hook that creates a view must not leave the view behind on hook failure.
    sql = ONE + DIRTY + hook("CREATE MATERIALIZED VIEW dl.x AS SELECT count(*) n FROM dl.t; " + STOP)
    sql += REFRESH + check(
        MV,
        "(SELECT count(*) FROM duckdb_views() WHERE database_name='dl' AND view_name='x')",
        f"(SELECT count(*) FROM {REGISTRY}openivm_views WHERE view_sql_name='x')",
    )
    yield Case("nested-create-failure", sql, "1|0|0", "matrix-stop")
    for mode in ("off", "upstream", "downstream", "both"):
        start = ONE + "CREATE MATERIALIZED VIEW dl.c AS SELECT 10*n AS n FROM dl.a;\n" + DIRTY
        sql = start + f"SET openivm_cascade_refresh='{mode}';\nBEGIN;\n"
        sql += "PRAGMA refresh('dl.c');\n" if mode == "upstream" else REFRESH
        state = check(MV, value("dl.c"))
        yield Case(
            "direction-" + mode,
            sql + state + "ROLLBACK;\n" + state,
            ("2|10" if mode == "off" else "2|20") + " 1|10",
        )
    start = ONE + "CREATE MATERIALIZED VIEW dl.c AS SELECT 10*n AS n FROM dl.a;\n"
    sql = start + hook("INSERT INTO dl.audit VALUES(1)", name="c") + DIRTY
    sql += "BEGIN;\nCALL dl.set_commit_message('test','ducklake_snapshot_changes VALUES (42)');\n"
    sql += REFRESH + "COMMIT;\n" + REFRESH + check(MV, value("dl.c"), count("dl.audit"))
    yield Case("commit-text", sql, "2|20|1")
    sql = TWO + "CREATE MATERIALIZED VIEW lb.c AS SELECT 10*n AS n FROM dl.a;\n" + DIRTY
    sql += "DETACH lb;\nATTACH 'b.db' AS lb (TYPE ducklake, READ_ONLY);\n"
    yield Case("readonly-child", sql + REFRESH + check(MV, value("lb.c")), "1|10", "read-only")


def commit_cases():
    temp_state = check(MV, count("tmp"), PENDING)
    for mode in ("before", "after"):
        start = ONE + TMP + hook(WRITE_TMP, mode) + DIRTY + require_message("dl")
        for label, begin, end in [
            ("auto", "", ""),
            ("lake-first", "BEGIN;\nSELECT * FROM dl.t;\n", "COMMIT;\n"),
            ("temp-first", "BEGIN;\nSELECT * FROM tmp;\n", "COMMIT;\n"),
        ]:
            sql = start + begin + REFRESH + end + temp_state + require_message("dl", False)
            yield Case(f"commit-{mode}-{label}", sql + REFRESH + temp_state, "1|0|false 2|1|false", MESSAGE)
        for label, first, second in [
            ("lake-first", WRITE_OTHER, WRITE_TMP),
            ("temp-first", WRITE_TMP, WRITE_OTHER),
        ]:
            state = check(count("lb.audit"), MV, count("tmp"), PENDING)
            start = TWO + TMP + hook(first + "; " + second, mode) + DIRTY + require_message("lb")
            sql = start + REFRESH + state + require_message("lb", False)
            sql += f"UPDATE {REGISTRY}openivm_refresh_hooks SET hook_sql='{WRITE_TMP}';\n"
            sql += REFRESH + REOPEN + state
            yield Case(f"staged-{mode}-{label}", sql, "0|1|0|false 0|2|1|false", EXTERNAL)
    sql = ONE + TMP + hook(WRITE_TMP) + DIRTY + require_message("dl")
    sql += "BEGIN;\nSELECT * FROM dl.t;\n" + REFRESH + temp_state + "ROLLBACK;\n" + temp_state
    yield Case("temporary-rollback", sql, "2|1|false 1|0|false")
    sql = TWO + TMP + hook(WRITE_OTHER + "; " + WRITE_TMP + "; " + STOP) + DIRTY + REFRESH
    yield Case(
        "staged-runtime",
        sql + check(count("lb.audit"), MV, count("tmp"), PENDING),
        "0|1|0|false",
        EXTERNAL,
    )
    sql = ONE + TMP + hook("CREATE TEMP TABLE created AS SELECT 1; " + WRITE_TMP) + DIRTY
    sql += (
        require_message("dl")
        + REFRESH
        + check(MV, count("tmp"), "(SELECT count(*) FROM duckdb_tables() WHERE table_name='created')")
    )
    yield Case("commit-temp-ddl", sql, "1|0|0", MESSAGE)
    for stage in (False, True):
        start = TWO + DIRTY + hook(WRITE_OTHER if stage else "INSERT INTO dl.audit VALUES(4)")
        sql = start + require_message("dl") + REFRESH + STATE + require_message("dl", False)
        if stage:
            sql += f"UPDATE {REGISTRY}openivm_refresh_hooks SET hook_sql='INSERT INTO dl.audit VALUES(4)';\n"
        sql += REFRESH + STATE
        yield Case(
            "reject-publish-" + ("staged" if stage else "inline"),
            sql,
            "0|0|1|false 1|0|2|false",
            EXTERNAL if stage else MESSAGE,
        )


def session_cases():
    target = "coalesce(getvariable('target'),'lb')"
    current = "CASE WHEN current_database()='dl' THEN 'dl' ELSE 'lb' END"

    def call(expr):
        return f"CALL ducklake_add_data_files({expr},'audit','x.parquet')"

    start = TWO + FILE + DIRTY
    for label, run in [("auto", REFRESH), ("explicit", "BEGIN;\n" + REFRESH + "COMMIT;\n")]:
        sql = start + hook(call(target)) + "SET VARIABLE target='dl';\n" + run + REOPEN
        yield Case("caller-variable-" + label, sql + STATE, "1|0|2|false")
    for label, body in [
        ("variable", "SET VARIABLE target='dl'; " + call(target)),
        ("use", "USE dl; " + call(current)),
        ("path", "SET search_path='dl.main'; " + call(current)),
        ("literal", call("'dl'")),
    ]:
        yield Case(
            "destination-" + label,
            start + hook(body + "; " + STOP) + REFRESH + STATE,
            "0|0|1|false",
            "matrix-stop",
        )
        yield Case("success-" + label, start + hook(body) + REFRESH + STATE, "1|0|2|false")
    sql = start + "SET VARIABLE v=42;\n" + hook("INSERT INTO lb.audit VALUES(getvariable('v'))")
    yield Case("staged-value", sql + REFRESH + REOPEN + STATE, "0|0|1|false", EXTERNAL)
    sql = start + "USE lb;\nCREATE TEMP TABLE audit(i INT);\n" + hook("INSERT INTO audit VALUES(9)")
    yield Case("shadow", sql + REFRESH + check(count("temp.main.audit"), count("lb.audit"), MV), "1|0|2")
    sql = start + "USE lb;\n" + hook("USE dl; INSERT INTO audit VALUES(9); " + STOP)
    yield Case("unqualified-use", sql + REFRESH + STATE, "0|0|1|false", "matrix-stop")
    sql = start + "SET VARIABLE v=22;\n" + hook("INSERT INTO dl.audit VALUES(getvariable('v')); SET VARIABLE v=33")
    yield Case("isolate-variable", sql + REFRESH + check("getvariable('v')", "(SELECT i FROM dl.audit)"), "22|22")
    for db in ("dl", "lb"):
        write = f"INSERT INTO {db}.audit VALUES (1)"
        prepare = "PREPARE q AS " + write
        sql = start + prepare + ";\n" + hook("EXECUTE q; " + write) + REFRESH
        rows, error = ("2|0|2|false", "") if db == "dl" else ("0|0|1|false", EXTERNAL)
        yield Case("prepared-caller-" + db, sql + STATE, rows, error)
        sql = start + hook(prepare + "; " + write) + REFRESH
        if db == "dl":
            sql += "EXECUTE q;\n"
        yield Case("prepared-hook-" + db, sql + STATE, rows, error)
    sql = start + hook(WRITE_OTHER + "; COMMIT; " + STOP) + REFRESH
    yield Case("hook-commit", sql + STATE, "0|0|1|false", EXTERNAL)


def evidence_cases():
    start = TWO + DIRTY + FILE
    for label, query in [
        ("where", IMPORT + " WHERE false"),
        ("limit", IMPORT + " LIMIT 0"),
        ("explain", "EXPLAIN " + IMPORT),
        ("prepare", "PREPARE q AS " + IMPORT),
        ("prepared", "EXECUTE q"),
        ("read", "SELECT count(*) FROM lb.snapshots()"),
        ("dry", "CALL ducklake_expire_snapshots('lb', dry_run => true, older_than => now())"),
    ]:
        setup = start + ("PREPARE q AS " + IMPORT + " WHERE false;\n" if label == "prepared" else "")
        for order, statements in [("first", query + ";\n" + REFRESH), ("last", REFRESH + query + ";\n")]:
            sql = setup + "BEGIN;\n" + statements + "COMMIT;\n" + STATE
            yield Case(f"inert-{label}-{order}", sql, "0|0|2|false")
    for label, suffix in [("where", " WHERE false"), ("limit", " LIMIT 0")]:
        sql = start + hook(IMPORT + suffix) + REFRESH + STATE
        yield Case("inert-hook-" + label, sql, "0|0|2|false")
    local = IMPORT.replace("'lb','audit'", "'dl','t'")
    tracking = ONE + FILE + hook("INSERT INTO dl.audit SELECT n FROM dl.a")
    state = check(count("dl.t"), MV, count("dl.audit"))
    for label, statement in [
        ("where", local + " WHERE false"),
        ("limit", local + " LIMIT 0"),
        ("prepare", "PREPARE q AS " + local),
        ("explain", "EXPLAIN INSERT INTO dl.t VALUES(3)"),
    ]:
        sql = tracking + "BEGIN;\n" + statement + ";\n" + REFRESH + "COMMIT;\n" + REFRESH + state
        yield Case("empty-" + label, sql, "1|1|0")
    for label, prepare, run in [
        ("real", "", local + " WHERE true"),
        ("prepared", "PREPARE q AS " + local + ";\n", "EXECUTE q"),
        ("unoptimized", "PRAGMA disable_optimizer;\n", local + " WHERE false"),
    ]:
        sql = tracking + prepare + "BEGIN;\n" + run + ";\n" + REFRESH + state + "ROLLBACK;\n" + state
        yield Case("import-" + label, sql, "2|2|1 1|1|0")
    for label, run in [
        ("first", IMPORT + ";\n" + REFRESH),
        ("last", REFRESH + IMPORT + ";\n"),
        ("retained", IMPORT + ";\n" + IMPORT + " WHERE false;\n" + REFRESH),
    ]:
        yield Case("conflict-" + label, start + "BEGIN;\n" + run + "COMMIT;\n" + STATE, "0|0|1|false", CONFLICT)
    sql = (
        start + "BEGIN;\n" + IMPORT + ";\nCREATE MATERIALIZED VIEW dl.x AS SELECT count(*) n FROM lb.audit;\nCOMMIT;\n"
    )
    yield Case(
        "conflict-create",
        sql + check(count("lb.audit"), "(SELECT count(*) FROM duckdb_views() WHERE view_name='x')"),
        "0|0",
        CONFLICT,
    )
    sql = start + hook(IMPORT + " WHERE true") + REFRESH
    yield Case("conflict-filter-hook", sql + STATE, "0|0|1|false", EXTERNAL)


def skipped_cases():
    # a is first and unchanged. Only b and c have work. A failure at c must also undo b.
    for db, prefix, registry in [("memory", "", ""), ("dl", LAKE, REGISTRY)]:
        start = (
            prefix
            + OTHER
            + f"""CREATE TABLE lb.audit(i INT);
CREATE TABLE {db}.z(i INT);
CREATE TABLE {db}.t(i INT);
INSERT INTO {db}.t VALUES(1);
CREATE MATERIALIZED VIEW {db}.a AS SELECT count(*) n FROM {db}.z;
CREATE MATERIALIZED VIEW {db}.b AS SELECT count(*) n FROM {db}.t;
CREATE MATERIALIZED VIEW {db}.c AS SELECT count(*) n FROM {db}.t;
INSERT INTO {db}.t VALUES(2);
"""
        )
        external = hook(WRITE_OTHER, registry=registry)
        fail = hook(STOP, name="c", registry=registry)
        run = f"PRAGMA refresh_pipeline('{db}.a','{db}.b','{db}.c');\n"
        run += check(value(db + ".a"), value(db + ".b"), value(db + ".c"), count("lb.audit"))
        yield Case("pipeline-control-" + db, start + fail + run, "0|1|1|0", "matrix-stop")
        yield Case("pipeline-skipped-" + db, start + external + fail + run, "0|1|1|0", "matrix-stop")
        yield Case("pipeline-success-" + db, start + external + run, "0|2|2|0")


def recovery_cases(base):
    start = TWO + DIRTY
    sql = start + hook(WRITE_OTHER + "; " + STOP) + REFRESH + STATE
    sql += f"UPDATE {REGISTRY}openivm_refresh_hooks SET hook_sql='INSERT INTO dl.audit VALUES(7)';\n"
    yield Case("staged-repair", sql + REFRESH + REFRESH + REOPEN + STATE, "0|0|1|false 1|0|2|false", EXTERNAL)
    chain = TWO + "CREATE MATERIALIZED VIEW lb.c AS SELECT 10*n AS n FROM dl.a;\n" + DIRTY
    state = check(MV, value("lb.c"))
    yield Case("two-lakes", chain + REFRESH + REOPEN + state, "2|20")
    yield Case(
        "two-lakes-explicit",
        chain + "BEGIN;\n" + REFRESH + "ROLLBACK;\n" + state,
        "1|10",
        "explicit transaction",
    )
    sql = ONE + "CREATE MATERIALIZED VIEW memory.c AS SELECT 10*n AS n FROM dl.a;\n" + DIRTY + REFRESH
    yield Case("mixed-cascade", sql + check(MV, value("memory.c")), "2|20")
    if base:
        return  # These metadata tables and injection points were introduced in the PR.
    sql = ONE + TMP + hook(WRITE_TMP) + DIRTY + "SET openivm_test_fail_point='after_own_changes';\n"
    yield Case("metadata-temp", sql + REFRESH + check(MV, count("tmp")), "1|0", "after_own_changes")
    for label, body in [("same", "INSERT INTO dl.audit VALUES (1)"), ("staged", WRITE_OTHER)]:
        sql = TWO + DIRTY + hook(body) + "SELECT error('matrix-stop') FROM openivm_execute_refresh(false,'dl.a');\n"
        yield Case("outer-" + label, sql + STATE, "0|0|1|false", EXTERNAL if label == "staged" else "matrix-stop")
    start = ONE + hook("INSERT INTO dl.audit SELECT n FROM dl.a") + DIRTY
    mark = f"(SELECT last_snapshot_id FROM {REGISTRY}openivm_delta_tables LIMIT 1)"
    start += f"CREATE TABLE saved AS SELECT {mark} AS watermark, max(snapshot_id) AS snap FROM dl.snapshots();\n"
    same = check(
        MV,
        count("dl.audit"),
        mark + "=(SELECT watermark FROM saved)",
        "(SELECT max(snapshot_id) FROM dl.snapshots())=(SELECT snap FROM saved)",
    )
    final = check(count("dl.t"), MV, count("dl.audit"))
    for label, action in [("auto", REFRESH), ("explicit", "BEGIN;\n" + REFRESH + "COMMIT;\n")]:
        sql = start + "SET openivm_test_fail_point='after_own_changes';\n" + action + same
        sql += "RESET openivm_test_fail_point;\nDETACH dl;\n" + LAKE + same + REFRESH + REFRESH + final
        yield Case("metadata-" + label, sql, "1|0|true|true 1|0|true|true 2|2|1", "after_own_changes")
    sql = (
        start
        + """SET openivm_test_concurrent_sql='INSERT INTO dl.t VALUES(3)';
SET openivm_test_fail_point='concurrent_commit_before_data';
"""
        + REFRESH
        + final
        + "RESET openivm_test_fail_point;\n"
        + REFRESH
        + REFRESH
        + final
    )
    yield Case("concurrent-source", sql, "3|2|1 3|3|2")
    sql = (
        start
        + """CREATE TABLE dl.other(i INT);
SET openivm_test_concurrent_sql='INSERT INTO dl.other SELECT 1 WHERE (SELECT count(*) FROM dl.other)<2';
SET openivm_test_fail_point='concurrent_commit_after_own_changes';
BEGIN;
"""
        + REFRESH
        + "COMMIT;\nRESET openivm_test_fail_point;\n"
        + REFRESH
        + final
        + check(count("dl.other"))
    )
    yield Case("concurrent-retry", sql, "2|2|1 2")


def run(cli, sql, case):
    with tempfile.TemporaryDirectory(prefix="ivm-matrix-") as directory:
        try:
            process = subprocess.run(
                [cli, "-no-agent", "-list", "-noheader", ":memory:"],
                input=sql,
                text=True,
                capture_output=True,
                cwd=directory,
                timeout=60,
            )
        except subprocess.TimeoutExpired:
            return dict(ok=False, rows=[], diagnostic="timeout")
    rows = [line[6:] for line in process.stdout.splitlines() if line.startswith("CHECK|")]
    errors = re.findall(r"^[A-Za-z ]*Error:", process.stderr, re.MULTILINE)
    if case.error:
        valid = process.returncode == 1 and len(errors) == 1 and case.error in process.stderr
    else:
        valid = process.returncode == 0 and not errors
    return dict(
        ok=valid and rows == case.rows.split(),
        rows=rows,
        diagnostic=process.stderr.strip(),
        returncode=process.returncode,
    )


def pipeline_setups(*, prepared=False):
    for db, prefix, registry in [("memory", "", ""), ("dl", LAKE, REGISTRY)]:
        start = prefix + OTHER + view(db) + TMP
        start += f"""CREATE TABLE lb.audit(i INT);
CREATE TABLE {db}.z(i INT);
CREATE MATERIALIZED VIEW {db}.b AS SELECT count(*) n FROM {db}.z;
CREATE MATERIALIZED VIEW {db}.c AS SELECT count(*) n FROM {db}.t;
INSERT INTO {db}.t VALUES (2);
"""
        if prepared:
            start += "PREPARE q AS INSERT INTO tmp VALUES (4);\n"
        run = f"PRAGMA refresh_pipeline('{db}.a','{db}.b','{db}.c');\n"
        run += check(*(value(db + "." + v) for v in "abc"), count("lb.audit"), count("tmp"))
        yield db, registry, start, hook(WRITE_OTHER, name="b", registry=registry), hook(
            STOP, name="c", registry=registry
        ), run


def main(cases=None, description=__doc__):
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--duckdb", type=Path, default=Path("build/release/duckdb"))
    parser.add_argument("--base-registry", action="store_true", help="use 6a43e3e7's native registry")
    parser.add_argument("--sql", metavar="NAME", help="print one case instead of running tests")
    parser.add_argument(
        "--include-boundaries",
        action="store_true",
        help="also check staged PREPARE lifetime and direct use of the internal refresh function",
    )
    parser.add_argument("--match", default="", help="only run case names containing this string")
    parser.add_argument("--json", type=Path, help="write all observations and diagnostics")
    args = parser.parse_args()
    verbose = cases is not None
    if cases is None:
        cases = [
            *basic_cases(),
            *visibility_cases(),
            *commit_cases(),
            *skipped_cases(),
            *session_cases(),
            *evidence_cases(),
            *recovery_cases(args.base_registry),
        ]
    # Separate policy questions from the refresh regression gate.
    boundaries = {"prepared-caller-lb", "prepared-hook-lb", "outer-staged"}
    results = {}
    for case in cases:
        sql = SETUP + case.sql
        if args.base_registry:
            sql = sql.replace(REGISTRY, "memory.main.")
        if args.sql:
            if args.sql == case.name:
                print("-- Expected CHECK rows", case.rows, "and", case.error or "no error")
                print(sql, end="")
                return 0
            continue
        if case.name in boundaries and not args.include_boundaries:
            continue
        if args.match not in case.name:
            continue
        if case.name in results:
            parser.error(f"duplicate case {case.name}")
        result = run(args.duckdb.resolve(), sql, case)
        if verbose and result["ok"]:
            print("PASS", case.name, result["rows"], result["diagnostic"][:170], flush=True)
        results[case.name] = dict(result, expected=case.rows.split(), error=case.error)
        if not result["ok"]:
            print(
                "FAIL",
                case.name,
                "expected",
                case.rows,
                case.error or "success",
                "got",
                result["rows"],
                result["diagnostic"][:300],
                flush=True,
            )
    if not results:
        parser.error("no matching case")
    if args.json:
        args.json.write_text(json.dumps(results, indent=2) + "\n")
    passed = sum(r["ok"] for r in results.values())
    print(f"{passed}/{len(results)} passed")
    return int(passed != len(results))


if __name__ == "__main__":
    raise SystemExit(main())
