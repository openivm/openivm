"""Reopen each database in a fresh CLI to check the outcome of an attempted refresh.

Run from the OpenIVM checkout. A nonzero exit indicates a failed invariant or setup error.
"""

import argparse
from pathlib import Path
import re
import subprocess
import tempfile


START = "LOAD openivm; SET openivm_disable_daemon = true; SET threads = 2;\n"
NATIVE = """
CREATE TABLE src(i INT);
CREATE TABLE audit(i INT);
INSERT INTO src VALUES (1);
CREATE MATERIALIZED VIEW v AS SELECT count(*) n FROM src;
INSERT INTO src VALUES (2);
"""
STATE = "SELECT (SELECT n FROM v), (SELECT count(*) FROM audit);"
ATTACH = """
LOAD ducklake;
ATTACH 'ducklake:dl.db' AS dl (DATA_PATH 'dl_files');
ATTACH 'ducklake:own.db' AS own (DATA_PATH 'own_files');
"""
LAKES = (
    ATTACH
    + """
CREATE TABLE dl.t(i INT);
CALL dl.set_option('data_inlining_row_limit', 10);
INSERT INTO dl.t SELECT i::int FROM range(1000) r(i);
DELETE FROM dl.t WHERE i=7;
CREATE TABLE own.src(i INT);
INSERT INTO own.src VALUES (1);
CREATE MATERIALIZED VIEW own.v AS SELECT count(*) n FROM own.src;
INSERT INTO own.src VALUES (2);
CALL dl.set_option('require_commit_message', true);
"""
)
LAKE_STATE = (
    ATTACH
    + """
SELECT (SELECT n FROM own.v), (SELECT count(*) FROM dl.t),
       (SELECT count(*) FROM __ducklake_metadata_dl.ducklake_delete_file);
"""
)
FLUSH = "FROM ducklake_flush_inlined_data('dl')"


def hook(body, prefix=""):
    return f"""
INSERT INTO {prefix}openivm_refresh_hooks
SELECT view_name, $body${body}$body$, 'after'
FROM {prefix}openivm_views WHERE view_sql_name='v';
"""


def cases():
    for label, command, begin in [
        ("direct-control", "COMMIT", "BEGIN;"),
        ("wrapped-commit", "EXPLAIN ANALYZE COMMIT", "BEGIN;"),
        ("wrapped-auto", "EXPLAIN ANALYZE BEGIN; EXPLAIN ANALYZE COMMIT", ""),
    ]:
        setup = NATIVE + hook(f"INSERT INTO audit VALUES (7); {command}; SELECT error('late')")
        yield label, setup, begin + "\nPRAGMA refresh('v');", STATE, "1,0", "cannot start or end a transaction"

    # Previously the metadata INSERT changed the connection on which the
    # nested statement bound. Reopen the frontend and lake to check both.
    setup = LAKES + "CREATE TABLE audit(i INT);\n"
    body = """FROM system.main.openivm_execute_lifecycle($q$
       INSERT INTO __ducklake_metadata_own.openivm.openivm_refresh_hooks
       SELECT 'unknown','SELECT 1','after' FROM json_execute_serialized_sql(json_serialize_sql(
       'WITH w AS (INSERT INTO test.main.audit VALUES (7) RETURNING i) SELECT i FROM w'))
       $q$, NULL, NULL); SELECT error('late')"""
    check = ATTACH + "SELECT (SELECT n FROM own.v), (SELECT count(*) FROM audit);"
    for label, sql in [("nested-program", body), ("unowned-program", "FROM system.main.openivm_execute_lifecycle()")]:
        yield label, setup + hook(sql, "__ducklake_metadata_own.openivm."), (
            ATTACH + "PRAGMA refresh('own.v');"
        ), check, "1,0", "openivm_execute_lifecycle"

    for label, command in [
        ("direct-flush", "CALL ducklake_flush_inlined_data('dl')"),
        ("explained-flush", "EXPLAIN " + FLUSH),
        ("eliminated-flush", FLUSH + " LIMIT 0"),
        ("prepared-flush", "PREPARE q AS " + FLUSH),
        ("flush-before-refresh", ""),
    ]:
        setup = LAKES
        if command:
            setup += hook(command, "__ducklake_metadata_own.openivm.")
        first = "SELECT count(*) FROM dl.t" if command else "EXPLAIN " + FLUSH
        action = ATTACH + f"BEGIN;\n{first};\nSELECT n FROM own.v;\nPRAGMA refresh('own.v');\nCOMMIT;"
        yield label, setup, action, LAKE_STATE, "1,999,0", "cannot write to database|already modified database|flush.*not supported"

    setup = (
        NATIVE
        + hook("INSERT INTO audit VALUES (7)")
        + """
ALTER TABLE openivm_refresh_hooks RENAME TO saved_hooks;
CREATE VIEW openivm_refresh_hooks AS SELECT * FROM saved_hooks;
"""
    )
    yield "registry-view", setup, "PRAGMA refresh('v');", STATE, "1,0", "openivm_refresh_hooks|hook registry"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duckdb", type=Path, default=Path("build/release/duckdb"))
    args = parser.parse_args()
    binary = args.duckdb.resolve()

    def cli(sql, required=True):
        result = subprocess.run(
            [binary, "-no-agent", "-csv", "-noheader", "-bail", "test.db"],
            cwd=directory,
            input=START + sql + "\n",
            text=True,
            capture_output=True,
            timeout=60,
        )
        if required and result.returncode:
            raise RuntimeError(result.stderr)
        return result

    failed = 0
    for label, setup, action, check, expected, diagnostic in cases():
        with tempfile.TemporaryDirectory() as directory:
            cli(setup)
            before = cli(check).stdout.strip()
            if before != expected:
                raise RuntimeError(f"{label} initial state {before!r}, expected {expected!r}")
            attempt = cli(action, required=False)
            after = cli(check).stdout.strip()
            message = (attempt.stderr.splitlines() or ["no error"])[0]
            ok = attempt.returncode == 1 and after == before and bool(re.search(diagnostic, message, re.I))
            print("PASS" if ok else "FAIL", label, before, "->", after, message[:160], flush=True)
            failed += int(not ok)
    return int(bool(failed))


if __name__ == "__main__":
    raise SystemExit(main())
