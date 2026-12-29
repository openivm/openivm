#!/usr/bin/env python3
"""Transactional refresh edge cases. Run from the repository root or use --sql NAME."""

import argparse
from pathlib import Path

import transactional_refresh_matrix as m


def prepared_cases():
    start = "ATTACH 'logs.db' AS logs; CREATE TABLE logs.audit(i INT);\n"
    start += m.view("memory") + "INSERT INTO memory.t VALUES (2);\n"
    refresh = "PRAGMA refresh('memory.a');\n"
    state = "DETACH logs; ATTACH 'logs.db' AS logs;\n" + m.check(
        "(SELECT string_agg(i::VARCHAR, ',' ORDER BY i) FROM logs.audit)",
        m.value("memory.a"),
        "(SELECT coalesce(pending_after_hook,false) FROM memory.openivm_views WHERE view_sql_name='a')",
    )
    write = "INSERT INTO logs.audit VALUES (4)"
    prepare = "PREPARE q AS INSERT INTO logs.audit VALUES (7)"
    for label, prefix in [("plain", ""), ("analyze", "EXPLAIN ANALYZE ")]:
        body = prefix + prepare
        caller = start + m.hook("EXECUTE q; " + write, registry="") + body + ";\n"
        yield m.Case(label + "-caller", caller + refresh + state, "NULL|1|false", m.EXTERNAL)
        hook = start + m.hook(body + "; " + write, registry="")
        yield m.Case(label + "-return", hook + refresh + state, "NULL|1|false", m.EXTERNAL)

    start += "CREATE MACRO allowed() AS true;\n"
    prepare = "PREPARE q AS INSERT INTO logs.audit SELECT 9 WHERE allowed()"
    shadow = "CREATE TEMP MACRO allowed() AS false;\n"
    caller = start + m.hook("EXECUTE q", registry="") + prepare + ";\n" + shadow
    yield m.Case("macro-direct", caller + "EXECUTE q;\n" + state, "9|1|false")
    yield m.Case("macro-caller", caller + refresh + state, "NULL|1|false", m.EXTERNAL)
    hook = start + m.hook(prepare + "; " + write, registry="")
    yield m.Case("macro-return", hook + refresh + state, "NULL|1|false", m.EXTERNAL)


def pipeline_cases():
    for db, prefix, registry in [("memory", "", ""), ("dl", m.LAKE, m.REGISTRY)]:
        start = prefix + m.OTHER + m.view(db) + m.TMP
        start += f"""CREATE TABLE lb.audit(i INT);
CREATE TABLE {db}.z(i INT);
CREATE MATERIALIZED VIEW {db}.b AS SELECT count(*) n FROM {db}.z;
CREATE MATERIALIZED VIEW {db}.c AS SELECT count(*) n FROM {db}.t;
INSERT INTO {db}.t VALUES (2);
PREPARE q AS INSERT INTO tmp VALUES (4);
"""
        fail = m.hook(m.STOP, name="c", registry=registry)
        external = m.hook(m.WRITE_OTHER, name="b", registry=registry)
        run = f"PRAGMA refresh_pipeline('{db}.a','{db}.b','{db}.c');\n"
        run += m.check(*(m.value(db + "." + v) for v in "abc"), m.count("lb.audit"), m.count("tmp"))
        for label, first, second in [
            ("execute", "EXECUTE q", external),
            ("set-execute", "SET VARIABLE v=2; EXECUTE q", external),
            ("pragma", "PRAGMA version", external),
            ("no-external", "SET VARIABLE v=2; EXECUTE q", ""),
        ]:
            sql = start + m.hook(first, registry=registry) + second + fail + run
            yield m.Case(label + "-" + db, sql, "1|0|1|0|0", "matrix-stop")


def source_cases():
    state = m.check(m.count("t"), m.value("a"))
    refresh = "PRAGMA refresh('a');\n" + state
    for label, setting in [("normal", ""), ("disabled", "PRAGMA disable_optimizer;\n")]:
        for form, insert in [
            ("consumer", "WITH w AS MATERIALIZED (SELECT 2) INSERT INTO t FROM w"),
            ("producer", "WITH w AS (INSERT INTO t VALUES (2) RETURNING *) SELECT * FROM w"),
        ]:
            sql = m.view("memory") + setting + "BEGIN;\n" + insert + ";\n" + refresh
            sql += "COMMIT;\nPRAGMA enable_optimizer;\n" + refresh + "INSERT INTO t VALUES (3);\n" + refresh
            yield m.Case(f"cte-{form}-{label}", sql, "2|2 2|2 3|3")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duckdb", type=Path, default=Path("build/release/duckdb"))
    parser.add_argument("--base-registry", action="store_true")
    parser.add_argument("--sql", metavar="NAME")
    args = parser.parse_args()
    cases = {c.name: c for c in (*prepared_cases(), *pipeline_cases(), *source_cases())}
    if args.sql and args.sql not in cases:
        parser.error("unknown case")
    failed = 0
    for case in cases.values():
        sql = m.SETUP + case.sql
        if args.base_registry:
            sql = sql.replace(m.REGISTRY, "memory.main.")
        if args.sql:
            if case.name == args.sql:
                print("-- Expected CHECK rows", case.rows, "and", case.error or "no error")
                print(sql, end="")
                return 0
            continue
        result = m.run(args.duckdb.resolve(), sql, case)
        failed += int(not result["ok"])
        print("PASS" if result["ok"] else "FAIL", case.name, result["rows"], result["diagnostic"][:170])
    print(f"{len(cases) - failed}/{len(cases)} passed")
    return int(bool(failed))


if __name__ == "__main__":
    raise SystemExit(main())
