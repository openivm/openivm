#!/usr/bin/env python3
"""Transactional refresh edge cases. Run from the repository root or use --sql NAME."""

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
    for db, registry, start, external, fail, run in m.pipeline_setups(prepared=True):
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


if __name__ == "__main__":
    cases = [*prepared_cases(), *pipeline_cases(), *source_cases()]
    raise SystemExit(m.main(cases, __doc__))
