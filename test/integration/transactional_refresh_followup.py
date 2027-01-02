#!/usr/bin/env python3
"""Additional transactional refresh cases."""

import transactional_refresh_matrix as m


def optimizer_cases():
    # A committed delta needs the incremental rewrite. The existing import case recomputes.
    for db, prefix in [("memory", ""), ("dl", m.LAKE)]:
        start = prefix + m.view(db) + f"INSERT INTO {db}.t VALUES(2);\n"
        refresh = f"PRAGMA refresh('{db}.a');\n"
        state = m.check(m.count(db + ".t"), m.value(db + ".a"))
        reopen = "DETACH dl;\n" + m.LAKE if db == "dl" else ""
        for label, before, after in [
            ("control", "", ""),
            ("disabled", "PRAGMA disable_optimizer;\n", "PRAGMA enable_optimizer;\n"),
            ("extension", "SET disabled_optimizers='extension';\n", "RESET disabled_optimizers;\n"),
        ]:
            sql = start + before + refresh + after + reopen + state + refresh + state
            sql += f"INSERT INTO {db}.t VALUES(3);\n" + refresh + state
            yield m.Case(f"optimizer-{label}-{db}", sql, "2|2 2|2 3|3")


def prepared_cases():
    start = "ATTACH 'logs.db' AS logs;\nCREATE TABLE logs.audit(i INT);\n" + m.view("memory")
    start += "INSERT INTO memory.t VALUES(2);\n"
    prepare = "PREPARE q AS INSERT INTO audit VALUES(9);\n"
    refresh = "PRAGMA refresh('memory.a');\n"
    state = "USE memory;\nDETACH logs;\nATTACH 'logs.db' AS logs;\n"
    state += m.check(m.count("memory.audit"), m.count("logs.audit"), m.value("memory.a"))
    for label, action, body, rows, error in [
        ("direct", "EXECUTE q;\n", "EXECUTE q", "1|0|1", ""),
        ("explicit", "BEGIN;\n" + refresh + "COMMIT;\n", "EXECUTE q", "1|0|2", ""),
        ("auto", refresh, "EXECUTE q", "1|0|2", ""),
        ("error", refresh, "EXECUTE q; " + m.STOP, "0|0|1", "matrix-stop"),
    ]:
        sql = start + m.hook(body, registry="memory.main.") + prepare + "USE logs;\n" + action + state
        yield m.Case("prepared-" + label, sql, rows, error)
    body = "USE logs; " + prepare.strip() + " INSERT INTO logs.main.audit VALUES(4)"
    sql = start + m.hook(body, registry="memory.main.") + refresh + state
    yield m.Case("prepared-return", sql, "0|0|1", m.EXTERNAL)


def pipeline_cases():
    for db, registry, start, external, fail, run in m.pipeline_setups():
        for label, first in [("control", ""), ("read", "SELECT 1"), ("temp", m.WRITE_TMP)]:
            extra = m.hook(first, registry=registry) if first else ""
            yield m.Case(f"pipeline-{label}-{db}", start + extra + external + fail + run, "1|0|1|0|0", "matrix-stop")
        yield m.Case(
            "pipeline-success-" + db,
            start + m.hook("SELECT 1", registry=registry) + external + run,
            "2|0|2|0|0",
        )


def macro_cases():
    start = m.TWO + m.FILE + m.DIRTY
    macro = "CREATE TEMP MACRO ducklake_add_data_files(d,t,f) AS TABLE SELECT 1; "
    call = "CALL ducklake_add_data_files('lb','audit','x.parquet')"
    for label, body, rows, error in [
        ("shadow", macro + call + "; " + m.STOP, "0|0|1|false", "matrix-stop"),
        ("success", macro + call, "0|0|2|false", ""),
        ("explicit-function", macro + call.replace("CALL ", "CALL system.main."), "0|0|1|false", m.EXTERNAL),
    ]:
        yield m.Case("macro-" + label, start + m.hook(body) + m.REFRESH + m.STATE, rows, error)


if __name__ == "__main__":
    cases = [*optimizer_cases(), *prepared_cases(), *pipeline_cases(), *macro_cases()]
    raise SystemExit(m.main(cases, __doc__))
