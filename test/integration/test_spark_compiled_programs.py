#!/usr/bin/env python3
"""Execute compiled Spark refresh programs and check them against the view query.

Native PRAGMA refresh never runs the Spark-only join rewrites (declared UNCHANGED sources shared across delta terms,
inclusion-exclusion over declared-unchanged leaves), so these scenarios run the compiled Spark delta statement
itself. Each scenario compiles the DuckDB and the Spark program with the same facts, replaces the DuckDB program's
delta statement(s) with the Spark one(s) translated to DuckDB syntax, runs that program after a batch of conflicting
DML, and checks bidirectional EXCEPT ALL between the MV and its query.
"""

import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path

GENERAL, UNCHANGED = "GENERAL", "UNCHANGED"


def run_duckdb(binary: Path, database: Path, sql: str, json_mode: bool = False) -> str:
    # DuckDB replay stores both Spark watermarks and captured deltas as UTC timestamps without a time zone.
    args = [str(binary), str(database), "-bail", "-cmd", "SET TimeZone = 'UTC';"]
    args += ["-json"] if json_mode else ["-csv", "-noheader"]
    result = subprocess.run(args, input=sql, text=True, capture_output=True, check=False)
    if result.returncode != 0 or "Error" in result.stderr:
        raise RuntimeError(f"DuckDB failed:\n{result.stdout}\n{result.stderr}")
    return result.stdout.strip()


def _lateral_view(sql: str) -> str:
    """Spark `LATERAL VIEW explode(expr) t AS c` -> DuckDB `CROSS JOIN LATERAL (SELECT unnest(expr) AS c) t`."""
    out, i, key = [], 0, "LATERAL VIEW explode("
    while True:
        j = sql.find(key, i)
        if j < 0:
            out.append(sql[i:])
            return "".join(out)
        out.append(sql[i:j])
        k, depth = j + len(key), 1
        while depth:
            depth += {"(": 1, ")": -1}.get(sql[k], 0)
            k += 1
        alias = re.match(r'\s+("?\w+"?)\s+AS\s+("?\w+"?)', sql[k:])
        out.append(
            f"CROSS JOIN LATERAL (SELECT unnest({sql[j + len(key):k - 1]}) AS {alias.group(2)}) {alias.group(1)}"
        )
        i = k + alias.end()


def spark_to_duckdb(sql: str) -> str:
    sql = _lateral_view(sql.replace("`", '"'))
    sql = sql.replace("sequence(", "generate_series(").replace("array()", "[]::BIGINT[]")
    sql = re.sub(r"\bexplode\(", "unnest(", sql)
    sql = re.sub(r"\.\* EXCEPT \(", ".* EXCLUDE (", sql)
    sql = re.sub(
        r'\bstruct\((CAST\([^()]+ AS (?:STRING|FLOAT|DOUBLE)\)) AS ("\w+")\)',
        r"struct_pack(\2 := \1)",
        sql,
    )
    sql = sql.replace("<=>", " IS NOT DISTINCT FROM ")
    return re.sub(r"current_timestamp\(\)", "current_timestamp", sql)


def is_delta_statement(sql: str) -> bool:
    return sql.lstrip().startswith("WITH") and re.search(r"\bt0_", sql) is not None and "INSERT INTO" in sql


def compile_program(
    binary: Path,
    database: Path,
    view: str,
    dialect: str,
    shapes: dict,
    force_view_delta_cascade: bool = False,
    fk_relations=(),
    assume_insert_only: bool = False,
) -> list:
    facts = {"target_dialect": dialect, "compile_only": True}
    if assume_insert_only:
        facts["assume_insert_only"] = True
    if shapes:
        facts["delta_shape"] = shapes
    if fk_relations:
        facts["fk_relations"] = fk_relations
    if force_view_delta_cascade:
        facts["force_view_delta_cascade"] = True
    facts_json = json.dumps(facts).replace("'", "''")
    output = run_duckdb(
        binary,
        database,
        f"SELECT stmt_order, sql FROM openivm_compile_with_facts('{view}', '{facts_json}') ORDER BY stmt_order;",
        json_mode=True,
    )
    return [row["sql"] for row in json.loads(output)] if output else []


def changes(table: str) -> str:
    """Conflicting INSERT/UPDATE/DELETE on the same rows, consolidated by one refresh."""
    return f"""
INSERT INTO {table} SELECT i, i % 5, i % 9 FROM range(100, 110) r(i);
INSERT INTO {table} SELECT * FROM {table} WHERE id < 3;
UPDATE {table} SET v = v + 1 WHERE id % 4 = 0;
UPDATE {table} SET k = (k + 1) % 5 WHERE id % 7 = 2;
DELETE FROM {table} WHERE id % 6 = 1;
UPDATE {table} SET v = v * 2 WHERE id % 4 = 0;
DELETE FROM {table} WHERE id = 104;
INSERT INTO {table} VALUES (200, NULL, 1), (201, 2, NULL);
"""


def tables_sql(sizes: dict, plain: bool) -> str:
    """Tables with NULL keys and duplicate rows, or `plain` ones whose statistics fix a specific join order."""
    if plain:
        return "\n".join(
            f"CREATE TABLE {t}(id INT, k INT, v INT);\n"
            f"INSERT INTO {t} SELECT i, i % 5, (i * 7) % 11 FROM range({n}) r(i);"
            for t, n in sizes.items()
        )
    return "\n".join(
        f"CREATE TABLE {t}(id INT, k INT, v INT);\n"
        f"INSERT INTO {t} SELECT i, CASE WHEN i % 13 = 0 THEN NULL ELSE i % 5 END, (i * 7) % 11 FROM range({n}) r(i);\n"
        f"INSERT INTO {t} SELECT * FROM {t} WHERE id < 4;"
        for t, n in sizes.items()
    )


# `expect` maps a regex to its exact match count in the Spark delta statement, or to an inclusive (low, high) range.
def run_scenario(
    binary: Path,
    root: Path,
    name: str,
    sizes: dict,
    query: str,
    shapes: dict,
    expect: dict = None,
    changed_before_compile=None,
    changed_after_compile=None,
    plain_tables=False,
    extra_setup="",
    after_compile_sql=None,
    expected_view_type=None,
    fk_relations=(),
    assume_insert_only=False,
):
    """Compile with the deltas of `changed_before_compile` pending, then add those of `changed_after_compile`.

    By default the program is compiled before any change, as a Spark program is, and the sources the facts do not
    declare UNCHANGED change afterwards. `after_compile_sql`, when given, replaces those changes."""
    database = root / name / "x.db"
    database.parent.mkdir()
    before = changed_before_compile or []
    if changed_after_compile is None:
        changed_after_compile = [t for t, s in shapes.items() if s != UNCHANGED]
    run_duckdb(
        binary,
        database,
        f"{tables_sql(sizes, plain_tables)}\n{extra_setup}\nCREATE MATERIALIZED VIEW mv AS {query};\n"
        + "".join(changes(t) for t in before),
    )
    if expected_view_type is not None:
        view_type = run_duckdb(binary, database, "SELECT type FROM openivm_views WHERE view_sql_name = 'mv';")
        if view_type != str(expected_view_type):
            raise AssertionError(f"{name}: expected view type {expected_view_type}, got {view_type}")
    facts = {"fk_relations": fk_relations, "assume_insert_only": assume_insert_only}
    native = compile_program(binary, database, "mv", "duckdb", shapes, **facts)
    spark = compile_program(binary, database, "mv", "spark", shapes, **facts)
    spark_deltas = [sql for sql in spark if is_delta_statement(sql)]
    native_delta_positions = [i for i, sql in enumerate(native) if is_delta_statement(sql)]
    if not spark_deltas or len(spark_deltas) != len(native_delta_positions):
        raise AssertionError(
            f"{name}: expected matching delta statements, got native "
            f"{len(native_delta_positions)} and spark {len(spark_deltas)}"
        )
    for needle, count in (expect or {}).items():
        found = sum(len(re.findall(needle, sql)) for sql in spark_deltas)
        low, high = count if isinstance(count, tuple) else (count, count)
        if not low <= found <= high:
            raise AssertionError(f"{name}: expected {count} matches of {needle!r} in the Spark delta, got {found}")
    if after_compile_sql is not None:
        run_duckdb(binary, database, after_compile_sql)
    elif changed_after_compile:
        run_duckdb(binary, database, "".join(changes(t) for t in changed_after_compile))
    program = list(native)
    for position, sql in zip(native_delta_positions, spark_deltas):
        program[position] = spark_to_duckdb(sql)
    run_duckdb(binary, database, "\n".join(program))
    mismatches = run_duckdb(
        binary,
        database,
        f"SELECT (SELECT count(*) FROM (SELECT * FROM mv EXCEPT ALL ({query}))), "
        f"(SELECT count(*) FROM (({query}) EXCEPT ALL SELECT * FROM mv));",
    )
    if mismatches != "0,0":
        raise AssertionError(f"{name}: compiled Spark refresh differs from the query (mv-q,q-mv = {mismatches})")
    print(f"{name}: ok")


def base_scans(table: str) -> str:
    return rf"(?i)from\s+`[^`]+`\.`main`\.`{table}`"


def run_signed_zero_snapshot_companion(binary: Path, root: Path) -> None:
    database = root / "signed_zero_snapshot.db"
    query = "SELECT a.id, d.v, d.w FROM a LEFT JOIN d ON a.id % 7 = d.id"
    run_duckdb(
        binary,
        database,
        f"""
SET openivm_disable_daemon = true;
CREATE TABLE a(id INT);
CREATE TABLE d(id INT, v DOUBLE, w FLOAT);
INSERT INTO a VALUES (1), (2), (NULL);
INSERT INTO d VALUES (1, '-0.0'::DOUBLE, '0.0'::FLOAT), (2, NULL, 42.5);
CREATE MATERIALIZED VIEW mv AS {query};
""",
    )
    raw_table, view_type = run_duckdb(
        binary, database, "SELECT 'openivm_delta_' || view_name, type FROM openivm_views;"
    ).split(",")
    if view_type != "2":
        raise AssertionError(f"Spark snapshot companion projection must stay incremental, got type {view_type}")
    program = compile_program(binary, database, "mv", "spark", {}, force_view_delta_cascade=True)
    if re.search(r"create( or replace)? temp(orary)? table|::integer", "\n".join(program), re.IGNORECASE):
        raise AssertionError("Spark snapshot companion must use split-safe SQL")
    delta_writes = [
        i for i, sql in enumerate(program) if sql.lstrip().lower().startswith("insert into") and raw_table in sql
    ]
    if not delta_writes:
        raise AssertionError("Spark snapshot companion did not produce the raw delta")
    program.insert(delta_writes[-1] + 1, f"CREATE TABLE emitted AS SELECT * FROM {raw_table};")
    run_duckdb(
        binary,
        database,
        """
INSERT INTO d VALUES (3, 10.0, 20.0);
DELETE FROM d WHERE id = 1;
UPDATE d SET v = 11.0 WHERE id = 3;
INSERT INTO d VALUES (1, '0.0'::DOUBLE, '-0.0'::FLOAT);
DELETE FROM d WHERE id = 3;
""",
    )
    run_duckdb(binary, database, "\n".join(spark_to_duckdb(sql) for sql in program))
    mismatches = run_duckdb(
        binary,
        database,
        f"""
WITH actual AS (SELECT id, v, w, signbit(v), signbit(w) FROM mv),
expected AS (SELECT id, v, w, signbit(v), signbit(w) FROM ({query})),
actual_delta AS (SELECT id, v, w, signbit(v), signbit(w), openivm_multiplicity FROM emitted),
expected_delta AS (
    SELECT 1, '-0.0'::DOUBLE, '0.0'::FLOAT, true, false, -1
    UNION ALL SELECT 1, '0.0'::DOUBLE, '-0.0'::FLOAT, false, true, 1
)
SELECT (SELECT count(*) FROM (FROM actual EXCEPT ALL FROM expected)),
       (SELECT count(*) FROM (FROM expected EXCEPT ALL FROM actual)),
       (SELECT count(*) FROM (FROM actual_delta EXCEPT ALL FROM expected_delta)),
       (SELECT count(*) FROM (FROM expected_delta EXCEPT ALL FROM actual_delta));
""",
    )
    if mismatches != "0,0,0,0":
        raise AssertionError(f"Spark snapshot companion differs in visible rows or signed raw delta: {mismatches}")
    print("signed_zero_snapshot_companion: ok")


def run_scalar_recompute_cascade(binary: Path, root: Path) -> None:
    database = root / "scalar_recompute_cascade.db"
    query = "SELECT any_value(v) AS a FROM src"
    run_duckdb(
        binary,
        database,
        f"""
CREATE TABLE src(id INT, v INT);
INSERT INTO src VALUES (1, 10), (2, 10);
CREATE MATERIALIZED VIEW mv AS {query};
""",
    )
    raw_table, view_type = run_duckdb(
        binary, database, "SELECT 'openivm_delta_' || view_name, type FROM openivm_views;"
    ).split(",")
    if view_type != "1":
        raise AssertionError(f"Scalar ANY_VALUE must stay SIMPLE_AGGREGATE, got {view_type}")
    program = compile_program(binary, database, "mv", "spark", {}, force_view_delta_cascade=True)
    writes = [
        i
        for i, sql in enumerate(program)
        if re.search(rf"^\s*INSERT\s+INTO\s+[^\s(]*{re.escape(raw_table)}\b", sql, re.IGNORECASE | re.MULTILINE)
    ]
    if not writes:
        raise AssertionError("Scalar Spark cascade did not write the raw delta")
    program.insert(writes[-1] + 1, f"CREATE TABLE emitted AS SELECT a, openivm_multiplicity FROM {raw_table};")
    run_duckdb(
        binary,
        database,
        """
INSERT INTO src VALUES (3, 30), (4, 40);
UPDATE src SET v = 20 WHERE id IN (2, 3);
DELETE FROM src WHERE id IN (1, 4);
""",
    )
    run_duckdb(binary, database, "\n".join(spark_to_duckdb(sql) for sql in program))
    mismatches = run_duckdb(
        binary,
        database,
        f"""
WITH expected AS ({query}), expected_delta AS (SELECT * FROM (VALUES (10, -1), (20, 1)))
SELECT (SELECT count(*) FROM (FROM mv EXCEPT ALL FROM expected)),
       (SELECT count(*) FROM (FROM expected EXCEPT ALL FROM mv)),
       (SELECT count(*) FROM (FROM emitted EXCEPT ALL FROM expected_delta)),
       (SELECT count(*) FROM (FROM expected_delta EXCEPT ALL FROM emitted));
""",
    )
    if mismatches != "0,0,0,0":
        raise AssertionError(f"Scalar Spark cascade differs in visible rows or signed raw delta: {mismatches}")
    print("scalar_recompute_cascade: ok")


def run_nested_zero_snapshot_companion(binary: Path, root: Path) -> None:
    database = root / "nested_zero_snapshot.db"
    query = "SELECT a.id, d.payload FROM a LEFT JOIN d ON (CASE WHEN a.id < 0 THEN 0 ELSE a.id END) = d.id"
    run_duckdb(
        binary,
        database,
        f"""
SET openivm_disable_daemon = true;
CREATE SCHEMA ivm_scratch;
SET openivm_internal_schema = 'ivm_scratch';
CREATE TABLE a(id INT);
CREATE TABLE d(id INT, payload STRUCT(v DOUBLE));
INSERT INTO a VALUES (1), (2), (NULL);
INSERT INTO d VALUES (1, {{'v':'-0.0'::DOUBLE}});
CREATE MATERIALIZED VIEW mv AS {query};
CREATE MATERIALIZED VIEW child AS SELECT id, signbit(payload.v) AS negative FROM mv;
""",
    )
    view_name, view_type = run_duckdb(
        binary, database, "SELECT view_name, type FROM openivm_views WHERE view_sql_name = 'mv';"
    ).split(",")
    child_type = run_duckdb(binary, database, "SELECT type FROM openivm_views WHERE view_sql_name = 'child';")
    if (view_type, child_type) != ("2", "2"):
        raise AssertionError(f"Spark nested snapshot views must stay incremental, got types {view_type}, {child_type}")
    program = compile_program(binary, database, "mv", "spark", {}, force_view_delta_cascade=True)
    run_duckdb(
        binary,
        database,
        """
DELETE FROM d WHERE id = 1;
INSERT INTO d VALUES (1, {'v':'0.0'::DOUBLE}), (3, {'v':5.0});
UPDATE d SET payload = {'v':6.0} WHERE id = 3;
DELETE FROM d WHERE id = 3;
""",
    )
    deltas = {"raw_delta": "openivm_delta_", "visible_delta": "openivm_delta_openivm_visible_"}
    for sql in program:
        translated = spark_to_duckdb(sql)
        target = re.match(r"\s*INSERT INTO\s+([^\s(]+)", translated, re.IGNORECASE)
        for captured, prefix in deltas.items():
            name = prefix + view_name
            if target and target.group(1).replace('"', "").endswith("." + name):
                translated += f"""
CREATE TABLE {captured} AS
SELECT id, payload, signbit(payload.v), openivm_multiplicity FROM ivm_scratch."{name}";
"""
        # A separate connection for each statement exercises persistent Spark stages.
        run_duckdb(binary, database, translated)
    comparisons = [
        ("visible", "expected"),
        ("backing", "expected"),
        ("raw_delta", "signed"),
        ("visible_delta", "signed"),
    ]
    differences = ",\n".join(
        f"(SELECT count(*) FROM (FROM {left} EXCEPT ALL FROM {right}))"
        for actual, expected in comparisons
        for left, right in [(actual, expected), (expected, actual)]
    )
    mismatches = run_duckdb(
        binary,
        database,
        f"""
WITH visible AS (SELECT id, payload, signbit(payload.v) FROM mv),
backing AS (SELECT id, payload, signbit(payload.v) FROM ivm_scratch."openivm_data_{view_name}"),
expected AS (SELECT id, payload, signbit(payload.v) FROM ({query})),
signed AS (VALUES (1, {{'v':'-0.0'::DOUBLE}}, true, -1), (1, {{'v':'0.0'::DOUBLE}}, false, 1))
SELECT {differences};
""",
    )
    if mismatches != "0,0,0,0,0,0,0,0":
        raise AssertionError(
            f"Spark nested snapshot mismatch in visible, backing, raw or published delta: {mismatches}"
        )
    print("nested_zero_snapshot_companion: ok")


def run_shared_full_refresh(binary: Path, root: Path) -> None:
    database = root / "shared full refresh.db"
    query = "SELECT g, median(v) AS m FROM t GROUP BY g"
    run_duckdb(
        binary,
        database,
        f"""
CREATE TABLE t(g INT, v DOUBLE);
INSERT INTO t VALUES (1, 2), (1, 4), (NULL, '-0.0'::DOUBLE), (2, 4);
CREATE MATERIALIZED VIEW mv AS {query};
CREATE MATERIALIZED VIEW child AS SELECT m, signbit(m) AS negative FROM mv;
""",
    )
    key, view_type = run_duckdb(
        binary, database, "SELECT view_name, type FROM openivm_views WHERE view_sql_name = 'mv';"
    ).split(",")
    child_type = run_duckdb(binary, database, "SELECT type FROM openivm_views WHERE view_sql_name = 'child';")
    if (view_type, child_type) != ("3", "2"):
        raise AssertionError(f"shared_full_refresh: expected types 3 and 2, got {view_type}, {child_type}")
    backing = f"openivm_data_{key}"
    published = f"openivm_visible_{key}"
    program = compile_program(binary, database, "mv", "spark", {})
    forbidden = (
        r"\b(?:TRY|openivm_internal_value_key|list_transform|make_timestamp)\s*\(|UNNEST\s*\(\s*range\s*\(|\bCOLLATE\s+"
    )
    if re.search(forbidden, "\n".join(program), re.IGNORECASE):
        raise AssertionError("shared_full_refresh: the Spark program contains DuckDB-only expressions")
    stage = next(sql for sql in program if sql.startswith("CREATE TABLE") and "openivm_publish_next_" in sql)
    if backing not in stage or published in stage:
        raise AssertionError("shared_full_refresh: Spark publication must read from the separate backing table")
    # The local backing relation is a view. Give the replay database the separate physical table Spark expects.
    run_duckdb(
        binary,
        database,
        f"DROP VIEW {backing}; CREATE TABLE {backing} AS SELECT * EXCLUDE (openivm_ordinal) FROM {published};",
    )
    batches = [
        """
UPDATE t SET v = '0.0'::DOUBLE WHERE g IS NULL;
INSERT INTO t VALUES (1, 8), (2, 4), (3, 10), (6, 12);
UPDATE t SET v = 11 WHERE g = 3;
DELETE FROM t WHERE g = 6 OR (g = 1 AND v = 2);
""",
        "DELETE FROM t;",
        "INSERT INTO t VALUES (NULL, '-0.0'::DOUBLE), (1, 7), (2, 7), (3, NULL);",
    ]
    for batch in batches:
        run_duckdb(binary, database, batch)
        for sql in program:
            run_duckdb(binary, database, spark_to_duckdb(sql))
        run_duckdb(binary, database, "PRAGMA refresh('child');")
        mismatches = run_duckdb(
            binary,
            database,
            f"""
WITH expected AS (SELECT g, m, signbit(m) FROM ({query})),
     visible AS (SELECT g, m, signbit(m) FROM mv),
     maintained AS (SELECT g, m, signbit(m) FROM {backing}),
     expected_child AS (SELECT m, signbit(m) FROM expected)
SELECT (SELECT count(*) FROM (FROM visible EXCEPT ALL FROM expected)),
       (SELECT count(*) FROM (FROM expected EXCEPT ALL FROM visible)),
       (SELECT count(*) FROM (FROM maintained EXCEPT ALL FROM expected)),
       (SELECT count(*) FROM (FROM expected EXCEPT ALL FROM maintained)),
       (SELECT count(*) FROM (FROM child EXCEPT ALL FROM expected_child)),
       (SELECT count(*) FROM (FROM expected_child EXCEPT ALL FROM child));
""",
        )
        if mismatches != "0,0,0,0,0,0":
            raise AssertionError(f"shared_full_refresh: replay differs from recompute: {mismatches}")
    print("shared_full_refresh: ok")


def run_distinct_repair(binary: Path, database: Path) -> None:
    query = """
        SELECT SUM(y) AS s FROM (
            SELECT CASE WHEN x = 0 THEN signbit(x)::DOUBLE ELSE x END AS y
            FROM (SELECT DISTINCT x FROM {source}) d
        ) p
    """
    setup = """
        SET threads = 1;
        SET openivm_disable_daemon = true;
        SET openivm_distinct_aux_state = true;
        CREATE TABLE t(id INT, x DOUBLE);
        INSERT INTO t VALUES (1,'-0.0'), (2,'0.0'), (3,'Infinity'), (4,5);
    """
    # Give the reference DISTINCT the sign whose support the existing state retains.
    expected = query.format(source="(SELECT * FROM t ORDER BY id DESC)")
    run_duckdb(binary, database, setup + f"CREATE MATERIALIZED VIEW mv AS {query.format(source='t')};")
    view_type = run_duckdb(binary, database, "SELECT type FROM openivm_views WHERE view_sql_name = 'mv';")
    if view_type != "8":
        raise AssertionError(f"distinct_repair: expected type 8, got {view_type}")
    batches = [
        """
        DELETE FROM t WHERE id IN (1,3);
        INSERT INTO t VALUES (5,'-0.0'), (6,12);
        UPDATE t SET x = 9 WHERE id = 6;
        DELETE FROM t WHERE id = 6;
        """,
        """
        DELETE FROM t WHERE x = 0;
        INSERT INTO t VALUES (7,15);
        UPDATE t SET x = 16 WHERE id = 7;
        DELETE FROM t WHERE id = 7;
        """,
    ]
    for batch in batches:
        program = compile_program(binary, database, "mv", "spark", {})
        replay = spark_to_duckdb(";\n".join(program) + ";\n")
        check = f"""
            SELECT (SELECT count(*) FROM (FROM mv EXCEPT ALL {expected})),
                   (SELECT count(*) FROM ({expected} EXCEPT ALL FROM mv));
        """
        mismatches = run_duckdb(binary, database, "SET threads = 1;\n" + batch + replay + check)
        diff = mismatches.splitlines()[-1]
        if diff != "0,0":
            raise AssertionError(f"distinct_repair: expected equal bags after replay, got {diff}")
        repair = [stmt for stmt in program if "openivm_repaired" in stmt]
        if len(repair) != 1 or "openivm_distinct_count_" not in repair[0]:
            raise AssertionError("distinct_repair: expected the repair to use the maintained DISTINCT state")
        if "EXISTS (SELECT 1 FROM openivm_repair_scope)" not in repair[0]:
            raise AssertionError("distinct_repair: expected the runtime scope to guard the repair scans")
    print("distinct_repair: ok")


def setup_projected_lookup_chain(binary: Path, database: Path, keys) -> str:
    fact_columns = ", ".join(f"k{i} VARCHAR" for i in range(8))
    fact_rows = [(1, "'a'"), (1, "'a'"), (2, "NULL"), (3, "'z'"), (4, "'-1'")]
    fact_values = ", ".join(f"({row_id}, {', '.join([key] * 8)})" for row_id, key in fact_rows)
    setup = f"""
CREATE TABLE f (id INTEGER, {fact_columns});
INSERT INTO f VALUES {fact_values};
CREATE MATERIALIZED VIEW fact_stage AS SELECT * FROM f WHERE id > 0;
CREATE TABLE aux (id INTEGER, category VARCHAR);
INSERT INTO aux VALUES (1, 'standard');
"""
    markers = []
    for i, key in enumerate(keys):
        setup += f"""
CREATE TABLE dsrc{i} (k VARCHAR, tag INTEGER, id INTEGER);
INSERT INTO dsrc{i} VALUES ('a', 1, 1), ('a', 2, 1), ('-1', 0, 1), (NULL, 0, 1);
CREATE MATERIALIZED VIEW dim{i} AS
  SELECT DISTINCT COALESCE(b.k, '-1') AS primary_key, b.tag, a.category FROM dsrc{i} b LEFT JOIN aux a ON a.id = b.id;
"""
        markers.append(
            f"CASE WHEN EXISTS (SELECT 1 FROM dim{i} d WHERE src.k{key} = d.primary_key) "
            f"THEN CAST(src.k{key} AS VARCHAR) ELSE CAST('-1' AS VARCHAR) END AS resolved{i}"
        )
    query = f"SELECT src.id, {', '.join(markers)} FROM fact_stage src"
    run_duckdb(binary, database, setup + f"CREATE MATERIALIZED VIEW mv AS {query};")
    return query


def run_wide_projected_exists(binary: Path, root: Path) -> None:
    database = root / "wide_projected_exists.db"
    query = setup_projected_lookup_chain(binary, database, [0, 0, 0, 1, 2, 3, 4, 5])
    if run_duckdb(binary, database, "SELECT type FROM openivm_views WHERE view_sql_name = 'mv';") != "2":
        raise AssertionError("the wide lookup chain must stay incremental")

    def compile_bounded():
        program = compile_program(binary, database, "mv", "spark", {})
        largest = max(len(sql.encode()) for sql in program)
        if largest > 150_000:
            raise AssertionError(f"wide_projected_exists: statement exceeded 150 KB ({largest} bytes)")
        return program

    program = compile_bounded()
    parity_query = (
        f"SELECT (SELECT count(*) FROM (SELECT * FROM mv EXCEPT ALL ({query}))), "
        f"(SELECT count(*) FROM (({query}) EXCEPT ALL SELECT * FROM mv));"
    )

    def replay(program, changes):
        run_duckdb(binary, database, "SET openivm_cascade_refresh = 'off';\n" + changes)
        run_duckdb(binary, database, "\n".join(spark_to_duckdb(sql) for sql in program))
        mismatches = run_duckdb(binary, database, parity_query)
        if mismatches != "0,0":
            raise AssertionError(f"wide_projected_exists: compiled refresh differs from the query: {mismatches}")

    for changes in (
        """
DELETE FROM dsrc0 WHERE k = 'a' AND tag = 1;
DELETE FROM dsrc1 WHERE k = 'a';
INSERT INTO dsrc2 VALUES ('z', 1, 1), ('z', 2, 1);
PRAGMA refresh('dim0'); PRAGMA refresh('dim1'); PRAGMA refresh('dim2');
""",
        """
UPDATE f SET k0 = 'z', k5 = 'a' WHERE id = 1;
DELETE FROM f WHERE id = 3;
INSERT INTO f VALUES (6, NULL, 'a', '-1', 'z', 'a', NULL, 'a', 'z');
PRAGMA refresh('fact_stage');
""",
        # Only k5 changes membership. Its fact rows now have different k0 and k5 values.
        "DELETE FROM dsrc7 WHERE k = 'a'; PRAGMA refresh('dim7');",
        """
DELETE FROM dsrc2 WHERE k = 'z';
DELETE FROM dsrc0 WHERE k = 'a';
INSERT INTO dsrc1 VALUES ('z', 5, 1), ('z', 6, 1);
UPDATE f SET k1 = 'a', k4 = NULL WHERE id = 4;
INSERT INTO f VALUES (7, 'z', 'a', 'a', 'a', 'a', 'a', 'a', 'a');
DELETE FROM f WHERE id = 6;
PRAGMA refresh('fact_stage'); PRAGMA refresh('dim0'); PRAGMA refresh('dim1'); PRAGMA refresh('dim2');
""",
    ):
        replay(program, changes)
    replay(program, "DELETE FROM f; PRAGMA refresh('fact_stage');")

    # With no fact rows, DuckDB can swap the preserved side of the lookup joins.
    replay(
        compile_bounded(),
        """
INSERT INTO f VALUES (8, NULL, 'a', '-1', 'z', 'a', NULL, 'a', 'z'), (9, 'z', 'a', 'a', 'a', 'a', 'a', 'a', 'a');
INSERT INTO dsrc0 VALUES ('z', 10, 1), ('z', 11, 1);
PRAGMA refresh('fact_stage'); PRAGMA refresh('dim0');
""",
    )
    print("wide_projected_exists: ok")


def run_projected_exists_join_limit(binary: Path, root: Path) -> None:
    for width, expected_type in ((15, "2"), (16, "3")):
        database = root / f"projected_exists_join_limit_{width}.db"
        query = setup_projected_lookup_chain(binary, database, [0] * width)
        view_type = run_duckdb(binary, database, "SELECT type FROM openivm_views WHERE view_sql_name = 'mv';")
        if view_type != expected_type:
            raise AssertionError(f"{width} lookups: expected view type {expected_type}, got {view_type}")
        run_duckdb(
            binary,
            database,
            "SET openivm_cascade_refresh = 'off'; DELETE FROM f WHERE id = 1; "
            "INSERT INTO f SELECT 2, k0, k1, k2, k3, k4, k5, k6, k7 FROM f WHERE id = 4; "
            "PRAGMA refresh('fact_stage'); PRAGMA refresh('mv');",
        )
        mismatches = run_duckdb(
            binary,
            database,
            f"SELECT (SELECT count(*) FROM (SELECT * FROM mv EXCEPT ALL ({query}))), "
            f"(SELECT count(*) FROM (({query}) EXCEPT ALL SELECT * FROM mv));",
        )
        if mismatches != "0,0":
            raise AssertionError(f"{width} lookups: native refresh differs from the query: {mismatches}")
    print("projected_exists_join_limit: ok")


def run_projected_exists_unchanged_sources(binary: Path, root: Path) -> None:
    database = root / "projected_exists_unchanged_sources.db"
    query = """
SELECT f.id,
       CASE WHEN EXISTS (SELECT 1 FROM d1 WHERE f.k = d1.k) THEN f.k ELSE -1 END AS r1,
       CASE WHEN EXISTS (SELECT 1 FROM d2 WHERE f.k = d2.k) THEN f.k ELSE -1 END AS r2
FROM f
"""
    run_duckdb(
        binary,
        database,
        f"""
CREATE TABLE f (id INTEGER, k INTEGER);
CREATE TABLE d1 (k INTEGER);
CREATE TABLE d2 (k INTEGER);
INSERT INTO f VALUES (1, 2), (1, 2), (2, NULL);
INSERT INTO d1 VALUES (2), (2);
INSERT INTO d2 VALUES (3), (3);
CREATE MATERIALIZED VIEW mv AS {query};
""",
    )
    fact, dim1, dim2 = (f"{database.stem}.main.{table}" for table in ("f", "d1", "d2"))
    for fact_shape, changes_sql in (
        (UNCHANGED, ""),
        (GENERAL, "DELETE FROM f WHERE id = 1; UPDATE f SET k = 3 WHERE id = 2; INSERT INTO f VALUES (3, 2), (3, 2);"),
    ):
        program = compile_program(binary, database, "mv", "spark", {fact: fact_shape, dim1: UNCHANGED, dim2: UNCHANGED})
        delta_sql = "\n".join(sql for sql in program if is_delta_statement(sql))
        if re.search(r"openivm_delta_d[12]`", delta_sql):
            raise AssertionError("the affected lookup delta must not read proven unchanged dimension deltas")
        if ("openivm_delta_f`" in delta_sql) != (fact_shape == GENERAL):
            raise AssertionError(f"unexpected fact delta scan for {fact_shape}")
        run_duckdb(binary, database, changes_sql + "\n" + "\n".join(spark_to_duckdb(sql) for sql in program))
        mismatches = run_duckdb(
            binary,
            database,
            f"SELECT (SELECT count(*) FROM (SELECT * FROM mv EXCEPT ALL ({query}))), "
            f"(SELECT count(*) FROM (({query}) EXCEPT ALL SELECT * FROM mv));",
        )
        if mismatches != "0,0":
            raise AssertionError(f"{fact_shape} fact: compiled refresh differs from the query: {mismatches}")
    print("projected_exists_unchanged_sources: ok")


def main():
    if len(sys.argv) != 2:
        raise SystemExit("usage: test_spark_compiled_programs.py /path/to/duckdb")
    binary = Path(sys.argv[1])
    if not binary.exists() and binary.with_name(f"{binary.name}.exe").exists():
        binary = binary.with_name(f"{binary.name}.exe")
    binary = binary.resolve()
    if not binary.exists():
        raise SystemExit(f"DuckDB binary not found: {binary}")
    small = {t: 40 for t in "abcu"}
    with tempfile.TemporaryDirectory(prefix="openivm_spark_compiled_") as temp_dir:
        root = Path(temp_dir)
        run_signed_zero_snapshot_companion(binary, root)
        run_scalar_recompute_cascade(binary, root)
        run_nested_zero_snapshot_companion(binary, root)
        run_scenario(
            binary,
            root,
            "distinct_union_insert_only",
            {},
            "SELECT x, CAST(x AS VARCHAR) AS identity FROM (SELECT DISTINCT x FROM a) selected "
            "UNION ALL SELECT x, CAST(x AS VARCHAR) FROM b",
            {},
            extra_setup="CREATE TABLE a(x DOUBLE); CREATE TABLE b(x DOUBLE); INSERT INTO a VALUES (1.0);",
            after_compile_sql="INSERT INTO a VALUES (2.0), (1.0), (NULL), ('-0.0'::DOUBLE); INSERT INTO b VALUES (1.0);",
            expected_view_type=2,
            assume_insert_only=True,
        )
        run_scenario(
            binary,
            root,
            "distinct_on_union_insert_only",
            {},
            "(SELECT DISTINCT ON (k) k, v FROM a ORDER BY k, v DESC) UNION ALL SELECT k, v FROM b",
            {},
            extra_setup="CREATE TABLE a(k INT, v INT); CREATE TABLE b(k INT, v INT); INSERT INTO a VALUES (1, 10);",
            after_compile_sql="INSERT INTO a VALUES (1, 20);",
            expected_view_type=2,
            assume_insert_only=True,
        )
        # Spark normalizes signed zeros in grouping keys, including nested values. The last union
        # is the signed top-k selection and must reach the outer filter with its original payload.
        nested_zero_topk = (
            "SELECT id FROM (SELECT id, readings FROM t ORDER BY id LIMIT 1) q "
            "WHERE CAST(readings AS VARCHAR) LIKE '%-0.0%'"
        )
        nested_zero_inserts = """
INSERT INTO t VALUES (1, ['-0.0'::DOUBLE]), (2, [1.0]), (NULL, NULL);
UPDATE t SET readings = [2.0] WHERE id = 2;
DELETE FROM t WHERE id = 2;
"""
        run_scenario(
            binary,
            root,
            "topk_nested_signed_zero",
            {},
            nested_zero_topk,
            {},
            {r"(?is)\bUNION ALL\b(?!.*\bUNION ALL\b).*\bGROUP BY\b": 0},
            extra_setup="CREATE TABLE t(id INT, readings DOUBLE[]);",
            after_compile_sql=nested_zero_inserts,
            expected_view_type=2,
        )
        # Reconstruct the old winner with its original sign after the source replaces it with +0.0.
        run_scenario(
            binary,
            root,
            "topk_nested_signed_zero_retraction",
            {},
            nested_zero_topk,
            {},
            {r"(?i)ROW_NUMBER\(\) OVER \(PARTITION BY[^\n]*CAST\([^\n]* AS STRING\)": 2},
            extra_setup="CREATE TABLE t(id INT, readings DOUBLE[]); INSERT INTO t VALUES (1, ['-0.0'::DOUBLE]);",
            after_compile_sql="""
DELETE FROM t WHERE id = 1;
INSERT INTO t VALUES (1, ['0.0'::DOUBLE]), (2, [1.0]), (NULL, NULL);
UPDATE t SET readings = [2.0] WHERE id = 2;
DELETE FROM t WHERE id = 2;
""",
            expected_view_type=2,
        )
        # A scan delta also feeds expressions that observe the sign without a top-k in between.
        run_scenario(
            binary,
            root,
            "projection_nested_signed_zero",
            {},
            "SELECT id, CAST(readings AS VARCHAR) AS label FROM t " "WHERE CAST(readings AS VARCHAR) LIKE '%-0.0%'",
            {},
            {r"(?i)ROW_NUMBER\(\) OVER \(PARTITION BY[^\n]*CAST\([^\n]* AS STRING\)": 1},
            extra_setup="CREATE TABLE t(id INT, readings DOUBLE[]);",
            after_compile_sql=nested_zero_inserts,
            expected_view_type=2,
        )
        # The unchanged dimension is joined once above the shared delta of (a JOIN b).
        run_scenario(
            binary,
            root,
            "shared_projection",
            small,
            "SELECT a.id, b.v AS bv, u.v AS uv FROM a JOIN b ON a.k = b.id JOIN u ON a.v = u.id",
            {"a": GENERAL, "b": GENERAL, "u": UNCHANGED},
            {base_scans("u"): 1},
        )
        # Joined first: inner joins are reassociated to lift it above the changing join.
        run_scenario(
            binary,
            root,
            "unchanged_first",
            small,
            "SELECT a.id, b.v AS bv, u.v AS uv FROM u JOIN a ON a.v = u.id JOIN b ON a.k = b.id",
            {"a": GENERAL, "b": GENERAL, "u": UNCHANGED},
            {base_scans("u"): 1},
        )
        # Inclusion-exclusion drops the delta terms of the declared-unchanged dimension.
        run_scenario(
            binary,
            root,
            "shared_aggregate",
            small,
            "SELECT u.v AS uv, SUM(a.v) AS s, COUNT(*) AS n FROM a JOIN b ON a.k = b.id "
            "JOIN u ON a.v = u.id GROUP BY u.v",
            {"a": GENERAL, "b": GENERAL, "u": UNCHANGED},
            {base_scans("u"): 1, "openivm_delta_u`": 0},
        )
        run_scenario(
            binary,
            root,
            "full_outer_below_unchanged",
            small,
            "SELECT a.id AS aid, b.id AS bid, u.v AS uv FROM a FULL OUTER JOIN b ON a.k = b.id "
            "JOIN u ON coalesce(a.v, b.v) = u.id",
            {"a": GENERAL, "b": GENERAL, "u": UNCHANGED},
            {"openivm_delta_u`": 0},
        )
        # The optimizer orders these y JOIN (u JOIN (a JOIN b)): the shared (a JOIN b) leaf sits beside a changing
        # leaf y, whose delta terms must all survive (#252: no pruning by compile-time deltas).
        chain_sizes = {"a": 12, "b": 12, "u": 2000, "y": 2000}
        chain = "FROM a JOIN b ON a.k = b.id JOIN u ON a.v = u.id JOIN y ON u.k = y.id"
        chain_shapes = {"a": GENERAL, "b": GENERAL, "u": UNCHANGED, "y": GENERAL}
        run_scenario(
            binary,
            root,
            "changing_leaf_beside_shared_aggregate",
            chain_sizes,
            f"SELECT y.k AS yk, SUM(a.v) AS s, COUNT(*) AS n {chain} GROUP BY y.k",
            chain_shapes,
            {"openivm_delta_y`": (1, 8)},
            plain_tables=True,
        )
        # In N-term order y precedes (a JOIN b), so that join is not shared (it would need its delta twice).
        run_scenario(
            binary,
            root,
            "changing_leaf_before_join_projection",
            chain_sizes,
            f"SELECT a.id AS aid, b.id AS bid, u.v AS uv, y.v AS yv {chain}",
            chain_shapes,
            {base_scans("a"): 2, base_scans("b"): 2},
            plain_tables=True,
        )
        # #252: a subquery leaf must not let the key-domain probe drop the other sources' delta terms.
        run_scenario(
            binary,
            root,
            "subquery_leaf",
            {"a": 40, "b": 40, "u": 40, "y": 40},
            "SELECT y.k AS yk, SUM(s.x) AS sx, COUNT(*) AS n FROM y JOIN u ON u.k = y.id "
            "JOIN (SELECT a.v * 2 AS x, a.v FROM a JOIN b ON a.k = b.id) s ON s.v = u.id GROUP BY y.k",
            {},
            changed_after_compile=["a", "b", "y"],
        )
        # #264: compile with neither source changed, then execute a delta whose scans hide filter-only columns.
        run_scenario(
            binary,
            root,
            "filtered_join_projection",
            {},
            """
WITH r AS (
    SELECT s.site, s.sensor_id,
           CASE WHEN x.temp_c > 40 THEN x.temp_c END AS hot,
           CASE WHEN x.humidity > 90 THEN x.humidity END AS humid
    FROM (SELECT * FROM sensors WHERE enabled) s
    JOIN (SELECT * FROM readings WHERE valid) x ON x.sensor_id = s.sensor_id
)
SELECT site, sensor_id, 'hot' AS kind, hot AS value FROM r WHERE hot IS NOT NULL
UNION ALL
SELECT site, sensor_id, 'humid', humid FROM r WHERE humid IS NOT NULL
""",
            {},
            {
                r"(?i)\btry\s*\(|openivm_internal_value_key|list_transform|unnest\(range": 0,
                r"openivm_delta_sensors": (1, 10),
                r"openivm_delta_readings": (1, 10),
            },
            extra_setup="""
CREATE TABLE sensors(site VARCHAR, sensor_id VARCHAR, enabled BOOLEAN);
CREATE TABLE readings(sensor_id VARCHAR, temp_c INTEGER, humidity INTEGER, pressure INTEGER, valid BOOLEAN);
""",
            after_compile_sql="""
INSERT INTO sensors VALUES ('north', 'a1', true), ('south', 'b2', true), ('west', 'c3', false), ('unknown', NULL, true);
INSERT INTO readings VALUES ('a1', 45, 99, 1000, true), ('b2', 10, 95, 1000, true),
                            ('c3', 98, 99, 1000, true), (NULL, 98, 99, 1000, true);
UPDATE readings SET temp_c = 48 WHERE sensor_id = 'a1';
DELETE FROM readings WHERE sensor_id = 'b2';
""",
            expected_view_type=2,
        )
        run_scenario(
            binary,
            root,
            "projected_exists",
            {},
            """
WITH staged AS (SELECT * FROM f)
SELECT s.id,
       CASE WHEN EXISTS (SELECT 1 FROM d WHERE d.k = s.a) THEN s.a ELSE '-1' END AS ra,
       CASE WHEN EXISTS (SELECT 1 FROM d WHERE d.k = s.b) THEN s.b ELSE '-1' END AS rb
FROM staged s
""",
            {},
            extra_setup="""
CREATE TABLE f (id INTEGER, a VARCHAR, b VARCHAR);
CREATE TABLE d (k VARCHAR);
INSERT INTO f VALUES (1, 'a', 'b'), (1, 'a', 'b'), (2, 'c', NULL), (3, 'z', 'z');
INSERT INTO d VALUES ('a'), ('a'), (NULL);
""",
            after_compile_sql="""
DELETE FROM d WHERE k = 'a';
INSERT INTO d VALUES ('b'), ('b');
UPDATE f SET a = 'b' WHERE id = 2;
DELETE FROM f WHERE id = 3;
INSERT INTO f VALUES (4, NULL, NULL), (5, 'b', 'a');
""",
            expected_view_type=2,
        )
        run_shared_full_refresh(binary, root)
        run_wide_projected_exists(binary, root)
        run_projected_exists_join_limit(binary, root)
        run_projected_exists_unchanged_sources(binary, root)
        # #242: compiled while only a has pending deltas; b changes afterwards and must still be maintained.
        run_scenario(
            binary,
            root,
            "deltas_after_compile",
            {"a": 40, "b": 40, "c": 40},
            "SELECT c.k, SUM(a.v) AS s, COUNT(*) AS n FROM a JOIN b ON a.k = b.id JOIN c ON a.v = c.id " "GROUP BY c.k",
            {"a": GENERAL, "b": GENERAL, "c": GENERAL},
            changed_before_compile=["a"],
            changed_after_compile=["b"],
        )
        run_scenario(
            binary,
            root,
            "ambiguous_source_fact",
            {"a": 40},
            "SELECT x.id, SUM(y.v) AS s, COUNT(*) AS n FROM main.a x JOIN other.a y ON x.k = y.id GROUP BY x.id",
            {"a": UNCHANGED},
            extra_setup="CREATE SCHEMA other; CREATE TABLE other.a AS SELECT * FROM main.a;",
            changed_after_compile=["other.a"],
        )
        # A lossy key cast (INTEGER to FLOAT merges 16777216 and 16777217) disables FK pruning: the insert-only
        # parent 16777217 matches the unchanged child row 16777216, so its delta term must survive.
        run_scenario(
            binary,
            root,
            "lossy_cast_fk",
            {"a": 10, "b": 10},
            "SELECT a.id, COUNT(*) AS n FROM a JOIN b ON CAST(a.k AS FLOAT) = CAST(b.id AS FLOAT) GROUP BY a.id",
            {"a": UNCHANGED, "b": "INSERT_ONLY"},
            plain_tables=True,
            extra_setup="INSERT INTO b VALUES (16777216, 0, 0);\nINSERT INTO a VALUES (500, 16777216, 1);",
            after_compile_sql="INSERT INTO b VALUES (16777217, 0, 0);",
            fk_relations=[{"child_table": "a", "child_columns": ["k"], "parent_table": "b", "parent_columns": ["id"]}],
        )
        # Reciprocal FK facts still need a delta term for matches created by insertions on both sides.
        run_scenario(
            binary,
            root,
            "reciprocal_fk",
            {"a": 10, "b": 10},
            "SELECT a.id, a.v AS av, b.v AS bv FROM a JOIN b USING (id)",
            {"a": "INSERT_ONLY", "b": "INSERT_ONLY"},
            plain_tables=True,
            after_compile_sql="INSERT INTO a VALUES (10, 0, 1), (11, 0, 2); INSERT INTO b VALUES (11, 0, 3), (10, 0, 4);",
            expected_view_type=2,
            fk_relations=[
                {"child_table": child, "child_columns": ["id"], "parent_table": parent, "parent_columns": ["id"]}
                for child, parent in [("a", "b"), ("b", "a")]
            ],
        )
        run_distinct_repair(binary, root / "distinct_repair.db")


if __name__ == "__main__":
    main()
