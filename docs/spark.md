# Spark support

**OpenIVM Spark (in development): <https://github.com/mdrakiburrahman/openivm-spark>**

OpenIVM runs inside DuckDB. Spark support means three things: it can read Spark-dialect `CREATE MATERIALIZED VIEW` bodies, it can compile a view's refresh program as Spark SQL without executing it, and it registers a Spark-compatible `add_months` scalar. OpenIVM does not run Spark, connect to a Spark cluster, or apply the compiled statements for you.

## Input dialect

`openivm_input_dialect` (default `duckdb`) sets the dialect of incoming `CREATE MATERIALIZED VIEW` bodies. The documented values are `duckdb` and `spark`. An unrecognised value (for example `klingon`) is rejected by `SET` (`test/sql/time_travel.test`); the validator lives in LPTS, so this page does not list any further accepted values.

With `spark`, the body is translated to DuckDB syntax (via LPTS `NormalizeInputSqlToDuckDB`) before parsing. This covers backtick identifiers and Spark time-travel clauses. See [parser](internals/parser.md#input-dialect).

Create local stand-ins for the Spark sources, then define the view using Spark syntax.

```sql
CREATE TABLE sales (region VARCHAR, amount INT);
CREATE TABLE regions (region VARCHAR);

SET openivm_input_dialect = 'spark';

CREATE MATERIALIZED VIEW sales_by_region AS
    SELECT r.region, SUM(s.amount) AS total
    FROM `sales` VERSION AS OF 366 AS s
    JOIN `regions` AS r ON s.region = r.region
    GROUP BY r.region;
```

### `VERSION AS OF` and `TIMESTAMP AS OF`

Both pins are accepted, each on its own relation, with or without an alias, in joins and in CTEs:

```sql
SELECT c.region, SUM(o.amount) AS total
FROM orders VERSION AS OF 366 o
JOIN customers VERSION AS OF 12 c ON o.c_id = c.c_id
GROUP BY c.region;

SELECT c_id, SUM(amount) FROM orders TIMESTAMP AS OF '2024-01-01 00:00:00' GROUP BY c_id;
```

(Tested in `test/sql/time_travel.test`.) Behaviour and limits:

- The pin is stored in the view SQL in DuckDB spelling (`orders AT (VERSION => 366)`), so it survives restarts. Spark output renders the pin back as `VERSION AS OF n` when the program reads that base table.
- Under the default `duckdb` input dialect, `VERSION AS OF` is a syntax error. It is not reinterpreted.
- A view that pins the same relation ambiguously is refused with `NotImplementedException` instead of guessing a snapshot. This covers the same relation at two different snapshots, and the same relation scanned both pinned and unpinned. Repeated scans that share one pin are fine.
- If a pin cannot be attached to the same relation and alias after translation, creation fails rather than reading a different snapshot.
- For a target dialect with no verified time-travel syntax, compilation raises `LPTS_UNSUPPORTED_TIME_TRAVEL`.
- Sources of a compiled view are plain in-memory stand-in tables, so the local copy holds no snapshots. The pin is carried in the compiled SQL for the target engine. Native DuckLake time travel is described in [DuckLake](ducklake.md).

Details are in [parser: time-travel pins](internals/parser.md#time-travel-pins).

## Compile-only output

`openivm_compile_with_facts(view_name, facts_json)` compiles a view's refresh program and returns it as rows without executing it. For Spark, set `target_dialect` to `spark`:

```sql
SELECT stmt_order, stmt_kind, sql
FROM openivm_compile_with_facts(
    'sales_by_region',
    '{"target_dialect":"spark","compile_only":true}'
)
ORDER BY stmt_order;
```

Result columns: `refresh_type` (INTEGER), `refresh_type_name` (VARCHAR), `stmt_order` (INTEGER), `stmt_kind` (VARCHAR), `sql` (VARCHAR), `default_collation` (VARCHAR). There is one row per top-level statement. `stmt_kind` is `meta_pre`, `data` or `meta_post`. The `data` rows hold the refresh statements. `refresh_type` and `refresh_type_name` repeat the view's refresh type on every row (for example `2` and `SIMPLE_PROJECTION`). `default_collation` repeats the DuckDB `default_collation` the view was created under (`''` is binary; NULL for views created before OpenIVM recorded it). The program was planned under it, and its string grouping and key matching assume it: a DuckDB executor must run the program with `SET default_collation` to that value.

Spark refresh programs expect separate maintenance and publication tables in the target database. The compiler emits this layout even if the local DuckDB materialized view shares storage. The maintenance table has the view's result columns, and the publication table also holds the `openivm_ordinal` column for downstream views.

For outer-join group recompute, source-delta discovery can construct rows absent from both complete snapshots. DuckDB guards expressions that can fail on those rows with `TRY`. Spark has no generic `TRY`, so guarded variants discover affected groups by comparing the current query result with stored rows. This evaluates the complete view query for key discovery and writes only the affected groups.

Spark outer-join refreshes can create persistent staging tables in the backing
table's namespace. Each compilation chooses fresh stage names. If a
split-session execution fails, recover the data and metadata from the failed
refresh before compiling a new program. Saved SQL carries the original
watermarks and stage names, so replay can collide with stages left by the failed
execution.

Facts JSON fields, as parsed in `src/compile_facts.cpp`:

| Field | Meaning |
|---|---|
| `target_dialect` | **Required.** `spark`, `duckdb` or `ducklake`; anything else is an error. |
| `compile_only` | Boolean, default `false`. |
| `force_view_delta_cascade` | Boolean, default `false`. |
| `assume_insert_only` | Boolean, default `false`. Set only if the caller has proven the batch is append-only. With `compile_only` it re-enables the insert-only fast paths. |
| `delta_shape` | Object mapping source table to a shape string. Table names can include schema and catalog. A name that matches multiple sources is ignored. |
| `running_window_incremental` | Boolean, default `false`. |
| `emit_spark_hints` | Boolean, default `false`; see below. |
| `fk_relations` | Array of `{child_table, child_columns, parent_table, parent_columns, rely}`. Only entries with `rely: true` and matching column counts are used. |

Unknown fields are ignored. The facts apply to that one call only.

OpenIVM checks emitted Spark syntax for supported view shapes, including `CAST(...)`, `current_timestamp()`,
`<=>` for null-safe equality, backtick-quoted identifiers, and `DECIMAL(38,0)` for bounded `HUGEINT` values.
Its portable integration harness translates the Spark delta statements into DuckDB syntax and compares the
refreshed view with the original query. The harness runs in DuckDB.
[Syntax tests](../test/sql/compile_spark_dialect_hardening.test) and
[portable integration tests](../test/integration/test_spark_compiled_programs.py).

## `openivm_emit_spark_hints`

Spark optimizer hints are off by default. With hints off, Spark output is byte-identical to output with `"emit_spark_hints":false`.

Enable them for one compile call:

```sql
SELECT sql
FROM openivm_compile_with_facts(
    'sph_hint_mv',
    '{"target_dialect":"spark","compile_only":true,"emit_spark_hints":true}'
)
WHERE stmt_kind = 'data';
```

or for the session:

```sql
SET openivm_emit_spark_hints = true;
```

Semantics, from `src/upsert/refresh_sql.cpp`:

- Hints are emitted only when `target_dialect` is `spark`. They are ignored for `duckdb` and `ducklake`.
- Hints are emitted if either the `emit_spark_hints` fact or the `openivm_emit_spark_hints` setting is true.
- The only hint verified by tests is `/*+ BROADCAST(...) */`, for a two-table inner-join view whose refresh SQL reads a delta table (`openivm_delta_<table>`). The test checks that the hint and the delta table both appear. It does not pin down which relation is broadcast. Which other hints LPTS emits is decided inside LPTS and is not covered here or by an OpenIVM test, so do not rely on any others.
- Hints are optimizer advice for Spark. They do not change query results.

## Opaque Spark expressions (`__openivm_spark_expression`)

Some Spark expressions have no DuckDB equivalent. A front end that compiles Spark views through
OpenIVM can stand them in with a marker call, so OpenIVM can still classify and incrementalize the
rest of the view:

```sql
SET openivm_spark_expression_markers = true;  -- session or global; default false

CREATE MATERIALIZED VIEW tagged AS
    SELECT id, __openivm_spark_expression('rlike_marker', NULL::BOOLEAN, txt, '(?i)ä') AS hit
    FROM events;

SELECT sql FROM openivm_compile_with_facts('tagged', '{"target_dialect":"spark","compile_only":true}');
```

- Arguments: a name for the caller to identify the expression, a typed `NULL` that sets the
  result type, then the expression's inputs.
- The marker is kept as-is in the compiled Spark SQL, for the caller to replace. DuckDB never
  evaluates it: executing it fails (`Spark expression marker cannot be evaluated by OpenIVM`), and
  so do `CREATE MATERIALIZED VIEW` over a non-empty source (the initial population runs the
  query) and a native `PRAGMA refresh` of a marker view. Use markers only with compile-only output.
- The private Spark bridge sets `openivm_spark_schema_only` on its planning session so
  CREATE binds empty backing and auxiliary schemas even for queries that can produce rows
  from empty inputs. Spark performs the initial load from the archived query.
- With `openivm_spark_expression_markers` off, binding a marker fails with
  `Spark expression markers are restricted to compiler-only use`.
- For classification the marker counts as deterministic. Views that use it in projections,
  filters, `HAVING`, or window partition and order keys keep the same refresh type they would
  have with an ordinary deterministic expression in that position.

## `add_months(DATE, INTEGER)`

Loading the extension registers the scalar `add_months(DATE, INTEGER)`, implemented in LPTS (`spark_scalar_functions`). It lets Spark-style view bodies that call `add_months` resolve in DuckDB and be maintained incrementally.

```sql
SELECT add_months(DATE '2015-01-31', 1);   -- 2015-02-28
SELECT add_months(DATE '2015-02-28', 1);   -- 2015-03-28

CREATE MATERIALIZED VIEW am_mv AS
    SELECT id, d, n, add_months(d, n) AS shifted FROM am_item;
```

(Both literals are checked in `test/sql/spark_add_months.test`. That test also shows a view using `add_months` compiled as a `SIMPLE_PROJECTION` delta rather than demoted to a full refresh, and equal to a full recomputation after inserts, updates and deletes.)

Limits:

- Only the `(DATE, INTEGER)` signature is registered. No other overloads (for example `TIMESTAMP` or `VARCHAR` inputs) are documented or tested here.
- Month-end results are shown only by the examples above, and the same test also covers `2016-02-29 + 12` months = `2017-02-28` and `2015-04-30 + 1` = `2015-05-30`. This page does not describe other edge cases (such as `NULL` or negative months). Exhaustive scalar tests live in the LPTS repository, not in OpenIVM.
- The test above runs on DuckDB. It does not show how the call is rendered in Spark output.
