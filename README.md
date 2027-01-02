# OpenIVM

A DuckDB extension for **incremental view maintenance** (IVM). Define materialized views in SQL, compose them into pipelines, and refresh supported queries incrementally.

Based on the [OpenIVM paper](https://dl.acm.org/doi/10.1145/3626246.3654743) (SIGMOD 2024).

## Quick start

OpenIVM [0.2.0](https://github.com/openivm/openivm/releases/tag/v0.2.0) is out, under the [MIT license](LICENSE). We have extensively tested and
[benchmarked](https://github.com/openivm/ivm-bench) it. We're still learning how OpenIVM behaves on production workloads, but if you’d like to try it on one of your pipelines and have any question or problem, feel free to email me at ilaria@cwi.nl. The next bug-fix release is planned for February 2027; in the meantime, [issues and feature requests](https://github.com/openivm/openivm/issues) are welcome.

Install and load OpenIVM in DuckDB v2.0.1.
You can also build OpenIVM yourself by following the [source build guide](docs/build/building.md).

```sql
INSTALL openivm FROM community;
LOAD openivm;
```

Run the following SQL in the DuckDB prompt.

```sql
-- Create a base table and a materialized view
CREATE TABLE sales (region VARCHAR, product VARCHAR, amount INT);
INSERT INTO sales VALUES ('US', 'Widget', 100), ('EU', 'Gadget', 200);

CREATE MATERIALIZED VIEW regional_totals AS
    SELECT region, SUM(amount) AS total, COUNT(*) AS cnt
    FROM sales
    GROUP BY region;

-- Insert new data
INSERT INTO sales VALUES ('US', 'Bolt', 50), ('JP', 'Gear', 300);

-- Refresh the view after the insert
PRAGMA refresh('regional_totals');

SELECT * FROM regional_totals ORDER BY region;
-- EU  | 200 | 1
-- JP  | 300 | 1
-- US  | 150 | 2
```

Run these statements at the prompt, from a SQL file, or in one multi-statement DuckDB
client call. DuckDB executes the preceding `CREATE MATERIALIZED VIEW` and `INSERT`
before it expands `PRAGMA refresh`.

For native DuckDB source tables, use connections with OpenIVM loaded for inserts,
updates, and deletes so it can capture the changes. See the [build and setup
guide](docs/build/building.md#6-use-an-existing-duckdb-database).

Base table schema changes (`ADD`, `DROP`, `RENAME COLUMN`) are propagated by OpenIVM. Delta tables are synced, referenced renames update MV metadata, and referenced drops are blocked with an error. See [schema evolution](docs/internals/schema-evolution.md).

## Data pipelines and DuckLake

Materialized views can be stacked into pipelines, including over [DuckLake](https://ducklake.select/) tables. DuckLake's snapshot-based time travel enables delta computation through native change tracking, avoiding storage duplication. See [DuckLake IVM integration](docs/ducklake.md).

```sql
INSTALL ducklake;
LOAD ducklake;
ATTACH ':memory:' AS dl (TYPE ducklake);

CREATE TABLE dl.orders (id INT, product VARCHAR, region VARCHAR, amount INT);
INSERT INTO dl.orders VALUES (1, 'Widget', 'US', 500), (2, 'Gadget', 'EU', 200), (3, 'Widget', 'EU', 800);

-- REFRESH EVERY schedules refreshes through a background daemon.
-- First materialized view groups orders by product.
CREATE MATERIALIZED VIEW dl.product_totals REFRESH EVERY '5 minutes' AS
    SELECT product, SUM(amount) AS total, COUNT(*) AS cnt FROM dl.orders GROUP BY product;

-- Second MV: built on top of the first
CREATE MATERIALIZED VIEW dl.top_products REFRESH EVERY '10 minutes' AS
    SELECT product, total FROM dl.product_totals WHERE total > 1000;

-- Cascade modes (controls automatic refresh propagation):
SET openivm_cascade_refresh = 'downstream';  -- default: refreshing product_totals also refreshes top_products
SET openivm_cascade_refresh = 'upstream';    -- refreshing top_products first refreshes product_totals
SET openivm_cascade_refresh = 'both';        -- refresh in both directions
SET openivm_cascade_refresh = 'off';         -- no cascade, each view refreshes independently
```

Scheduled refreshes run while the DuckDB database is open. OpenIVM may support
trigger-based refresh in the future. DuckLake currently lacks table triggers.
See [automatic refresh](docs/refresh/automatic-refresh.md).

Note: without cascading refresh, views refreshing independently may see stale upstream data — results are consistent but not fresh until the next ordered refresh. See [pipelines](docs/refresh/pipelines.md).

## SQL syntax

```sql
CREATE [OR REPLACE] MATERIALIZED VIEW [catalog.][schema.]name
    [REFRESH EVERY '<interval>']
    AS <query>;

ALTER MATERIALIZED VIEW [catalog.][schema.]name
    SET REFRESH EVERY '<interval>';

ALTER MATERIALIZED VIEW [catalog.][schema.]name
    SET REFRESH MANUAL;

DROP MATERIALIZED VIEW [IF EXISTS] [catalog.][schema.]name
    [CASCADE];
```

`DROP MATERIALIZED VIEW` aliases `DROP VIEW`. Both remove the view, its internal
tables, and its metadata. See [parser syntax](docs/internals/parser.md) and
[limitations](docs/limitations.md) for details.

## Performance

In our TPC-DI SF100 benchmark, dbt batches with 1% and 0.01% inserts ran 2.9×
and 3.0× faster, respectively, than with DuckDB full refresh. Creating a
materialized view adds some upfront cost to set up change tracking, record
metadata, and populate hidden columns used during refresh.

Incremental refresh is especially useful when each batch changes a small
fraction of a large dataset. We regularly benchmark OpenIVM across TPC-DI,
AI-generated queries, and production-like workloads.
[Explore the benchmark results](https://openivm.org/benchmark/).

## Supported operators

Many query shapes that cannot be maintained incrementally use [full refresh](docs/refresh/refresh-strategies.md). See [limitations](docs/limitations.md) for unsupported cases.

| Operator | Strategy | Documentation |
|----------|----------|---------------|
| `SELECT ... FROM`, `WHERE`, expressions | Incremental | [Projection & filter](docs/operators/projection-filter.md) |
| `GROUP BY` + `SUM`, `COUNT`, `AVG` | Incremental | [Grouped aggregates](docs/operators/grouped-aggregates.md) |
| `STDDEV`, `VARIANCE` (all variants) | Incremental | [Grouped aggregates](docs/operators/grouped-aggregates.md) |
| `MIN`, `MAX` | Incremental (insert-only) / group-recompute | [Grouped aggregates](docs/operators/grouped-aggregates.md) |
| `HAVING` | Incremental | [Grouped aggregates](docs/operators/grouped-aggregates.md) |
| Ungrouped aggregates | Incremental | [Ungrouped aggregates](docs/operators/ungrouped-aggregates.md) |
| `INNER JOIN`, `CROSS JOIN`, arbitrary join predicates | Incremental | [Inner join](docs/operators/inner-join.md) |
| `LEFT JOIN`, `RIGHT JOIN` | Incremental | [Left join](docs/operators/left-join.md) |
| `FULL OUTER JOIN` | Incremental (MERGE + recompute) | [Full outer join](docs/operators/full-outer-join.md) |
| `SEMI JOIN`, `ANTI JOIN`, `EXISTS`, `NOT EXISTS` | Aux-state incremental for supported projection shapes | [Semi & anti join](docs/operators/semi-anti-join.md) |
| `UNION ALL` | Incremental | [Union all](docs/operators/union-all.md) |
| `DISTINCT` | Incremental | [Distinct](docs/operators/distinct.md) |
| `ORDER BY ... LIMIT k` (top-k) | Incremental, with top-k selected at publication | [Top-k](docs/operators/top-k.md) |
| Window functions (`ROW_NUMBER`, `RANK`, etc.) | Partition-level recompute | [Window functions](docs/operators/window-functions.md) |
| `LIST` aggregates | Incremental | [List aggregates](docs/operators/list-aggregates.md) |
| `WITH` (CTEs), decorrelated subqueries, scalar correlated subqueries | Incremental when the lowered plan uses supported operators; scalar `SINGLE` delim shapes use affected-key recompute | [CTEs & subqueries](docs/operators/cte-subquery.md) |


## Settings

Query the loaded extension for setting names, types, descriptions, and session
values.

```sql
SELECT name, input_type, value, description
FROM duckdb_settings()
WHERE starts_with(name, 'openivm_')
ORDER BY name;
```

- Maintenance and scheduling. [Refresh strategies](docs/refresh/refresh-strategies.md), [automatic refresh](docs/refresh/automatic-refresh.md), [pipelines](docs/refresh/pipelines.md)
- Catalog and schema selection. [Metadata placement](docs/internals/metadata-placement.md)
- Execution diagnostics. [Generated SQL](docs/build/building.md#inspect-the-generated-sql), [compiled SQL archive](docs/build/building.md#archived-compiled-sql)
- Engine-specific compilation. [DuckLake](docs/ducklake.md), [Spark](docs/spark.md), [regular-table joins](docs/operators/inner-join.md#regular-table-n-term-compilation)
- Optimizations. [Empty delta skipping](docs/optimizations/empty-delta-skip.md), [delta consolidation](docs/optimizations/delta-consolidation.md), [append-only maintenance](docs/optimizations/append-only.md), [FK-aware pruning](docs/optimizations/fk-aware-pruning.md)

## Pragmas and functions

| Call | Description | Documentation |
|------|-------------|---------------|
| `PRAGMA refresh('view_name')` | Refresh a materialized view; accepts `schema.view`, `catalog.view`, or `catalog.schema.view` | [Refresh strategies](docs/refresh/refresh-strategies.md) |
| `PRAGMA refresh_options(catalog, schema, view_name)` | Refresh with explicit catalog/schema | — |
| `PRAGMA refresh_cross_system(view_catalog, view_schema, attached_catalog, attached_schema, view_name)` | Refresh with an explicit view location and fallback source location | [Cross-system refresh](docs/refresh/cross-system-refresh.md) |
| `PRAGMA refresh_pipeline('view_name', ...)` | Refresh one or more MVs and their cascade dependencies as one ordered run | [Pipelines](docs/refresh/pipelines.md) |
| `PRAGMA refresh_status('view_name')` | Show refresh interval, last/next refresh, daemon status, and refresh strategy | [Automatic refresh](docs/refresh/automatic-refresh.md) |
| `PRAGMA refresh_cost('view_name')` | Show incremental refresh vs full recompute cost estimate (static + calibrated) | [Cost model](docs/internals/cost_model.md) |
| `PRAGMA refresh_history('view_name')` | Show refresh execution history (for learned cost model) | [Refresh strategies](docs/refresh/refresh-strategies.md) |
| `PRAGMA refresh_start_daemon` | (Re)start the current database's background refresh daemon; not allowed inside a transaction | — |
| `PRAGMA openivm_files('view_name')` | Show paths and status of the compiled SQL reference files | [Build: inspect SQL](docs/build/building.md#inspect-the-generated-sql) |
| `openivm_compile_with_facts(view_name, facts_json)` | Table function: compile a refresh program as rows without executing it | [Build: compiled SQL](docs/build/building.md#inspect-or-save-compiled-sql-without-files) |

## Schemas, metadata, and compiled SQL

- Use `PRAGMA refresh('catalog.schema.view')` when a view name is ambiguous.
- OpenIVM manages its own tables for refresh state. For persistent DuckLake views,
  reopen the same DuckDB frontend and reattach the lake under the same name.
  See [DuckLake setup](docs/ducklake.md) and [metadata placement](docs/internals/metadata-placement.md).
- To inspect generated SQL, use [compiled SQL export](docs/build/building.md#inspect-the-generated-sql).
  To compile a refresh without running it, use
  [`openivm_compile_with_facts`](docs/build/building.md#inspect-or-save-compiled-sql-without-files).

## Documentation

- **[DuckLake integration](docs/ducklake.md)** — IVM over DuckLake tables with native change tracking
- **[Spark support](docs/spark.md)** — Spark input dialect (`VERSION AS OF`), compile-only Spark output, Spark hints, and `add_months`
- **[Operators](docs/operators/)** — How each SQL operator is incrementalized
- **[Refresh](docs/refresh/)** — Refresh strategies, automatic refresh, pipelines, and [refresh hooks](docs/refresh_hooks.md)
- **[Optimizations](docs/optimizations/)** — Delta consolidation, FK pruning, empty-delta skip, append-only, indexing
- **[Internals](docs/internals/)** — Delta tables, parser, concurrency, cost model, schema evolution
- **[Concurrency and operations](docs/concurrency.md)** — What concurrent readers, writers and refreshes can rely on; running the daemon, upgrading, troubleshooting
- **[Limitations](docs/limitations.md)** — Unsupported operators, known restrictions
- **[Build](docs/build/building.md)** — Building, testing, benchmarks
