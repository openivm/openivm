# Parser

OpenIVM extends DuckDB's PEG grammar with `CREATE MATERIALIZED VIEW`, `CREATE OR REPLACE MATERIALIZED VIEW`, and `ALTER MATERIALIZED VIEW` rules. OpenIVM enables these rules automatically in DuckDB's fallback override mode and leaves the session's `active_grammar_extensions` setting under the caller's control. To select the grammar explicitly, add `openivm` to that setting. Each recognized statement becomes an extension AST. DuckDB parses and executes statements in order, and a post-bind planner hook expands lifecycle DDL into steps that bind and execute in the caller's transaction.

The OpenIVM PEG grammar maps DuckDB's `MaterializedViewEntry` rule to `CatalogType::VIEW_ENTRY`, so `DROP MATERIALIZED VIEW` produces a native `DROP VIEW` statement. DuckDB handles qualified names, `IF EXISTS`, and `CASCADE`/`RESTRICT`. The same planner hook routes native `DROP VIEW`, `DROP TABLE`, and `DROP SCHEMA ... CASCADE` through ownership cleanup. Schema cascades include MVs published in that schema and consumers of its sources or internal objects, including consumers registered in other metadata catalogs. Cleanup runs before the physical schema drop, retaining shared source deltas until their final consumer is removed. `DROP SCHEMA` without `CASCADE` keeps DuckDB's dependency checks. Cross-catalog cleanup uses the staged execution described below.

For native schema CASCADE, the physical executor also discards pending local appends to the removed tables after the drop succeeds. The pinned DuckDB schema cascade bypasses the local-storage cleanup used by ordinary table DROP. Capturing the caller-visible table allocations before dropping the schema prevents commit from flushing into removed tables and permits schema/table names to be reused within the transaction; rollback restores the original catalog and data.

The grammar transforms the view body into a DuckDB select statement. OpenIVM materializes its result into `openivm_data_<internal_key>`. `CREATE OR REPLACE` rebuilds the materialized view and preserves changes still pending for downstream consumers in its delta table. [Metadata columns](metadata-columns.md)

## Output names

Use `DESCRIBE view_name` to see the published column names. The
[aggregate fixture](../../test/sql/aggregate.test) exercises unnamed group
expressions and collisions between normalized aliases.

For query rewrites, see [operator behavior](../operators/) and the
[refresh schedule syntax](../refresh/automatic-refresh.md#syntax).

## Input dialect

`openivm_input_dialect` (default `duckdb`) declares the dialect the *incoming* `CREATE MATERIALIZED VIEW` body is written in. When it is not `duckdb`, the body is run through LPTS' `NormalizeInputSqlToDuckDB` before `Parser::ParseQuery`, so backtick identifiers, dialect casts, interval literals and time-travel clauses are translated into DuckDB syntax first. The setting is mirrored onto the parser extension's `ParserExtensionInfo` because `parser_override` is not given a `ClientContext`.

```sql
SET openivm_input_dialect='spark';
CREATE MATERIALIZED VIEW mv AS
    SELECT region, SUM(amount) FROM sales VERSION AS OF 366 GROUP BY region;
```

## Time-travel pins

A Spark/Delta pin (`VERSION AS OF n`, `TIMESTAMP AS OF '...'`) normalizes to DuckDB's `AT (VERSION => n)` / `AT (TIMESTAMP => '...')` qualifier. OpenIVM registers the sources of a compiled view as plain in-memory stand-in tables whose catalog reports `SupportsTimeTravel() == false`, so a pinned scan cannot be bound directly.

`src/core/time_travel_pins.cpp` handles this by *peeling* the qualifier off each `BaseTableRef` whose catalog cannot honour it, planning against the pin-less stand-in, and *restoring* the qualifier onto the matching `AstGetNode::table_name` after `LogicalPlanToAst`. Pins are keyed by relation, so aliases, repeated scans, CTEs and joins all keep their own pin, and two relations pinned to different snapshots stay distinct. A catalog that does support time travel (DuckLake) is never peeled and binds natively.

Because pin restoration is keyed by relation, a view that pins the same relation ambiguously is refused with `NotImplementedException` rather than compiled with a guessed snapshot:

- the same relation pinned to two different snapshots,
- the same pin naming two differently qualified relations,
- the same relation scanned both pinned and unpinned.

The first is a real limitation rather than a policy choice. DuckDB resolves the `AT (...)` qualifier during *catalog lookup* — it selects which snapshot of the catalog entry to bind — so neither `LogicalGet` nor `AstGetNode` carries a per-scan pin. Two scans of one relation at two versions are indistinguishable in the bound plan except by `table_index`, and pairing those back to parse-tree references would rest on the binder's index-allocation order, whose failure mode is silently reading the wrong snapshot. Repeated scans that share a pin, including across CTEs, are supported normally.

The pin is stored in the view SQL in `openivm_views.sql_string` so it survives a restart. Every site that binds or locally executes that SQL peels it first, and refresh source qualification drops it, since the local stand-in catalog holds no snapshots. Foreign-dialect output re-attaches it: Spark renders `VERSION AS OF n`, DuckDB keeps `AT (...)`, and any dialect LPTS has no verified time-travel syntax for raises `LPTS_UNSUPPORTED_TIME_TRAVEL` instead of silently reading the latest snapshot.

### Alias association

Spark writes the pin *between* a relation and its alias (`FROM t VERSION AS OF n p`) where DuckDB wants it after both (`FROM t AS p AT (VERSION => n)`), so normalization has to carry the alias across the rewrite. That is the one step where a pin could land on a neighbouring relation, attach to the wrong alias, or be dropped outright — each of which reads a different snapshot while still compiling cleanly.

The association is therefore checked rather than trusted. `CollectSourceSnapshotBindings` reads every `{relation, alias, qualifier}` triple straight off the *source* text before normalization, and `VerifySnapshotBindings` re-checks them against the parse tree DuckDB produced, raising `NotImplementedException` on any pin that did not come through on the same relation and alias.

## IVM compatibility classification

The stored type uses the persisted [`RefreshType` enum](../../src/include/core/openivm_constants.hpp).
[`openivm_compile_with_facts`](../../README.md#pragmas-and-functions) returns the refresh type
and generated SQL for a particular view. The [classification tests](../../test/sql/incremental_checker.test)
cover shape-dependent cases.

## Generated DDL

The parser produces a sequence of DDL statements, but does not mutate the catalog
during bind. Native-catalog lifecycle statements are rendered as a SQL program and
execute in the caller transaction. A later lifecycle or refresh statement in that
same transaction plans on that transaction's own metadata, which it scans directly.
Lookups of the views that read a source (`RefreshMetadata::FindConsumers`) add the
views that other transactions committed since its snapshot, so cleanup never drops a
delta they share. A statement that would have to maintain or change such a view fails
with a transaction conflict instead. A view whose
metadata is in another database runs the same program in a transaction of its own, because
DuckDB cannot commit writes to two attached catalogs in one transaction (see
[metadata placement](metadata-placement.md#replacement-and-drop)).

## System tables

`openivm_views` identifies each MV by its internal key, which names its backing tables.
`openivm_delta_tables` records a cursor per view and source. Inspect the live schema
with `DESCRIBE openivm_views` and `DESCRIBE openivm_delta_tables` after creating an MV.
Qualify the table names when using [custom metadata placement](metadata-placement.md).
The [metadata table definitions](../../src/core/parser_create_mv_helpers.cpp)
also drive schema migration.

### List encoding

`group_columns`, `window_order_columns` and `aggregate_types` keep the plain comma-separated form when no name needs escaping, for example `a,b` or `k=k`. A list that contains a name with a comma, or a name starting with `json:`, is stored as `json:` followed by a JSON array of strings, for example `json:["a,b","c"]`.

A window key normally maps a stored output column to its window source column as `output=source`. Readers split an untagged key at the first `=`, so only its source name may contain `=`. The key is stored as the tagged pair `json:["output","source"]` when the output name contains `=` or starts with `json:`. It is also tagged when the window named the key with an `=` but it resolved to a source column without one, which records that the key needed quoted-name resolution. A partition key that no stored output carries is dropped, because it cannot scope a refresh.

New window views always store their partition list in an object form that also records whether the view needs a result diff:

```
json:{"window_columns":["k=k","json:[\"p=key\",\"key\"]"],"requires_result_diff":"false"}
```

Readers go through `RefreshMetadata`: `GetGroupColumns` (which returns nothing for a window list), `GetWindowPartitionColumns`, `GetWindowOrderColumns` and `ParseWindowColumn`. They also accept the older forms, in which a bare name `k` means `k=k`. Window lineage in `lineage_json` records the proven output keys in `proven_columns`. An empty list is still a proof: it tells refresh not to re-plan the view to look for one. A refresh can recover missing metadata by planning the stored query. When the data and metadata updates share a transaction, refresh saves the recovered list and proof for later use. A cross-catalog refresh can plan the legacy query again on subsequent runs. The stored list carries `"recovered":"true"` so that refresh keeps such a view's earlier collation behaviour.
