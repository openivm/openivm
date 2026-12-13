# Parser

OpenIVM extends DuckDB's PEG grammar with `CREATE MATERIALIZED VIEW`, `CREATE OR REPLACE MATERIALIZED VIEW`, and `ALTER MATERIALIZED VIEW` rules. OpenIVM enables these rules automatically in DuckDB's fallback override mode and leaves the session's `active_grammar_extensions` setting under the caller's control. To select the grammar explicitly, add `openivm` to that setting. Each recognized statement becomes an extension AST. DuckDB parses and executes statements in order, and a post-bind planner hook expands lifecycle DDL into steps that bind and execute in the caller's transaction.

The OpenIVM PEG grammar maps DuckDB's `MaterializedViewEntry` rule to `CatalogType::VIEW_ENTRY`, so `DROP MATERIALIZED VIEW` produces a native `DROP VIEW` statement. DuckDB handles qualified names, `IF EXISTS`, and `CASCADE`/`RESTRICT`. The same planner hook routes native `DROP VIEW`, `DROP TABLE`, and `DROP SCHEMA ... CASCADE` through ownership cleanup. Schema cascades include MVs published in that schema and consumers of its sources or internal objects, including consumers registered in other metadata catalogs. Cleanup runs before the physical schema drop, retaining shared source deltas until their final consumer is removed. `DROP SCHEMA` without `CASCADE` keeps DuckDB's dependency checks. Cross-catalog cleanup uses the staged execution described below.

For native schema CASCADE, the physical executor also discards pending local appends to the removed tables after the drop succeeds. The pinned DuckDB schema cascade bypasses the local-storage cleanup used by ordinary table DROP. Capturing the caller-visible table allocations before dropping the schema prevents commit from flushing into removed tables and permits schema/table names to be reused within the transaction; rollback restores the original catalog and data.

The grammar transforms the view body into a DuckDB select statement. OpenIVM materializes its result into `openivm_data_<internal_key>`. `CREATE OR REPLACE` rebuilds the materialized view and preserves changes still pending for downstream consumers in its delta table. [Metadata columns](metadata-columns.md)

## Aggregate function aliasing

Output columns without an explicit alias get a stable name derived from DuckDB's default column name when the plan is analyzed (`SanitizeOutputName` in `src/core/parser_plan_helpers.cpp`). This ensures that the upsert compiler can reference aggregate columns by a stable name.

| Expression | Rewritten to |
|---|---|
| `COUNT(*)` | `COUNT(*) AS count_star` |
| `COUNT(x)` | `COUNT(x) AS count_x` |
| `SUM(amount)` | `SUM(amount) AS sum_amount` |
| `MIN(price)` | `MIN(price) AS min_price` |
| `MAX(price)` | `MAX(price) AS max_price` |
| `AVG(score)` | `AVG(score) AS avg_score` |

Each run of non-alphanumeric characters in the default name becomes one underscore, and a trailing underscore is dropped (e.g., `SUM(a + b)` becomes `sum_a_b`).

### Internal and public names

The maintenance tables (`openivm_data_<view>` and the delta tables) sanitize every output name this way, including explicit aliases and pass-through source columns, and suffix collisions with `_1`, `_2`, ... (case-insensitively). Refresh SQL references only these internal names.

The user-facing view restores the query's own names with a column alias list (`PreparePublicOutputNames`): an explicit alias or a pass-through column keeps its exact spelling, so `SELECT "a,b", SUM(v) AS "Tot-al"` exposes `a,b` and `Tot-al`, as a plain `CREATE VIEW` would. Only an expression written without an alias keeps the derived name from the table above. Provenance is decided per output position, so `SELECT SUM(v), SUM(v) AS "sum(v)"` exposes `sum_v` and `sum(v)`. Positional set operations take names from their first branch. `UNION BY NAME` takes them from every branch in binder order, and an output is derived only when no branch aliases it. To learn which outputs are derived, OpenIVM binds each `SELECT` that names the outputs on its own, under the CTE scopes that enclose it. Each enclosing `WITH` wraps it in `SELECT * FROM (...)` carrying that `WITH`, mirroring the original nesting, so DuckDB resolves every CTE in its own lexical scope. The wrapper deduplicates repeated labels, so the two binds are compared only by position, and the published names always come from DuckDB's bind of the query itself. It binds it twice: once as written, and once with every entry that DuckDB would name after its text tagged by its position (`openivm_derived_output:<i>`). DuckDB's binder does every expansion itself in both: stars, `COLUMNS`, `REPLACE`, `unnest` of a struct (whose fields keep their names) and select aliases. A tag never changes a `SELECT`'s width, so an output is derived when its counterpart in the tagged bind carries a tag. Explicit aliases, column references (including positional ones such as `#1`) and entries that expand the select list (`*`, `t.*`, `* EXCLUDE`/`REPLACE`, `COLUMNS(...)`, filtered stars such as `* LIKE 'a%'`) stay untagged. Following the binder, an unpacked `*COLUMNS(*)`, the star of `COUNT(t.*)` (as an aggregate or a window) and a star in a `FILTER` do not expand the select list, so their entries are tagged. Result modifiers are dropped from the tagged copy, since they never change output names or widths. Only the first branch of a positional set operation names outputs, and a set operation takes its final labels from DuckDB's own bind of it (one with modifiers is wrapped in a subquery that deduplicates them). `UNION BY NAME` merges its branches' real names as the binder does (case-insensitively, in order of first appearance), and an output is derived only when every branch that produces it derives it. The result must match DuckDB's own names output by output; an output that does not, or a query that cannot be described, keeps DuckDB's own name, as a plain view would. Duplicate public names get DuckDB's `_1`, `_2` suffixes. Views stored from the original SQL (LPTS fallback, DuckLake window layouts) already hold DuckDB's own names and need no alias list; semi/anti views keep their auxiliary state under the sanitized names, so they are restored like incremental ones.

## DISTINCT rewriting

The plan rewrite turns a top-level `SELECT DISTINCT` into a grouped aggregate with a hidden `COUNT(*)` (`openivm_distinct_count`), classifying it as `AGGREGATE_GROUP`. See [Distinct](../operators/distinct.md) for details.

## AVG decomposition

The plan rewrite decomposes `AVG(x)` into hidden `openivm_sum_*` and `openivm_count_*` columns so that AVG can be maintained incrementally via MERGE. See [Metadata Columns](metadata-columns.md#aggregate-helper-columns) for details.

## LEFT JOIN key injection

For `LEFT JOIN` or `RIGHT JOIN` queries, the plan rewrite adds a hidden `openivm_left_key` column containing the preserved-side join key, used by the upsert for partial recompute. For `RIGHT JOIN`, DuckDB internally rewrites it to `LEFT JOIN` (swapping the table order), so the preserved side is always the left table after rewriting. See [Metadata Columns](metadata-columns.md#openivm_left_key-and-openivm_right_key) for details.

## REFRESH EVERY

The parser extracts an optional `REFRESH EVERY '<interval>'` clause before the `AS` keyword. The clause is stripped from the query (so DuckDB's parser doesn't see it) and the interval is parsed into seconds. Minimum is 1 minute.

```sql
CREATE MATERIALIZED VIEW mv REFRESH EVERY '5 minutes' AS
    SELECT region, SUM(amount) FROM sales GROUP BY region;
```

The parsed interval (300 seconds) is stored in the `refresh_interval` column of `openivm_views`. When omitted, `refresh_interval` is `NULL` (manual refresh only). An existing view can be changed with `ALTER MATERIALIZED VIEW <name> SET REFRESH EVERY '<interval>'` or `ALTER MATERIALIZED VIEW <name> SET REFRESH MANUAL`; `<name>` may be qualified as `schema.name` or `catalog.schema.name`. Other `ALTER MATERIALIZED VIEW` forms are rejected. See [Automatic Refresh](../refresh/automatic-refresh.md) for how the daemon uses this.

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

After rewriting, the parser plans the query and walks the logical plan to classify the view into a refresh type:

| Type | Code | Condition |
|---|---|---|
| `AGGREGATE_GROUP` | 0 | Aggregation with GROUP BY columns (including rewritten DISTINCT). |
| `SIMPLE_AGGREGATE` | 1 | Aggregation without GROUP BY (global aggregate). |
| `SIMPLE_PROJECTION` | 2 | Projection or filter, no aggregation. |
| `FULL_REFRESH` | 3 | Contains unsupported constructs. |
| `AGGREGATE_HAVING` | 4 | Aggregation with GROUP BY and HAVING clause. Uses group-recompute since groups may enter/leave the result set. |
| `WINDOW_PARTITION` | 5 | Window functions maintained by partition recompute. |
| `GROUP_RECOMPUTE` | 6 | Affected-key DELETE + INSERT for non-linear group shapes. |
| `TOP_K` | 7 | Legacy enum value. Current top-k support stores the full data table and applies ORDER BY/LIMIT when publishing the visible rows. |
| `DISTINCT_INCREMENTAL` | 8 | Aux-state path for supported inner-DISTINCT-under-aggregate shapes. |
| `SEMI_ANTI_RECOMPUTE` | 9 | Aux-state path for supported SEMI/ANTI/EXISTS projection shapes. |
| `COUNT_DISTINCT_INCREMENTAL` | 11 | Single-source grouped `COUNT(DISTINCT x)` with a per-(group, value) multiplicity aux table. Opt-in with `SET openivm_stateful_auxstate = true`; otherwise grouped DISTINCT aggregates use `GROUP_RECOMPUTE`. |

Value 10 is unused. The refresh type is chosen by `SelectRefreshType` in `src/core/ivm_view_classifier.cpp`.

The IVM compatibility checker validates the entire plan tree, flagging unsupported join shapes, unsupported aggregate functions, and non-deterministic functions (e.g., `RANDOM()`, `NOW()`). Supported join plans include inner joins, cross products, arbitrary-predicate joins, left/right/full outer joins, and the aux-state semi/anti projection shapes. Supported aggregate functions include `COUNT`, `SUM`, `MIN`, `MAX`, `AVG`, `LIST`, `STDDEV`/`VARIANCE`, `BOOL_AND`, `BOOL_OR`, `ARG_MIN`, and `ARG_MAX`. If any unsupported construct is found, the view is classified as `FULL_REFRESH` and a warning is printed. SAMPLE and POSITIONAL JOIN are always `FULL_REFRESH`; ASOF joins use `WINDOW_PARTITION` or `GROUP_RECOMPUTE` when affected partitions or groups can be identified, and `FULL_REFRESH` otherwise.

## Generated DDL

The parser produces a sequence of DDL statements, but does not mutate the catalog
during bind. Native-catalog lifecycle statements are rendered as a SQL program and
execute in the caller transaction. A later lifecycle or refresh statement in that
same transaction uses temporary metadata shadows for compilation. Lifecycle replay
retains all committed ownership rows and applies transaction-local changes, so
independent views sharing a source delta remain visible to cleanup. Only per-view
bookkeeping is restricted to the affected dependency closure. DuckLake and other
cross-catalog lifecycles use staged execution because DuckDB cannot commit writes to
two attached catalogs in one transaction.

1. **System tables**: `openivm_views`, `openivm_delta_tables`, `openivm_mv_dependencies`, `openivm_refresh_hooks`, `openivm_refresh_history`, `openivm_refresh_profile`, and the compiled SQL archive (`openivm_compiled_programs`, `openivm_compiled_statements`). By default these live in the native MV catalog's `main` schema, or the native frontend's `main` for DuckLake views. [Metadata placement](metadata-placement.md) selects another catalog and schema. In autocommit mode local setup runs in a short, serialized transaction; see [Concurrency](concurrency.md#locking).
2. **Metadata inserts**: Registers the internal key, SQL name, location, query string, type, and source table mappings.
3. **MV table**: `CREATE TABLE openivm_data_<internal_key> AS <query>` to materialize the initial result.
4. **Published table and view**: `openivm_visible_<internal_key>` holds the visible rows, `openivm_delta_openivm_visible_<internal_key>` their signed changes, and the SQL view `<view_name>` selects from the published table.
5. **Delta tables**: One delta per native source table, in the source's catalog, with `openivm_multiplicity` and `openivm_timestamp` columns. It stays beside the source unless `openivm_internal_schema` selects a separate schema; its persisted physical name distinguishes same-named sources. DuckLake sources get none. See [Metadata placement](metadata-placement.md) for the independent placement of backing, publication, auxiliary and delta objects.
6. **Delta view table**: `openivm_delta_<internal_key>` for downstream chained MV support.
7. **Index** (`AGGREGATE_GROUP` and `AGGREGATE_HAVING`, native MVs only): A unique index `openivm_data_<internal_key>openivm_index` on the GROUP BY columns, used by the MERGE INTO upsert strategy.

## System tables

### `openivm_views`

Stores one row per materialized view.

| Column | Type | Description |
|---|---|---|
| `view_name` | `VARCHAR` (PK) | Internal key of the materialized view (`__openivm_mv_...` for new views); used to name its internal tables. |
| `view_sql_name` | `VARCHAR` | SQL name of the user-facing view. |
| `view_catalog` | `VARCHAR` | Catalog containing the user-facing view. |
| `view_schema` | `VARCHAR` | Schema containing the user-facing view. |
| `sql_string` | `VARCHAR` | The original SELECT query defining the view. |
| `type` | `TINYINT` | View classification (see IVM compatibility classification above). |
| `has_minmax` | `BOOLEAN` | Whether the view uses MIN/MAX or another aggregate shape that may need group-recompute. |
| `has_left_join` | `BOOLEAN` | Whether the view involves a LEFT/RIGHT JOIN. |
| `has_join` | `BOOLEAN` | Whether the view involves any join. |
| `last_update` | `TIMESTAMP` | When the view was last created or replaced. |
| `refresh_interval` | `BIGINT` | Automatic refresh interval in seconds. `NULL` = manual only. See [Automatic Refresh](../refresh/automatic-refresh.md). |
| `refresh_in_progress` | `BOOLEAN` | Crash safety flag — `true` while a refresh is in flight. See [Automatic Refresh: Crash safety](../refresh/automatic-refresh.md#crash-safety). |
| `group_columns` | `VARCHAR` | GROUP BY keys, or window partition keys as `output=source` mappings. See [List encoding](#list-encoding). |
| `window_order_columns` | `VARCHAR` | Common window ORDER BY keys as `output=source` mappings, when every window function shares them. |
| `aggregate_types` | `VARCHAR` | Aggregate function names used by aggregate refresh compilation. |
| `derived_aggregate_outputs_json` | `VARCHAR` | JSON metadata for outputs computed from aggregates. |
| `group_recompute_affected_mode`, `group_recompute_source_occurrences_json` | `VARCHAR` | How `GROUP_RECOMPUTE` finds affected keys, and which source occurrences feed them. |
| `having_predicate` | `VARCHAR` | Stored HAVING predicate for user-facing view filtering. |
| `has_full_outer` | `BOOLEAN` | Whether the view contains a FULL OUTER JOIN. |
| `full_outer_join_cols` | `VARCHAR` | Join-key metadata for FULL OUTER recompute paths. |
| `source_tables_json` | `VARCHAR` | JSON list of source tables used for dependency tracking. |
| `aggregate_decomposition_json` | `VARCHAR` | JSON metadata for aggregate helper paths, including filtered group-count aux state. |
| `distinct_aux_meta_json` | `VARCHAR` | JSON metadata for DISTINCT aux-state maintenance. |
| `count_distinct_aux_meta_json` | `VARCHAR` | JSON metadata for `COUNT_DISTINCT_INCREMENTAL` aux state. |
| `semi_anti_aux_meta_json` | `VARCHAR` | JSON metadata for SEMI/ANTI aux-state maintenance. |
| `lineage_json` | `VARCHAR` | JSON lineage metadata for window and projection-key refresh paths. |
| `leftjoin_secondary_meta_json` | `VARCHAR` | Structured source/key identities for supported LEFT JOIN aggregate correction deltas. |
| `published_query` | `VARCHAR` | Query that produces the visible rows published to `openivm_visible_<internal_key>`. |
| `pending_after_hook` | `BOOLEAN` | Set while a committed refresh still has to deliver its `after` [refresh hook](../refresh_hooks.md). |
| `signature_hash`, `canonical_plan_blob`, `output_columns_json`, `predicate_summary_json`, `fd_summary_json`, `nullified_columns_json` | Mixed | View-matching metadata. These stay NULL unless view matching is enabled. |

#### List encoding

`group_columns`, `window_order_columns` and `aggregate_types` keep the plain comma-separated form when no name needs escaping, for example `a,b` or `k=k`. A list that contains a name with a comma, or a name starting with `json:`, is stored as `json:` followed by a JSON array of strings, for example `json:["a,b","c"]`.

A window key normally maps a stored output column to its window source column as `output=source`. Readers split an untagged key at the first `=`, so only its source name may contain `=`. The key is stored as the tagged pair `json:["output","source"]` when the output name contains `=` or starts with `json:`. It is also tagged when the window named the key with an `=` but it resolved to a source column without one, which records that the key needed quoted-name resolution. A partition key that no stored output carries is dropped, because it cannot scope a refresh.

New window views always store their partition list in an object form that also records whether the view needs a result diff:

```
json:{"window_columns":["k=k","json:[\"p=key\",\"key\"]"],"requires_result_diff":"false"}
```

Readers go through `RefreshMetadata`: `GetGroupColumns` (which returns nothing for a window list), `GetWindowPartitionColumns`, `GetWindowOrderColumns` and `ParseWindowColumn`. They also accept the older forms, in which a bare name `k` means `k=k`. Window lineage in `lineage_json` records the proven output keys in `proven_columns`. An empty list is still a proof: it tells refresh not to re-plan the view to look for one. A refresh can recover missing metadata by planning the stored query. When the data and metadata updates share a transaction, refresh saves the recovered list and proof for later use. A cross-catalog refresh can plan the legacy query again on subsequent runs. The stored list carries `"recovered":"true"` so that refresh keeps such a view's earlier collation behaviour.

Example content:

| view_name | sql_string | type | group_columns | refresh_interval | refresh_in_progress |
|---|---|---|---|---|---|
| `mv_grouped` | `select region, sum(amount) ...` | 0 | `region` | 300 | false |
| `mv_projection` | `select id, name from customers` | 2 | NULL | NULL | false |

### `openivm_delta_tables`

Tracks which delta tables feed each materialized view, along with the timestamp of the last refresh.

| Column | Type | Description |
|---|---|---|
| `view_name` | `VARCHAR` | Name of the materialized view. |
| `table_name` | `VARCHAR` | Name of the native delta table (e.g., `openivm_delta_sales`) or the DuckLake table name. When a view has same-named sources in different schemas or catalogs, the stored key is qualified to keep them distinct. |
| `last_update` | `TIMESTAMP` | Timestamp of the last refresh for this view-table pair. |
| `catalog_type` | `VARCHAR` | `duckdb` or `ducklake`. |
| `last_snapshot_id` | `BIGINT` | Last consumed DuckLake snapshot for DuckLake sources. |
| `last_refresh_ts` | `TIMESTAMP` | Refresh wall-clock cursor used for chained MV companion rows. |
| `pending_row_estimate` | `BIGINT` | Cached pending-delta estimate for cost/model matching paths. |
| `pending_estimate_ts` | `TIMESTAMP` | Timestamp for the cached pending estimate. |
| `source_catalog` | `VARCHAR` | Source table catalog for cross-catalog refresh. |
| `source_schema` | `VARCHAR` | Source table schema for cross-schema refresh. |
| `source_table_id` | `BIGINT` | DuckLake source-table identity used across renames and catalog lookups. |

The primary key is the composite `(view_name, table_name)`.

Example content:

| view_name | table_name | last_update | catalog_type |
|---|---|---|---|
| `mv_grouped` | `openivm_delta_sales` | 2026-03-27 10:05:00 | `duckdb` |
| `mv_join` | `openivm_delta_orders` | 2026-03-27 10:05:00 | `duckdb` |
| `mv_ducklake` | `orders` | NULL | `ducklake` |
