# Refresh Pipelines

Materialized views can be chained: one MV can be defined over another, forming a pipeline. OpenIVM tracks these dependencies and can cascade refreshes automatically.

## Chained materialized views

A chain is created when a materialized view references another materialized view as a source table.

```sql
CREATE TABLE sales (region VARCHAR, amount INTEGER);

CREATE MATERIALIZED VIEW region_totals AS
  SELECT region, SUM(amount) AS total, COUNT(*) AS cnt
  FROM sales GROUP BY region;

CREATE MATERIALIZED VIEW top_regions AS
  SELECT region, total FROM region_totals WHERE total > 1000;

CREATE MATERIALIZED VIEW top_region_count AS
  SELECT COUNT(*) AS cnt FROM top_regions;
```

This creates the chain: `sales` -> `region_totals` -> `top_regions` -> `top_region_count`.

## Cascade modes

The `openivm_cascade_refresh` setting controls how `PRAGMA refresh()` handles dependent views in a pipeline.

| Mode | Behavior |
|---|---|
| `off` | Refresh only the named view. The user manages refresh order manually. |
| `upstream` | Before refreshing the named view, refresh all ancestor views that feed into it. |
| `downstream` (default) | After refreshing the named view, refresh all descendant views that depend on it. |
| `both` | Refresh ancestors first, then the named view, then descendants. |

Ancestors and descendants are refreshed in dependency order. Cascaded views skip themselves when their own deltas are empty and run their [refresh hooks](../refresh_hooks.md) like the named view; a hook failure stops the cascade with an error. `SET` rejects unrecognized values. The [refresh daemon](automatic-refresh.md) reads the global value, so use `SET GLOBAL openivm_cascade_refresh = ...` for scheduled refreshes.

Cascades order only the graph reachable from the named view. In a diamond `A → P → Z ← Q ← B`, refreshing `P` and
then `Q` with `downstream` refreshes `Z` twice, and the first time it sees a stale `Q`. Refresh the shared descendant
with `upstream` (or use [`refresh_pipeline`](#refresh-a-selected-pipeline) for several targets) so each node runs once
with fresh inputs.

Dependency edges come from `openivm_delta_tables` (which view reads which source or parent delta). The
`openivm_mv_dependencies` table is only populated when experimental view matching is enabled, so don't rely on it
for pipeline discovery.

### off

Each view is refreshed independently. The user must call `PRAGMA refresh()` in the correct order.

```sql
SET openivm_cascade_refresh = 'off';

INSERT INTO sales VALUES ('east', 500);

-- Must refresh in topological order
PRAGMA refresh('region_totals');
PRAGMA refresh('top_regions');
PRAGMA refresh('top_region_count');
```

### downstream (default)

Refreshing an upstream view automatically refreshes all views that depend on it.

```sql
SET openivm_cascade_refresh = 'downstream';

INSERT INTO sales VALUES ('east', 500);

-- Automatically refreshes top_regions and top_region_count after region_totals
PRAGMA refresh('region_totals');
```

### upstream

Refreshing a downstream view first refreshes all ancestor views that feed into it, ensuring it sees the latest data.

```sql
SET openivm_cascade_refresh = 'upstream';

INSERT INTO sales VALUES ('east', 500);

-- Automatically refreshes region_totals and top_regions first, then top_region_count
PRAGMA refresh('top_region_count');
```

### both

Combines upstream and downstream: ancestors are refreshed first, then the target, then descendants.

```sql
SET openivm_cascade_refresh = 'both';

INSERT INTO sales VALUES ('east', 500);

-- Refreshes everything in the pipeline in correct order
PRAGMA refresh('top_regions');
```

## Out-of-order refresh

Refreshing views out of topological order (e.g., refreshing a downstream view before its upstream dependency) is safe. The downstream view will reflect the state of its source at the time of the last upstream refresh. Results are stale, not incorrect. The next properly-ordered refresh brings everything up to date.

## Fan-out

A single materialized view can feed multiple independent downstream chains. Each chain is tracked separately.

```sql
CREATE MATERIALIZED VIEW base_summary AS
  SELECT region, SUM(amount) AS total, COUNT(*) AS cnt
  FROM sales GROUP BY region;

-- Two independent chains from the same source
CREATE MATERIALIZED VIEW chain_a AS
  SELECT region FROM base_summary WHERE total > 1000;

CREATE MATERIALIZED VIEW chain_b AS
  SELECT region FROM base_summary WHERE cnt > 100;
```

With `openivm_cascade_refresh = 'downstream'`, refreshing `base_summary` automatically refreshes both `chain_a` and `chain_b`.

## Refresh a selected pipeline

Use `refresh_pipeline` to refresh several starting MVs and their selected dependencies as one ordered run:

```sql
SET openivm_cascade_refresh = 'upstream';
PRAGMA refresh_pipeline('sales_report', 'inventory_report');
```

OpenIVM discovers the graph from current source metadata on each call. No pipeline registration is needed. Arguments are MV names resolved as with `refresh`: `view`, `schema.view`, `catalog.view`, or `catalog.schema.view`; unqualified names resolve first in the current catalog and schema, with an unambiguous metadata lookup as fallback. Qualify ambiguous names, and use `USE` to select an attached native metadata database. DuckLake views use their native controller's metadata.

Both `refresh` and `refresh_pipeline` follow dependencies between views in different databases, each with its own metadata: a refresh of `lake_a.parent` also refreshes `lake_b.child`. DuckDB cannot commit two databases together, so such a refresh is staged, and an explicit transaction rejects it before any view changes. There, set `openivm_cascade_refresh = 'off'` and refresh the views one database at a time. A dependent view whose database is not attached is not refreshed. When a selected view or its metadata is in a database that is attached read-only, the whole refresh is refused before any view changes.

| Cascade mode | Selected views |
|---|---|
| `off` | Only the named MVs |
| `upstream` | Named MVs and their ancestors |
| `downstream` | Named MVs and their descendants |
| `both` | Named MVs and their descendants, then all ancestors required by that selection |

Every selected MV is visited once, with selected parents before their children, regardless of argument order or repeated names. Independent ready nodes are ordered by their internal view key (`openivm_views.view_name`). Shared dependencies are deduplicated across targets. Refreshes whose inputs have no pending changes may be skipped as usual. `downstream` assumes parents outside the selection are already current; `both` includes those co-parents. Ordinary views are expanded when source dependencies are captured.

A pipeline over views of one database, native or a lake with its metadata inside, runs in one transaction:
when any refresh or hook fails, every view keeps its previous contents. DuckLake lists the changes of a table only once
they committed, so a lake view over another view of the pipeline that was refreshed is recomputed. Other views stay
incremental, unless an earlier hook, or an earlier statement of an explicit transaction, wrote to the lake or called a
function of DuckLake such as `ducklake_add_data_files`. Pipelines that write more than one database (lakes
beside native views, metadata outside the lake, or hooks that write elsewhere, unless the pipeline skips their views) are staged instead, and each view commits when it is done. For those,
the default preflight binds all selected definitions and public views before the first
refresh, so that a broken definition is found before anything commits. Set
`openivm_pipeline_preflight = false` to skip that pass when binding large definitions is
expensive.

The run uses sequential refreshes under the existing OpenIVM mutation gate. The caller must finish ingestion before invoking it and keep ingestion paused until it returns; external DuckLake writers are not blocked by this gate. Readers see the result of such a pipeline all at once; a staged one appears view by view.

A run rejects unknown targets and dependency cycles before refreshing any node. The graph is rediscovered after DDL changes; compatible source schema evolution uses the existing schema-update machinery. A dropped target is an error, not silently omitted. Recreate invalidated MVs before retrying.

Each selected node uses its normal refresh hooks, including cascaded dependencies. A refresh or hook failure stops the run and rolls back a run that is not staged. Inside an explicit transaction the run is part of that transaction.

`DROP VIEW ... CASCADE` and `DROP TABLE ... CASCADE` follow dependent materialized views across attached metadata databases. Legacy metadata without a source catalog belongs to its own registry, so a same-named view in another database is not dropped. A cascade that must write multiple native databases drops each view in a transaction of its own, dependent views first, in autocommit mode. In an explicit transaction it fails before cleanup and names the dependent view in the other database; run that cascade in autocommit mode or drop the dependent view first. A cascade confined to one native database can run in the caller's transaction, including in a multi-statement batch.

Native refreshes and after-hooks whose writes bind to the same database commit together. If an atomic after-hook fails, the refresh rolls back and can be retried. The same holds for a DuckLake view whose metadata is inside the lake. Hooks that certainly write to another database use staged execution. A hook whose target is not certain before the refresh starts stays in the refresh's transaction, where DuckDB refuses a write to another database and the refresh rolls back; see [refresh hooks](../refresh_hooks.md). OpenIVM persists a pending after-hook and retries it even when there are no remaining input changes. A process failure after the hook commits but before its pending flag is cleared can repeat that hook; use idempotent SQL for those hooks.

Dropping a tracked native source records retractions for its existing rows. Recreating it under the same name with a compatible schema then contributes new insertions, so retained MVs can refresh correctly. A DuckLake source has no delta buffer: OpenIVM records its DuckLake table id, so a same-named replacement is detected as a new table and the next refresh recomputes the retained MVs.

`DROP TABLE ... CASCADE` removes only the MVs recorded as consumers of that exact source (catalog, schema and name), together with their tracked descendants, backing tables and metadata. Same-named sources elsewhere are untouched, and a native delta table survives while another MV still consumes it. For a DuckLake source, OpenIVM removes those MVs first and then drops the source without `CASCADE`, which DuckLake does not support. With the metadata inside the lake, all of this is one transaction. With metadata in another database, OpenIVM rejects a cascade inside an explicit transaction before changing anything; run it in autocommit mode. Replacing a native parent MV preserves pending consumer deltas and emits the old/new rows to its descendants. A replacement that changes the visible column names or types is rejected while dependent MVs exist.

Chained MVs consume a stable table containing their parent's visible rows and a hidden `openivm_ordinal` column. Ordered MVs publish a row number in their declared order; unordered MVs use zero. User-facing views hide this column, while ordered descendants bind to it so replacing a parent's sort expression does not leave the old ordering embedded in child SQL. Internal aggregate helpers, `HAVING`, and `ORDER BY ... LIMIT` are evaluated before publication. Replacing a parent with the same visible schema publishes the bag difference between its old and new output; children retain their incremental maintenance strategy and pending changes remain available to lagging consumers. Native publication commits with the refresh, and DuckLake publication retains the table identity used for snapshot tracking. For development databases created before this representation, recreate the MV chains from their original SQL to adopt the published boundary; legacy compiled definitions are not migrated automatically.

Publication stores a second copy of the visible output. Where the maintenance delta identifies affected rows or groups, publication compares only those keys; ordered publication and global operations such as `LIMIT` compare the visible result to preserve ordinals and select replacement rows correctly. The reproducible performance check is `python3 benchmark/poc/published_boundary_poc.py build/release/duckdb`; it records refresh timings and database sizes and verifies every MV with bidirectional `EXCEPT ALL` after each batch of conflicting changes. See the [measured performance comparison](published-boundary-performance.md).

Eligible newly created native DuckDB full-refresh MVs automatically share one physical table for maintenance and publication. They need local metadata and no DuckLake inputs, and must publish the entire unordered maintenance result. A refresh rebuilds the table once and writes exact signed changes for downstream consumers. Reopening retains the chosen layout. To adopt it, drop the views from leaves to roots and recreate them in dependency order. `CREATE OR REPLACE MATERIALIZED VIEW` uses separate storage and retains pending downstream deltas. Spark compilation emits the portable separate-table layout regardless of the native layout.

A new unordered native projection MV with local metadata and no DuckLake inputs, outer joins, derived join inputs or hidden maintenance columns uses the same shared layout: creation writes the result once, and each refresh applies the source changes to that table and records the same signed rows for downstream consumers, in the refresh's transaction. Aggregate, group-recompute and outer-join projection MVs keep separate storage, as do projections over a DuckLake input such as `SELECT id FROM dl.src` and projections whose metadata registry is in another database. `CREATE OR REPLACE MATERIALIZED VIEW` of a shared view switches it to separate storage, as for full-refresh MVs; drop and create it to share again.

A new native window MV under the same conditions also keeps one table. Its refresh recomputes the affected partitions in that table and records, for downstream consumers, the rows that differ between the removed and the recomputed partitions.

`SET openivm_shared_native_publication = false` before CREATE keeps the separate copy for projection and window MVs. The setting affects future creation, not existing MVs: a view keeps the layout it was created with, including views created by builds where the setting defaulted to off.

Projections that need scoped recompute through derived joins use separate maintenance storage. DuckDB separates the storage of an older shared view when it runs a native refresh. If the view has no pending changes, set `openivm_skip_empty_deltas = false` before `PRAGMA refresh` and restore your previous setting afterward.
