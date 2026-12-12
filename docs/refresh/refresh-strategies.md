# Refresh Strategies

OpenIVM supports three refresh strategies for materialized views: **auto**, **incremental**, and **full**. The strategy determines how `PRAGMA refresh('view_name')` applies pending changes.

## Refresh modes

The `openivm_refresh_mode` setting controls which strategy is used at refresh time.

| Mode            | Behavior |
|-----------------|---|
| `auto`          | Same as `incremental`. |
| `incremental`  (default)  | Uses incremental maintenance when the view supports it. A view classified as `FULL_REFRESH` still recomputes until it can be reclassified. |
| `full`          | Forces a complete recomputation, regardless of whether the view supports IVM. |

Only `full` changes the refresh path; any other value behaves like `incremental`. Choosing between
incremental maintenance and recompute per refresh is controlled separately by
`openivm_adaptive_refresh` (see below). OpenIVM also recomputes in full when it recovers from an
interrupted refresh or when a DuckLake source's table identity or schema changed since the last refresh.

Explicit `full` refresh also runs when the delta tables are empty. Use it to rebuild a view after
writes made by a DuckDB process without OpenIVM loaded.

```sql
-- Use incremental refresh (default)
SET openivm_refresh_mode = 'incremental';
PRAGMA refresh('monthly_totals');

-- Equivalent to 'incremental'
SET openivm_refresh_mode = 'auto';
PRAGMA refresh('monthly_totals');

-- Force full recomputation
SET openivm_refresh_mode = 'full';
PRAGMA refresh('monthly_totals');
```

## Upgrading a full-refresh view

Changing `openivm_refresh_mode` affects the next refresh. It does not rebuild a view when
`SET` runs. An incremental view keeps its classification and maintenance state when
you force a full refresh, so switching back to `incremental` resumes incremental maintenance.

After an OpenIVM version change, an autocommit refresh in `incremental` or `auto` mode
rechecks views that were classified as `FULL_REFRESH` and have a saved definition for
reclassification. If the new compiler supports incremental maintenance and preserves the
visible schema, the refresh rebuilds the view automatically, including its initial
maintenance state. A view that still requires full refresh is checked once per version.

An eligible single-source native projection keeps its backing table and pending deltas
when its query and layout already match the new plan. Other eligible views use the same
rebuild as `CREATE OR REPLACE MATERIALIZED VIEW`. In a chain, the normal downstream
cascade applies the rebuilt parent's output changes to its descendants.

If an upgrade fails and the original view is intact, OpenIVM emits a warning, records the
attempt for the current version, and runs a full refresh. An error after DuckLake replacement
publication starts reaches the caller because the old backing state may have changed.

Automatic reclassification covers native MVs with metadata in the same database and
DuckLake MVs with native metadata. It applies to views without refresh hooks.
DuckLake snapshot-published views keep their existing refresh strategy. Views created before
OpenIVM saved reclassification definitions need an explicit `CREATE OR REPLACE`.

## Upsert compilation by view type

The incremental refresh compiles different SQL depending on the view's `RefreshType` (see [Parser: IVM compatibility classification](../internals/parser.md#ivm-compatibility-classification)).

| View type | Strategy | Why |
|---|---|---|
| `AGGREGATE_GROUP` | `MERGE INTO` on GROUP BY keys | Each group is a unique row. MERGE updates existing groups and inserts new ones in a single pass. |
| `SIMPLE_AGGREGATE` | `UPDATE` (single row) | No GROUP BY means the MV always has exactly one row (SQL guarantees ungrouped aggregates return one row, even on empty input). A plain UPDATE is sufficient. |
| `SIMPLE_PROJECTION` | `DELETE` (rowid + ROW_NUMBER) then `INSERT` (generate_series) | No keys at all — the MV is a bag of tuples with valid duplicates. MERGE cannot target specific duplicate copies, so row-level addressing via rowid is required. |

For views containing `MIN`, `MAX`, `ARG_MIN`, or `ARG_MAX`, a **group-recompute** strategy is used instead: affected groups are deleted and re-inserted from the original query. Insert-only batches maintain `MIN`/`MAX` with `GREATEST`/`LEAST` instead (see [Append-only optimizations](../optimizations/append-only.md)). `HAVING` views use MERGE over all stored groups when `openivm_having_merge = true` (the default) and group recompute otherwise.

MERGE requires a key to match source and target rows. `AGGREGATE_GROUP` views have natural keys (the GROUP BY columns), but the other two types do not:

- **Simple aggregates** have a single row with no key columns. MERGE would work (match on a dummy condition, always UPDATE), but adds complexity over a plain UPDATE for no benefit.
- **Projections/filters** allow duplicate rows. MERGE cannot express "delete exactly 3 copies of tuple (a, b) out of 7" — that requires rowid-based targeting.

### Refresh plan reuse

Set `openivm_cache_refresh_plans = true` to reuse plans across native autocommit
refreshes with repeatable tracked inputs. The setting defaults to false. It
covers the data insert of a full refresh without downstream consumers and the
source-delta query of eligible incremental projections, joins, and aggregates.
OpenIVM binds each source cutoff and the transaction timestamp on every
execution, then appends the materialized delta in the same transaction.

The caller session retains up to four plans and prioritizes larger statements
when the cache is full. Changes to the generated
statement shape, settings, or a catalog dependency require a new plan.
DuckDB's generic plans skip cost-based optimization when prepared. A view with
selective joins can take longer to refresh if it depends on an optimized join
order. Compare warm refresh times on your workload before enabling the setting.
Other statements in the refresh still use normal planning. Profiling records
`refresh_plan_cache_prepare`, `refresh_plan_cache_hit`, and the reason when
DuckDB cannot reuse a candidate plan. The compiled SQL archive preserves each
refresh's historical SQL and literal cutoffs for inspection. Refresh a live view
with `PRAGMA refresh` so OpenIVM uses its current watermarks.

## Adaptive cost model (experimental)

> **Note:** This feature is experimental. The cost model heuristics may change in future releases.

When `openivm_adaptive_refresh` is enabled, OpenIVM estimates the cost of the
incremental refresh path versus full recomputation before each refresh. It picks the
cheaper option, which helps when delta sizes vary unpredictably.

```sql
SET openivm_adaptive_refresh = true;
PRAGMA refresh('monthly_totals');
```

The cost model compares the estimated cost of the view's refresh strategy with a full
DELETE + INSERT recompute. When `openivm_adaptive_refresh` is `false` (the default),
OpenIVM uses the strategy selected at view creation.

The static estimate is operator-based:

| Operator class | Cost signal |
|---|---|
| Linear operators (`SCAN`, `FILTER`, `PROJECT`, `UNION ALL`) | Pending delta rows, adjusted for filter selectivity. |
| Joins | Active join terms. Empty source deltas remove terms; DuckLake N-term joins count one term per changed source. |
| Aggregates | Estimated affected groups, capped by MV cardinality. |
| Affected-domain recompute | Estimated touched groups, partitions, or rows rather than the full MV. |
| Full recompute | Base scan plus replacing all MV rows. |

For FULL OUTER JOIN views, the static model applies higher upsert cost multipliers
(3x for aggregates, 1.5x for projections) to account for additional recompute phases.
The learned regression model self-corrects from execution history after a few refreshes.

### Inspecting the cost estimate

`PRAGMA refresh_cost('view_name')` returns the cost model's recommendation without performing a refresh.

```sql
PRAGMA refresh_cost('monthly_totals');
```

Returns a single row:

| decision | incremental_cost | recompute_cost | incremental_predicted_ms | recompute_predicted_ms | calibrated |
|---|---:|---:|---:|---:|---|
| incremental | 1200.0 | 50000.0 | 1200.0 | 50000.0 | false |

- `decision`: the selected strategy. Values include `incremental`, `group_recompute`, `window_partition`, `distinct_incremental`, `semi_anti_recompute`, and `full`.
- `incremental_cost`: estimated cost of the selected non-full strategy. For affected-domain strategies, this is not a pure delta-only cost.
- `recompute_cost`: estimated cost of a full DELETE + INSERT.
- `incremental_predicted_ms`: learned prediction for the selected non-full strategy, or the static estimate before calibration.
- `recompute_predicted_ms`: learned prediction for full recompute, or the static estimate before calibration.
- `calibrated`: `true` when refresh history was sufficient to fit the learned model.

Use `PRAGMA refresh_history('view_name')` to inspect the 20 most recent refresh records used by the learned model. History rows are recorded only for refreshes that run with `openivm_adaptive_refresh = true`.
`PRAGMA refresh_history` returns `view_name`, `refresh_timestamp`, `method`, `incremental_compute_est`, `incremental_upsert_est`, `recompute_compute_est`, `recompute_replace_est` and `actual_duration_ms`; each column is described in the [Cost Model](../internals/cost_model.md#refresh-history).

### Explicit catalog arguments

`PRAGMA refresh` accepts a catalog-qualified view name.
`PRAGMA refresh_options(catalog, schema, view)` also accepts the view location as
three VARCHAR arguments. For an attached data catalog and separate control metadata,
see the [cross-system refresh guide](cross-system-refresh.md) for PostgreSQL setup,
explicit catalog arguments, supported view shapes, and limitations.

For implementation details and preliminary validation results, see
[Cost Model](../internals/cost_model.md).

## Automatic full-refresh detection

OpenIVM automatically classifies a view as full-refresh-only at creation time if its query contains constructs that cannot be maintained incrementally. No configuration is needed.

### Non-deterministic functions

Views that reference non-deterministic functions such as `RANDOM()` or `NOW()` are classified as `FULL_REFRESH`. The result of these functions can change between evaluations, so incremental deltas would be incorrect.

```sql
-- Automatically uses full refresh (RANDOM is non-deterministic)
CREATE MATERIALIZED VIEW sampled AS
  SELECT *, RANDOM() AS r FROM events;
```

### Unsupported operators

Views that use operators outside the supported IVM shapes are classified as `FULL_REFRESH` with a warning at
creation. Some semi/anti joins and aggregates require full refresh. Supported windows, including some windows
over joins, use [partition recompute](../operators/window-functions.md).

`INNER JOIN`, `CROSS JOIN`, arbitrary-predicate joins, `LEFT JOIN`, `RIGHT JOIN`, and `FULL OUTER JOIN` are supported for incremental maintenance. Supported `SEMI JOIN`, `ANTI JOIN`, `EXISTS`, and `NOT EXISTS` projection shapes use an aux-state path.

```sql
-- Prints a warning; subsequent PRAGMA refresh() uses full refresh
CREATE MATERIALIZED VIEW with_unsupported AS
  SELECT MEDIAN(amount) FROM orders;
```

Supported aggregate functions include `COUNT`, `COUNT(*)`, `SUM`, `MIN`, `MAX`, `AVG`, `LIST`, `STDDEV`/`VARIANCE`, `BOOL_AND`, `BOOL_OR`, `ARG_MIN`, and `ARG_MAX`. Some use group recompute rather than pure MERGE.
