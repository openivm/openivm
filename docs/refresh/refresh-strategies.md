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

Inspect the strategy and generated SQL for a view with
[`openivm_compile_with_facts`](../../README.md#pragmas-and-functions).
Grouped maintenance uses the GROUP BY keys to identify target rows.
Ungrouped aggregates have a single target row. Projection views can contain
duplicates, so deletion addresses the required number of row copies.
See [grouped aggregates](../operators/grouped-aggregates.md),
[ungrouped aggregates](../operators/ungrouped-aggregates.md), and
[projection and filter](../operators/projection-filter.md).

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
