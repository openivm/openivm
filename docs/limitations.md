# Limitations

OpenIVM classifies each materialized view at creation. Many query shapes that
cannot be maintained incrementally use full refresh, which recomputes the view
from its defining query. Some definitions and catalog arrangements are rejected
at creation. Use `PRAGMA refresh_status('view_name')` to see the strategy of an
existing view.

## Constructs that trigger full refresh

### Aggregate forms

| Construct | Why |
|---|---|
| An aggregate `FILTER` that survives normalization and cannot use group recompute | Most supported aggregates rewrite `FILTER` to a conditional input and keep their usual strategy. Grouped `COUNT(DISTINCT x) FILTER (WHERE p)` and `LIST(x) FILTER (WHERE p)` can use affected-group recompute. |
| `GROUPING SETS`, `CUBE`, `ROLLUP` without visible group keys | Our delta pipeline groups once; can't emit the cross-grouped subtotal rows. Detected via `LogicalAggregate::grouping_sets.size() > 1`. With visible group keys these views use `GROUP_RECOMPUTE` instead (see below). LPTS doesn't round-trip the ROLLUP annotation, so the parser substitutes the user's original SQL for both initial populate and recompute. |
| Aggregates not in `SUPPORTED_AGGREGATES` (STRING_AGG, LISTAGG, GROUP_CONCAT, MEDIAN, percentiles, APPROX_*, QUANTILE_*, …) | Order-dependent, holistic, or non-decomposable; no known delta formula. Supported set: `count_star`, `count`, `sum`, `min`, `max`, `avg`, `list`, `stddev`, `stddev_samp`, `stddev_pop`, `variance`, `var_samp`, `var_pop`, `bool_and`, `bool_or`, `arg_min`, `arg_max`, and `any_value` (group recompute, no insert-only fast path), plus DuckDB aliases of these such as `array_agg`, `mean`, `min_by`, and `max_by`. |
| Correlation / regression aggregates: `CORR`, `COVAR_POP`, `COVAR_SAMP`, `REGR_*` (`REGR_AVGX`, `REGR_AVGY`, `REGR_COUNT`, `REGR_INTERCEPT`, `REGR_R2`, `REGR_SLOPE`, `REGR_SXX`, `REGR_SXY`, `REGR_SYY`) | LPTS does not round-trip these aggregates back to SQL, so the delta plan can't be serialised. Routed to FULL_REFRESH. |
| `HAVING` referencing `IS NULL` / `IS NOT NULL` / a `BOUND_AGGREGATE` directly | Detected by the HAVING rewriter; treated as group-recompute (same path as other partial-recompute HAVING views). |
| `SELECT DISTINCT` over aggregate results without a proven source partition | A projected aggregate value alone cannot identify affected groups. A visible key that survives grouping and DISTINCT, including across compatible `UNION ALL` arms, allows [affected-partition refresh](operators/distinct.md#limitations). |
| Aggregates over `SEMI`/`ANTI` joins without visible group keys | No affected key can be derived. With group keys they use `GROUP_RECOMPUTE`. |

### Operators

| Construct | Why |
|---|---|
| Recursive CTEs | Semi-naive evaluation not yet implemented. |
| `MARK` joins outside the projected equality `EXISTS` rewrite, and semi/anti shapes outside the aux-state extractor | Complex correlated shapes need state OpenIVM does not maintain. Supported `SEMI JOIN`, `ANTI JOIN`, `EXISTS`, `NOT EXISTS`, `IN (subquery)`, and NULL-aware `NOT IN (subquery)` projection shapes use the aux-state path; see [Semi and anti join](operators/semi-anti-join.md). |
| `POSITIONAL JOIN`, `TABLESAMPLE` / `USING SAMPLE` | Output depends on physical row positions or sampling, not on a local delta rule. A sample without a fixed seed is also volatile. |
| `ASOF JOIN` outside window or grouped-aggregate shapes | ASOF joins are maintained by partition recompute (under a window) or group recompute (under a grouped aggregate); other shapes use full refresh. |
| `LIMIT` without `ORDER BY` | Row selection depends on input order. For an ordered limit, use a unique tie-breaker to make selection deterministic. See [Top-k](operators/top-k.md). |
| Any operator the plan walk doesn't recognize (falls into the `default:` branch of the compatibility check) | Conservatively treated as unsupported until a rewrite rule lands. |
| Any plan that LPTS (`LogicalPlanToString`) can't serialise back to SQL | Caught at refresh-plan compile time; OpenIVM falls back to full recompute (`DELETE FROM data; INSERT INTO data SELECT * FROM view_query`). Subsumes ordered-set aggregates and a few other corner cases — covered without per-construct enumeration. |

Note: **`ORDER BY` + `LIMIT k`** (top-k) is now supported — see the partial-recompute table below and [operators/top-k.md](operators/top-k.md).

### Expressions

| Construct | Why |
|---|---|
| `RANDOM()`, `UUID()`, `NOW()` (when evaluated per-row), any function with `FunctionStability::VOLATILE` or `NON_DETERMINISTIC` | Result depends on evaluation time, so the MV snapshot cannot equal a fresh recompute. Detected throughout the bound plan, including aggregate arguments and filters, HAVING, join predicates, and sort expressions. Casts between `TIMESTAMP`/`DATE` and `TIMESTAMPTZ` (including an offset-less timestamp literal) read `TimeZone` and `Calendar`; they stay incremental in views created under the Gregorian calendar, which pin both (see **TimeZone** below), and use full refresh otherwise, like other ICU functions that read the `TimeZone`. |
| Non-additive scalar expression above an aggregate that references aggregate output (e.g. `CASE WHEN SUM(x) > 1000 THEN 'big' ELSE 'small' END`, string concat of aggregate results) | Can't sum deltas of the scalar, can't pass through either (value depends on merged aggregate state). The compiler triggers group-recompute for any non-summable non-key column — see below. |

## Constructs that trigger partial recompute (not full refresh, but not full incremental either)

| Construct | Strategy |
|---|---|
| `GROUP BY … ORDER BY col LIMIT k` (aggregate top-k) | All groups are maintained in `openivm_data_<view>` via the normal `AGGREGATE_GROUP` path; `ORDER BY … LIMIT k` is applied when the visible rows are published to `openivm_visible_<view>` after each refresh. Empty-delta skip avoids any work when no rows changed. See [operators/top-k.md](operators/top-k.md). |
| `SELECT cols … ORDER BY col LIMIT k` (projection top-k, no GROUP BY) | Incremental maintenance over the unlimited `SIMPLE_PROJECTION` result. `ORDER BY … LIMIT k` is applied when the visible rows are published. An unchanged backing row can enter the selection when a published row leaves. See [Top-k](operators/top-k.md). |
| `UNION ALL` over per-branch aggregates | Classified as `SIMPLE_AGGREGATE` when there is no reliable single group-key set. The MERGE formula applies delta sums over all output columns without a per-group key index. Z-set-correct, but less precise than a branch-aware aggregate path. |
| `COUNT(DISTINCT x)`, `SUM(DISTINCT x)`, other DISTINCT aggregates with GROUP BY | `GROUP_RECOMPUTE` of the affected groups by default. With `SET openivm_stateful_auxstate = true`, a single-source grouped `COUNT(DISTINCT x)` uses `COUNT_DISTINCT_INCREMENTAL` with per-(group, value) multiplicity state. |
| `GROUPING SETS`, `CUBE`, `ROLLUP` with visible group keys | `GROUP_RECOMPUTE` of the affected keys. |
| Inner `DISTINCT` directly inside a subquery feeding an outer aggregate (e.g. `SELECT g, SUM(c) FROM (SELECT DISTINCT g, m, c FROM t) GROUP BY g`) | The default path recomputes affected groups. With `openivm_distinct_aux_state = true`, supported views over one physical source with one SUM use persisted DISTINCT state (`DISTINCT_INCREMENTAL`). This includes some limited and non-unary inputs. See [Grouped aggregates](operators/grouped-aggregates.md#expressions-over-aggregates). |
| `LATERAL` / correlated subquery shapes represented as `DELIM_JOIN` / `DEPENDENT_JOIN` | Affected-key `GROUP_RECOMPUTE`: visible correlated output columns are used as recompute keys, then only those keys are deleted/reinserted from the view query. This supports correlated aggregate lateral shapes and scalar correlated subqueries planned as `SINGLE` `DELIM_JOIN`. It is correct and incremental, but less precise than a fully algebraic correlated delta. |
| Window functions (`ROW_NUMBER`, `RANK`, `NTILE`, `LAG`, `LEAD`, …) on a single table | Partition-recompute: only partitions with delta rows are re-evaluated. See [operators/window-functions.md](operators/window-functions.md). **Caveat**: NTILE / RANK / ROW_NUMBER with ties on the `ORDER BY` key are inherently non-deterministic — multiple recomputes of the same data may legitimately produce different bucket / rank assignments. |
| `ROW_NUMBER` per child followed by an aggregate per parent | Scoped to the affected parents (old and new rows of changed children) when the ranking keys cover every consumed column and have a total order; otherwise the window is recomputed unscoped. See [operators/window-functions.md](operators/window-functions.md#rank-per-child-aggregate-per-parent). |
| Window functions over JOINs | Partition recompute when affected partition values can be derived from source lineage; otherwise full recompute. |
| `LEFT JOIN` / `RIGHT JOIN` aggregates | Incremental MERGE for supported aggregate shapes when `openivm_left_join_merge=true`; group-recompute fallback for shapes where NULL-padding does not compose with delta MERGE. See [operators/left-join.md](operators/left-join.md). |
| `FULL OUTER JOIN` projection views | Bidirectional key-based partial recompute (Zhang & Larson). |
| `FULL OUTER JOIN` aggregate views | MERGE plus targeted recompute for unmatched changes when `openivm_full_outer_merge=true`; group-recompute fallback is available when the setting is disabled or the aggregate shape is unsafe. |

## Join limitations

- Maximum **16 tables** in a single join (`openivm::MAX_JOIN_TABLES`). `CREATE MATERIALIZED VIEW` rejects a wider join when the view would be maintained by the per-input delta join (projection, scalar and grouped aggregate MERGE strategies); group-recompute, window-partition and full-refresh views are not limited. A projection view whose join reads only DuckLake tables supports **32** (`openivm::MAX_DUCKLAKE_JOIN_TABLES`), because [N-term telescoping](ducklake.md#n-term-telescoping-join-rule) builds one term per table.
- `INNER JOIN`, `CROSS JOIN`, and arbitrary-predicate joins use the inclusion-exclusion
  delta rule by default. Eligible `SIMPLE_PROJECTION` refresh SQL compiled for external
  engines, and in-process refreshes with three or more changed join inputs, use the
  regular-table N-term rule instead, and joins whose leaves are all
  DuckLake scans use [N-term telescoping](ducklake.md#n-term-telescoping-join-rule). `CROSS JOIN` is treated as a join
  without a condition. See [Inner join](operators/inner-join.md#regular-table-n-term-compilation).
- Partial-recompute strategies for `LEFT JOIN`, `RIGHT JOIN`, `FULL OUTER JOIN` are documented in the partial-recompute table above.
- `SEMI JOIN`, `ANTI JOIN`, `EXISTS`, and `NOT EXISTS` are incrementally maintained only for the projection/filter shapes documented in [Semi and anti join](operators/semi-anti-join.md). This includes `IN` and `NOT IN` subqueries. Ungrouped aggregates over semi/anti output fall back to full refresh; grouped ones use `GROUP_RECOMPUTE`.

## DuckLake-specific limitations

- **No FK constraints.** DuckLake does not support `FOREIGN KEY` constraints, so
  [FK-aware pruning](optimizations/fk-aware-pruning.md) is not available.
- **No ART indexes.** DuckLake does not support DuckDB-native index types.
  Group column identification uses metadata instead.
- **No explicit transactions when the metadata is outside the lake.** This is the case for a lake whose own metadata
  is not in a DuckDB database, and with `openivm_metadata_catalog`. CREATE, refresh and DROP then need autocommit mode.

## Supported aggregates and their maintenance strategy

| Aggregate | Incremental | Strategy |
|---|---|---|
| `SUM` | Yes | Delta addition via MERGE. |
| `COUNT`, `COUNT(*)` | Yes | Delta addition via MERGE. |
| `AVG` | Yes (1–2 ULP drift on DECIMAL) | Decomposed to hidden SUM + COUNT; the visible AVG column is recomputed from the merged totals. DuckDB's native `AVG(DECIMAL)` uses internal compensated arithmetic that no `SUM/COUNT` decomposition reproduces bit-exactly — MV values can differ from the base query in the last 1–2 ULPs (e.g. `47.989999999999994884` vs `47.99000000000000199`). Results are semantically correct; the rewriter benchmark verifies DOUBLE/FLOAT columns with `printf('%.12g', col)` (12 significant digits). Unit tests in `test/sql/` stay strict — use a `DOUBLE`/`INT` base column or cast inside the aggregate (`AVG(val::DOUBLE)`) when writing tests that exercise AVG on DECIMAL. `AVG` inside a CTE that is then joined to another relation is also fully incremental — `RewriteDerivedAggregates` descends into nested PROJECTION→AGGREGATE shapes. |
| `STDDEV`, `VARIANCE`, `STDDEV_POP`, `STDDEV_SAMP`, `VAR_POP`, `VAR_SAMP` | Yes (same 1–2 ULP drift as AVG) | Decomposed to hidden SUM + SUM(x*x) + COUNT; variance recomputed post-MERGE. The MERGE formula wraps in `CASE WHEN count > threshold` (sample: 1, population: 0) and clamps `GREATEST(var, 0::DOUBLE)` before `sqrt`, matching the CREATE-MV formula and preventing sqrt-of-negative crashes when floating-point reassociation drifts a flat-valued group's variance below zero. Like `AVG`, fully supported inside nested CTE-then-join patterns. |
| `MIN`, `MAX` | Partial | Insert-only deltas for a group: incremental via `GREATEST`/`LEAST`. Any delete touching a group: group-recompute (delete the affected groups from the data table, re-insert from the view query). |
| `BOOL_AND`, `BOOL_OR` | Yes (via group-recompute) | BOOLEAN is a non-summable type; detected in `CompileAggregateGroups` and routed to group-recompute. Z-set correct: `BOOL_AND` = `false_count = 0`, `BOOL_OR` = `true_count > 0`. |
| `AGG(...) FILTER (WHERE p)` | Yes | Rewritten by `RewriteAggregateFilters` to `AGG(CASE WHEN p THEN arg END)` before plan analysis. All COUNT/SUM/AVG/MIN/MAX/STDDEV variants work; group-recompute is used when the rewritten aggregate makes the column non-summable. |
| `LIST`, `LIST(x ORDER BY y)` | Partial | Grouped views use affected-group recompute; ungrouped views recompute their single row. `LIST(...) FILTER` preserves DuckDB's NULL-element semantics. |
| Any visible MV column with a non-summable type (VARCHAR literal, UPPER(group_col), CASE over aggregate, BOOLEAN predicate on aggregate, LIST) | Yes (via group-recompute) | The delta `SUM(openivm_multiplicity * col)` formula can't type-check for these columns; detected in `CompileAggregateGroups` via the delta-view column types and routed to group-recompute. Unified path with `LIST` and `MIN`/`MAX` above. |
| `HAVING` | Partial | Group-recompute for affected groups; `openivm_having_merge=true` (default) uses the MERGE path when the stored data table holds all groups. |

## Floating-point SUM state

Computed expressions over a `DOUBLE` SUM (for example, `SUM(v) + 1`) retain two
finite subtotals, plus support counts for NaN and each infinity. The same state
protects floating SUM outputs and AVG helpers in a view with a computed SUM or
COUNT. Values with magnitude at least `2^960` are accumulated after division by
`2^64`; smaller values remain unscaled, preserving subnormal inputs. Each subtotal leaves room
for up to `BIGINT_MAX` input rows without overflowing. The visible result is
reconstructed from the subtotals after delta integration, so deleting values can
recover a finite result even after the visible SUM has overflowed.

Compared with a single finite subtotal, this adds one `DOUBLE` subtotal and its
`BIGINT` non-NULL count per protected SUM, without per-value state or a scan of
unchanged source rows. Floating-point reassociation can differ from a
native DuckDB SUM, including when overflow happens before cancellation. For
example, DuckDB may return infinity for `1e308 + 1e308 - 1e308`, while the maintained
two-subtotal result is finite (`1e308`). Exact agreement with native floating-point
SUM evaluation order is not guaranteed. This also applies to AVG when its SUM
helper uses this state. Integer and DECIMAL SUMs do not use this decomposition.

## Signed zero and NaN

The sign and payload of NaN are unspecified. `+NaN` and `-NaN` are both NaN and
compare equal in DuckDB, but `signbit()` and casts to VARCHAR can expose a
different sign (`nan` versus `-nan`). OpenIVM does not retain extra delta state
to preserve that representation. This applies to SUM/AVG results, floating group
keys, DISTINCT representatives, and nested floating candidate values. Numerical
NaN propagation and recovery to finite or NULL results remain maintained.

Signed zero can affect numerical results: `1 / -0.0` and `1 / +0.0` produce
opposite infinities. Floating GROUP BY keys retain a negative-zero support count. Refresh
keeps the stored zero's sign while that sign still occurs in the group, and
switches it when its last supporting row disappears. Only groups that change
representation replace their stored row, including native tables without an
index; ordinary group updates keep the in-place path. The support state adds
one `BIGINT` count per published floating group key, without rescanning source
rows. DuckDB serializes MERGE actions when both row replacement and insertion
can append to the target. When both zero signs coexist, the representative can
differ from DuckDB's input-order-dependent choice; exact agreement with that
choice is not guaranteed.

Nested GROUP BY keys (lists, arrays, structs, tuples, map keys and values, and
union members, at any depth) retain two `BIGINT` counts instead: the rows holding
any `-0.0` leaf and the rows holding any `+0.0` leaf. When one of them reaches
zero, refresh gives every zero leaf of the stored key the remaining sign. This
state is maintained by native DuckDB programs only; programs compiled for other
targets count nothing there and do not repair nested keys. A floating leaf under
any other nested kind is rejected when the view is created.

DISTINCT aux tuples use the same zero-sign policy for floating columns. A
sign-only replacement emits a retraction and an insertion even when its total
multiplicity stays unchanged. A tuple with one scalar floating column uses a
`BIGINT` sign counter. Initial load and full refresh read the aggregate input
from that counter state, so parallel DISTINCT execution cannot seed inconsistent
representatives. Multiple floating columns retain joint candidate identities
and a supported representative so their signs cannot form a nonexistent tuple.
Ordinary refresh processes only delta-touched equivalence classes. Limited
selections compare candidate identities, canonicalizing NaNs while preserving
signed zero.
Delta compaction retains a Boolean zero-sign key for each floating input column.
Publication uses the same witness for floating output columns when consolidating
old and new visible rows, so sign-only changes also reach dependent views.
Projection refreshes use the witness for tuple consolidation and copy deletion
to preserve the signs of duplicate zero rows.

DISTINCT aux state retains supported representatives for collated strings,
INTERVAL, VARIANT, and nested floating values when SQL equality can hide a
different projected value (for example, `ascii('A')` versus `ascii('a')` under
`NOCASE`). Removing the selected value switches to a surviving representative
and updates the aggregate. When multiple representations coexist, the selected
representation can differ from DuckDB's input-order-dependent choice. Only
delta-touched equivalence classes participate in ordinary incremental refresh.
Initial load and full refresh read the same selected representatives as the aux
state. Existing aux-state MVs must be recreated (`CREATE OR REPLACE MATERIALIZED VIEW`, or
`DROP` and `CREATE` where replacement is refused, below) to populate the identity and representative metadata.

Complex or limited DISTINCT inputs additionally persist the exact selected
aggregate-input bag in `<candidate_count_table>_selected`. Initial load and full
refresh derive the aggregate from that snapshot. Incremental refresh applies the
signed difference
between the persisted and new selections, then saves the new snapshot in the same
native transaction. For non-unary inputs, the selection query includes the joins
or `UNION ALL` and is evaluated over the maintained candidate bag during refresh.
This adds storage proportional to the selected input bag and a snapshot write per
refresh; it does not rescan the source table.
DROP and replacement clean up or replace this state alongside candidate counts.

Limited FLOAT/DOUBLE DISTINCT exports use portable SQL witnesses for signed
zero. Exports that require DuckDB's opaque value serialization (INTERVAL,
VARIANT, or nested floating inputs), and the ordinary representative-state path,
currently require native DuckDB execution and report an unsupported error for
other dialects.

## Experimental view matching

To try exact matching, enable it before creating the materialized view and when
querying its source. The default is off. Use a native in-memory database.

```sql
SET openivm_enable_view_matching = true;
CREATE TABLE sales(region INTEGER, cents INTEGER);
INSERT INTO sales VALUES (1, 20), (1, NULL), (2, 34);
CREATE MATERIALIZED VIEW totals AS
    SELECT region, SUM(cents) AS revenue, COUNT(*) AS n FROM sales GROUP BY region;

EXPLAIN SELECT region, revenue FROM (
    SELECT region, SUM(cents) AS revenue, COUNT(*) AS n FROM sales GROUP BY region
) q WHERE n > 1;
RESET openivm_enable_view_matching;
```

Look for a scan of `openivm_visible_…` in the physical plan. The outer filter
still runs. A filter on `sales` before aggregation changes the input and prevents
matching. Matching adds planning work and can slow down small queries.

- Use autocommit and include `tier1` or `all` in `openivm_match_strategies`.
  Matching runs before DuckDB's built-in optimizations on read-only queries.
  Disabling the optimizer or extension rules disables matching. Writes, view
  compilation, refresh programs and prepared statements keep their source plans.
- The source, its delta and the publication must be in `main` in the default
  native in-memory database. OpenIVM resolves the metadata schema in that same
  database. A separate metadata catalog or an ambiguous registry prevents reuse.
- CREATE records a hash and the exact versioned plan key. A hash hit must also
  match the full key. Replacing the view with an unsupported definition or with
  matching off clears both fields. Views without both fields require recreation
  with matching enabled to become eligible.
- The inner projection must list the integer grouping columns followed by
  `SUM(INTEGER)`, `COUNT(INTEGER)` or `COUNT(*)` in the same order. Aliases can
  differ. Joins, distinct aggregates and general expression equivalence are outside
  this rule.
- Matching checks each candidate in the reader's transaction snapshot. A visible
  change with `openivm_timestamp >= last_update` for that view and source blocks
  reuse. Older rows retained for another view can stay in the shared delta table.
  For example, after refreshing only a sum, matching can use that sum while a
  count over the same source still reads the source.
- A refresh in progress, missing or inconsistent registration, an invalid
  watermark or a NULL change timestamp rules out that candidate. If no exact
  candidate is fresh, the original query runs. A read never triggers refresh.
- [Change capture](internals/delta-tables.md#change-tracking) runs independently
  of the writer's matching setting, including for trigger writes and writes with
  optimization disabled. A rollback removes the corresponding deltas. After a
  commit, refresh each affected view when you want it to become eligible again.
- Load OpenIVM on every writer and keep change capture enabled. An empty delta
  table cannot detect a write that bypassed capture. If a write was missed,
  disable matching until a full refresh has rebuilt the affected views.
  Do not modify OpenIVM's internal tables.

## Other limitations

- **CREATE MATERIALIZED VIEW IF NOT EXISTS** is not supported. `DROP MATERIALIZED VIEW
  [IF EXISTS] [catalog.][schema.]name [CASCADE]` is supported as an alias for `DROP VIEW`.
  Both clean the user-facing view, data table, MV delta table, base delta tables that
  are no longer shared, and metadata rows. DuckLake targets retain the existing
  restriction on cross-catalog DROP inside an explicit transaction.

- **`rowid` is rejected.** A materialized view whose definition reads a source's virtual
  `rowid` (anywhere: output, `WHERE`, join, `GROUP BY`, `ORDER BY`, window, subquery, CTE, or
  through an ordinary view or table macro) fails at `CREATE [OR REPLACE] MATERIALIZED VIEW`.
  Row identifiers are not stable across updates, deletes and checkpoints (an inserted row's
  rowid is only assigned at commit, and an update of an indexed column moves the row), so
  deltas cannot carry them. Use a key column instead. A real column named `rowid` is an
  ordinary column and is allowed. A failed `CREATE OR REPLACE` leaves the existing view
  unchanged.

- **Temporary tables and reserved column names.** A materialized view cannot read a
  `TEMP` table: change capture and refresh run on other connections, which cannot see it.
  A source column may not be named `openivm_multiplicity` or `openivm_timestamp`, the
  columns OpenIVM appends to its change tables. `CREATE MATERIALIZED VIEW` rejects both,
  and `ALTER TABLE` cannot add or rename a column to a reserved name on a tracked source.

- **Schema evolution** is supported for `ADD COLUMN`, `DROP COLUMN`, and `RENAME COLUMN`
  on base tables. `RENAME TO` and `ALTER COLUMN TYPE` are rejected on tracked sources. Dropping a referenced column is
  blocked with an error. Renaming a referenced column rewrites stored MV SQL and refresh
  metadata, including supported aux-state and lineage metadata.

- **Concurrency.** Tracked source writes, refreshes, and MV lifecycle operations in one
  database are serialized by a single mutation gate, so unrelated OpenIVM writes also
  wait for each other; see [Concurrency](internals/concurrency.md).

- **DuckLake functions that write** (such as `ducklake_add_data_files` and `ducklake_set_option`). DuckDB
  does not know that they write, so it lets a transaction combine them with a write to another
  database, and their commits can then succeed or fail apart. OpenIVM refuses that in a
  transaction that creates, refreshes, alters or drops a materialized view: the lake that such a
  function writes must be the database of the view. Otherwise commit before the refresh.
  The query of a materialized view cannot call such a function at all, also not through a plain view.

- **Separately placed metadata** (`openivm_metadata_catalog` in another database than the
  view; see [metadata placement](internals/metadata-placement.md)):
  - CREATE, REFRESH, DROP VIEW, DROP TABLE ... CASCADE and RENAME COLUMN of a source that
    views depend on are rejected inside explicit transactions, because DuckDB cannot commit
    two databases atomically. Run them in autocommit mode, or keep the metadata schema in
    the view's own database.
  - A refresh interrupted between its data and watermark commits makes the next refresh a
    full recompute.
  - A database that already has views registered in another location cannot adopt a
    configured location until those views are migrated or dropped.
  - Remote metadata supports native DuckDB files and PostgreSQL (`TYPE postgres`) only. Its
    integration test runs against a local PostgreSQL 16 service container in CI; managed
    providers are untested. Clients sharing a remote metadata schema serialize refreshes per
    view through a renewed lease.
  - A DuckLake source change that another process commits while a refresh runs is neither
    lost nor applied twice, but it makes that refresh retry, and a DuckLake view's retry is a
    full recompute. A source that keeps changing through three attempts fails the refresh
    with `changed while refreshing`; see
    [Concurrency](concurrency.md#ducklake-sources-changing-during-a-refresh).
  - Lease times are PostgreSQL server times, so client clock offsets do not matter. A
    client stops writing view data a third of `openivm_metadata_lease_seconds` before its
    lease can expire on the server's clock. This assumes the server's clock is not stepped
    forward by more than that margin during a refresh. A single refresh statement running
    longer than the margin can still
    commit after another client took over; if PostgreSQL is then unreachable, the error says
    `could not mark the view for recomputation`, and the view must be repaired with a full
    refresh (`SET openivm_refresh_mode = 'full'`).
  - Materialized views cannot be created inside a PostgreSQL metadata catalog.
  - The view-matching signature columns are not stored in remote metadata catalogs.

- **Collation.** A view keeps the `default_collation` in effect when it was created
  (`openivm_views.default_collation`), captured once: CREATE plans, records and populates the
  view under that value even if `SET GLOBAL` changes the default meanwhile. Every refresh, incremental or full, plans and runs
  under that collation, pinned at session scope on every connection it uses, whatever the
  refreshing session, the daemon, a cascade or a concurrent `SET GLOBAL` sets,
  so `SET default_collation` never regroups, re-partitions or re-matches the keys of an
  existing view. `openivm_compile_with_facts` plans under it too and returns it in its
  `default_collation` column; an external executor must run the compiled program under that
  collation. Statements that consolidate or match whole rows (projection deltas, the published
  table, the delta passed to downstream views, DuckLake LEFT JOIN projections) also compare
  strings byte-wise (`COLLATE "binary"`, or the serialized value for strings inside STRUCT, LIST
  and MAP values), so a case-only update of a NOCASE view is applied; group, partition, join and
  DISTINCT keys follow the view's collation. Other dialects compare strings byte-wise already
  and get no such keys. To change a view's collation,
  recreate it (`CREATE OR REPLACE`, or `DROP` and `CREATE` where replacement is refused, below). A refresh
  inside an explicit transaction runs each view's statements in the caller's connection
  under the view's collation and then restores the session's. The switch
  happens when those statements execute, so a hook earlier in the program that sets the
  session's collation affects neither them nor later nodes; it is also restored if the
  transaction ends early. Views without recorded creation collation generally follow the
  refreshing session's collation, including `SET SESSION` overrides. Legacy window definitions
  without partition metadata that proves their stored semantics keep using the database default.
  Published `HAVING` and `ORDER BY ... LIMIT` results use the view's creation collation.
  When a query on the MV adds expressions that use DuckDB's default collation,
  those expressions use the reading session's default.

- **TimeZone.** A view records the `TimeZone` it was created under (`openivm_views.creation_timezone`).
  Every refresh, incremental or full, plans and runs under it on every connection it uses, including
  inside an explicit transaction (through the collation's internal switch), whatever the refreshing
  session, the daemon or a cascade sets. Hooks run under the refreshing session's `TimeZone`. To
  change it, recreate the view. ICU reads these casts in the `Calendar` too, so the zone is recorded,
  and pinned with the Gregorian calendar, only for views created under that (default) calendar. A
  view with a NULL `creation_timezone` (created under another `Calendar`, or before OpenIVM recorded
  it) refreshes under the session's `TimeZone` and `Calendar`, and casts that read them keep it on
  full refresh. Reclassification of an older full-refresh view records the session's `TimeZone` when
  it rebuilds the view and keeps NULL when it keeps the storage; a DuckLake view that would be
  incremental only under a recorded `TimeZone` stays on full refresh. `openivm_compile_with_facts`
  plans under the recorded `TimeZone`, but an external executor must also run the program under it.

- **`CREATE OR REPLACE` that would not be atomic is refused.** When a view's data is in DuckLake, or
  its OpenIVM metadata is in another database than its data, the two commit separately, and a
  replacement stopped between them would leave the old metadata over the new data. Replacing such an
  existing view fails; run `DROP MATERIALIZED VIEW` and then `CREATE MATERIALIZED VIEW`. New names,
  and native views with metadata in the same database, are created or replaced as before.

- **Refresh after overlapping native writes inside an explicit transaction.** A native
  refresh that runs in the caller's transaction reports a conflict if another connection
  committed to a tracked source outside the caller's snapshot and the caller also wrote
  to that source. This includes writes before the refresh in the same client call. Retry
  in a fresh transaction.

- **Window functions over DuckLake with non-output partition keys or unsupported lineage
  shapes** fall back to full recompute (`DELETE FROM data; INSERT INTO data SELECT * FROM
  view_query`). Partition-level recompute is used when changed partition values can be
  derived from DuckLake snapshot diffs and lineage metadata. When the PARTITION BY column
  is dropped by the outer SELECT (e.g. `WITH cte AS (… PARTITION BY a, b, c …) SELECT a,
  c, … FROM cte` where `b` is projected out), the outer `WHERE <b> IN (…)` can't resolve
  the column, so OpenIVM can't identify affected rows in the data table. A proper
  incremental fix requires rewriting the view query to push the partition filter into the
  base scan; not yet implemented.

### Upgrading experimental matcher settings

Remove `openivm_predicate_oracle`, `openivm_match_estimate_ttl_ms`,
`openivm_match_log_decisions` and `openivm_match_log_retention` from startup
SQL before upgrading. These unused settings are no longer registered.
The strategy list still accepts legacy tokens. Only `tier1` and `all` enable
exact matching when the master switch is on.

New catalogs omit `openivm_match_log`. An existing log stays in place and
receives no writes. Legacy nullable JSON columns remain compatible with
metadata migration by name. Creating or replacing a chained view now records
its direct dependencies even with matching disabled. Existing views need no
backfill for refresh ordering, which still uses registered delta sources.
