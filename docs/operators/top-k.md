# Top-K: ORDER BY + LIMIT

OpenIVM supports `ORDER BY … LIMIT k` in materialized views. The refresh strategy depends on whether the query also has a `GROUP BY`.

## Aggregate top-k (`GROUP BY … ORDER BY … LIMIT k`)

```sql
CREATE MATERIALIZED VIEW top_sales AS
  SELECT product, SUM(revenue) AS total
  FROM orders
  GROUP BY product
  ORDER BY total DESC, product
  LIMIT 5;
```

This example uses incremental aggregate maintenance (`AGGREGATE_GROUP`).

The backing table stores **all groups**. The aggregate MERGE updates the groups
affected by the delta. At creation and refresh, OpenIVM selects the top five from
that updated state and assigns their ranks in a separate publication table. Reads
of the MV use that published selection in rank order.

The top-k boundary can change even for groups untouched by the delta. For
example, when the current winner is deleted, a previously excluded group can
enter the top five. Publication can scan the maintained group state to find
that replacement.

**Caveats**:
- Ties on the `ORDER BY` key are non-deterministic across refreshes. If multiple groups have the same aggregate value at position k, different refreshes may return different subsets at the boundary. Add a tie-breaking column (e.g. `ORDER BY total DESC, product`) for deterministic results.
- `LIMIT WITH TIES` is not yet supported.

## Projection top-k (`SELECT cols … ORDER BY … LIMIT k`, no GROUP BY)

```sql
CREATE MATERIALIZED VIEW top_scores AS
  SELECT player, score
  FROM leaderboard
  ORDER BY score DESC, player
  LIMIT 10;
```

**Strategy**: incremental maintenance of the unlimited projection — classified as `SIMPLE_PROJECTION`.

`ORDER BY LIMIT k` over a projection is not Z-set linear:

```text
delta(top_k(R)) != top_k(delta(R))
```

The backing table stores the result of the unlimited projection, including
duplicate rows. Inserts and deletes update this state incrementally.
At publication, OpenIVM selects the top-k rows from the updated projection,
including any previously excluded rows entering the result. Downstream views
receive the resulting changes to the selected rows.

Publication can scan the full maintained projection and uses extra storage for
the selected rows. See [refresh pipelines](../refresh/pipelines.md)
for how this interacts with cascaded refreshes.

**Caveats**:
- Same tie-breaking caveat as aggregate top-k.
- `OFFSET` is supported; `LIMIT WITH TIES` is not.

## Windows and nested top-k

A window over a stored top-k refreshes the partitions of rows that enter or leave
the selection. If a stored LIMIT selects across window partitions and the compiler
cannot scope the refresh, OpenIVM recomputes all partitions. Recreate older window
views with stale top-k partition lineage using `CREATE OR REPLACE MATERIALIZED VIEW`
before refreshing them again.

## Implementation notes

- DuckDB's `top_n` optimizer normally fuses `ORDER BY + LIMIT` into a single `LOGICAL_TOP_N` node, but LPTS disables `top_n`, so the planner emits separate `LOGICAL_LIMIT → LOGICAL_ORDER_BY` nodes. The checker handles both shapes transparently.
- For aggregate and projection top-k, the parser separates a supported constant
  outer `ORDER BY … LIMIT k` from the maintenance query and stores it in the
  publication query. The user-facing view hides the publication's rank column.
- Only constant `LIMIT` / `OFFSET` values are split off. If the stored query falls back to the original SQL (for example, when LPTS cannot serialize the plan), `ORDER BY … LIMIT k` stays in the stored query; when such a view is maintained by affected-group recompute, affected keys are found by diffing the current result against the stored one, so groups entering the top-k without a delta are still picked up.
