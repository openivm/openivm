# List-valued aggregates

> Linearity: **NON_LINEAR** (group recompute — list elements aren't summable so deltas can't compose). ([what does this mean?](../internals/linearity.md))

## Example

```sql
CREATE TABLE measurements (sensor VARCHAR, readings FLOAT[]);
INSERT INTO measurements VALUES ('A', [1.0, 2.0, 3.0]), ('A', [4.0, 5.0, 6.0]);

CREATE MATERIALIZED VIEW sensor_readings AS
    SELECT sensor, LIST(readings) AS all_readings
    FROM measurements GROUP BY sensor;

INSERT INTO measurements VALUES ('A', [10.0, 20.0, 30.0]);
PRAGMA refresh('sensor_readings');
-- A | [[1.0, 2.0, 3.0], [4.0, 5.0, 6.0], [10.0, 20.0, 30.0]]
```

## How IVM handles it

`LIST` is not summable: the delta of a group's list cannot be combined with the stored list by
arithmetic. Any view containing a `LIST` aggregate — including `LIST(...) FILTER` and
expressions over `LIST`, such as `list_reduce(list(val), ...)` — is maintained with
**affected-group recompute**, for every delta shape (insert-only included):

1. Find the GROUP BY keys touched by the delta.
2. Recompute those groups from the stored view query.
3. Delete affected groups that no longer exist, and upsert the recomputed rows.

The classifier marks `LIST` views like MIN/MAX views (`has_minmax` metadata), and
`CompileAggregateGroups` (`src/upsert/refresh_compiler.cpp`) routes them to group recompute
because no real MIN/MAX is present.

For `LIST(...) FILTER`, DuckDB's list aggregate keeps NULL elements. Rewriting the filter to `LIST(CASE WHEN p THEN x ELSE NULL END)` would change results. OpenIVM keeps the original SQL for these views.

[Inspect the compiled refresh SQL](../build/building.md#inspect-or-save-compiled-sql-without-files)
for the list aggregate example to see which groups are recomputed.

## Limitations
- Refresh cost is proportional to the size of the affected groups, not to the delta size.
- Filtered `LIST` aggregates keep the original SQL to preserve DuckDB's NULL-element semantics.
- Ungrouped views with a `LIST` aggregate recompute their single row.
