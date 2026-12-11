# Ungrouped aggregates

> Linearity: **LINEAR** for SUM/COUNT; **NON_LINEAR** for MIN/MAX. AVG and STDDEV/VARIANCE are decomposed into linear helper columns. ([what does this mean?](../internals/linearity.md))

## Example

```sql
CREATE TABLE scores (val INT);
INSERT INTO scores VALUES (10), (20), (30);

CREATE MATERIALIZED VIEW total_score AS
    SELECT SUM(val) AS total, COUNT(*) AS cnt FROM scores;

-- total=60, cnt=3

INSERT INTO scores VALUES (40);
PRAGMA refresh('total_score');
-- total=100, cnt=4

DELETE FROM scores WHERE val = 10;
PRAGMA refresh('total_score');
-- total=90, cnt=3
```

## How IVM handles it

**Algebraic rule:**

```
new_MV = old_MV + delta(query)
```

For SUM and COUNT (fully decomposable), the delta is a single signed value added to the existing scalar. The materialized view is always a single row. A CTE consolidates all delta columns in one pass, then an UPDATE applies the net change.

[Inspect the compiled refresh SQL](../build/building.md#inspect-or-save-compiled-sql-without-files)
for the single-row aggregate example.

## Supported aggregates

| Function | Strategy | Notes |
|----------|----------|-------|
| `SUM` | Incremental (UPDATE) | Net delta added to existing value. |
| `COUNT`, `COUNT(*)` | Incremental (UPDATE) | Net delta added to existing count. |
| `AVG` | Incremental (decomposed) | Hidden SUM + COUNT columns maintained independently; AVG recomputed as SUM / NULLIF(COUNT, 0). |
| `STDDEV`, `VARIANCE` | Incremental (decomposed) | Hidden SUM, SUM-of-squares, and COUNT columns maintained independently; final value recomputed after UPDATE. |
| `MIN`, `MAX` | Full recompute | Entire MV deleted and re-inserted from original query. |
| `STRING_AGG`, `LISTAGG`, `MEDIAN`, quantiles | Full refresh | View classified as `FULL_REFRESH` at creation time. |

## Filtered group count

A count over a filtered grouped subquery has its own aux-state path:

```sql
CREATE MATERIALIZED VIEW positive_groups AS
    SELECT COUNT(*) AS n FROM (
        SELECT g, SUM(x) AS s FROM t GROUP BY g
    ) WHERE s > 0;
```

The shape must be a single-table `GROUP BY` on one column with one plain `SUM`, filtered by
`s > 0` or `s < 0` (the threshold must be 0). OpenIVM keeps a per-group sum in
`openivm_filtered_group_count_<view>` and updates the count from the groups whose sum crosses
the threshold.

## Limitations

- An ungrouped aggregate produces a single row. On empty input, `COUNT(*)` and
  `COUNT(x)` return zero, while `SUM`, `AVG`, `MIN`, and `MAX` return NULL.
- AVG decomposition adds two hidden columns (`openivm_sum_*`, `openivm_count_*`) to the MV table.
- STDDEV/VARIANCE decomposition adds hidden SUM, SUM-of-squares, and COUNT columns.
