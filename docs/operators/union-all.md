# Union all

> Linearity: **LINEAR** (UNION ALL is Z-set addition). ([what does this mean?](../internals/linearity.md))

## Example

```sql
CREATE TABLE orders_us (id INT, product VARCHAR);
CREATE TABLE orders_eu (id INT, product VARCHAR);
INSERT INTO orders_us VALUES (1, 'Widget');
INSERT INTO orders_eu VALUES (2, 'Gadget');

CREATE MATERIALIZED VIEW all_orders AS
    SELECT id, product FROM orders_us
    UNION ALL
    SELECT id, product FROM orders_eu;

INSERT INTO orders_us VALUES (3, 'Bolt');
PRAGMA refresh('all_orders');
```

## How IVM handles it

**Algebraic rule:**

```
delta(T1 UNION ALL T2) = delta(T1) UNION ALL delta(T2)
```

UNION ALL is a **linear operator** — its incremental form is the same as the original, applied to the deltas. Both children are rewritten independently.

UNION ALL uses [counting consolidation](projection-filter.md#upsert-counting-consolidation)
to preserve duplicates across inputs. [Inspect the compiled refresh SQL](../build/building.md#inspect-or-save-compiled-sql-without-files)
for the union example.

## Composability

UNION ALL composes with other operators:

```sql
CREATE MATERIALIZED VIEW joined_union AS
    SELECT p.name, o.qty
    FROM products p INNER JOIN (
        SELECT product_id, qty FROM orders_a
        UNION ALL
        SELECT product_id, qty FROM orders_b
    ) o ON p.id = o.product_id;
```

The join rule treats the UNION ALL subtree as an opaque leaf and delegates to the union rule for rewriting.

## UNION (distinct)

`UNION` without `ALL` is not linear: a row stays in the result while any branch still produces it.
OpenIVM maintains it with affected-key recompute (`GROUP_RECOMPUTE`) over the visible output
columns — output rows touched by the delta are deleted and recomputed from the view query. A
`UNION` over aggregates is recomputed by the aggregate's group keys.
