# Projection and filter

> Linearity: **LINEAR** ([what does this mean?](../internals/linearity.md))

## Example (projection)

```sql
CREATE TABLE employees (id INT, name VARCHAR, dept VARCHAR);
INSERT INTO employees VALUES (1, 'Alice', 'Eng'), (2, 'Bob', 'Sales');

CREATE MATERIALIZED VIEW emp_names AS
    SELECT id, name FROM employees;

INSERT INTO employees VALUES (3, 'Charlie', 'Eng');
PRAGMA refresh('emp_names');
```

Expressions in SELECT such as `a * 2`, `b + c`, and `CASE WHEN` work transparently — they are applied to the delta rows the same way they would be applied to the base rows.

```sql
CREATE MATERIALIZED VIEW mv_expr AS
    SELECT a * 2 AS doubled, b + c AS total, c - b AS diff FROM expr_base;
```

## Example (filter)

```sql
CREATE TABLE products (id INT, name VARCHAR, price INT);
INSERT INTO products VALUES (1, 'Widget', 10), (2, 'Gadget', 25);

CREATE MATERIALIZED VIEW cheap_products AS
    SELECT id, name, price FROM products WHERE price < 20;

INSERT INTO products VALUES (3, 'Bolt', 5);
PRAGMA refresh('cheap_products');
```

## How IVM handles it

**Algebraic rules:**

```
delta(pi_A(R))      = pi_A(delta(R))              -- projection passes through deltas
delta(sigma_p(R))   = sigma_p(delta(R))            -- filter passes through deltas
delta(pi_A(sigma_p(R))) = pi_A(sigma_p(delta(R)))  -- combined: filter, then project the delta
```

Filters and projections are **linear operators** — their incremental form is the same as their original form, applied to the delta instead of the base table. Only delta rows that pass the WHERE predicate (if any) are propagated.

The upsert uses **counting-based consolidation**: each distinct tuple gets a net count (_net). Net insertions are replicated via `generate_series`, net deletions are removed via `rowid` + `ROW_NUMBER`. This preserves full bag semantics including duplicate rows.

When every pending delta is an insertion, OpenIVM skips consolidation and the DELETE entirely and appends the delta rows once per positive multiplicity (`openivm_skip_projection_delete`, default `true`; see [append-only](../optimizations/append-only.md)).

For deletes, OpenIVM first joins the net-negative tuples to the MV data table and only ranks those matched candidate rows. The result is the same bag-semantic delete as ranking the whole MV, but large projection/join views avoid a full data-table `ROW_NUMBER()` pass when only a few tuples changed.

## Upsert (counting consolidation)

Sum signed weights for each full tuple. A negative net weight deletes that many
copies, using NULL-safe tuple matching and row IDs to address individual copies.
A positive net weight inserts that many copies.

[Inspect the compiled refresh SQL](../build/building.md#inspect-or-save-compiled-sql-without-files)
for either example.

## Limitations

- Projection-only views support full bag semantics including duplicate rows, mixed INSERT/DELETE/UPDATE in a single refresh cycle, and computed expressions.
- Deterministic `WHERE` expressions over row values can be applied to the delta.
  Subqueries depend on the operators in the lowered plan. Volatile expressions
  such as `random()` trigger [full refresh](../limitations.md#expressions).
- A `HAVING` predicate filters aggregate groups. Supported shapes can use MERGE;
  other shapes recompute the affected groups. See [Grouped aggregates](grouped-aggregates.md#supported-aggregates).
