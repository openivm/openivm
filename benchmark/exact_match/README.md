# Exact matching on ClickBench

Run from the repository root with Python 3.12, DuckDB 2.0.1 and an optimized
OpenIVM extension built for the same DuckDB revision. Use a trusted binary.
The script enables unsigned extensions in the test process.

```sh
python3 -m pip install duckdb==2.0.1
python3 benchmark/exact_match/coverage.py \
  build/verify/extension/openivm/openivm.duckdb_extension \
  /tmp/matcher-report --cache /tmp/clickbench-inputs 2>/tmp/matcher-profiles.log
```

Use a new output directory each time. The first run downloads three inputs.
Later runs can use the same cache offline. The script verifies all SHA-256
digests before executing SQL. A setup failure, parity error or unexpected scan
stops the run. A complete report has both queries.csv and controls.json.

## Workload

The [DuckDB schema and 43 queries](https://github.com/ClickHouse/ClickBench/tree/9c7ce3f52e950876c0ef791b47b8834375306983/duckdb)
are unmodified. Query IDs are one-based line numbers. The
[synthetic fixture](https://github.com/tamnd/rudb/blob/74a1cc1931d199af0bcca71c1c702bbc1d2f5600/crates/rudb/testdata/hits.sql)
contains 10,000 rows across all 105 columns. It is loaded by name into the
native in-memory table. This tests SQL coverage. It cannot establish performance
on the full ClickBench dataset.

The manifest gives one sufficient reason per query under the current exact
matcher. Eligibility is a manual review tied to the SQL and schema checksums.
Executed scans come from DuckDB profiling. A separate ClientIP count verifies
that a fresh publication on the same source is usable. This control is excluded
from the 43 rows. If DuckDB returns no operator profile for the metadata-only
count, the CSV labels a second execution with statistics propagation disabled.

The script compares column names, types and fetched rows against a separate
matching-disabled connection. It checks both directions of EXCEPT ALL on
the fetched results and compares sequences for ORDER BY. A single thread and
a fixed fixture reduce tie variation. A different valid ordering of tied rows
can fail this strict check. No sort keys are added.

## Native control

The two scales use 10,000 rows with 16 integer keys and 1,000,000 rows with
257 keys, plus NULLs and duplicates. Four independent databases have the same
final source rows. The miss inserts its last row after creating the view.
The daemon is disabled. Matching is enabled before each view is created.
The baseline without a view and the disabled case run with matching off.

Read times include fetching the results. Each mode reports its first timed
read and warm median and nearest-rank p95 in milliseconds. The default is
25 warm samples in shuffled order with seed 412. First reads do not represent
a cold OS cache. Profiling is separate. Creation, writes with zero and two
views, and explicit refresh are single observations. Batches of 1 and 1,000
are cumulative. A separate count view stays behind while the sum view catches
up. The runner checks rollback, pending reads, both refreshed reads and the
lagging consumer's base scans. Use an idle machine for timing comparisons.
