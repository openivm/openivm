# Testing OpenIVM

## Run All Tests

```bash
make test
```

This runs the SQLLogicTest suites and the integration targets attached to
`test_release_internal` in the Makefile, including compiled N-term SQL, metadata,
source publication, and deterministic concurrency checks.
Use `make test_debug` after a debug build. The DuckLake tests run `INSTALL ducklake`,
so they need network access unless the extension is already installed.

## Run a Single Test

```bash
build/release/test/unittest "test/sql/inner_join.test"
```

The [SQLLogicTest fixtures](../../test/sql/) exercise SQL-visible behavior.
The [integration targets](../../Makefile) run the documented demo and cases that
need separate connections, a database reopen, or a compiled refresh program.

## Check refresh assertions

The pull-request check looks for asserted empty `EXCEPT ALL` results in both
directions after new successful literal `PRAGMA refresh` statements in
SQLLogicTest. It also checks for removed comparisons around existing refreshes.
Run it locally against the PR base.

```bash
python3 scripts/check_refresh_bag_tests.py <base-commit>
```

Write the two differences as separate queries, as parenthesized operands of
`UNION ALL`, or as scalar counts with a zero expected for each column. DuckDB's
`FROM ... EXCEPT ALL FROM ...` syntax also works. Running the SQL tests verifies
the actual results.

## Compare generated SQL

A change that only moves code must generate the same SQL as before. Capture the SQL of
the SQL tests once with each build, then compare the two directories:

```bash
python3 scripts/compare_generated_sql.py capture /tmp/before   # with the build of the base commit
python3 scripts/compare_generated_sql.py capture /tmp/after    # with the build of the change
python3 scripts/compare_generated_sql.py compare /tmp/before /tmp/after
```

`capture` runs `build/release/test/unittest` with the
[compiled SQL archive](building.md#archived-compiled-sql) on. After each test it saves
the CREATE and refresh programs that ran and the Spark refresh program of each view
that still exists. Name test files after the directory to capture only those; the whole
suite takes about 25 minutes. `compare` prints a diff of each program that changed and
exits with 1 if there is one.

Two runs of the same build must compare as equal, so the script removes what differs
between them. `compare` numbers timestamps and clock-based names within a program, and
ignores where a line breaks, which depends on the length of a timestamp.
`capture` skips the tests with a concurrent loop, because their SQL depends on the
interleaving, and runs with one thread, because a refresh that lists its changed keys
gets them in the order in which the threads finish.

The test binary loads the library it was last built with, so capture the base commit
before building the change, or build the two commits in separate worktrees and name
the other binary with `--unittest`. Expected SQL is not checked in: every change to
refresh would have to update it.

## Sources of a stored query

```sh
make test_stored_query
```

`test/integration/stored_query_test.cpp` checks what `StoredQuery` takes for a source of a
view's query and what it puts in its place: a CTE hides a table of its name, a name in a
string, a comment or an expression is no source, and a replaced read keeps its alias.
It also checks the copies that replace one read each, which a self-join needs, and that
a query read as the session reads it follows the session's settings for `/` and `~`.
For a filter on a source it checks which reads take it, and that a refused filter leaves
the query as it was. It checks where a row limit counts, and that a read is found and replaced by
its number.

## Deterministic concurrency checks

```sh
make test_concurrency
```

The C++ harness covers writer/refresh ordering, transaction rollback, expanding
write sets, parent/child publication, and statements on a DuckLake that wait for a
refresh. The lake cases need the DuckLake extension in `build/release/repository`.
The harness releases the owning transaction only after the competing connection is
observed waiting on the mutation gate. The shared test helper also serves the
source-publication integration tests.

The scheduled-hook test polls committed hook completion with a bounded deadline;
it does not assume the daemon finishes within a fixed sleep. Every refreshed MV
is checked against its base query with `EXCEPT ALL` in both directions. The Python
runner imposes a process timeout so a deadlock fails the test instead of hanging CI.

## Refresh daemon lifetime

```sh
make test_daemon_lifetime
```

`test/integration/daemon_lifetime_test.cpp` checks that each database has its own
daemon ([#34](https://github.com/openivm/openivm/issues/34)): two databases in one
process both get scheduled refreshes, closing one leaves the other's daemon running,
an idle daemon is joined as soon as its database closes, a database closed while
its daemon refreshes is closed by the daemon after that refresh commits, a missing
metadata database is reported, and
`SET openivm_disable_daemon` after `LOAD` pauses scheduled refresh until it is
cleared. It waits for real periodic wake-ups, shortened with
`openivm_daemon_wake_seconds = 1`, and takes about 15 seconds; the Python runner
bounds hangs.

## Remote metadata integration test

`test/integration/test_remote_metadata.py` stores OpenIVM metadata in PostgreSQL and runs
several DuckDB processes against it. It is skipped unless `OPENIVM_POSTGRES_DSN` names a
disposable database; CI starts a PostgreSQL 16 service container
(`.github/workflows/RemoteMetadata.yml`). Never point it at a shared server: each run creates
and drops its own schemas. To run it locally:

```bash
docker run --rm -d --name openivm-pg -p 5432:5432 \
    -e POSTGRES_USER=openivm -e POSTGRES_PASSWORD=openivm -e POSTGRES_DB=openivm_test postgres:16
export OPENIVM_POSTGRES_DSN='host=localhost port=5432 user=openivm password=openivm dbname=openivm_test'
python3 test/integration/test_remote_metadata.py ./build/release/duckdb --require
docker stop openivm-pg
```

The test installs the `postgres`, `ducklake` and `sqlite` extensions, so it needs network
access the first time.

## Rewriter Benchmark Checks

For TPCC coverage, run the rewriter benchmark against the TPCC query directory:

```bash
build/release/extension/openivm/rewriter_benchmark \
    --workload tpcc \
    --queries benchmark/queries/tpcc \
    --db /tmp/openivm_tpcc.db \
    --out /tmp/openivm_tpcc.csv \
    --scale 1 \
    --timeout 120
```

The current TPCC metadata is expected to match OpenIVM's actual classification. The
latest recorded result (2026-05-05, when the directory held 2386 queries; it now holds
2505, so rerun before relying on these numbers) was:

| Metric | Result |
|---|---:|
| Total queries | 2386 |
| MV creation OK | 2386 |
| Refresh OK | 2386 |
| Correct | 2386 |
| Incremental | 2273 |
| Full refresh | 113 |
| Crashed | 0 |
| Metadata mismatches | 0 |
