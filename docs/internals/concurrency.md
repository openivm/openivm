# Concurrency

This page covers the mechanics. For the guarantees users can rely on and operating advice, see
[concurrency and operations](../concurrency.md).

## Mutation serialization

OpenIVM serializes tracked source-table writes, refreshes, and materialized-view
lifecycle operations through one database-wide mutation gate. An explicit transaction
retains the gate until commit or rollback. Helper connections use the same logical
owner, making the gate re-entrant even when DuckDB executes work on another thread.

This coarse boundary prevents refresh/write and parent/child refresh races without a
multi-lock hierarchy. Unrelated OpenIVM mutations in the same database also serialize;
ordinary reads remain concurrent. The [automatic refresh daemon](../refresh/automatic-refresh.md)
waits behind an active mutation and refreshes once it acquires the gate.

## Snapshot isolation

A native refresh with metadata in the view's own catalog executes its generated program
in the caller's transaction, in autocommit and inside `BEGIN ... COMMIT`. `PRAGMA refresh`
becomes one query over `openivm_execute_refresh`, whose operator compiles and runs the
statements of every selected view one after the other, so a cascade commits or rolls back
as a whole. Planning scans the metadata tables in that same transaction (`ReadMetadata` in
`src/core/metadata_rows.cpp`), so transaction-local DML and MV lifecycle changes remain
visible and atomic.
Staged refreshes, which write more than one database, execute on helper connections and
read committed changes. They commit on their own, so they are allowed only when nothing uncommitted
precedes them: `OwnsTransaction` in `src/core/transaction_program.cpp` is true for an autocommit
statement that is not itself a step of a refresh, such as a hook. DuckDB's own autocommit flag does
not tell the two apart. `RefreshStaged` in `src/upsert/refresh.cpp` is the only way into them. The mutation gate prevents another tracked writer or refresh
from changing OpenIVM state while the refresh is active. It is taken before the
transaction first touches the database, so a refresh that waited sees what it waited for.
When refresh runs in the caller's transaction, DuckDB snapshot isolation ensures:

- The refresh reads a consistent snapshot of base tables and delta tables
- The refresh sees transaction-local changes made before it runs
- Non-OpenIVM activity cannot change the refresh's visible snapshot

Each view is compiled when its turn comes. Its pending changes are counted in the same transaction, so the plan
can rely on them. A DuckLake input cannot be counted there and is assumed to have changed.

For DuckLake tables, the snapshot is determined by the `DuckLakeFunctionInfo::snapshot_id`
bound at plan time. `AT VERSION` pinning reads exactly the state at that snapshot.

## Refresh cursor advance — race-safe timestamp bookkeeping

Each `(view, base_table)` pair tracks two timestamps in `openivm_delta_tables`:

| Column | Set to | Used by |
|---|---|---|
| `last_update` | `MAX(openivm_timestamp) + 1µs` over rows visible in the refresh snapshot. A refresh in the caller's transaction keeps the previous cursor if it sees no newer rows. A staged refresh with an empty delta table uses the current UTC time (`make_timestamp(epoch_us(now()))`). | The base-delta scan filter on the *next* refresh: `openivm_timestamp >= last_update`. |
| `last_refresh_ts` | Current UTC time at refresh-transaction start. | Filtering `openivm_delta_<view>` companion rows from chained refreshes (companion rows carry refresh-time timestamps, not base-row timestamps, so they need a separate cursor). |

`last_update` is anchored to `MAX(base_ts)+1µs` rather than `now()` to make the cursor race-safe. The naive `now()` approach has a subtle bug:

1. `BEGIN TRANSACTION` evaluates `now()` *before* the first catalog access takes a snapshot.
2. A concurrent DML commits between BEGIN and snapshot-read, with timestamp slightly after `now()` but visible in our snapshot.
3. We process this row this refresh.
4. We set `last_update = now()` (which is *less than* this row's ts).
5. The next refresh's filter `ts >= last_update` includes this row again → double-application → MV drift.

Keeping the cursor when an explicit snapshot sees no newer rows leaves any invisible
commits pending. If the caller also writes to that source after an invisible commit,
the visible deltas can have a gap that a single timestamp cannot represent. In that case
the refresh reports a transaction conflict and the caller can retry in a fresh transaction.

All watermark and captured delta timestamps are UTC: transactional delta capture stamps
rows with `Timestamp::GetCurrentTimestamp()`, and generated SQL uses
`make_timestamp(epoch_us(now()))` (`openivm::UTC_NOW_SQL`) instead of casting
`now()`, which would apply the session time zone.

## Locking

| Lock | Scope | Held during | Used by |
|---|---|---|---|
| Mutation gate | Per DuckDB database instance | Entire explicit transaction or autocommit OpenIVM mutation | Delta capture, refresh, lifecycle DDL, `ALTER TABLE` on tracked tables, first-time metadata setup |

The gate (`MutationGate` in `src/core/refresh_locks.cpp`) is stored in the database
instance's object cache, so its lifetime is tied to that database and it is never
evicted. A DML statement on a tracked table acquires it before execution: when
`RefreshInsertRule` plans the delta capture, or, for a cached prepared plan, in
`TransactionalMVLockState::OnExecutePrepared` or on `EXECUTE`. DuckDB's `DELETE` and
`UPDATE` take a table lock against checkpoints when their pipeline starts. Had the
statement waited for the gate while holding that lock, a gate holder whose commit
triggers an automatic checkpoint would wait for the table forever. `TransactionalMVLockState`
retains the guard through commit or rollback.

First-time creation of the shared metadata tables and native source delta tables runs
in its own short transaction under the gate; view planning and initial materialization
are not serialized by it. Inside an explicit transaction this setup instead stays part
of the caller transaction and rolls back with it.

The source delta is committed early on purpose. A write to the source that starts during a
long initial load waits for the CREATE and must then capture its rows, but its snapshot
predates the CREATE's commit. If the delta were created in the CREATE's own transaction,
that write would fail with a conflict. The early commit only publishes an empty table,
which a failed CREATE removes again.

When a refresh consumes native source deltas stored in another attached DuckDB
database, their cleanup is deferred until the caller transaction commits
(`TransactionalMVLockState::DeferDeltaCleanup`). Rollback discards it. If the deferred
cleanup fails, the refresh still reports success and prints that cleanup was deferred;
the committed watermark prevents the retained rows from being applied twice.

## Metadata in another database

With `openivm_metadata_catalog` naming another database than the view, the MV data and
its watermarks cannot commit in one DuckDB transaction. Autocommit refresh then commits
an interruption marker, the data and the watermarks in three transactions, and deletes
consumed source deltas only after the watermarks commit. Any interruption leaves the
marker set, so the next refresh recomputes. Explicit transactions that would need both
databases are rejected. Clients sharing a PostgreSQL metadata schema also take a renewed
per-view lease (`openivm_refresh_leases`) whose times come from the PostgreSQL server
clock, stop writing data once a local deadline a third of the lease before its expiry
passes, and fence the watermark commit with a write to their lease row. See
[metadata placement](metadata-placement.md) for the full protocol and its failure table.
