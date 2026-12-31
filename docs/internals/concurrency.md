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

## Transactional execution invariants

Check all five rules when introducing a binder, a physical operator, a new way to run SQL or a new metadata write.
The tests below exercise boundaries where the same SQL can have different effects.

1. **Planning cannot publish work.** DuckDB can discard a prepared or extracted plan, even one containing
   `EXPLAIN ANALYZE`. The optimizer may reserve a source and attach a lifecycle operator. Only the executing
   `PhysicalSourceLifecycle` may rewrite dependent definitions and alter the delta alongside the source.
   Guard the first CREATE discovery bind with `ScopedViewCompilation` and roll back that discovery transaction
   before renewing its snapshot. Existing shared infrastructure allocation has its own cleanup protocol and
   grants no ownership of a source. [Discarded API plans](../../test/integration/source_delta_publication_test.cpp)
   must leave a reopened database usable. Bind source lifecycle operators on the inner statement before
   PREPARE wraps it. Rebind the handle on execution because source ownership can change.
   [An executed ALTER](../../test/sql/schema_evolution.test) must update
   source, delta and dependents together within one database. CREATE, ALTER and refresh never move an
   existing registry. Only [`PRAGMA openivm_migrate_metadata`](metadata-placement.md#existing-databases) does,
   in a transaction that starts after it holds the publication lock of every registry table.
2. **Only completed work advances progress.** Evidence that a source *may* have changed can force recomputation.
   It cannot prove a consumer read the new rows. Record CREATE and refresh in data completion order, so a later
   node sees the work immediately. Register cleanup after the data steps. If the enclosing statement fails,
   remove its records and keep the previous statements' history. Any partial write invalidates the transaction.
   [Fail a child before it writes](../../test/sql/ducklake_commit_metadata.test), commit a successful parent,
   reopen the lake and verify that the next refresh still picks up the parent change.
3. **Know the owner before the first effect.** Check the resolved operation at the earliest point it can write.
   A physical plan walk is too late for a binder that can write or open a private connection. Reject independent
   execution during view compilation and in hooks, including nested programs and prepared statements.
   The staged lifecycle executor may consume only a program placed on its own session. Never accept
   SQL text as an internal program from its caller. For native DML visit producers and consumers before inserting capture operators. Each real mutation must
   produce exactly one corresponding change, even with optimizers disabled. Test
   [hook and discovery binds](../../test/sql/hook_own_connection.test),
   [extension aliases](../../test/sql/ducklake_extension_alias.test) and
   [prepared modifying CTEs with rollback](../../test/sql/transactional_cte_capture.test).
4. **Retry only changes this transaction owns.** A lake snapshot can predate the mutation gate. Recheck the
   original metadata before applying row changes in DuckLake's new transaction. Validate read dependencies
   such as the hook registry too. Preserve unchanged rows and existing catalog objects. Abort a stale retry
   when a version or value differs. Read the new attempt's own snapshot change row and never replay hooks.
   [Concurrent metadata tests](../../test/sql/ducklake_concurrent_metadata.test) must cover conflicts,
   an unrelated commit that can safely retry, and durable index preservation.

5. **One logical timestamp per view refresh.** For a live refresh choose `NextRefreshTimestamp` after the
   before-hook and before generating maintenance SQL. Pass it to publication, persistent delta inserts and
   checkpoint updates. A skip that advances lake checkpoints also needs one logical time. A transaction
   can refresh the same view repeatedly, so transaction time cannot identify an invocation. See
   [clock changes](#clock-changes) and the [two-connection regression](../../test/sql/transactional_refresh_clock.test).

## Snapshot isolation

For a single destination, `PRAGMA refresh` runs the whole selection in the caller's transaction.
Its `openivm_execute_refresh` operator compiles each view in turn. `ReadMetadata` and
`RefreshMetadata::ReadCatalog` use the caller's snapshot, including earlier DML and lifecycle changes.
Planning passes the selected record directly to delta compilation and cost estimation. A before-hook
can change sources or watermarks, so compilation reads them again after the hook.

DuckDB lets a transaction write temporary tables next to one database, and commits its databases in
reverse order of their first use. A commit that a lake refuses must come before the others, so OpenIVM
has every transaction use the system and temporary databases first (`LakeTransaction::TransactionBegin`).

Only a top-level autocommit program can enter `RefreshStaged`. `OwnsTransaction` excludes nested
steps even when DuckDB's autocommit flag is set. Each helper reads committed changes and commits
independently. A later error, including one in a query calling the internal function directly, cannot undo
an earlier commit.

Scratch tables created by a refresh share the executing session with the caller or a helper. Use
`CREATE TEMP TABLE` and clean up only after successful creation. A name collision must stop the
program before it can replace or drop an existing table. Hooks keep their normal session semantics.

Only generated work runs on the per-view helpers. In a single transaction, hooks run on the caller.
`RegisterProgramWrite` checks the attached database of each write against the active hook's owner,
including in nested programs and direct catalog changes. A failure after a write invalidates the
transaction even if DuckDB would otherwise let the caller commit. Before scheduling a program,
OpenIVM checks the physical operators for transaction control and checkpoints, following
the child plans of prepared statements and `EXPLAIN ANALYZE`.

The optimizer can remove execution-time writes such as a DuckLake import.
`ducklake_flush_inlined_data` can already register file deletions while binding, even if the
resulting plan is empty. When both extensions are loaded, OpenIVM registers a copy of that
table function in DuckDB's system catalog with a wrapper around its bind callback. The
wrapper records the resolved lake before passing control to DuckLake. If the transaction
has yet to run an OpenIVM program, the write is remembered until one starts. This also
covers a flush bound before an explicit transaction's first refresh.

The mutation gate prevents another tracked writer or refresh
from changing OpenIVM state while the refresh is active. A refresh and a DROP take it before their
own statement first touches the database, so one that waited sees what it waited for. A transaction
that read a lake earlier does not, nor does an explicit one that refreshes with the lake as its default
database, where DuckDB looks up the `PRAGMA` first: see
[metadata inside a lake](metadata-placement.md#metadata-inside-a-lake). DuckLake drops tables of its own on its
metadata connection when it commits a schema change. That takes no gate, so it does not wait for a refresh.
A DuckLake change feed excludes the current transaction's writes. If the transaction may have changed
a lake input, refresh recomputes the view.

For DuckLake tables, the snapshot is determined by the `DuckLakeFunctionInfo::snapshot_id`
bound at plan time. `AT VERSION` pinning reads exactly the state at that snapshot.

## Refresh cursor advance — race-safe timestamp bookkeeping

Each `(view, base_table)` pair tracks two timestamps in `openivm_delta_tables`:

| Column | Set to | Used by |
|---|---|---|
| `last_update` | `MAX(openivm_timestamp) + 1µs` over rows visible in the refresh snapshot. Direct and staged execution keep the previous cursor when no newer rows are visible. Exported SQL falls back to the current UTC time for an empty table. | The base-delta scan filter on the *next* refresh: `openivm_timestamp >= last_update`. |
| `last_refresh_ts` | The timestamp of the refresh: the current UTC time, raised as described under [clock changes](#clock-changes). | Filtering `openivm_delta_<view>` companion rows from chained refreshes (companion rows carry refresh-time timestamps, not base-row timestamps, so they need a separate cursor). |

`last_update` is anchored to `MAX(base_ts)+1µs` rather than `now()` to make the cursor race-safe. The naive `now()` approach has a subtle bug:

1. `BEGIN TRANSACTION` evaluates `now()` *before* the first catalog access takes a snapshot.
2. A concurrent DML commits between BEGIN and snapshot-read, with timestamp slightly after `now()` but visible in our snapshot.
3. We process this row this refresh.
4. We set `last_update = now()` (which is *less than* this row's ts).
5. The next refresh's filter `ts >= last_update` includes this row again → double-application → MV drift.

An explicit snapshot that sees no pending rows keeps the cursor in place. If another
writer committed outside that snapshot, a refresh can still consume its visible rows
when the unseen changes have strictly later timestamps. Under the mutation gate,
OpenIVM checks that the caller can see every committed delta row from `last_update`
through the largest timestamp it would consume. A missing row in that interval or
a local write to the same source after an unseen commit makes the refresh report
a transaction conflict. Retry in a fresh transaction.

### Clock changes

DuckDB fixes `now()` at BEGIN. A second connection can commit a refresh and more source changes
before the first connection reads the lake. The first connection sees those changes with a transaction
time older than the previous refresh. Filtering the incoming rows by that time can discard an entire
batch while advancing the checkpoint.

- Use the invocation's logical UTC timestamp for `last_refresh_ts`, DuckLake checkpoint times and emitted
  persistent delta rows. Keep the native source cursor calculation above. A snapshot-only advance uses
  the same rule for all the sources it advances.
- Inline deltas, temporary change tables and key-only stages contain only the current batch. They need
  neither a timestamp column nor a comparison with an earlier batch. Keep the source interval predicates.
- Pass the value as a typed literal. Bind generated delta inserts structurally. Never replace text in
  the user's view definition or hook. A user expression such as `now()` retains DuckDB semantics.
- SQL exported for execution elsewhere must not freeze the compiler's clock. Its template uses a
  runtime timestamp expression. The live executor supplies its own value even when using a conservative
  compile-only plan. Diagnostic timestamps for profiling and archival do not determine progress.

The wall clock can be set back, by an administrator, a time server or a move to another machine. OpenIVM keeps one
invariant that makes refreshes independent of that:

> A row is never written to a delta table with a timestamp below the watermark of a view that reads the table.

Every writer therefore stamps its rows with the later of the wall clock and the highest watermark any view has for that
delta table:

- Delta capture asks `TransactionalMVLockState::NextDeltaTimestamp` once per statement, while it holds the mutation
  gate. The gate caches the watermark until a refresh or DDL statement changes the metadata.
- A refresh and a `CREATE OR REPLACE MATERIALIZED VIEW` ask `RefreshMetadata::NextRefreshTimestamp`. The result also
  follows the previous refresh of the view, so `last_refresh_ts` never moves back.

The watermarks are stored in the database, so the invariant survives a restart, a rollback and a copied file. Rows
written while the clock is behind can share a timestamp. A snapshot that sees only some
of those rows [must retry](../../test/sql/transactional_refresh_timestamp_overlap.test)
before advancing past that timestamp. The same rule covers a later commit with an earlier timestamp.

A refresh selects the unread rows of a source by the view's watermark on that source (`last_update`), never by the time of
the previous refresh (`last_refresh_ts`). A write that commits after the refresh took its snapshot is older than that
refresh, but unread.

A watermark in a metadata database that is detached, or that cannot be read when the change is captured, is not taken
into account, because writes to a source must not depend on it. If the clock is also behind that watermark, the views
registered there miss those changes. Refresh them once with `SET openivm_refresh_mode = 'full'` in that case.

The daemon measures the time since its own last refresh of a view with a monotonic clock, and treats a view whose
watermark lies in the future as due.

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
are not serialized by it. `LOAD` creates no tables. It only upgrades metadata that already exists,
in one transaction, and fails with the reason if that is not possible. Inside an explicit transaction this setup instead stays part
of the caller transaction and rolls back with it.

The source delta is committed early on purpose. A write to the source that starts during a
long initial load waits for the CREATE and must then capture its rows, but its snapshot
predates the CREATE's commit. If the delta were created in the CREATE's own transaction,
that write would fail with a conflict. The early commit only publishes an empty table,
which a failed CREATE removes again. If the process dies during the CREATE, the table stays and
captures changes that no view reads. That cannot make a result wrong: the next view over the
source starts from the captured rows it can see, and its refreshes remove them.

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
