# Concurrency and operations

What you can rely on when several connections read, write and refresh at the same time, and how to run OpenIVM
day to day. For the mechanics behind this (the mutation gate, cursor bookkeeping, UTC timestamps), see
[internals/concurrency.md](internals/concurrency.md).

## Guarantees at a glance

| Situation | What happens |
|---|---|
| Reading a native MV while it refreshes | You see the view before or after the refresh, never in between: a native refresh commits in one transaction. |
| Reading a DuckLake MV while it refreshes | Each view publishes atomically. Readers see the previous or the new committed result. |
| Two refreshes at once | Serialized: the second waits for the first to finish. |
| Writing to a tracked table while a refresh runs | Serialized with the refresh. |
| Writing to two different tracked tables at once | Serialized with each other (see [below](#one-gate-per-database)). |
| Writing to a table no MV depends on | Not affected by OpenIVM. |
| Two sessions creating the same MV | Exactly one succeeds and metadata stays consistent; the other fails with a write-write conflict naming an internal table ([#91](https://github.com/ila/openivm/issues/91)). |
| `DROP VIEW` or `ALTER TABLE` during a refresh | Waits for the refresh to finish, then runs. |
| A transaction reads a DuckLake, then another one refreshes, creates or drops a view of that lake, and then the first one does the same | The first one can fail, and then nothing of it remains: at its `COMMIT` with `Another transaction changed the OpenIVM metadata of this lake`, or at the statement with a DuckDB conflict, for example when both refresh the same view. Run it again, starting with the refresh. It then waits for the others, unless the lake is the default database (`USE`), where DuckDB looks up the `PRAGMA` first. |
| Writers outside this DuckDB process (e.g. other DuckLake clients) | Not blocked by OpenIVM. A change committed before a refresh starts is applied by it; one committed while it runs is applied by it or by the next refresh, never lost or applied twice (see [below](#ducklake-sources-changing-during-a-refresh)). |
| Refresh with metadata in another database (`openivm_metadata_catalog`) | Committed in three autocommit steps; a crash between them makes the next refresh a full recompute. Rejected inside explicit transactions. See [metadata placement](internals/metadata-placement.md). |
| Two processes refreshing one view through shared PostgreSQL metadata | Serialized by a refresh lease; the second fails with `locked by another OpenIVM client` and can retry. |
| CREATE, REPLACE or DROP racing another client through PostgreSQL metadata | Uses the same leases as refresh. Conflicting operations fail promptly and can be retried. Cascades acquire leases for affected views before changing them; failed CREATE cleanup checks ownership before deleting objects. |

A table is *tracked* when at least one materialized view reads from it.

## Known issues

- **Concurrent queries can use a different optimizer plan during a refresh.** Refresh planning temporarily disables
  some optimizers at database scope. Avoid changing `disabled_optimizers` while a refresh or compilation is running
  ([#89](https://github.com/openivm/openivm/issues/89)).
- **A long transaction blocks other tracked writes and refreshes.** See [the mutation gate](#one-gate-per-database)
  for how to interrupt a wait ([#90](https://github.com/openivm/openivm/issues/90)).

## One gate per database

OpenIVM serializes every change to its own state through one lock per database: delta capture on tracked tables,
refreshes, materialized view creation and drops, and `ALTER TABLE` on tracked tables. Ordinary reads never wait.

Two consequences matter in practice:

- **Tracked writers serialize with each other**, not only with refreshes. Two sessions inserting into two different
  tracked tables take turns. For write-heavy workloads, batch changes into fewer, larger transactions.
- **An open transaction can hold the gate indefinitely.** An explicit transaction holds the gate from its first
  write to a tracked table, refresh, `DROP` or change of a view until commit or rollback, even if that
  statement fails. The wait honors query cancellation and DuckDB's `max_execution_time` setting. Release
  the holder by committing or rolling back its transaction.

Keep transactions that touch tracked tables short, and commit before doing slow work in the same session.

## DuckLake sources changing during a refresh

The gate cannot stop other processes (or other DuckLake clients) from committing to a DuckLake source while a
refresh reads it. Before compiling, a refresh of a view with DuckLake sources records the current snapshot of every
attached DuckLake catalog. Its
reads all happen at that snapshot or later, so once it has run it checks whether any of the view's source tables
changed after the recorded snapshot. The refresh's own writes to its backing, delta and auxiliary tables are not
sources and do not count.

- **No source changed:** every read saw the recorded snapshot. The view's watermark becomes the snapshot up to which
  the check ran, which has the same source state. A change committed after the check has a higher snapshot id and is
  applied by the next refresh, including one that lands between a transactional data commit and the watermark write.
- **A source changed:** OpenIVM rolls back the data transaction if it detects the change before the data commit.
  For a standalone DuckLake view, it also checks after the commit before advancing the watermarks. OpenIVM retries
  immediately. If the interruption marker stays set, the retry recomputes the view.

After three attempts that each saw a source change, the refresh fails with `changed while refreshing`. Nothing is
lost: the view keeps its last stored watermark, or stays marked for a full recompute by the next refresh.

## Scheduled refresh needs a running process

`REFRESH EVERY` is served by a background thread inside the process that has the database open with OpenIVM loaded.
Nothing refreshes while no such process is running: changes accumulate as deltas and are applied the next time a
refresh runs, manually or by the daemon of a process that opens the database again.

DuckDB allows one read-write process per database file, so this is also the only place the daemon can run. For
scheduled refresh, keep one long-lived process (a service, or a job runner that holds the connection) with the
database open. While it holds the file, other processes can't open it at all, not even with `-readonly`.

Each database that loads OpenIVM has its own refresh daemon, so a process can keep several databases open and
all of them get their scheduled refreshes. Closing a database stops its daemon. If the database is closed during a
scheduling cycle, the refreshes of that cycle finish first, provided the process keeps running: the daemon then
closes the database, and the file stays open until it does. Nothing waits for the daemon at process exit. If the
process exits during a cycle, it can crash and the unfinished refresh is lost; its deltas stay pending, and the
next refresh, manual or scheduled, applies them. To exit cleanly, set `openivm_disable_daemon` so no new
cycle starts, then wait until `PRAGMA refresh_status` reports `idle`.

The daemon reads settings through its own connection, so use `SET GLOBAL` for settings it should see. See
[automatic refresh](refresh/automatic-refresh.md).

## Batching statements

DuckDB executes statements in a multi-statement client call in order. A native
refresh that runs in the caller's transaction sees earlier DDL and DML in that
call, including uncommitted changes. Cross-system refreshes that run on helper
connections, including DuckLake targets with implicit control metadata, read
committed changes. Commit source writes before refreshing those views.

`PRAGMA refresh_status`, `refresh_cost`, `refresh_history`, `openivm_files` and
`openivm_compile_with_facts` read the registry in the caller's transaction, so they
know a view that the transaction created and no longer know one that it dropped.
`PRAGMA refresh_cost` still counts committed rows: a pragma cannot run a query in
its caller's transaction. A refresh counts the rows its own transaction sees.

## Side effects of loading OpenIVM

OpenIVM respects the caller's `preserve_insertion_order` setting and DuckDB's database default. Internal helper
connections use unordered execution for materialization and refresh without changing the caller's setting.

## Refresh hooks run arbitrary SQL

A row in `openivm_refresh_hooks` makes the matching refresh execute its `hook_sql` as part of the refresh. Treat
write access to that table like write access to a stored procedure: anyone who can insert there can make a refresh
run SQL with the refreshing session's privileges. Hooks can read attached databases and write
the view's database and temporary tables. External effects can survive a rollback. A refresh
that needs independent database commits refuses selected hooks before it starts.

## Upgrading OpenIVM

- Check [hook destinations and pending deliveries](refresh_hooks.md#migrating-existing-hooks).
  Cross-database hook writes now fail the refresh.
- OpenIVM must run with the DuckDB version it was built for; see
  [databases created by other DuckDB versions](build/building.md#databases-created-by-other-duckdb-versions) for file
  compatibility.
- On first use, a newer OpenIVM adds any metadata columns it needs to the existing `openivm_*` tables; existing rows
  are kept.
- Compiled view definitions are not migrated. If a view misbehaves after an upgrade, or you move a chain of views to a
  version with a different internal representation, recreate it from its original SQL (`view_sql_name` and
  `sql_string` in `openivm_views`). See [chained views](refresh/pipelines.md).
- Keep a copy of the database file before upgrading until refreshes have been verified.

## Troubleshooting

| Symptom | What to check |
|---|---|
| Refresh, DML on a tracked table or the daemon hangs | Another session holds the gate: look for an open transaction that wrote to a tracked table, and commit or roll it back. |
| `Warning: recovering '<view>' from interrupted refresh via full recompute` | A previous refresh stopped mid-way; the full recompute restores the view. See [crash safety](refresh/automatic-refresh.md#crash-safety). |
| `cannot run inside an explicit transaction` | The view's metadata is in another database; run the statement in autocommit mode. |
| `OpenIVM metadata catalog '<name>' ... is not attached` or `... which is not attached` | Attach the metadata catalog under the recorded name. Base-table changes are still captured meanwhile. |
| `locked by another OpenIVM client` | Another process holds the view's refresh lease; retry. A crashed client's lease expires after `openivm_metadata_lease_seconds`. |
| `DuckLake source table '<table>' changed while refreshing '<view>' in each of 3 attempts` | Another client kept committing to a source during every attempt. No change was lost; refresh again once the writes pause. See [DuckLake sources changing during a refresh](#ducklake-sources-changing-during-a-refresh). |
| `OpenIVM refresh committed; external delta cleanup deferred` | Consumed deltas in another attached database couldn't be deleted after commit. The view is correct; the rows are retried on a later refresh. |
| `... does not exist in IVM metadata` right after `CREATE` | Check that creation succeeded and that the refresh uses the view's catalog and schema. |
| A scheduled view stopped updating | Check that a process with the database open is still running, then `PRAGMA refresh_status('<view>')` for the effective interval and last refresh. After `Warning: OpenIVM could not complete a scheduled refresh cycle`, no view is refreshed until its cause is gone, such as a metadata catalog that is not attached. |
| A refresh is slower than recomputing | `PRAGMA refresh_cost('<view>')` compares the estimates; `SET openivm_profile_refresh = true` records per-step timings in `openivm_refresh_profile`. |
| Unsure what a refresh runs | `SET openivm_files_path = '<dir>'` writes the compiled SQL; see [inspect the generated SQL](build/building.md#inspect-the-generated-sql). |

For build and installation problems, see [building: troubleshooting](build/building.md#troubleshooting).
