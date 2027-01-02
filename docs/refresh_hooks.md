# OpenIVM Refresh Hooks

Refresh hooks allow extensions and users to register custom SQL that runs on materialized view refresh. This enables post-processing, notifications, cache invalidation, or completely replacing the IVM refresh with custom logic.

## Hook Table

Hooks are stored in the `openivm_refresh_hooks` system table:

```sql
CREATE TABLE openivm_refresh_hooks(
    view_name VARCHAR PRIMARY KEY,           -- internal MV key (openivm_views.view_name)
    hook_sql  VARCHAR NOT NULL,              -- SQL to execute
    mode      VARCHAR NOT NULL DEFAULT 'after' -- 'before', 'after', or 'replace'
);
```

The table is created with the first materialized view. `view_name` is the MV's internal
storage key, not its SQL name: `openivm_views.view_name` holds keys such as
`__openivm_mv_<hex catalog>_<hex schema>_<hex name>_`, and the SQL name is stored in
`openivm_views.view_sql_name`. Look the key up when registering a hook:

```sql
SELECT view_name FROM openivm_views WHERE view_sql_name = 'my_view';
```

The examples below register hooks by selecting the key this way. A hook row whose
`view_name` is the plain SQL name does not match any MV and is never run.

## Modes

| Mode | Behavior |
|------|----------|
| `before` | Execute `hook_sql` BEFORE the view's IVM refresh runs |
| `after` | Execute `hook_sql` AFTER the view's IVM refresh completes |
| `replace` | Execute `hook_sql` INSTEAD of the view's IVM refresh — IVM is skipped |

## Execution semantics

- **Empty deltas:** with `openivm_skip_empty_deltas = true` (the default), a hook-bearing
  view whose source deltas are all empty is skipped entirely — its hook does not run.
  Cascade traversal continues to dependent views.
  One exception: when a transaction both changes a lake table and refreshes a view over it, the next
  refresh recomputes that view and runs its hook, even without further changes. Within one refresh or
  transaction, a view over a lake is also refreshed, with its hook, after an earlier hook or statement
  that wrote to that lake. Functions of DuckLake that write, such as `ducklake_add_data_files`, count too.
  Read-only queries and dry runs do not count. An import that is only prepared, explained or
  removed by the optimizer does not write. One exception is `ducklake_flush_inlined_data`.
  DuckLake can flush deletions while binding the function, so OpenIVM counts it as a write
  even under `PREPARE`, `EXPLAIN`, `WHERE false` or `LIMIT 0`.
- **Atomic refresh.** In autocommit and inside `BEGIN`, a hook runs in the same transaction as
  the selected views. A late error rolls back the transactional writes of the entire cascade or
  pipeline. A hook cannot start or end a transaction, including through `EXPLAIN ANALYZE`
  or a nested program. Run checkpoints outside hooks. DuckLake can perform checkpoint
  maintenance on another connection. For the same reason a hook cannot call
  `ducklake_commit` or the table function `json_execute_serialized_sql`. Materialized view
  definitions also reject this table function, even for a read-only query. It opens another
  connection while binding and can already cause writes there. In a hook the `PRAGMA` with
  that name runs in the refresh transaction and can be used. An unreadable hook table, a view
  in its place or an invalid mode on a selected view fails the refresh.
- **Write destinations.** All three modes may read attached databases and write temporary
  tables or the view's own database. An attempted persistent write to another database fails
  the refresh, even if a `replace` hook would be the only writer. A DuckLake function such as
  `ducklake_add_data_files` counts as a write to its lake. A conditional call that remains in
  the plan can be refused even if it would ultimately process no rows.
- **Cascades and pipelines.** For a single destination, OpenIVM checks each view when its turn
  comes. A skipped view's hook SQL is never bound. An earlier hook can change a later input.
  If the selected views or their metadata require separate commits, OpenIVM rejects the whole
  request before refreshing any view when a selected view has a nonempty hook. This includes
  local hooks and views that might otherwise skip. Hooks outside the selection have no effect.
  This check also applies with `openivm_pipeline_preflight = false`.
- **Session.** Each statement binds in the refreshing session after earlier statements finish.
  It can use that session's variables, temporary tables and prepared statements. DuckDB applies
  its usual rules for rebinding prepared statements. In autocommit, the hook's changes to session
  settings and variables end with the hook. Inside an explicit transaction they affect the
  caller's session. Session state such as prepared names can survive an error. Transactional
  writes to temporary tables roll back with the refresh.
- **Collation:** a view's own statements run under the `default_collation` it was created with
  (see [limitations](limitations.md#other-limitations)). Hooks are user SQL and always run under
  the refreshing session's collation, in every mode, in autocommit and inside explicit
  transactions. A hook that changes the session's collation (`SET SESSION default_collation`)
  does not change how any view in the refresh is maintained.
- **TimeZone:** the same holds for `TimeZone`: a view's statements run under the `TimeZone` it was
  created with (and the Gregorian `Calendar`; a view created under another calendar records no
  zone), and hooks run under the refreshing session's `TimeZone` and `Calendar`.

## Migrating existing hooks

Earlier releases could commit a hook and its view separately. Check existing registrations
before upgrading, including scheduled views.

- For an external audit sink, write a unique event ID and the required payload to a table in
  the view's database. Have a separate consumer deliver committed rows and deduplicate by ID
  on retry. Capture the values in the hook if they must describe that refresh.
- For a cascade across databases, use `SET openivm_cascade_refresh = 'off'` and refresh the
  databases separately in dependency order. Each request commits independently. If the view's
  own metadata is stored separately, co-locate it where supported or move the hook out of
  refresh. Metadata stored inside the view's DuckLake already commits with that lake.
- If `openivm_views.pending_after_hook` is true, first reconcile the previous delivery with the
  destination. It may already have succeeded. Restore an idempotent local `after` hook and
  refresh in a single database. If delivery is already complete, a temporary `SELECT 1` after-hook
  can acknowledge it on refresh. Check for new source changes first so that a no-op does not
  omit an event for new data. The refresh runs the hook even without new deltas and clears the
  flag in the same commit. A missing hook, different mode, external write or failed refresh
  leaves the flag set. New refreshes never set this flag.
  A view whose metadata is in another database cannot run a hook, so there is no such refresh.
  Reconcile the delivery, remove the hook and clear the flag in that metadata:
  `UPDATE <metadata>.openivm_views SET pending_after_hook = false WHERE view_sql_name = '<view>'`.

## Examples

### After-hook: Log every refresh
```sql
CREATE TABLE refresh_log(view_name VARCHAR, refreshed_at TIMESTAMP);

INSERT INTO openivm_refresh_hooks
SELECT view_name,
       'INSERT INTO refresh_log VALUES(''my_view'', now()::TIMESTAMP)',
       'after'
FROM openivm_views WHERE view_sql_name = 'my_view';
```

### Replace-hook: Custom flush logic (SIDRA)
```sql
-- Register SIDRA's flush as the refresh action for a centralized MV
INSERT INTO openivm_refresh_hooks
SELECT view_name, 'PRAGMA flush(''daily_steps'', ''duckdb'')', 'replace'
FROM openivm_views WHERE view_sql_name = 'daily_steps';
```

Like any hook, the flush can write only to the database of the view.

### Before-hook: Validate data before refresh
```sql
INSERT INTO openivm_refresh_hooks
SELECT view_name,
       'SELECT CASE WHEN COUNT(*) = 0 THEN error(''No delta data'') END FROM openivm_delta_my_table',
       'before'
FROM openivm_views WHERE view_sql_name = 'my_view';
```

### Building custom hooks from the compiled refresh SQL

Set `openivm_files_path` to an existing writable directory to have OpenIVM write the
refresh program it executes to `openivm_upsert_queries_<view key>.sql` in that directory.
`PRAGMA openivm_files('my_view')` lists the paths. Copy the SQL, modify it, and register
it as a hook:

```sql
-- Step 1: Write the compiled refresh SQL to a file (the refresh still executes)
SET openivm_files_path = '/tmp/openivm';
PRAGMA refresh('my_view');
PRAGMA openivm_files('my_view');

-- Step 2: Copy the SQL, modify as needed, register as hook
INSERT INTO openivm_refresh_hooks
SELECT view_name, '<paste modified SQL here>', 'replace'
FROM openivm_views WHERE view_sql_name = 'my_view';
```

## Removing a Hook

```sql
DELETE FROM openivm_refresh_hooks
WHERE view_name = (SELECT view_name FROM openivm_views WHERE view_sql_name = 'my_view');
```

Resolve any [pending delivery](#migrating-existing-hooks) before removing the hook. After removal, `PRAGMA refresh()` reverts to default IVM behavior. Dropping the MV also
removes its hook.

## Interaction with Refresh Daemon

Hooks are respected by:
- **Manual refresh**: `PRAGMA refresh('view_name')`
- **Pipelines**: every node selected by `PRAGMA refresh_pipeline(...)`
- **Automatic refresh**: OpenIVM's background daemon (when `REFRESH EVERY` is configured)

The daemon applies the same rules using its own connection. It cannot access another session's temporary tables, variables or prepared statements.

Views refreshed through `openivm_cascade_refresh` (ancestors or descendants) run their
hooks too, in autocommit and inside explicit transactions.

## Use Cases

Rollback covers database writes made through the refresh transaction. Use extension
functions that read without side effects or register their writes with that transaction.
OpenIVM guards the DuckLake and JSON operations listed above. It cannot inspect private
connections inside arbitrary third-party functions. Files, network calls, sequence
allocations and external effects such as a SIDRA flush can survive a failed refresh.
Use a separate delivery process when these effects must follow a successful commit.

- **SIDRA**: Register `PRAGMA flush()` as a replace-hook for centralized MVs
- **Audit logging**: Insert into a log table after each refresh
- **Cache invalidation**: Clear downstream caches when a view refreshes
- **Data export**: `COPY ... TO 's3://...'` after refresh
- **Alerting**: Check conditions and trigger notifications
- **Custom IVM**: Replace the default IVM with custom delta logic
