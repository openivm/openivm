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
  Queries that only read, calls with `dry_run => true`, calls that DuckDB's optimizer removes from the plan (as
  under `WHERE false` or `LIMIT 0`), and statements that are only prepared or explained, do not.
- **Cascades:** every view a refresh reaches through `openivm_cascade_refresh` (ancestors and
  descendants) runs its own hook exactly as if it had been refreshed by name, including the
  empty-delta skip above.
- **Errors:** a failing hook fails the refresh with an error, in `PRAGMA refresh`,
  `PRAGMA refresh_pipeline`, and for cascaded views. The whole refresh rolls back: every view of
  the cascade and everything its hooks wrote. Only a staged refresh (see below) commits view by
  view, so views it refreshed before the error stay refreshed.
  The same holds for a hook whose mode is not one of the three above, and for a hook table that
  exists but cannot be read: the refresh fails instead of leaving the hook out.
- **Transactions:** hooks run as steps of the refresh, in its transaction, in autocommit and inside
  `BEGIN ... COMMIT`, and cannot contain `BEGIN`, `COMMIT` or `ROLLBACK`. Each statement binds when
  its turn comes, so it sees what earlier statements did, including tables and materialized views
  they created or dropped. A hook runs in the caller's session: it has the caller's settings,
  variables, search path, temporary tables and prepared statements. In autocommit, a `SET` or
  `SET VARIABLE` in a hook ends with that hook; inside an explicit transaction it changes the
  caller's session. A temporary table or statement that a hook creates or prepares stays in the
  session. If the commit fails, what the hooks wrote to temporary tables is undone too.
  `EXECUTE` writes to the table that the statement was prepared for, also after a `USE`, until DuckDB
  has to bind the statement again, for example after a change of that table's catalog.
  In a hook that commits by itself, `EXECUTE` raises an error if a table created since the `PREPARE`
  hides the original one. Tables named with database and schema are not affected.
- **Hooks that write to another database:** DuckDB cannot write two databases in one transaction.
  A function of DuckLake that writes, such as `ducklake_add_data_files`, counts as a write to its lake.
  If a hook statement binds before the refresh starts and certainly writes to another database than
  the view's, an autocommit refresh is staged: it commits view by view, and such an after-hook runs
  after its view's commit. The hook of a view that the refresh skips does not count. That a view
  will be skipped is only certain when no hook before it can give it changes: such a hook may read,
  write temporary tables and set variables, but not write other tables, create objects or change the
  search path. A call of such a
  function under a filter, a limit or a join may not run, so it does not stage the refresh; DuckDB
  refuses it as described below. Nor does a statement whose target can depend on what an earlier
  statement did to the session, in that hook or in one that runs before it: a table without its
  database after `USE`, `CREATE` or `DROP`, or a value such as `getvariable('target')` after `SET`.
  A statement that names the other database itself always stages the refresh, as in
  `INSERT INTO logs.main.audit` or `CALL ducklake_add_data_files('logs', ...)`. After a `USE`, `CREATE`
  or `DROP`, that name can be a macro, so such a call must also name the function in full, as
  `system.main.ducklake_add_data_files`. Each hook is then
  one transaction of its own on another connection, which continues the caller's session: if it
  fails, nothing it wrote stays. It cannot write to two other databases. Views whose metadata is in
  another database are always staged. OpenIVM records `openivm_views.pending_after_hook` and retries the
  hook on the next refresh until it succeeds, even when no input changes remain. A crash after the
  hook commits but before the flag is cleared can repeat the hook, so use idempotent SQL. If the
  hook no longer writes to another database, the next refresh runs it in its own transaction and
  clears the flag there. In every other case the hook stays in the refresh transaction: inside an
  explicit transaction, and when the write is not certain or only known once an earlier hook
  statement has run, DuckDB refuses the second database and the whole refresh rolls back.
- **Collation:** a view's own statements run under the `default_collation` it was created with
  (see [limitations](limitations.md#other-limitations)). Hooks are user SQL and always run under
  the refreshing session's collation, in every mode, in autocommit and inside explicit
  transactions. A hook that changes the session's collation (`SET SESSION default_collation`)
  does not change how any view in the refresh is maintained.
- **TimeZone:** the same holds for `TimeZone`: a view's statements run under the `TimeZone` it was
  created with (and the Gregorian `Calendar`; a view created under another calendar records no
  zone), and hooks run under the refreshing session's `TimeZone` and `Calendar`.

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

After removal, `PRAGMA refresh()` reverts to default IVM behavior. Dropping the MV also
removes its hook.

## Interaction with Refresh Daemon

Hooks are respected by:
- **Manual refresh**: `PRAGMA refresh('view_name')`
- **Pipelines**: every node selected by `PRAGMA refresh_pipeline(...)`
- **Automatic refresh**: OpenIVM's background daemon (when `REFRESH EVERY` is configured)

The daemon checks for hooks before each scheduled refresh.

Views refreshed through `openivm_cascade_refresh` (ancestors or descendants) run their
hooks too, in autocommit and inside explicit transactions.

## Use Cases

- **SIDRA**: Register `PRAGMA flush()` as a replace-hook for centralized MVs
- **Audit logging**: Insert into a log table after each refresh
- **Cache invalidation**: Clear downstream caches when a view refreshes
- **Data export**: `COPY ... TO 's3://...'` after refresh
- **Alerting**: Check conditions and trigger notifications
- **Custom IVM**: Replace the default IVM with custom delta logic
