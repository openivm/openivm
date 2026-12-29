# Automatic Refresh

OpenIVM can automatically refresh materialized views on a schedule using `REFRESH EVERY`. A background daemon thread checks for due views every 30 seconds (`openivm_daemon_wake_seconds`) and refreshes them using the same `PRAGMA refresh()` pipeline.

## Syntax

```sql
-- Refresh every 5 minutes
CREATE MATERIALIZED VIEW mv REFRESH EVERY '5 minutes' AS
    SELECT region, SUM(amount) AS total, COUNT(*) AS cnt
    FROM sales GROUP BY region;

-- No automatic refresh (default — manual PRAGMA refresh() only)
CREATE MATERIALIZED VIEW mv AS
    SELECT region, SUM(amount) AS total, COUNT(*) AS cnt
    FROM sales GROUP BY region;
```

Supported intervals: `N minutes` (also `minute`, `min`), `N hours` (`hour`), `N days` (`day`), with `N` a positive integer. Minimum is 1 minute, maximum 36500 days (100 years). An unqualified name in `ALTER MATERIALIZED VIEW` follows `search_path`, like `SELECT` and `DROP`.

Change or remove the schedule of an existing view with `ALTER MATERIALIZED VIEW`:

```sql
ALTER MATERIALIZED VIEW mv SET REFRESH EVERY '1 hour';
ALTER MATERIALIZED VIEW mv SET REFRESH MANUAL;  -- clears refresh_interval
```

Manual `PRAGMA refresh('mv')` also works on scheduled views. For a local test, use
`REFRESH EVERY '1 minute'` and `SET GLOBAL openivm_daemon_wake_seconds = 1`. The setting makes the
daemon check once a second. The view becomes due on its one-minute schedule. Commit a source change,
keep the database open, then use `PRAGMA refresh_status('mv')` to see when the refresh has run.

## How it works

Scheduled refresh needs a live DuckDB process with the database open and OpenIVM loaded. The
schedule is stored in the database, and the next process that opens it with OpenIVM can refresh
pending changes. See [running scheduled refresh](../concurrency.md#scheduled-refresh-needs-a-running-process).

Each database that loads OpenIVM gets its own refresh daemon, a background `std::thread` started at extension load and owned by that database. Several databases in one process each keep their own schedule. Closing a database stops its daemon; if a scheduling cycle is running at that moment, its refreshes finish first (as long as the process keeps running) and the daemon then closes the database. Nothing waits for a daemon at process exit: exiting during a cycle can crash the process, and the unfinished refresh's deltas stay pending for the next refresh. The daemon:

1. Wakes every `openivm_daemon_wake_seconds` seconds (default 30)
2. Queries `openivm_views` in every attached, writable catalog that has OpenIVM metadata for views with `refresh_interval IS NOT NULL`
3. For each view where `now() - MIN(last_update)` over its sources is at least the (possibly backed-off) interval, or that has no source watermark, and the daemon has not refreshed it within that interval: calls `PRAGMA refresh_options('<catalog>', '<schema>', '<view>')`
4. Waits for any active OpenIVM mutation, then refreshes the due view

Views refreshed through a cascade earlier in the same cycle are not refreshed again. A failed refresh prints a warning and is retried on the next cycle.

Scheduled [hooks](../refresh_hooks.md) run in the daemon's refresh transaction. They can write
the view's own database and temporary tables on that connection. A cross-database write or a hook
on a selected view in a staged refresh fails the request. Correct the registration before retrying.
The daemon has no access to the scheduling user's prepared statements or temporary tables.

The daemon reads settings through its own connection, so it sees global values only. Use `SET GLOBAL` for settings that should affect scheduled refreshes, for example `SET GLOBAL openivm_cascade_refresh = 'both'`.

`PRAGMA refresh_start_daemon` stops the caller's database's daemon if it runs, starts a new one for that database, and wakes it immediately. Daemons of other databases are not affected. A daemon started this way runs even when `openivm_disable_daemon` is set. It returns `started = true` and cannot run inside a transaction.

## Checking refresh status

```sql
PRAGMA refresh_status('mv');
```

Returns a single row:

| Column | Type | Description |
|---|---|---|
| `view_name` | VARCHAR | Name of the materialized view |
| `refresh_interval` | BIGINT | Configured interval in seconds (NULL if manual) |
| `last_refresh` | TIMESTAMP | Earliest source watermark, `MIN(last_update)` in `openivm_delta_tables` |
| `next_refresh` | TIMESTAMP | Estimated next refresh: the effective interval after `last_refresh`, or after the daemon's last refresh of the view when that refresh found no changes and left `last_refresh` unchanged |
| `status` | VARCHAR | `idle`, `refreshing` while the daemon runs this view, or `failed` after a scheduled attempt fails |
| `effective_interval` | BIGINT | Current interval after backoff (same as configured if no backoff) |
| `refresh_strategy` | VARCHAR | Stored refresh type, such as `aggregate_group`, `window_partition`, or `full_refresh` |
| `last_error` | VARCHAR | Most recent scheduled refresh error for this view, or NULL |

The daemon keeps errors in memory. An error is visible during retries and clears after a successful
scheduled refresh, a later refresh that advances the view's watermark, or a daemon restart.

## Adaptive backoff

When a refresh takes longer than its interval (e.g., a 3-minute refresh on a 1-minute interval), the daemon doubles the effective interval to avoid running continuously. Doubling stops at 24 hours (a configured interval above that is never shortened), and the backoff resets when a refresh completes within the interval.

```
Warning: refresh of 'mv_sales' took 185s (interval: 60s).
Increasing effective interval to 120s. Set openivm_adaptive_backoff = false to disable.
```

The comparison uses the configured interval: a refresh slower than `refresh_interval` doubles the effective interval again, and a refresh that finishes within it clears the backoff.

Backoff is runtime-only — the configured `refresh_interval` in metadata is never modified. Restarting the database or the daemon resets all backoffs. The daemon reads this setting on each wake-up and clears existing backoffs when it is off; disable with:

```sql
SET GLOBAL openivm_adaptive_backoff = false;
```

## Crash safety

If the process crashes mid-refresh (after the MERGE updates the MV but before `last_update` is advanced), the same deltas could be double-applied on restart. OpenIVM detects this via a `refresh_in_progress` flag in `openivm_views`:

- Set to `true` before the IVM query starts
- Cleared after `last_update` is set
- If still `true` on the next refresh → automatic full recompute to recover

```
Warning: recovering 'mv_sales' from interrupted refresh via full recompute.
```

This adds two small UPDATE statements per refresh cycle (one before, one after the critical section). The flag is never visible to users during normal operation. Native refreshes write the flag, MV changes, and `last_update` in one transaction, so the recovery path matters mainly for MVs whose metadata is in another database, where data and metadata commit separately.

## Concurrency

Automatic refresh uses the same database-wide mutation gate as manual `PRAGMA refresh()`:

- **Reads during refresh** see the previous or the new committed result of each native or DuckLake view.
  Metadata in another database commits separately. See [concurrency and operations](../concurrency.md).
- **Concurrent refreshes**: serialized by the mutation gate. The daemon and manual refreshes wait for the active mutation to finish.
- **Tracked DML during refresh**: serialized by the same gate, preventing delta writes from racing with refresh bookkeeping.

## Configuration

| Setting | Type | Default | Description |
|---|---|---|---|
| `openivm_disable_daemon` | BOOLEAN | `false` | Database-wide. Set at extension load, no daemon is started; set later, the daemon skips its cycles until it is cleared. Does not affect a daemon started by `PRAGMA refresh_start_daemon` |
| `openivm_daemon_wake_seconds` | BIGINT | `30` | Database-wide; seconds between the daemon's checks for due views (1 to 86400). Takes effect immediately |
| `openivm_profile_refresh` | BOOLEAN | `false` | Record per-step refresh timings in `openivm_refresh_profile` |
| `openivm_profile_retention_days` | BIGINT | `31` | Delete profile rows older than this many days when profiling writes new rows |

The refresh interval itself is per-view, set at creation time via `REFRESH EVERY` or later via `ALTER MATERIALIZED VIEW ... SET REFRESH`.

## Metadata

The `refresh_interval` and `refresh_in_progress` columns are stored in `openivm_views`:

```sql
SELECT view_sql_name, refresh_interval, refresh_in_progress
FROM openivm_views
WHERE refresh_interval IS NOT NULL;
```

| view_sql_name | refresh_interval | refresh_in_progress |
|---|---|---|
| mv_sales | 300 | false |
| mv_orders | 60 | false |

`view_name` in `openivm_views` is the MV's internal key (`__openivm_mv_...`); `view_sql_name` is the name used in SQL.
