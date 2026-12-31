# OpenIVM

Ask the user before an operation that could lose work. Ask for direction after two or three unsuccessful attempts to fix the same problem or when the intended behavior needs a decision.

## Transactional refresh invariants

When changing refresh, hooks, lifecycle SQL or metadata, preserve these rules. See
[execution semantics](docs/refresh_hooks.md#execution-semantics) and [transaction ownership](docs/internals/concurrency.md#snapshot-isolation).

Apply these [five invariants](docs/internals/concurrency.md#transactional-execution-invariants)
when implementing or reviewing any new execution path. Add a regression for the failure path as well as success.

1. **Planning cannot publish work.** A plan may be discarded. Keep source admission in planning, execute schema and dependent-view changes together, and roll back discovery. Test both discarding and executing API handles. Move an existing registry only through `PRAGMA openivm_migrate_metadata`, never as part of CREATE, ALTER or refresh.
2. **Only completed work advances progress.** Record CREATE and refresh after data execution. On statement failure discard its completion records and preserve earlier successful statements. Schedule cleanup only for completed work.
3. **Know the owner before the first effect.** Check binders, nested and cached execution, and every modifying CTE branch. Keep staged lifecycle programs on their dedicated session and never take their SQL from function arguments. Capture every executed source change exactly once. Reject operations that can commit independently before they can run.
4. **Retry only changes this transaction owns.** Validate the original registry versions and exact values, including read dependencies. Apply only the row changes, preserve existing tables and indexes, and abort on conflict. Never replay a hook.
5. **One logical timestamp per view refresh.** Never use `now()` or `CURRENT_TIMESTAMP` to advance refresh progress. DuckDB fixes both at transaction start. A later snapshot can include changes newer than that time, so filtering by it can lose a batch while advancing its checkpoint.
   - After any before-hook and before generating maintenance SQL, call `NextRefreshTimestamp` once per view invocation, even for repeated refreshes in one transaction. Pass the same typed UTC literal to persistent delta writes, `last_refresh_ts` and DuckLake checkpoint updates. Use one logical time for a snapshot-only advance too.
   - Preserve source interval predicates and native source cursors. Inline, temporary and key-only deltas contain only this batch. Never filter them against the previous refresh time.
   - Leave `now()` in user queries and hooks alone. Bind generated timestamps structurally. Exported SQL must obtain its timestamp at execution time. See [clock changes](docs/internals/concurrency.md#clock-changes) and the [two-connection regression](test/sql/transactional_refresh_clock.test).

### Commit and rollback rules

- **Choose the commit boundary once.** Under the mutation gate, use the selected views and their metadata locations. Reads from other databases and hook SQL never justify staging. A single destination commits or rolls back the entire selection with the caller, including hooks and metadata.
- **Keep staged work hook-free.** Only top-level autocommit can stage independent commits. Reject any selected nonempty hook or pending delivery across all locations before the first upgrade or write, even with preflight off. Preserve dependency order and separate-metadata recovery.
- **Decide eligibility when each view runs.** Read the caller's current state. Fail on unreadable registries. Never preview hooks, bind skipped hooks or copy prepared plans to helpers. Clear existing pending delivery only with a successful local after-hook.
- **Enforce ownership before effects.** All hook modes may read other databases but may write only the view's database and temporary tables. Check resolved targets even for the first write, during binding and in nested programs. Reject transaction control and checkpoints before execution. Use plain CREATE TEMP TABLE for scratch work. Never replace or pre-drop a caller’s table.
- **A failed program cannot leave committable writes.** Share write tracking across nested programs and the enclosing statement. Test a late failure followed by `COMMIT` and inspect durable state after reopening.
- **Keep DuckLake metadata in its transaction.** Retain bind-time writes even if the plan disappears. On each commit attempt scan transaction-local `ducklake_snapshot_changes` rows. Never parse DuckLake's internal SQL or replay hooks on a commit retry.
