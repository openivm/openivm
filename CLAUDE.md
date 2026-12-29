# OpenIVM

Ask the user before an operation that could lose work. Ask for direction after two or three unsuccessful attempts to fix the same problem or when the intended behavior needs a decision.

## Transactional refresh invariants

When changing refresh, hooks, lifecycle SQL or metadata, preserve these rules. See
[execution semantics](docs/refresh_hooks.md#execution-semantics) and [transaction ownership](docs/internals/concurrency.md#snapshot-isolation).

- **Choose the commit boundary once.** Under the mutation gate, use the selected views and their metadata locations. Reads from other databases and hook SQL never justify staging. A single destination commits or rolls back the entire selection with the caller, including hooks and metadata.
- **Keep staged work hook-free.** Only top-level autocommit can stage independent commits. Reject any selected nonempty hook or pending delivery across all locations before the first upgrade or write, even with preflight off. Preserve dependency order and separate-metadata recovery.
- **Decide eligibility when each view runs.** Read the caller's current state. Fail on unreadable registries. Never preview hooks, bind skipped hooks or copy prepared plans to helpers. Clear existing pending delivery only with a successful local after-hook.
- **Enforce ownership before effects.** All hook modes may read other databases but may write only the view's database and temporary tables. Check resolved targets even for the first write, during binding and in nested programs. Reject transaction control and checkpoints before execution.
- **A failed program cannot leave committable writes.** Share write tracking across nested programs and the enclosing statement. Test a late failure followed by `COMMIT` and inspect durable state after reopening.
- **Keep DuckLake metadata in its transaction.** Retain bind-time writes even if the plan disappears. On each commit attempt scan transaction-local `ducklake_snapshot_changes` rows. Never parse DuckLake's internal SQL or replay hooks on a commit retry.
