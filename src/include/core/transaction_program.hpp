#ifndef OPENIVM_TRANSACTION_PROGRAM_HPP
#define OPENIVM_TRANSACTION_PROGRAM_HPP

#include "duckdb.hpp"
#include "duckdb/planner/logical_operator.hpp"

#include <chrono>
#include <functional>

namespace duckdb {

class Binder;
class AttachedDatabase;
struct DatabaseModificationType;

// Consecutive statements of a program that run under the same settings.
struct ProgramStep {
	string sql;
	// Generated statements that are already parsed. They run instead of `sql`: parsing a large refresh statement again
	// costs about as much as planning it.
	vector<shared_ptr<SQLStatement>> statements;
	// Only hooks run user SQL. Their persistent writes must stay in the view's database.
	optional_ptr<AttachedDatabase> hook_owner;
	// Session settings pinned while the step runs; NULL keeps the session's own.
	Value collation;
	Value time_zone;
	Value search_path;
	// Comma-separated optimizers disabled while the step is planned and runs.
	string disabled_optimizers;
	// Rephrases an error of the step for the user, in the context that ran it; its type stays.
	std::function<string(ClientContext &context, const string &error)> describe_error;
	// Called when the step failed, before the transaction rolls back. Returns text to append to the error.
	std::function<string(ClientContext &context)> failed;
	// Called after each statement of generated SQL with its text and the time it started.
	std::function<void(const string &sql, std::chrono::steady_clock::time_point start)> statement_finished;
	// Receives the number of rows affected by a generated statement, when available.
	std::function<void(idx_t, int64_t)> changed_rows;
	// Run the guarded range only if the preceding flag query returned true. Default to running it
	// when there was no flag result. The archive uses the same decision.
	optional_idx guarded_statement;
	idx_t guarded_count = 1;
	string flag_column;
	shared_ptr<bool> flag;
	// When set, builds the steps to run in place of this one once the previous steps finished, so they can depend on
	// what those wrote.
	std::function<vector<ProgramStep>(ClientContext &context)> expand;
};

struct TransactionProgram {
	vector<ProgramStep> steps;
	// Planning already changed state tied to the transaction, so an error ends it even before a statement wrote.
	bool has_side_effects = false;
	// Turns an error into a catalog error with this text; an empty result keeps the original error.
	string (*describe_error)(const string &error) = nullptr;
};

// Builds the program when its operator runs, inside the transaction the program runs in.
using ProgramCompiler = std::function<TransactionProgram(ClientContext &context)>;

// Run program steps in the caller's transaction on its active executor. Bind each statement only after the
// previous one finishes so it sees earlier writes, catalog changes and prepared statements. Nested programs
// inherit the hook's write restriction and share the enclosing statement's failure handling.
unique_ptr<LogicalOperator> BindTransactionProgram(Binder &binder, TableIndex table_index, ProgramCompiler compile);

// The plan that a statement runs: the statement's own, or the one below EXPLAIN ANALYZE.
unique_ptr<LogicalOperator> &ExecutedPlan(unique_ptr<LogicalOperator> &plan);

// Register the resolved destination before the effect, including catalog changes during planning. DuckDB's
// single-writer rule alone would allow a replace-hook to make its first and only write to a different database.
void RegisterProgramWrite(ClientContext &context, AttachedDatabase &database, DatabaseModificationType modifications);

// For a function that writes on a connection of its own, where neither that check nor a rollback reaches.
void RejectIndependentExecution(ClientContext &context, const Identifier &function);

// Only a top-level autocommit statement can delegate independently committed work. A hook can still see the
// autocommit flag while its enclosing program has uncommitted changes. Check this before starting any writes.
bool OwnsTransaction(ClientContext &context);

// Whether the context is running a program, so that compiling a step can read with QueryTransactionProgram.
bool RunsTransactionProgram(ClientContext &context);

// Runs a query between two statements of the running program and returns its rows. It sees everything the transaction
// sees, uncommitted rows included. An error ends the program: the executor they share cannot continue after one.
shared_ptr<ColumnDataCollection> QueryTransactionProgram(ClientContext &context, const string &sql);

// Runs a query on a connection of its own, under the collation and time zone of `context`. It sees what is committed
// and nothing that the transaction of `context` changed, so it is only for a read of committed state, such as the
// history of a lake up to a snapshot, by code that cannot run a statement in that transaction: a binder, a pragma, or
// the compiler of a refresh outside its program. Names in `sql` are fully qualified.
unique_ptr<QueryResult> QueryCommitted(ClientContext &context, const string &sql);

// Runs a query of the compiler of a refresh over data: in the transaction of the running program when there is one,
// else with QueryCommitted, where an error returns null.
shared_ptr<ColumnDataCollection> QueryRefreshTransaction(ClientContext &context, const string &sql);

// Whether such a query returns no row. An error is no proof.
bool QueryFindsNoRow(ClientContext &context, const string &sql);

} // namespace duckdb

#endif // OPENIVM_TRANSACTION_PROGRAM_HPP
