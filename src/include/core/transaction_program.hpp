#ifndef OPENIVM_TRANSACTION_PROGRAM_HPP
#define OPENIVM_TRANSACTION_PROGRAM_HPP

#include "duckdb.hpp"
#include "duckdb/main/prepared_statement_data.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/planner/planner.hpp"

#include <chrono>
#include <functional>

namespace duckdb {

class Binder;
class SQLStatement;

// Consecutive statements of a program that run under the same settings.
struct ProgramStep {
	string sql;
	// Generated statements that are already parsed. They run instead of `sql`: parsing a large refresh statement again
	// costs about as much as planning it.
	vector<shared_ptr<SQLStatement>> statements;
	// Hook SQL parses and binds like a statement of the session. Generated SQL uses the built-in grammar only.
	bool user_sql = false;
	// Session settings pinned while the step runs; NULL keeps the session's own.
	Value collation;
	Value time_zone;
	Value search_path;
	// Comma-separated optimizers disabled while the step is planned and runs.
	string disabled_optimizers;
	// Rephrases an error of the step for the user; its type stays.
	std::function<string(const string &error)> describe_error;
	// Called when the step failed, before the transaction rolls back. Returns text to append to the error.
	std::function<string(ClientContext &context)> failed;
	// Called after each statement of generated SQL with its text and the time it started.
	std::function<void(const string &sql, std::chrono::steady_clock::time_point start)> statement_finished;
	// When a statement of the step returns a single boolean column named flag_column, flag records whether any of its
	// rows is true. A later step can decide on it in `expand`.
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

// One operator that compiles and runs a program inside the caller's transaction and returns a single `true`. Each
// statement is bound after the previous one finished, so it sees that statement's writes and catalog changes. It is
// planned and executed on the active executor: no second connection, no second transaction. A failing
// statement ends that transaction once an earlier one wrote.
unique_ptr<LogicalOperator> BindTransactionProgram(Binder &binder, TableIndex table_index, ProgramCompiler compile);

// A statement bound and optimized as a program runs it. For one of the user, LakeTransaction knows what it writes.
struct PlannedStatement {
	PlannedStatement(ClientContext &context, unique_ptr<SQLStatement> statement, bool user_sql);

	Planner planner;
	unique_ptr<LogicalOperator> plan;

private:
	PreparedStatementData parameters;
};

// Throws for a statement of a hook that starts or ends a transaction: the hook runs in one of the refresh.
void RejectTransactionControl(const SQLStatement &statement);

// Whether the running statement is a transaction of its own that has written nothing yet: autocommit, and not a step of
// a running program. Only then may work commit apart from it on another connection, and is the committed state the
// state the statement sees.
bool OwnsTransaction(ClientContext &context);

// Whether the context is running a program, so that compiling a step can read with QueryTransactionProgram.
bool RunsTransactionProgram(ClientContext &context);

// Runs a query between two statements of the running program and returns its rows. It sees everything the transaction
// sees, uncommitted rows included. An error ends the program: the executor they share cannot continue after one.
shared_ptr<ColumnDataCollection> QueryTransactionProgram(ClientContext &context, const string &sql);

// Runs a query of the compiler of a refresh over data: in the transaction of the running program when there is one,
// else on `con`, where an error returns null. Another connection does not see what the transaction, or an earlier view
// of the same cascade, changed.
shared_ptr<ColumnDataCollection> QueryRefreshTransaction(ClientContext &context, Connection &con, const string &sql);

// Whether such a query returns no row. An error is no proof.
bool QueryFindsNoRow(ClientContext &context, Connection &con, const string &sql);

} // namespace duckdb

#endif // OPENIVM_TRANSACTION_PROGRAM_HPP
