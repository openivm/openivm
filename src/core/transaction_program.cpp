#include "core/transaction_program.hpp"

#include "core/client_stack.hpp"
#include "core/lake_transaction.hpp"
#include "core/metadata_location.hpp"
#include "core/openivm_debug.hpp"
#include "core/parser_ddl.hpp"
#include "core/refresh_locks.hpp"
#include "core/scoped_optimizer_settings.hpp"
#include "core/sql_utils.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/execution/executor.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/operator/set/physical_recursive_cte.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/prepared_statement.hpp"
#include "duckdb/main/prepared_statement_data.hpp"
#include "duckdb/main/valid_checker.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parallel/event.hpp"
#include "duckdb/parallel/meta_pipeline.hpp"
#include "duckdb/parallel/pipeline.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/statement/drop_statement.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/operator/logical_explain.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/planner/statement_preprocessor.hpp"
#include "duckdb/transaction/meta_transaction.hpp"

namespace duckdb {

namespace {

// Each statement has its own discard sink, so even statements returning no rows
// finish before the next one starts. Ordered UNION only orders result rows;
// it does not order the mutation sinks inside its children.
class PhysicalProgramSink : public PhysicalOperator {
public:
	PhysicalProgramSink(PhysicalPlan &physical_plan, shared_ptr<ColumnDataCollection> rows)
	    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, {}, 1), rows(std::move(rows)) {
	}

	bool IsSink() const override {
		return true;
	}

	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override {
		if (rows) {
			lock_guard<mutex> guard(rows_lock);
			rows->Append(chunk);
		}
		return SinkResultType::NEED_MORE_INPUT;
	}

private:
	// Where the statement's rows go; without it they are discarded. Shared, because after an error other tasks can
	// still append while the program unwinds.
	shared_ptr<ColumnDataCollection> rows;
	mutable mutex rows_lock;
};

// The statements are not in the query profiler's initial physical tree. Keep
// their operator metrics inside the enclosing program operator's time, rather
// than flushing unknown operator pointers into DuckDB's fixed profiling tree.
// Retain this scope through cancellation on failure: tasks may still be draining.
class ProgramMetricsScope {
public:
	explicit ProgramMetricsScope(ClientContext &context) : config(ClientConfig::GetConfig(context)) {
		settings.swap(config.tracked_metrics);
	}

	~ProgramMetricsScope() {
		settings.swap(config.tracked_metrics);
	}

private:
	ClientConfig &config;
	vector<string> settings;
};

// In autocommit a hook runs like a session of its own that starts with the caller's settings: what it sets or uses does
// not reach the caller or a later hook. Inside an explicit transaction it is part of the caller's session.
class HookSessionScope {
public:
	explicit HookSessionScope(ClientContext &context) : context(context), config(context.config) {
		auto &current = ClientData::Get(context).catalog_search_path;
		auto copy = make_uniq<CatalogSearchPath>(context, current->GetSetPaths());
		search_path = std::move(current);
		current = std::move(copy);
	}

	~HookSessionScope() {
		context.config = std::move(config);
		ClientData::Get(context).catalog_search_path = std::move(search_path);
	}

private:
	ClientContext &context;
	ClientConfig config;
	unique_ptr<CatalogSearchPath> search_path;
};

struct StatementPipelines {
	PipelineBuildState build_state;
	shared_ptr<MetaPipeline> root;
};

// The executor keeps references to a statement's recursive CTEs until the enclosing query's end tears it down,
// after the pipeline that owns the source state is gone. Like a prepared statement's plan, these plans outlive it.
struct ProgramSourceState;

//! The statement of a running program that a nested program is part of; {nullptr, 0} is the client's own statement.
using ProgramParent = pair<const ProgramSourceState *, idx_t>;

struct ProgramStatementState : public ClientContextState {
	//! The innermost program that is running, for queries made while it compiles a step.
	optional_ptr<ProgramSourceState> running;
	mutex claims_lock;
	vector<ProgramParent> claims;
	//! Shared until StatementEnd. A nested program may succeed before its parent or the enclosing query fails.
	//! Once OpenIVM writes, in a program or while it plans the statement, even a later binder error must prevent
	//! COMMIT from keeping a partial result.
	atomic<bool> wrote {false};
	vector<unique_ptr<PhysicalPlan>> plans;
	//! Replaces the error of the statement: the executor reports the first error a task raised, not the one the
	//! program throws for it.
	ErrorData described_error;

	void StatementEnd(ClientContext &context, optional_ptr<ErrorData> error) override {
		running = nullptr;
		plans.clear();
		claims.clear();
		if (error && error->HasError() && wrote && context.transaction.HasActiveTransaction()) {
			// The enclosing query failed after its program finished. Committing would keep a failed statement's writes.
			ValidChecker::Invalidate(context.ActiveTransaction(), error->Message());
		}
		wrote = false;
		if (error && error->HasError() && described_error.HasError()) {
			*error = described_error;
		}
		described_error = ErrorData();
	}

	//! A statement runs at most one program: a second one, as in a UNION of two refreshes, could run at the same time
	//! on the same transaction.
	void Claim(const ProgramParent &parent) {
		lock_guard<mutex> guard(claims_lock);
		if (std::find(claims.begin(), claims.end(), parent) != claims.end()) {
			throw InvalidInputException("A statement can run only one OpenIVM refresh; use PRAGMA refresh_pipeline to "
			                            "refresh several materialized views together");
		}
		claims.push_back(parent);
	}
};

//! Marks a program as running and returns to the program it is nested in, also after an error.
class RunningProgramScope {
public:
	RunningProgramScope(ProgramStatementState &statement, ProgramSourceState &program)
	    : statement(statement), enclosing(statement.running) {
		statement.running = &program;
	}
	~RunningProgramScope() {
		statement.running = enclosing;
	}

private:
	ProgramStatementState &statement;
	optional_ptr<ProgramSourceState> enclosing;
};

//! Plans a statement of a program as part of a transaction that goes on after it, which is also true in autocommit
//! mode. DuckLake asks: in autocommit mode it commits its metadata transaction before it compacts, and with it the
//! metadata that OpenIVM wrote there.
class WithinTransactionScope {
public:
	explicit WithinTransactionScope(ClientContext &context)
	    : transaction(context.transaction), auto_commit(transaction.IsAutoCommit()) {
		transaction.SetAutoCommit(false);
	}
	~WithinTransactionScope() {
		transaction.SetAutoCommit(auto_commit);
	}

private:
	TransactionContext &transaction;
	const bool auto_commit;
};

constexpr const char *PROGRAM_STATE = "openivm_program_statement";

ProgramStatementState &GetStatementState(ClientContext &context) {
	return *context.registered_state->GetOrCreate<ProgramStatementState>(PROGRAM_STATE);
}

// Check every program statement before scheduling, including generated lifecycle SQL. A top-level statement
// check misses transaction control inside EXPLAIN ANALYZE. GetChildren also visits the plan behind EXECUTE.
// Effects that occur during binding have to be guarded earlier (see LakeTransaction::RecordBindWrite).
void ReadyProgramPipelines(ClientContext &context, const PhysicalOperator &op) {
	if (op.type == PhysicalOperatorType::TRANSACTION) {
		throw InvalidInputException(
		    "A refresh hook cannot start or end a transaction: it runs in the refresh transaction");
	}
	if (op.type == PhysicalOperatorType::TABLE_SCAN) {
		// A DuckLake checkpoint runs maintenance on an independent connection.
		auto &name = op.Cast<PhysicalTableScan>().function.GetName();
		if (name == "checkpoint" || name == "force_checkpoint") {
			throw InvalidInputException("A refresh hook cannot run CHECKPOINT. Run it outside refresh");
		}
		if (name == "ducklake_commit" || name == "json_execute_serialized_sql") {
			RejectIndependentExecution(context, name);
		}
	}
	// As in Executor::InitializeInternal, ready the detached recursive CTE pipelines after Build.
	if (op.type == PhysicalOperatorType::RECURSIVE_CTE) {
		op.Cast<PhysicalRecursiveCTE>().recursive_meta_pipeline->Ready();
	}
	for (auto &child : op.GetChildren()) {
		ReadyProgramPipelines(context, child.get());
	}
}

struct ProgramSourceState : public GlobalSourceState {
	bool finished = false;
	// Inherited by nested refresh and lifecycle programs, including their generated statements.
	optional_ptr<AttachedDatabase> hook_owner;
	vector<unique_ptr<StatementPipelines>> statements;
	unique_ptr<ProgramMetricsScope> metrics;
};

// Bind and optimize only when the program reaches this statement. Keep its parameters alive through execution.
struct PlannedStatement {
	PlannedStatement(ClientContext &context, unique_ptr<SQLStatement> statement, bool user_sql);

	Planner planner;
	unique_ptr<LogicalOperator> plan;

private:
	PreparedStatementData parameters;
};

PlannedStatement::PlannedStatement(ClientContext &context, unique_ptr<SQLStatement> statement, bool user_sql)
    : planner(context), parameters(statement->type) {
	// A view can use $name parameters, which read the session's variables. As for any statement, DuckDB fills them
	// in, and rejects one without a value.
	if (!statement->named_param_map.empty()) {
		const identifier_map_t<BoundParameterData> no_values;
		PreparedStatement::VerifyParameters(no_values, statement->named_param_map, &context);
		parameters.unbound_statement = statement->Copy();
		parameters.properties.parameter_count = statement->named_param_map.size();
	}
	planner.CreatePlan(std::move(statement));
	plan = std::move(planner.plan);
	if (user_sql) {
		LakeTransaction::RecordStatement(context, *plan, planner.properties);
	} else {
		LakeTransaction::RejectWrites(context, *plan);
	}
	if (parameters.unbound_statement) {
		parameters.value_map = planner.value_map;
		parameters.Bind(context, {});
	}
	if (plan->RequireOptimizer()) {
		Optimizer optimizer(*planner.binder, context);
		plan = optimizer.Optimize(std::move(plan));
	}
	if (user_sql) {
		LakeTransaction::RecordOptimized(context, *plan, planner.properties);
		LakeTransaction::RecordPlanned(context, planner.properties);
	}
}

static void CheckHookDestination(optional_ptr<AttachedDatabase> owner, const AttachedDatabase &database) {
	if (owner && owner.get() != &database && !database.IsTemporary() && !database.IsSystem()) {
		throw InvalidInputException("A refresh hook cannot write to database %s. Write to the view's database %s "
		                            "or a temporary table",
		                            database.GetName(), owner->GetName());
	}
}

class PhysicalTransactionProgram : public PhysicalOperator {
public:
	PhysicalTransactionProgram(PhysicalPlan &physical_plan, ProgramCompiler compile, ProgramParent parent)
	    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, {LogicalType::BOOLEAN}, 1),
	      compile(std::move(compile)), parent(parent) {
	}

	bool IsSource() const override {
		return true;
	}

	unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &context) const override {
		return make_uniq<ProgramSourceState>();
	}

	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override {
		auto &state = input.global_state.Cast<ProgramSourceState>();
		if (state.finished) {
			return SourceResultType::FINISHED;
		}
		// Any worker thread can run this source, and the program binds generated SQL as deep as the view's.
		RunWithClientStack([&]() { RunProgram(context.client, state); });
		chunk.data[0].SetValue(0, Value::BOOLEAN(true));
		chunk.SetCardinalityUnsafe(1);
		state.finished = true;
		return SourceResultType::FINISHED;
	}

	vector<const_reference<PhysicalOperator>> GetSources() const override {
		return {*this};
	}

private:
	void RunProgram(ClientContext &client, ProgramSourceState &state) const {
		auto &statement = GetStatementState(client);
		statement.Claim(parent);
		LakeTransaction::DeclareWrites(client);
		// A compile error leaves nothing half done, so it follows DuckDB's own rule for whether the transaction
		// survives.
		auto program = compile(client);
		if (statement.running) {
			state.hook_owner = statement.running->hook_owner;
		} else {
			state.metrics = make_uniq<ProgramMetricsScope>(client);
		}
		RunningProgramScope running(statement, state);
		try {
			RunSteps(client, state, program.steps);
		} catch (std::exception &ex) {
			auto &described = GetStatementState(client).described_error;
			auto catalog_error = program.describe_error ? program.describe_error(ex.what()) : string();
			if (!catalog_error.empty()) {
				described = ErrorData(ExceptionType::CATALOG, catalog_error);
			}
			// A binder error leaves a transaction usable under some invalidation policies. Once a statement wrote,
			// committing would keep part of the program, so any error ends the transaction then.
			if (statement.wrote || program.has_side_effects) {
				ValidChecker::Invalidate(client.ActiveTransaction(),
				                         described.HasError() ? described.Message() : string(ex.what()));
			}
			if (described.HasError()) {
				described.Throw();
			}
			throw;
		}
		state.metrics.reset();
	}

	static void RunSteps(ClientContext &client, ProgramSourceState &state, const vector<ProgramStep> &steps) {
		for (auto &step : steps) {
			vector<ProgramStep> expanded;
			try {
				if (step.expand) {
					expanded = step.expand(client);
				} else {
					RunStep(client, state, step);
				}
			} catch (std::exception &ex) {
				ErrorData error(ex);
				// An interrupt or an internal error is not about the step.
				const bool describe = step.describe_error && error.Type() != ExceptionType::INTERRUPT &&
				                      error.Type() != ExceptionType::INTERNAL &&
				                      !Exception::InvalidatesDatabase(error.Type());
				auto message = describe ? step.describe_error(client, error.RawMessage()) : error.RawMessage();
				auto note = step.failed ? step.failed(client) : string();
				if (describe || !note.empty()) {
					GetStatementState(client).described_error = ErrorData(error.Type(), message + note);
				}
				throw;
			}
			// Outside the try block: an error of an expanded step is described by that step.
			RunSteps(client, state, expanded);
		}
	}

	static void RunStep(ClientContext &client, ProgramSourceState &state, const ProgramStep &step) {
		unique_ptr<HookSessionScope> session;
		if (step.hook_owner && client.transaction.IsAutoCommit()) {
			session = make_uniq<HookSessionScope>(client);
		}
		ScopedDisabledOptimizers optimizers(client, step.disabled_optimizers);
		ScopedDefaultCollation collation(client, step.collation);
		ScopedTimeZone time_zone(client, step.time_zone);
		ScopedViewSearchPath search_path(client, step.search_path);
		if (step.hook_owner) {
			auto enclosing = state.hook_owner;
			CheckHookDestination(enclosing, *step.hook_owner);
			state.hook_owner = step.hook_owner;
			Parser parser(client);
			parser.ParseQuery(step.sql);
			for (auto &statement : parser.statements) {
				// A PRAGMA in a hook expands only when its turn comes, like one the session runs.
				auto expanded = StatementPreprocessor(client).ExpandStatement(std::move(statement));
				for (auto &part : expanded.statements) {
					RunStatement(client, state, std::move(part), string(), true);
				}
			}
			// On error the entire program unwinds and RunningProgramScope restores its parent.
			state.hook_owner = enclosing;
			return;
		}
		ScopedOptimizer optimizer(client);
		auto options = SqlUtils::BuiltinParserOptions(client);
		options.extensions = nullptr;
		vector<unique_ptr<SQLStatement>> statements;
		if (step.statements.empty()) {
			Parser parser(options);
			parser.ParseQuery(step.sql);
			statements = std::move(parser.statements);
		}
		for (auto &statement : step.statements) {
			// Planning consumes a statement, and a step can be copied.
			statements.push_back(statement->Copy());
		}
		for (idx_t i = 0; i < statements.size(); i++) {
			if (step.guarded_statement.IsValid() && i >= step.guarded_statement.GetIndex() &&
			    i < step.guarded_statement.GetIndex() + step.guarded_count && !*step.flag) {
				continue;
			}
			auto &statement = statements[i];
			// Internal DROP already has a compiled ownership/cleanup program.
			// Bind only its physical executor, without recursively compiling cleanup.
			if (statement->type == StatementType::DROP_STATEMENT &&
			    HasDropExecutor(statement->Cast<DropStatement>().info->type)) {
				Parser drop_parser(options);
				drop_parser.ParseQuery(BuildDropStatement(*statement->Cast<DropStatement>().info));
				statement = std::move(drop_parser.statements[0]);
			}
			auto sql = step.statement_finished ? statement->ToString() : string();
			auto start = std::chrono::steady_clock::now();
			auto capture = step.guarded_statement.IsValid() && i + 1 == step.guarded_statement.GetIndex();
			auto flags = RunGenerated(client, state, std::move(statement),
			                          capture             ? step.flag_column
			                          : step.changed_rows ? "Count"
			                                              : "");
			if (flags && step.changed_rows && flags->Count() == 1 && flags->Types()[0] == LogicalType::BIGINT) {
				auto count = flags->GetValue(0, 0);
				if (!count.IsNull()) {
					step.changed_rows(i, count.GetValue<int64_t>());
				}
			}
			if (capture && flags) {
				*step.flag = false;
				for (auto &row : flags->Rows()) {
					auto value = row.GetValue(0);
					*step.flag |= !value.IsNull() && value.GetValue<bool>();
				}
			}
			if (step.statement_finished) {
				step.statement_finished(sql, start);
			}
		}
	}

public:
	// Runs a statement of OpenIVM's own, on DuckLake's connection when it is about metadata in a lake.
	static shared_ptr<ColumnDataCollection> RunGenerated(ClientContext &client, ProgramSourceState &state,
	                                                     unique_ptr<SQLStatement> statement,
	                                                     const string &result_column = string()) {
		auto evaluate = [&](const string &query) {
			Parser parser(SqlUtils::BuiltinParserOptions(client));
			parser.ParseQuery(query);
			auto rows = RunStatement(client, state, std::move(parser.statements[0]), "*");
			return rows->Count() ? rows->GetRows().GetValue(0, 0) : Value();
		};
		unique_ptr<QueryResult> result;
		if (!LakeTransaction::TryExecute(client, *statement, evaluate, result)) {
			return RunStatement(client, state, std::move(statement), result_column);
		}
		if (!result) {
			// Deferred metadata has no query result. Immediate writes were registered before execution.
			GetStatementState(client).wrote = true;
			return nullptr;
		}
		return KeepsRows(result_column, result->GetNames()) ? result->TakeCollection() : nullptr;
	}

	// Returns the statement's rows when it returns a single column named result_column, or when that is "*".
	static shared_ptr<ColumnDataCollection> RunStatement(ClientContext &client, ProgramSourceState &state,
	                                                     unique_ptr<SQLStatement> statement,
	                                                     const string &result_column = string(),
	                                                     bool user_sql = false) {
		auto fail_point = "program_statement_" + to_string(state.statements.size() + 1);
		if (MetadataLocator::TestPoint(client, fail_point)) {
			throw IOException("openivm_test_fail_point '%s'", fail_point);
		}
		auto &executor = Executor::Get(client);
		// Binding is deliberately here, after all prior statements finish.
		// CREATE SCHEMA/TABLE, replacement and DROP dependencies are now visible
		// in the caller's transaction, without a second connection or executor.
		PlannedStatement planned(client, std::move(statement), user_sql);
		auto &planner = planned.planner;
		shared_ptr<ColumnDataCollection> rows;
		if (KeepsRows(result_column, planner.names)) {
			rows = make_shared_ptr<ColumnDataCollection>(client, planner.types);
		}
		for (auto &entry : planner.properties.modified_databases) {
			auto &database = Catalog::GetCatalog(client, Identifier(entry.first)).GetAttached();
			if (database.IsReadOnly()) {
				throw InvalidInputException("Cannot execute OpenIVM writes on read-only database '%s'", entry.first);
			}
			RegisterProgramWrite(client, database, entry.second.modifications);
		}
		// Retain the plan before Build can register recursive CTEs or events
		// with the executor, including when pipeline construction throws.
		state.statements.push_back(make_uniq<StatementPipelines>());
		auto &pipelines = *state.statements.back();
		auto &plans = GetStatementState(client).plans;
		{
			WithinTransactionScope within(client);
			PhysicalPlanGenerator physical_planner(client);
			plans.push_back(physical_planner.Plan(std::move(planned.plan)));
		}
		auto &plan = *plans.back();
		auto &sink = plan.Make<PhysicalProgramSink>(rows);
		pipelines.root = make_shared_ptr<MetaPipeline>(executor, pipelines.build_state, &sink);
		pipelines.root->Build(plan.Root());
		vector<shared_ptr<MetaPipeline>> meta_pipelines;
		pipelines.root->GetMetaPipelines(meta_pipelines, true, false);
		// As in Executor::InitializeInternal: a CTE scan that streams from its producer is only connected to it here.
		// Without this step the scan reads nothing. Rescheduled pipelines get no runtime filter edges.
		pipelines.build_state.ResolveExternalInputs(meta_pipelines, false);
		pipelines.root->Ready();
		ReadyProgramPipelines(client, plan.Root());
		vector<shared_ptr<Event>> events;
		executor.ReschedulePipelines(meta_pipelines, events);
		// This is DuckDB's recursive-CTE execution pattern: reschedule work on
		// the active executor and drain it before compiling the next statement.
		while (true) {
			executor.WorkOnTasks();
			const bool finished = std::all_of(events.begin(), events.end(),
			                                  [](const shared_ptr<Event> &event) { return event->IsFinished(); });
			const bool interrupted = client.IsInterrupted();
			// Checked after those two are read: a failing task records its error first and interrupts the query then,
			// so an interrupt without an error is one of the user.
			if (executor.HasError()) {
				executor.ThrowException();
			}
			if (finished) {
				break;
			}
			if (interrupted) {
				throw InterruptException();
			}
		}
		OPENIVM_DEBUG_PRINT("[PROGRAM] Executed caller-transaction statement %zu\n", state.statements.size());
		return rows;
	}

private:
	static bool KeepsRows(const string &result_column, const vector<Identifier> &names) {
		return result_column == "*" ||
		       (!result_column.empty() && names.size() == 1 && names[0].GetIdentifierName() == result_column);
	}

	const ProgramCompiler compile;
	const ProgramParent parent;
};

class LogicalTransactionProgram : public LogicalExtensionOperator {
public:
	LogicalTransactionProgram(TableIndex table_index, ProgramCompiler compile)
	    : table_index(table_index), compile(std::move(compile)) {
	}

	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		auto running = GetStatementState(context).running;
		ProgramParent parent(running.get(), running ? running->statements.size() : 0);
		return planner.Make<PhysicalTransactionProgram>(compile, parent);
	}

	vector<ColumnBinding> GetColumnBindings() override {
		return GenerateColumnBindings(table_index, 1);
	}

	vector<TableIndex> GetTableIndex() const override {
		return {table_index};
	}

	bool RequireOptimizer() const override {
		// Each statement is bound and optimized immediately before execution.
		return false;
	}

	bool SupportSerialization() const override {
		return false;
	}

	string GetName() const override {
		return "OPENIVM_TRANSACTION_PROGRAM";
	}

protected:
	void ResolveTypes() override {
		types = {LogicalType::BOOLEAN};
	}

private:
	const TableIndex table_index;
	const ProgramCompiler compile;
};

} // namespace

unique_ptr<LogicalOperator> BindTransactionProgram(Binder &binder, TableIndex table_index, ProgramCompiler compile) {
	// The program's SQL is still unbound: later statements may use objects
	// created by earlier ones. Never pre-bind the entire program here.
	binder.GetStatementProperties().always_require_rebind = true;
	return make_uniq<LogicalTransactionProgram>(table_index, std::move(compile));
}

unique_ptr<LogicalOperator> &ExecutedPlan(unique_ptr<LogicalOperator> &plan) {
	const bool analyzes = plan && plan->type == LogicalOperatorType::LOGICAL_EXPLAIN &&
	                      plan->Cast<LogicalExplain>().explain_type == ExplainType::EXPLAIN_ANALYZE;
	return analyzes ? plan->children[0] : plan;
}

void RegisterProgramWrite(ClientContext &context, AttachedDatabase &database, DatabaseModificationType modifications) {
	auto &statement = GetStatementState(context);
	if (statement.running) {
		CheckHookDestination(statement.running->hook_owner, database);
	}
	MetaTransaction::Get(context).ModifyDatabase(database, modifications);
	statement.wrote = true;
}

void RejectIndependentExecution(ClientContext &context, const Identifier &function) {
	auto running = GetStatementState(context).running;
	if (running && running->hook_owner) {
		throw InvalidInputException("A refresh hook cannot call %s: it runs outside the refresh transaction",
		                            function.GetIdentifierName());
	}
	if (running || ScopedViewCompilation::IsActive(context)) {
		throw InvalidInputException("A materialized view cannot call %s: it runs outside the view transaction",
		                            function.GetIdentifierName());
	}
}

bool OwnsTransaction(ClientContext &context) {
	return context.transaction.IsAutoCommit() && !RunsTransactionProgram(context);
}

bool RunsTransactionProgram(ClientContext &context) {
	return bool(GetStatementState(context).running);
}

shared_ptr<ColumnDataCollection> QueryTransactionProgram(ClientContext &context, const string &sql) {
	auto running = GetStatementState(context).running;
	if (!running) {
		throw InternalException("OpenIVM can only query a transaction program while it runs");
	}
	auto options = SqlUtils::BuiltinParserOptions(context);
	options.extensions = nullptr;
	Parser parser(options);
	parser.ParseQuery(sql);
	D_ASSERT(parser.statements.size() == 1);
	return PhysicalTransactionProgram::RunGenerated(context, *running, std::move(parser.statements[0]), "*");
}

unique_ptr<QueryResult> QueryCommitted(ClientContext &context, const string &sql) {
	HelperConnection con(context);
	SqlUtils::CopyDefaultCollation(context, *con.context);
	SqlUtils::CopyTimeZone(context, *con.context);
	return con.Query(sql);
}

shared_ptr<ColumnDataCollection> QueryRefreshTransaction(ClientContext &context, const string &sql) {
	if (RunsTransactionProgram(context)) {
		return QueryTransactionProgram(context, sql);
	}
	auto result = QueryCommitted(context, sql);
	return result->HasError() ? nullptr : shared_ptr<ColumnDataCollection>(result->TakeCollection());
}

bool QueryFindsNoRow(ClientContext &context, const string &sql) {
	auto rows = QueryRefreshTransaction(context, sql);
	return rows && rows->Count() == 0;
}

} // namespace duckdb
