#include "core/transaction_program.hpp"

#include "core/client_stack.hpp"
#include "core/metadata_location.hpp"
#include "core/openivm_debug.hpp"
#include "core/parser_ddl.hpp"
#include "core/scoped_optimizer_settings.hpp"
#include "core/sql_utils.hpp"
#include "duckdb/execution/executor.hpp"
#include "duckdb/execution/operator/set/physical_recursive_cte.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/valid_checker.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parallel/event.hpp"
#include "duckdb/parallel/meta_pipeline.hpp"
#include "duckdb/parallel/pipeline.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/statement/drop_statement.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"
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
	explicit PhysicalProgramSink(PhysicalPlan &physical_plan)
	    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, {}, 1) {
	}

	bool IsSink() const override {
		return true;
	}

	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override {
		return SinkResultType::NEED_MORE_INPUT;
	}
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

struct StatementPipelines {
	PipelineBuildState build_state;
	shared_ptr<MetaPipeline> root;
};

// The executor keeps references to a statement's recursive CTEs until the enclosing query's end tears it down,
// after the pipeline that owns the source state is gone. Like a prepared statement's plan, these plans outlive it.
struct ProgramStatementState : public ClientContextState {
	vector<unique_ptr<PhysicalPlan>> plans;
	//! Replaces the error of the statement: the executor reports the first error a task raised, not the one the
	//! program throws for it.
	ErrorData described_error;

	void StatementEnd(ClientContext &context, optional_ptr<ErrorData> error) override {
		plans.clear();
		if (error && error->HasError() && described_error.HasError()) {
			*error = described_error;
		}
		described_error = ErrorData();
	}
};

ProgramStatementState &GetStatementState(ClientContext &context) {
	return *context.registered_state->GetOrCreate<ProgramStatementState>("openivm_program_statement");
}

// Recursive CTE iteration pipelines are detached from the ordinary children.
// Ready them after Build, just as Executor::InitializeInternal does.
void ReadyRecursivePipelines(const PhysicalOperator &op) {
	if (op.type == PhysicalOperatorType::RECURSIVE_CTE) {
		op.Cast<PhysicalRecursiveCTE>().recursive_meta_pipeline->Ready();
	}
	for (auto &child : op.GetChildren()) {
		ReadyRecursivePipelines(child.get());
	}
}

struct ProgramSourceState : public GlobalSourceState {
	bool finished = false;
	//! Whether a statement that modifies a database has started.
	bool wrote = false;
	vector<unique_ptr<StatementPipelines>> statements;
	unique_ptr<ProgramMetricsScope> metrics;
};

class PhysicalTransactionProgram : public PhysicalOperator {
public:
	PhysicalTransactionProgram(PhysicalPlan &physical_plan, ProgramCompiler compile)
	    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, {LogicalType::BOOLEAN}, 1),
	      compile(std::move(compile)) {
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
		// A compile error leaves nothing half done, so it follows DuckDB's own rule for whether the transaction
		// survives.
		auto program = compile(client);
		state.metrics = make_uniq<ProgramMetricsScope>(client);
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
			if (state.wrote || program.has_side_effects) {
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
			if (step.expand) {
				RunSteps(client, state, step.expand(client));
				continue;
			}
			try {
				RunStep(client, state, step);
			} catch (std::exception &ex) {
				ErrorData error(ex);
				// An interrupt or an internal error is not about the step.
				if (step.describe_error && error.Type() != ExceptionType::INTERRUPT &&
				    error.Type() != ExceptionType::INTERNAL && !Exception::InvalidatesDatabase(error.Type())) {
					GetStatementState(client).described_error =
					    ErrorData(error.Type(), step.describe_error(error.RawMessage()));
				}
				throw;
			}
		}
	}

	static void RunStep(ClientContext &client, ProgramSourceState &state, const ProgramStep &step) {
		ScopedDisabledOptimizers optimizers(client, step.disabled_optimizers);
		ScopedDefaultCollation collation(client, step.collation);
		ScopedTimeZone time_zone(client, step.time_zone);
		ScopedViewSearchPath search_path(client, step.search_path);
		if (step.user_sql) {
			Parser parser(client);
			parser.ParseQuery(step.sql);
			for (auto &statement : parser.statements) {
				// A PRAGMA in a hook expands only when its turn comes, like one the session runs.
				auto expanded = StatementPreprocessor(client).ExpandStatement(std::move(statement));
				for (auto &part : expanded.statements) {
					if (part->type == StatementType::TRANSACTION_STATEMENT) {
						throw InvalidInputException(
						    "A refresh hook cannot start or end a transaction: it runs in the refresh transaction");
					}
					RunStatement(client, state, std::move(part));
				}
			}
			return;
		}
		auto options = SqlUtils::BuiltinParserOptions(client);
		options.extensions = nullptr;
		Parser parser(options);
		parser.ParseQuery(step.sql);
		for (auto &statement : parser.statements) {
			// Internal DROP already has a compiled ownership/cleanup program.
			// Bind only its physical executor, without recursively compiling cleanup.
			if (statement->type == StatementType::DROP_STATEMENT &&
			    HasDropExecutor(statement->Cast<DropStatement>().info->type)) {
				Parser drop_parser(options);
				drop_parser.ParseQuery(BuildDropStatement(*statement->Cast<DropStatement>().info));
				statement = std::move(drop_parser.statements[0]);
			}
			if (!step.statement_finished) {
				RunStatement(client, state, std::move(statement));
				continue;
			}
			auto sql = statement->ToString();
			auto start = std::chrono::steady_clock::now();
			RunStatement(client, state, std::move(statement));
			step.statement_finished(sql, start);
		}
	}

	static void RunStatement(ClientContext &client, ProgramSourceState &state, unique_ptr<SQLStatement> statement) {
		auto fail_point = "program_statement_" + to_string(state.statements.size() + 1);
		if (MetadataLocator::TestPoint(client, fail_point)) {
			throw IOException("openivm_test_fail_point '%s'", fail_point);
		}
		auto &executor = Executor::Get(client);
		// Binding is deliberately here, after all prior statements finish.
		// CREATE SCHEMA/TABLE, replacement and DROP dependencies are now visible
		// in the caller's transaction, without a second connection or executor.
		Planner planner(client);
		planner.CreatePlan(std::move(statement));
		for (auto &entry : planner.properties.modified_databases) {
			auto &database = Catalog::GetCatalog(client, Identifier(entry.first)).GetAttached();
			if (database.IsReadOnly()) {
				throw InvalidInputException("Cannot execute OpenIVM writes on read-only database '%s'", entry.first);
			}
			MetaTransaction::Get(client).ModifyDatabase(database, entry.second.modifications);
		}
		auto logical = std::move(planner.plan);
		// Run the maintenance optimizer extensions even when the caller disables
		// ordinary query optimization: source retractions still need delta capture.
		if (logical->RequireOptimizer()) {
			Optimizer optimizer(*planner.binder, client);
			logical = optimizer.Optimize(std::move(logical));
		}
		// Retain the plan before Build can register recursive CTEs or events
		// with the executor, including when pipeline construction throws.
		state.statements.push_back(make_uniq<StatementPipelines>());
		auto &pipelines = *state.statements.back();
		auto &plans = GetStatementState(client).plans;
		PhysicalPlanGenerator physical_planner(client);
		plans.push_back(physical_planner.Plan(std::move(logical)));
		auto &plan = *plans.back();
		auto &sink = plan.Make<PhysicalProgramSink>();
		pipelines.root = make_shared_ptr<MetaPipeline>(executor, pipelines.build_state, &sink);
		pipelines.root->Build(plan.Root());
		vector<shared_ptr<MetaPipeline>> meta_pipelines;
		pipelines.root->GetMetaPipelines(meta_pipelines, true, false);
		// As in Executor::InitializeInternal: a CTE scan that streams from its producer is only connected to it here.
		// Without this step the scan reads nothing. Rescheduled pipelines get no runtime filter edges.
		pipelines.build_state.ResolveExternalInputs(meta_pipelines, false);
		pipelines.root->Ready();
		ReadyRecursivePipelines(plan.Root());
		vector<shared_ptr<Event>> events;
		state.wrote |= !planner.properties.modified_databases.empty();
		executor.ReschedulePipelines(meta_pipelines, events);
		// This is DuckDB's recursive-CTE execution pattern: reschedule work on
		// the active executor and drain it before compiling the next statement.
		while (true) {
			executor.WorkOnTasks();
			if (executor.HasError()) {
				executor.ThrowException();
			}
			bool finished = true;
			for (auto &event : events) {
				finished &= event->IsFinished();
			}
			if (finished) {
				break;
			}
			if (client.IsInterrupted()) {
				throw InterruptException();
			}
		}
		OPENIVM_DEBUG_PRINT("[PROGRAM] Executed caller-transaction statement %zu\n", state.statements.size());
	}

	const ProgramCompiler compile;
};

class LogicalTransactionProgram : public LogicalExtensionOperator {
public:
	LogicalTransactionProgram(TableIndex table_index, ProgramCompiler compile)
	    : table_index(table_index), compile(std::move(compile)) {
	}

	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		return planner.Make<PhysicalTransactionProgram>(compile);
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

} // namespace duckdb
