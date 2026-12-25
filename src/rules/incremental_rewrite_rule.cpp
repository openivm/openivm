#include "rules/incremental_rewrite_rule.hpp"

#include "rules/column_hider.hpp"

#include "compile_facts.hpp"
#include "core/openivm_constants.hpp"
#include "core/openivm_debug.hpp"
#include "core/parser_ddl.hpp"
#include "core/published_view.hpp"
#include "core/refresh_metadata.hpp"
#include "core/parser_plan_helpers.hpp"
#include "core/plan_rewrite.hpp"
#include "core/plan_rewrite_internal.hpp"
#include "core/scoped_optimizer_settings.hpp"
#include "core/sql_utils.hpp"
#include "core/time_travel_pins.hpp"
#include "delta/delta_compiler.hpp"
#include "delta/delta_helpers.hpp"
#include "upsert/refresh_index_regen.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_window.hpp"
#include "duckdb/planner/planner.hpp"

namespace duckdb {

static void AddInsertNode(ClientContext &context, Binder &binder, unique_ptr<LogicalOperator> &plan,
                          const string &view_name, const string &view_catalog_name, const string &view_schema_name) {
#if OPENIVM_DEBUG
	OPENIVM_DEBUG_PRINT("\nAdd the insert node to the plan...\n");
	OPENIVM_DEBUG_PRINT("Plan:\n%s\nParameters:", plan->ToString().c_str());
	for (const auto &i_param : plan->ParamsToString()) {
		OPENIVM_DEBUG_PRINT("%s", i_param.second.c_str());
	}
	OPENIVM_DEBUG_PRINT("\n---end of insert node output---\n");
#endif

	auto &table = SqlUtils::GetTable(context, view_catalog_name, view_schema_name, SqlUtils::DeltaName(view_name));
	auto insert_node = make_uniq<LogicalInsert>(table, binder.GenerateTableIndex());

	for (auto &expression : plan->expressions) {
		insert_node->expected_types.push_back(expression->GetReturnType());
		insert_node->bound_defaults.push_back(make_uniq<BoundConstantExpression>(Value(expression->GetReturnType())));
	}

	insert_node->children.emplace_back(std::move(plan));
	plan = std::move(insert_node);
}

// When the source bag cannot recover the old selection, use the actual previous result.
static unique_ptr<LogicalOperator> DiffStoredResult(ClientContext &context, Binder &binder, const string &query,
                                                    const string &data_table) {
	Parser parser(SqlUtils::BuiltinParserOptions(context));
	parser.ParseQuery("SELECT *, 1::INTEGER FROM (" + SqlUtils::StripTrailingSemicolon(query) +
	                  ") openivm_topk_current UNION ALL SELECT *, -1::INTEGER FROM " + data_table);
	openivm::TimeTravelPins::Peel(context, *parser.statements[0]);
	Planner planner(context);
	PlanWithSourceColumns(planner, std::move(parser.statements[0]));
	auto plan = renumber_and_rebind_subtree(std::move(planner.plan), binder).op;
	plan->ResolveOperatorTypes();
	auto multiplicity = plan->GetColumnBindings().back();
	return CompactDeltaNode(context, binder, std::move(plan), binder.GenerateTableIndex(), multiplicity).op;
}

// The partition key outputs projected over the window's input (detached from the view). Compiling it yields the
// keys of every row the input gained or lost, including rows a nested top-k admitted or evicted.
static unique_ptr<LogicalOperator> BuildWindowPartitionKeyPlan(Binder &binder, unique_ptr<LogicalOperator> &plan,
                                                               const vector<string> &output_names,
                                                               const vector<string> &key_columns) {
	auto *window = OutputPathWindow(*plan);
	if (!window) {
		throw InternalException("IVM: window partition keys requested for a view without an output-path window");
	}
	vector<unique_ptr<Expression>> keys;
	for (auto &column : key_columns) {
		auto position = std::find_if(output_names.begin(), output_names.end(),
		                             [&](const string &name) { return StringUtil::CIEquals(name, column); });
		unique_ptr<Expression> key;
		if (position != output_names.end()) {
			key = ExpressOutputOverWindowInput(*plan, NumericCast<idx_t>(position - output_names.begin()));
		}
		if (!key) {
			throw InternalException("IVM: window partition key '%s' is not a function of the window input", column);
		}
		key->SetAlias(Identifier(column));
		keys.push_back(std::move(key));
	}
	auto projection = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(keys));
	projection->children.push_back(std::move(window->children[0]));
	projection->ResolveOperatorTypes();
	return std::move(projection);
}

unique_ptr<SQLStatement> IncrementalRewriteRule::LoadStoredViewStatement(ClientContext &context, Connection &con,
                                                                         const string &view_catalog, const string &view,
                                                                         const string &missing_error,
                                                                         Value &search_path) {
	RefreshMetadata::UseCatalog(context, con, view_catalog);
	RefreshMetadata metadata(con);
	if (RefreshMetadata::TransactionMayHoldMetadata(context)) {
		metadata.SnapshotTransaction(context);
	} else {
		metadata.UseView(RefreshMetadata::PlanningView(context, view));
	}
	auto view_query = metadata.GetViewQuery(view, search_path);
	if (view_query.empty()) {
		throw Exception(ExceptionType::CATALOG, missing_error);
	}
	OPENIVM_DEBUG_PRINT("[IVM] View: %s, Query: %s\n", view.c_str(), view_query.c_str());
	Parser parser(SqlUtils::BuiltinParserOptions(context));
	parser.ParseQuery(view_query);
	if (parser.statements.empty()) {
		throw Exception(ExceptionType::PARSER, "IVM: empty view definition for '" + view + "'");
	}
	{
		ScopedViewSearchPath binding_path(context, search_path);
		openivm::TimeTravelPins::Peel(context, *parser.statements[0]);
	}
	return std::move(parser.statements[0]);
}

void IncrementalRewriteRule::IncrementalRewriteRuleFunction(OptimizerExtensionInput &input,
                                                            duckdb::unique_ptr<LogicalOperator> &plan) {
	WarnSnapshotHistoryDeletion(input.context, *plan);
	if (plan->children.empty()) {
		return;
	}

	auto child = plan.get();
	while (!child->children.empty()) {
		child = child->children[0].get();
	}
	auto marker = dynamic_cast<LogicalGet *>(child);
	if (!marker || !StringUtil::CIEquals(marker->function.GetName().GetIdentifierName(), "ComputeDelta")) {
		return;
	}

	OPENIVM_DEBUG_PRINT("Activating the rewrite rule\n");

	// ComputeDelta(view_catalog_name, view_schema_name, view_name[, mode])
	auto view_catalog = StringValue::Get(marker->parameters[0]);
	auto view_schema = StringValue::Get(marker->parameters[1]);
	auto view = StringValue::Get(marker->parameters[2]);
	bool window_partition_keys = marker->parameters.size() > 3 && StringValue::Get(marker->parameters[3]) ==
	                                                                  openivm::COMPUTE_DELTA_WINDOW_PARTITION_KEYS;

	Connection con(*input.context.db);
	Planner planner(input.context);
	OPENIVM_DEBUG_PRINT("[REWRITE] About to CreatePlan for view query\n");
	Value creation_search_path;
	auto stored = LoadStoredViewStatement(input.context, con, view_catalog, view,
	                                      "IVM: missing view definition for '" + view + "'", creation_search_path);
	RefreshMetadata metadata(con);
	metadata.UseView(RefreshMetadata::PlanningView(input.context, view));
	{
		ScopedViewSearchPath binding_path(input.context, creation_search_path);
		PlanWithSourceColumns(planner, std::move(stored));
	}
	// The normalized stored SQL may contain counting aggregates absent in the original definition.
	auto storage_type = metadata.GetViewType(view);
	if (!window_partition_keys &&
	    openivm::CompileFactsContextSlot::Get(input.context).target_dialect == SqlDialect::DUCKDB &&
	    !HasObservableTopKOrder(input.context, *planner.binder, *planner.plan)) {
		if (storage_type == RefreshType::SIMPLE_PROJECTION || storage_type == RefreshType::SIMPLE_AGGREGATE) {
			auto data_table = SqlUtils::FullName(view_catalog, view_schema, IncrementalTableNames::DataTableName(view));
			{
				ScopedViewSearchPath binding_path(input.context, creation_search_path);
				plan = DiffStoredResult(input.context, input.optimizer.binder, metadata.GetViewQuery(view), data_table);
			}
			AddInsertNode(input.context, input.optimizer.binder, plan, view, view_catalog, view_schema);
			openivm::CompileFactsContextSlot::MarkStoredResultDelta(input.context);
			OPENIVM_DEBUG_PRINT("[IVM Rewrite] Top-k input without a proven order uses a signed result diff\n");
			return;
		}
	}
	auto derived_outputs = metadata.GetDerivedAggregateOutputs(view);
	if (derived_outputs.complete && !derived_outputs.outputs.empty()) {
		auto group_columns = metadata.GetGroupColumns(view);
		// The upsert evaluates f(state + delta). Evaluating f(delta) here can
		// be invalid (e.g. an unsigned cast of COUNT(*) - 2 on a one-row delta).
		// Keep raw aggregate inputs and let the optimizer prune consumed outputs.
		planner.plan->ResolveOperatorTypes();
		// Foreign INSERT SQL can use bare NULL, including for complex outputs
		// whose target dialect has no verified cast type mapping.
		bool native = openivm::CompileFactsContextSlot::Get(input.context).target_dialect == SqlDialect::DUCKDB;
		auto bindings = planner.plan->GetColumnBindings();
		vector<unique_ptr<Expression>> expressions;
		for (idx_t i = 0; i < bindings.size(); i++) {
			bool derived = std::any_of(derived_outputs.outputs.begin(), derived_outputs.outputs.end(),
			                           [&](const DerivedAggregateOutput &output) {
				                           return output.output_column == planner.names[i].GetIdentifierName() &&
				                                  std::find(group_columns.begin(), group_columns.end(),
				                                            output.output_column) == group_columns.end();
			                           });
			unique_ptr<Expression> expression =
			    derived ? unique_ptr<Expression>(
			                  make_uniq<BoundConstantExpression>(native ? Value(planner.plan->types[i]) : Value()))
			            : make_uniq<BoundColumnRefExpression>(planner.plan->types[i], bindings[i]);
			expression->SetAlias(planner.names[i]);
			expressions.push_back(std::move(expression));
		}
		auto projection = make_uniq<LogicalProjection>(planner.binder->GenerateTableIndex(), std::move(expressions));
		projection->children.push_back(std::move(planner.plan));
		planner.plan = std::move(projection);
		OPENIVM_DEBUG_PRINT("[IVM Rewrite] Retained raw state inputs for derived aggregate deltas\n");
	}
	// Match the naming used at CREATE even if this refresh targets a different dialect.
	const auto planner_names = IdentifiersToStrings(planner.names);
	const auto has_dollar = [](const string &name) {
		return name.find('$') != string::npos;
	};
	bool preserve_dollar_names = false;
	if (std::any_of(planner_names.begin(), planner_names.end(), has_dollar)) {
		auto &delta = SqlUtils::GetTable(input.context, view_catalog, view_schema, SqlUtils::DeltaName(view));
		const auto columns = delta.GetColumns().GetColumnNames();
		preserve_dollar_names = std::any_of(columns.begin(), columns.end(), has_dollar);
	}
	vector<string> key_columns;
	if (window_partition_keys) {
		// The output filter or a pruned window result may disappear during optimization. Its input
		// still identifies a conservative set of affected partitions.
		InlineMaterializedCteRefs(input.context, *planner.binder, planner.plan);
		for (auto &column : metadata.GetWindowPartitionColumns(view)) {
			key_columns.push_back(RefreshMetadata::ParseWindowColumn(column).first);
		}
		auto output_names = PrepareOutputNames(planner.plan.get(), planner_names, preserve_dollar_names);
		planner.plan = BuildWindowPartitionKeyPlan(*planner.binder, planner.plan, output_names, key_columns);
	}
	OPENIVM_DEBUG_PRINT("[REWRITE] CreatePlan done\n");
	OPENIVM_DEBUG_PRINT("Unoptimized plan: \n%s\n", planner.plan->ToString().c_str());
	// This is still the stored base-view plan. Its scans have not been replaced with delta scans yet,
	// so current base-table facts must never be folded into it. The user setting only controls the
	// subsequent optimization of the finished incremental plan in GenerateRefreshSQL().
	ScopedDisabledOptimizers disabled_optimizers(input.context, openivm::TEMPLATE_DISABLED_OPTIMIZERS);
	Optimizer optimizer(*planner.binder, input.context);
	auto optimized_plan = optimizer.Optimize(std::move(planner.plan));
	// LPTS stores repeated logical subplans once in a compact CTE graph so DuckDB
	// can bind and optimize large generated SQL without recursive-plan blow-up.
	// Delta joins, however, need one independently renumbered leaf per reference
	// to generate all inclusion-exclusion terms (including delta/delta terms).
	InlineMaterializedCteRefs(input.context, *planner.binder, optimized_plan);

	OPENIVM_DEBUG_PRINT("Optimized plan: \n%s\n", optimized_plan->ToString().c_str());

	if (optimized_plan->children.empty()) {
		if (window_partition_keys && optimized_plan->type == LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
			plan = std::move(optimized_plan);
			return;
		}
		throw NotImplementedException("Plan contains single node, this is not supported");
	}

	auto output_names = window_partition_keys
	                        ? key_columns
	                        : PrepareOutputNames(optimized_plan.get(), planner_names, preserve_dollar_names);
	auto delta_model = BuildRefreshDeltaViewModel(input, optimized_plan.get(), output_names,
	                                              !metadata.GetCreationTimeZone(view).IsNull());
	LogDeltaModelSummary(delta_model);

	// Join delta compilation uses input.optimizer.binder, which may not have been advanced by the local optimizer.
	while (input.optimizer.binder.GenerateTableIndex().index <= delta_model.max_table_index) {
	}

	vector<idx_t> scope_key_positions;
	if (openivm::CompileFactsContextSlot::Get(input.context).left_join_scope_keys_only) {
		auto key = std::find(output_names.begin(), output_names.end(), string(openivm::LEFT_KEY_COL));
		if (key != output_names.end()) {
			scope_key_positions.push_back(key - output_names.begin());
		}
	}
	DeltaCompiler compiler(input, con, view, delta_model, storage_type, scope_key_positions);

	OPENIVM_DEBUG_PRINT("[IVM Rewrite] === Starting IR delta compilation ===\n");
	auto root = optimized_plan.get();
	DeltaPlanFragment fragment = compiler.Compile(optimized_plan, root);
	if (window_partition_keys) {
		// Drop the multiplicity.
		fragment.op->ResolveOperatorTypes();
		auto bindings = fragment.op->GetColumnBindings();
		vector<unique_ptr<Expression>> keys;
		for (idx_t i = 0; i < key_columns.size(); i++) {
			keys.push_back(make_uniq<BoundColumnRefExpression>(fragment.op->types[i], bindings[i]));
		}
		plan = make_uniq<LogicalProjection>(input.optimizer.binder.GenerateTableIndex(), std::move(keys));
		plan->children.push_back(std::move(fragment.op));
		plan->ResolveOperatorTypes();
		OPENIVM_DEBUG_PRINT("[IVM Rewrite] === WINDOW PARTITION KEY PLAN ===\n%s\n", plan->ToString().c_str());
		return;
	}
	if (!scope_key_positions.empty()) {
		// The refresh reads the distinct scope keys only: store nothing else, so no other column is computed.
		auto &binder = input.optimizer.binder;
		fragment.op->ResolveOperatorTypes();
		auto bindings = fragment.op->GetColumnBindings();
		auto types = fragment.op->types;
		auto key = scope_key_positions[0];
		vector<unique_ptr<Expression>> groups;
		groups.push_back(make_uniq<BoundColumnRefExpression>(types[key], bindings[key]));
		auto keys = MakeGroupedAggregate(binder, std::move(groups), {}, std::move(fragment.op));
		keys->ResolveOperatorTypes();
		vector<unique_ptr<Expression>> columns;
		for (idx_t i = 0; i < bindings.size(); i++) {
			if (i == key) {
				columns.push_back(make_uniq<BoundColumnRefExpression>(types[i], keys->GetColumnBindings()[0]));
			} else {
				columns.push_back(make_uniq<BoundConstantExpression>(
				    bindings[i] == fragment.mul_binding ? Value::INTEGER(1) : Value(types[i])));
			}
		}
		fragment.op = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(columns));
		fragment.op->children.push_back(std::move(keys));
		fragment.op->ResolveOperatorTypes();
	}
	OPENIVM_DEBUG_PRINT("[IVM Rewrite] === Delta compilation done, running AddInsertNode ===\n");
	AddInsertNode(input.context, input.optimizer.binder, fragment.op, view, view_catalog, view_schema);
	OPENIVM_DEBUG_PRINT("[IVM Rewrite] === FINAL PLAN ===\n%s\n", fragment.op->ToString().c_str());
	plan = std::move(fragment.op);
}

} // namespace duckdb
