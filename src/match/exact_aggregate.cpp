#include "match/exact_aggregate.hpp"

#include "core/published_view.hpp"
#include "core/scoped_optimizer_settings.hpp"
#include "core/sql_utils.hpp"
#include "core/transaction_program.hpp"
#include "match/plan_canonical.hpp"
#include "match/view_catalog_index.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/peg/matcher_token.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

namespace duckdb {
namespace openivm {

using Op = LogicalOperatorType;

// A same-named relation with the same output types is not sufficient. Follow only
// direct column references to the expected physical publication, in visible order.
static bool IsPublication(LogicalOperator &root, const string &catalog, const string &key) {
	auto op = &root;
	auto columns = root.GetColumnBindings();
	while (op->type == Op::LOGICAL_PROJECTION && op->children.size() == 1) {
		auto &projection = op->Cast<LogicalProjection>();
		for (auto &binding : columns) {
			auto index = binding.column_index.GetIndex();
			if (binding.table_index != projection.table_index || index >= projection.expressions.size()) {
				return false;
			}
			auto &expr = *projection.expressions[index];
			if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
			    expr.Cast<BoundColumnRefExpression>().Depth()) {
				return false;
			}
			binding = expr.Cast<BoundColumnRefExpression>().Binding();
		}
		op = op->children[0].get();
	}
	if (op->type != Op::LOGICAL_GET) {
		return false;
	}
	auto &scan = op->Cast<LogicalGet>();
	auto table = scan.GetTable();
	if (!table || table->name.GetIdentifierName() != PublishedViewName(key) ||
	    table->ParentCatalog().GetName().GetIdentifierName() != catalog ||
	    table->ParentSchema().name != DEFAULT_SCHEMA || scan.at_clause || scan.table_filters.HasFilters() ||
	    scan.extra_info.sample_options) {
		return false;
	}
	for (idx_t i = 0; i < columns.size(); ++i) {
		auto index = columns[i].column_index.GetIndex();
		if (columns[i].table_index != scan.table_index || index >= scan.GetColumnIds().size() ||
		    !scan.GetColumnIds()[index].HasPrimaryIndex() || scan.GetColumnIds()[index].GetPrimaryIndex() != i) {
			return false;
		}
	}
	return true;
}

static void Substitute(OptimizerExtensionInput &input, LogicalOperator &plan, const string &catalog,
                       const ViewCandidate &candidate) {
	auto &context = input.context;
	// Bind the published view, not its maintenance columns. Keep the original projection's
	// table index and alias bindings intact for any consumer further up the tree.
	auto ref = make_uniq<BaseTableRef>();
	ref->SetQualifiedName(Identifier(catalog), Identifier(DEFAULT_SCHEMA), Identifier(candidate.view_sql_name));
	SelectNode select;
	select.from_table = std::move(ref);
	select.select_list.push_back(make_uniq<StarExpression>());
	auto binder = Binder::CreateBinder(context, &input.optimizer.binder);
	auto view = binder->Bind(select);
	auto bindings = view.plan->GetColumnBindings();
	if (bindings.size() != plan.expressions.size() || view.types.size() != bindings.size() ||
	    !IsPublication(*view.plan, catalog, candidate.view_name)) {
		return;
	}
	vector<unique_ptr<Expression>> expressions;
	for (idx_t i = 0; i < bindings.size(); i++) {
		auto &expr = *plan.expressions[i];
		if (expr.GetReturnType() != view.types[i]) {
			return;
		}
		expressions.push_back(make_uniq<BoundColumnRefExpression>(expr.GetAlias(), view.types[i], bindings[i]));
	}
	plan.children[0] = std::move(view.plan);
	plan.expressions = std::move(expressions);
}

// Binding erases an unused WITH clause and top-level parentheses. Preserve the existing
// statement boundary for those spellings even when the resulting plan is identical.
// Only check this after an exact structural match. ExtractPlan has no active query.
static bool SupportedStatement(ClientContext &context) {
	if (context.transaction.GetActiveQuery() == MAXIMUM_QUERY_ID) {
		return false;
	}
	for (auto &token : SqlUtils::TokenizeSQL(context.GetCurrentQuery(), SqlDialect::DUCKDB)) {
		if (token.type != TokenType::COMMENT) {
			return token.type == TokenType::KEYWORD &&
			       (StringUtil::CIEquals(token.text, "select") || StringUtil::CIEquals(token.text, "from") ||
			        StringUtil::CIEquals(token.text, "explain"));
		}
	}
	return false;
}

// Accept only a unary SELECT path, optionally under EXPLAIN. The planner has already
// copied the binder's rebind properties. Never enter PREPARE or EXECUTE, where a scan
// chosen in this snapshot could otherwise be reused by a later execution.
static optional_ptr<LogicalOperator> AggregateProjection(LogicalOperator &root) {
	auto op = &root;
	if (op->type == Op::LOGICAL_EXPLAIN && op->children.size() == 1) {
		op = op->children[0].get();
	}
	while (op->children.size() == 1) {
		auto child = op->children[0].get();
		switch (op->type) {
		case Op::LOGICAL_PROJECTION:
			if (child->type == Op::LOGICAL_AGGREGATE_AND_GROUP_BY) {
				return op;
			}
			break;
		case Op::LOGICAL_FILTER:
		case Op::LOGICAL_ORDER_BY:
		case Op::LOGICAL_LIMIT:
			break;
		default:
			return nullptr;
		}
		op = child;
	}
	return nullptr;
}

static void MatchExactAggregate(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
	auto &context = input.context;
	if (!plan || !input.optimizer.binder.GetStatementProperties().IsReadOnly() ||
	    context.GetConnectionType() != ConnectionType::USER) {
		return;
	}
	auto projection = AggregateProjection(*plan);
	if (!projection || !SqlUtils::GetBoolSetting(context, "openivm_enable_view_matching", false) ||
	    Settings::Get<DebugDisableOptimizerSetting>(context) || !OwnsTransaction(context) ||
	    ScopedViewCompilation::IsActive(context)) {
		return;
	}
	auto strategies = "," + SqlUtils::GetStringSetting(context, "openivm_match_strategies", "all") + ",";
	if (strategies.find(",all,") == string::npos && strategies.find(",tier1,") == string::npos) {
		return;
	}
	auto catalog = DatabaseManager::GetDefaultDatabase(context).GetIdentifierName();
	auto key = PlanCanonicalizer::Canonicalize(*projection, catalog);
	if (!key.source || !SupportedStatement(context)) {
		return;
	}
	try {
		auto candidate = ViewCatalogIndex::FindExact(context, key);
		if (candidate) {
			Substitute(input, *projection, catalog, *candidate);
		}
	} catch (const Exception &ex) {
		// A missing or ambiguous registry or an unbindable publication is a miss.
		auto type = ErrorData(ex).Type();
		if (type != ExceptionType::CATALOG && type != ExceptionType::BINDER) {
			throw;
		}
	}
}

OptimizerExtension ExactAggregateMatcher() {
	OptimizerExtension matching;
	matching.pre_optimize_function = MatchExactAggregate;
	return matching;
}

} // namespace openivm
} // namespace duckdb
