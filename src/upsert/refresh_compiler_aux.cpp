#include "upsert/refresh_compiler.hpp"

#include "core/compiled_sql_archive.hpp"
#include "core/openivm_constants.hpp"
#include "core/openivm_debug.hpp"
#include "core/parser_sql_extractors.hpp"
#include "core/sql_utils.hpp"
#include "rules/column_hider.hpp"
#include "upsert/refresh_internal.hpp"

#include "duckdb/parser/parser.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/window_expression.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckdb/parser/tableref/expressionlistref.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/expression/comparison_expression.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"

#include <map>
#include <mutex>
#include <set>

namespace duckdb {

namespace {

static string DeltaSourceRef(const string &source, const string &catalog_prefix) {
	if (!source.empty() && (source[0] == '(' || source.find('.') != string::npos)) {
		return source;
	}
	return catalog_prefix + SqlUtils::QuoteIdentifier(source);
}

static string BuildAffectedTableFilter(const vector<string> &columns, const string &outer_alias,
                                       const string &affected_table) {
	string match = SqlUtils::BuildNullSafeMatch(columns, "openivm_aff", outer_alias);
	return "EXISTS (SELECT 1 FROM " + affected_table + " openivm_aff WHERE " + match + ")";
}

static string BuildDeltaAffectedFilter(const vector<WindowPartitionDeltaSpec> &partition_delta_specs,
                                       const string &delta_where, const string &outer_alias) {
	string filter;
	for (idx_t i = 0; i < partition_delta_specs.size(); i++) {
		if (i > 0) {
			filter += " OR ";
		}
		const auto &spec = partition_delta_specs[i];
		string output_col = SqlUtils::QuoteIdentifier(spec.output_column);
		string source_col = SqlUtils::QuoteIdentifier(spec.source_column);
		string delta_table =
		    spec.delta_table_sql.empty() ? SqlUtils::QuoteIdentifier(spec.delta_table) : spec.delta_table_sql;
		string affected_keys =
		    "SELECT DISTINCT " + source_col + " AS " + output_col + " FROM " + delta_table + delta_where;
		filter += "EXISTS (SELECT 1 FROM (" + affected_keys + ") openivm_aff WHERE " + outer_alias + "." + output_col +
		          " IS NOT DISTINCT FROM openivm_aff." + output_col + ")";
	}
	return filter;
}

struct RunningWindowExpr {
	string function_name;
	string argument;
	string output_column;
	bool rows_frame = false;
	bool nulls_first = false;
	string position_column;
};

struct RunningDerivedExpr {
	string output_column;
	string expression;
};

struct RunningWindowPlan {
	string partition_column;
	string order_column;
	vector<string> output_columns;
	vector<pair<string, string>> passthrough_columns;
	vector<RunningWindowExpr> window_exprs;
	vector<RunningDerivedExpr> derived_exprs;
	vector<string> position_columns;
	vector<string> source_columns;
	string suffix_position = "openivm_rows_position_suffix";
	bool nulls_first = false;
};

static string RunningColumn(const ParsedExpression &expr) {
	return expr.GetExpressionClass() == ExpressionClass::COLUMN_REF
	           ? expr.Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName()
	           : "";
}

static bool ParseRunningWindowExpression(const ParsedExpression &expression, RunningWindowExpr &out,
                                         string &partition_col, string &order_col) {
	if (expression.GetExpressionClass() != ExpressionClass::WINDOW) {
		return false;
	}
	auto &window = expression.Cast<WindowExpression>();
	auto function = StringUtil::Lower(window.FunctionName().GetIdentifierName());
	if (function == "count_star") {
		function = "count";
	}
	if ((function != "sum" && function != "min" && function != "max" && function != "count" && function != "avg" &&
	     function != "row_number") ||
	    window.Partitions().size() != 1 || window.OrderBy().size() != 1 || window.GetArguments().size() > 1 ||
	    window.Filter() || window.Distinct() || !window.ArgOrders().empty() ||
	    window.WindowExclude() != WindowExcludeMode::NO_OTHER ||
	    window.WindowStart() != WindowBoundary::UNBOUNDED_PRECEDING ||
	    (window.WindowEnd() != WindowBoundary::CURRENT_ROW_RANGE &&
	     window.WindowEnd() != WindowBoundary::CURRENT_ROW_ROWS) ||
	    window.OrderBy()[0].type == OrderType::DESCENDING) {
		return false;
	}
	auto partition = RunningColumn(*window.Partitions()[0]);
	auto order = RunningColumn(*window.OrderBy()[0].expression);
	if (partition.empty() || order.empty() ||
	    (!partition_col.empty() && !StringUtil::CIEquals(partition_col, partition)) ||
	    (!order_col.empty() && !StringUtil::CIEquals(order_col, order))) {
		return false;
	}
	out.function_name = function;
	out.rows_frame = window.WindowEnd() == WindowBoundary::CURRENT_ROW_ROWS;
	out.nulls_first = window.OrderBy()[0].null_order == OrderByNullType::NULLS_FIRST;
	out.argument = window.GetArguments().empty() && (function == "count" || function == "row_number") ? "*"
	               : window.GetArguments().empty()                                                    ? ""
	                                               : RunningColumn(window.GetArguments()[0].GetExpression());
	out.output_column = expression.GetName().GetIdentifierName();
	partition_col = partition;
	order_col = order;
	return !out.argument.empty();
}

static SelectNode *RunningSelect(QueryNode &node) {
	if (node.type != QueryNodeType::SELECT_NODE) {
		return nullptr;
	}
	auto &select = node.Cast<SelectNode>();
	if (select.where_clause || select.having || select.qualify || select.sample ||
	    !select.groups.group_expressions.empty() || !select.modifiers.empty() || !select.from_table ||
	    select.from_table->type != TableReferenceType::BASE_TABLE) {
		return nullptr;
	}
	return &select;
}

static string RefreshExpressionSQL(ParsedExpression &expression) {
	// Resolve builtin cast names so portable SQL uses DATE rather than an unresolved quoted type name.
	ParsedExpressionIterator::VisitExpressionMutable<CastExpression>(expression, [&](CastExpression &cast) {
		cast.SetTargetType(TypeExpression::FromLogicalType(UnboundType::TryDefaultBind(cast.TargetType())));
	});
	return expression.ToString();
}

static string TranslateExpressionIdentifiers(const ParsedExpression &expression,
                                             const std::map<string, string> &alias_to_output) {
	auto copy = expression.Copy();
	bool resolved = true;
	ParsedExpressionIterator::VisitExpressionMutable<ColumnRefExpression>(*copy, [&](ColumnRefExpression &column) {
		auto found = alias_to_output.find(StringUtil::Lower(column.GetColumnName().GetIdentifierName()));
		if (found == alias_to_output.end()) {
			resolved = false;
		} else {
			column.ColumnNamesMutable() = {Identifier(found->second)};
		}
	});
	return resolved ? RefreshExpressionSQL(*copy) : "";
}

static bool TryParseRunningWindowPlan(SelectNode &select, const vector<string> &partition_columns,
                                      const vector<string> &column_names, RunningWindowPlan &plan) {
	if (partition_columns.size() != 1 || !select.cte_map.map.empty()) {
		return false;
	}
	plan.partition_column = RefreshMetadata::ParseWindowColumn(partition_columns[0]).first;
	for (auto &item : select.select_list) {
		if (item->GetExpressionClass() == ExpressionClass::WINDOW) {
			RunningWindowExpr expr;
			if (!ParseRunningWindowExpression(*item, expr, plan.partition_column, plan.order_column)) {
				return false;
			}
			if (expr.rows_frame || expr.function_name == "row_number" ||
			    (!plan.window_exprs.empty() && plan.nulls_first != expr.nulls_first)) {
				return false;
			}
			plan.nulls_first = expr.nulls_first;
			plan.window_exprs.push_back(std::move(expr));
		} else {
			auto source = RunningColumn(*item);
			if (source.empty()) {
				return false;
			}
			plan.passthrough_columns.emplace_back(source, item->GetName().GetIdentifierName());
		}
	}
	for (auto &column : column_names) {
		bool found = false;
		for (auto &item : select.select_list) {
			found = found || StringUtil::CIEquals(column, item->GetName().GetIdentifierName());
		}
		if (!found) {
			return false;
		}
	}
	plan.output_columns = column_names;
	return !plan.window_exprs.empty();
}

static bool TryParseLptsRunningWindowPlan(SelectNode &select, const vector<string> &partition_columns,
                                          const vector<string> &column_names, RunningWindowPlan &plan) {
	if (select.cte_map.map.empty()) {
		return false;
	}
	auto &scan_cte = *select.cte_map.map.begin()->second;
	auto *scan = RunningSelect(*scan_cte.query_node);
	if (!scan || scan_cte.aliases.size() != scan->select_list.size()) {
		return false;
	}
	std::map<string, string> alias_to_source;
	std::map<string, string> alias_to_output;
	for (idx_t i = 0; i < scan_cte.aliases.size(); i++) {
		auto source = RunningColumn(*scan->select_list[i]);
		if (source.empty()) {
			return false;
		}
		auto alias = StringUtil::Lower(scan_cte.aliases[i].GetIdentifierName());
		plan.source_columns.push_back(source);
		alias_to_source[alias] = source;
		alias_to_output[alias] = source;
	}
	vector<string> output_names;
	for (auto &item : select.select_list) {
		if (RunningColumn(*item).empty()) {
			output_names = column_names;
			break;
		}
		output_names.push_back(item->GetName().GetIdentifierName());
	}
	plan.output_columns = output_names;
	// Resolve final output names through passthrough CTEs once. Window outputs need
	// not appear in function order, and hidden positions are appended at the end.
	std::map<string, string> final_names;
	for (auto &item : select.select_list) {
		final_names[StringUtil::Lower(RunningColumn(*item))] = item->GetName().GetIdentifierName();
	}
	vector<CommonTableExpressionInfo *> ctes;
	for (auto &entry : select.cte_map.map) {
		ctes.push_back(entry.second.get());
	}
	for (auto it = ctes.rbegin(); it != ctes.rend(); ++it) {
		auto *body = RunningSelect(*(*it)->query_node);
		if (!body || (*it)->aliases.size() != body->select_list.size()) {
			return false;
		}
		for (idx_t i = 0; i < body->select_list.size(); i++) {
			auto target = final_names.find(StringUtil::Lower((*it)->aliases[i].GetIdentifierName()));
			auto source = RunningColumn(*body->select_list[i]);
			if (target != final_names.end() && !source.empty()) {
				final_names.emplace(StringUtil::Lower(source), target->second);
			}
		}
	}
	for (auto &source : alias_to_source) {
		auto output = final_names.find(source.first);
		if (output != final_names.end()) {
			plan.passthrough_columns.emplace_back(source.second, output->second);
		}
	}
	auto window_count = output_names.size() - plan.passthrough_columns.size();
	idx_t window_idx = 0;
	string expected_partition =
	    partition_columns.empty() ? "" : RefreshMetadata::ParseWindowColumn(partition_columns[0]).first;
	string parsed_partition;
	string parsed_order;
	for (auto &entry : select.cte_map.map) {
		auto &cte = *entry.second;
		auto *body = RunningSelect(*cte.query_node);
		if (!body || cte.aliases.size() != body->select_list.size()) {
			return false;
		}
		auto &cte_aliases = cte.aliases;
		auto &cte_items = body->select_list;
		std::map<string, string> next_alias_to_output;
		idx_t first_window = plan.window_exprs.size();
		string position_column;
		for (idx_t item_idx = 0; item_idx < cte_items.size(); item_idx++) {
			auto &item = cte_items[item_idx];
			string output_alias = cte_aliases[item_idx].GetIdentifierName();
			string output_key = StringUtil::Lower(output_alias);
			if (item->GetExpressionClass() != ExpressionClass::WINDOW) {
				string source_key = StringUtil::Lower(RunningColumn(*item));
				auto passthrough = alias_to_output.find(source_key);
				if (passthrough != alias_to_output.end()) {
					next_alias_to_output[output_key] = passthrough->second;
					continue;
				}
				auto scan_passthrough = alias_to_source.find(output_key);
				if (scan_passthrough != alias_to_source.end()) {
					next_alias_to_output[output_key] = scan_passthrough->second;
					continue;
				}
				if (item->GetExpressionClass() == ExpressionClass::CASE) {
					RunningDerivedExpr derived;
					derived.output_column = output_alias;
					derived.expression = TranslateExpressionIdentifiers(*item, alias_to_output);
					if (derived.expression.empty()) {
						return false;
					}
					plan.derived_exprs.push_back(derived);
					next_alias_to_output[output_key] = derived.output_column;
					continue;
				}
				continue;
			}
			if (window_idx >= window_count) {
				return false;
			}
			RunningWindowExpr expr;
			string expr_partition;
			string expr_order;
			if (!ParseRunningWindowExpression(*item, expr, expr_partition, expr_order)) {
				return false;
			}
			auto translate = [&](const string &alias) -> string {
				auto found = alias_to_output.find(StringUtil::Lower(alias));
				return found == alias_to_output.end() ? "" : found->second;
			};
			if (expr.argument != "*") {
				expr.argument = translate(expr.argument);
			}
			expr_partition = translate(expr_partition);
			expr_order = translate(expr_order);
			if (expr.argument.empty() || expr_partition.empty() || expr_order.empty()) {
				return false;
			}
			if (!expected_partition.empty() && !StringUtil::CIEquals(expected_partition, expr_partition)) {
				return false;
			}
			if (!parsed_partition.empty() && !StringUtil::CIEquals(parsed_partition, expr_partition)) {
				return false;
			}
			if (!parsed_order.empty() && !StringUtil::CIEquals(parsed_order, expr_order)) {
				return false;
			}
			parsed_partition = expr_partition;
			parsed_order = expr_order;
			auto output = final_names.find(output_key);
			if (output == final_names.end()) {
				return false;
			}
			expr.output_column = output->second;
			window_idx++;
			if (window_idx > 1 && plan.nulls_first != expr.nulls_first) {
				return false;
			}
			plan.nulls_first = expr.nulls_first;
			if (expr.function_name == "row_number") {
				if (!StringUtil::StartsWith(expr.output_column, openivm::ROWS_POSITION_PREFIX)) {
					return false;
				}
				position_column = expr.output_column;
				plan.position_columns.push_back(position_column);
			} else {
				plan.window_exprs.push_back(expr);
			}
			next_alias_to_output[output_key] = expr.output_column;
		}
		for (idx_t i = first_window; i < plan.window_exprs.size(); i++) {
			if (plan.window_exprs[i].rows_frame) {
				if (position_column.empty()) {
					return false;
				}
				plan.window_exprs[i].position_column = position_column;
			}
		}
		alias_to_output = std::move(next_alias_to_output);
	}
	while (std::any_of(plan.source_columns.begin(), plan.source_columns.end(),
	                   [&](const string &name) { return StringUtil::CIEquals(name, plan.suffix_position); })) {
		plan.suffix_position += '_';
	}
	plan.partition_column = parsed_partition;
	plan.order_column = parsed_order;
	return !plan.window_exprs.empty() && window_idx == window_count && partition_columns.size() == 1;
}

static string QualifiedColumn(const string &alias, const string &column) {
	return alias + "." + SqlUtils::QuoteIdentifier(column);
}

static bool IsRunningDerivedArgument(const RunningWindowExpr &expr, const RunningWindowPlan &plan) {
	for (auto &derived : plan.derived_exprs) {
		if (StringUtil::CIEquals(expr.argument, derived.output_column)) {
			return true;
		}
	}
	return false;
}

static string RunningStoredColumn(const RunningWindowPlan &plan, const string &source) {
	for (auto &column : plan.passthrough_columns) {
		if (StringUtil::CIEquals(column.first, source)) {
			return column.second;
		}
	}
	return "";
}

static string RunningSeedColumn(const RunningWindowExpr &expr) {
	return "openivm_seed_" + expr.output_column;
}

static string RunningWindowClause(const RunningWindowExpr &expr, const RunningWindowPlan &plan, const string &alias) {
	string order = QualifiedColumn(alias, plan.order_column) + (plan.nulls_first ? " NULLS FIRST" : " NULLS LAST");
	if (expr.rows_frame) {
		order += ", " + QualifiedColumn(alias, plan.suffix_position);
	}
	return " OVER (PARTITION BY " + QualifiedColumn(alias, plan.partition_column) + " ORDER BY " + order +
	       (expr.rows_frame ? " ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)" : ")");
}

static string RunningLocalExprFromAlias(const RunningWindowExpr &expr, const RunningWindowPlan &plan,
                                        const string &alias) {
	string arg = expr.argument == "*" ? "*" : QualifiedColumn(alias, expr.argument);
	return StringUtil::Upper(expr.function_name) + "(" + arg + ")" + RunningWindowClause(expr, plan, alias);
}

static string RunningAvgPriorCountColumn(const RunningWindowExpr &expr) {
	return "openivm_running_count_" + expr.output_column;
}

static string RunningAdjustedExprWithSeed(const RunningWindowExpr &expr, const string &local, const string &state_col) {
	if (expr.function_name == "sum") {
		return "CASE WHEN " + state_col + " IS NULL THEN " + local + " ELSE " + state_col + " + COALESCE(" + local +
		       ", 0) END";
	}
	if (expr.function_name == "count") {
		return "COALESCE(" + state_col + ", 0) + " + local;
	}
	if (expr.function_name == "min") {
		return "CASE WHEN " + state_col + " IS NULL THEN " + local + " WHEN " + local + " IS NULL THEN " + state_col +
		       " ELSE LEAST(" + state_col + ", " + local + ") END";
	}
	if (expr.function_name == "max") {
		return "CASE WHEN " + state_col + " IS NULL THEN " + local + " WHEN " + local + " IS NULL THEN " + state_col +
		       " ELSE GREATEST(" + state_col + ", " + local + ") END";
	}
	return "";
}

static string RunningAdjustedExpr(const RunningWindowExpr &expr, const RunningWindowPlan &plan) {
	string local = RunningLocalExprFromAlias(expr, plan, "d");
	string state_col = QualifiedColumn("s", expr.output_column);
	if (expr.function_name == "avg" && expr.argument != "*") {
		string over = RunningWindowClause(expr, plan, "d");
		string sum_local = "SUM(" + QualifiedColumn("d", expr.argument) + ")" + over;
		string count_local = "COUNT(" + QualifiedColumn("d", expr.argument) + ")" + over;
		string prior_count_col = QualifiedColumn("s", RunningAvgPriorCountColumn(expr));
		string prior_count = "COALESCE(" + prior_count_col + ", 0)";
		return "(COALESCE(" + state_col + ", 0) + COALESCE(" + sum_local + ", 0)) / NULLIF(" + prior_count + " + " +
		       count_local + ", 0)";
	}
	return RunningAdjustedExprWithSeed(expr, local, state_col);
}

static string BuildRunningWindowSuffixRefreshSQL(const string &view_name, const string &view_query_sql,
                                                 const string &delta_ts_filter, const string &catalog_prefix,
                                                 const vector<string> &partition_columns,
                                                 const vector<WindowPartitionDeltaSpec> &partition_delta_specs,
                                                 const vector<string> &column_names, bool emit_cascade_delta) {
	if (partition_delta_specs.size() != 1) {
		return "";
	}
	vector<string> visible_column_names;
	for (auto &col : column_names) {
		if (!StringUtil::CIEquals(col, openivm::MULTIPLICITY_COL) &&
		    !StringUtil::CIEquals(col, openivm::TIMESTAMP_COL)) {
			visible_column_names.push_back(col);
		}
	}
	auto statement = SqlUtils::TryParseSelect(view_query_sql);
	auto *select = statement ? RunningSelect(*statement->node) : nullptr;
	if (!select) {
		return "";
	}
	RunningWindowPlan plan;
	if (!TryParseRunningWindowPlan(*select, partition_columns, visible_column_names, plan)) {
		plan = RunningWindowPlan();
		if (!TryParseLptsRunningWindowPlan(*select, partition_columns, visible_column_names, plan)) {
			return "";
		}
	}
	auto stored_order = RunningStoredColumn(plan, plan.order_column);
	if (stored_order.empty()) {
		return "";
	}
	for (auto &expr : plan.window_exprs) {
		if (expr.function_name == "avg" && RunningStoredColumn(plan, expr.argument).empty()) {
			return "";
		}
	}
	const auto &spec = partition_delta_specs[0];
	if (!StringUtil::CIEquals(spec.output_column, plan.partition_column)) {
		return "";
	}
	string delta_q = spec.delta_table_sql.empty() ? SqlUtils::QuoteIdentifier(spec.delta_table) : spec.delta_table_sql;
	string data_table = catalog_prefix + SqlUtils::QuoteIdentifier(IncrementalTableNames::DataTableName(view_name));
	string affected_table = SqlUtils::QuoteIdentifier("openivm_run_affected_" + view_name);
	string bounds_table = SqlUtils::QuoteIdentifier("openivm_run_bounds_" + view_name);
	string fast_table = SqlUtils::QuoteIdentifier("openivm_run_fast_" + view_name);
	string fallback_table = SqlUtils::QuoteIdentifier("openivm_run_fallback_" + view_name);
	string state_table = SqlUtils::QuoteIdentifier("openivm_run_state_" + view_name);
	string delta_table = catalog_prefix + SqlUtils::QuoteIdentifier(SqlUtils::DeltaName(view_name));
	string old_temp_table = SqlUtils::QuoteIdentifier(string(openivm::TEMP_TABLE_PREFIX) + view_name);
	string new_temp_table = SqlUtils::QuoteIdentifier(string("openivm_new_") + view_name);
	string portable_delta_ts_filter = SparkPortableRefreshSQL(delta_ts_filter);
	string delta_filter = portable_delta_ts_filter.empty() ? "" : " AND " + portable_delta_ts_filter;
	string delta_positive = QualifiedColumn("d", openivm::MULTIPLICITY_COL) + " > 0" + delta_filter;
	string part_q = SqlUtils::QuoteIdentifier(plan.partition_column);
	string order_q = SqlUtils::QuoteIdentifier(plan.order_column);
	string key_match_d_fk = SqlUtils::BuildNullSafeMatch(vector<string> {plan.partition_column}, "d", "fk");
	string affected_data_filter =
	    BuildAffectedTableFilter(vector<string> {plan.partition_column}, "dt", affected_table);

	string sql;
	sql += "CREATE OR REPLACE TEMP TABLE " + affected_table + " AS\nSELECT DISTINCT " +
	       QualifiedColumn("d", plan.partition_column) + " AS " + part_q + "\nFROM " + delta_q + " d\nWHERE " +
	       delta_positive + ";\n\n";
	// One scan supplies both append bounds and seeds. AVG retains its exact sum
	// and count instead of reconstructing a sum from an already rounded mean.
	string order = QualifiedColumn("dt", stored_order);
	string seeds = "dt." + part_q + ", MAX(" + order +
	               ") AS openivm_running_max, "
	               "COUNT(*) AS openivm_running_count, COUNT(*)-COUNT(" +
	               order + ") AS openivm_running_nulls";
	bool rows_only = true;
	for (auto &expr : plan.window_exprs) {
		rows_only = rows_only && expr.rows_frame;
		string value = QualifiedColumn("dt", expr.output_column);
		string seed;
		if (expr.function_name == "avg") {
			auto argument = QualifiedColumn("dt", RunningStoredColumn(plan, expr.argument));
			seed = "SUM(" + argument + ")";
			seeds += ", COUNT(" + argument + ") AS " + SqlUtils::QuoteIdentifier(RunningAvgPriorCountColumn(expr));
		} else if (expr.rows_frame) {
			seed = "MAX_BY(" + value + ", " + QualifiedColumn("dt", expr.position_column) + ")";
		} else {
			// RANGE peers have identical cumulative outputs, including NULL peers.
			auto nonnull = "MAX_BY(" + value + ", " + order + ")";
			auto nulls = "MAX(CASE WHEN " + order + " IS NULL THEN " + value + " END)";
			seed = "COALESCE(" + (plan.nulls_first ? nonnull + ", " + nulls : nulls + ", " + nonnull) + ")";
		}
		seeds += ", " + seed + " AS " + SqlUtils::QuoteIdentifier(expr.output_column);
	}
	sql += "CREATE OR REPLACE TEMP TABLE " + state_table + " AS SELECT " + seeds + " FROM " + data_table +
	       " dt WHERE " + affected_data_filter + " GROUP BY dt." + part_q + ";\n\n";
	string old_null =
	    plan.nulls_first ? "m.openivm_running_nulls = m.openivm_running_count" : "m.openivm_running_nulls > 0";
	string new_null = plan.nulls_first ? "b.openivm_running_delta_nulls > 0"
	                                   : "b.openivm_running_delta_nulls = b.openivm_running_delta_count";
	string advances = "CASE WHEN m.openivm_running_count IS NULL THEN true WHEN (" + old_null + ") AND (" + new_null +
	                  ") THEN " + (rows_only ? "true" : "false") + " WHEN (" + old_null + ") <> (" + new_null +
	                  ") THEN " + (plan.nulls_first ? "(" + old_null + ")" : "(" + new_null + ")") +
	                  " ELSE b.openivm_running_delta_min_order " + (rows_only ? ">= " : "> ") +
	                  "m.openivm_running_max END";
	sql += "CREATE OR REPLACE TEMP TABLE " + bounds_table + " AS\nWITH delta_min AS (\n SELECT d." + part_q +
	       ", MIN(d." + order_q +
	       ") AS openivm_running_delta_min_order, COUNT(*) AS openivm_running_delta_count, "
	       "COUNT(*)-COUNT(d." +
	       order_q + ") AS openivm_running_delta_nulls FROM " + delta_q + " d WHERE " + delta_positive +
	       " GROUP BY d." + part_q + "\n) SELECT b." + part_q + ", " + advances +
	       " AS openivm_running_append FROM delta_min b LEFT JOIN " + state_table + " m ON b." + part_q +
	       " IS NOT DISTINCT FROM m." + part_q + ";\n\n";
	sql += "CREATE OR REPLACE TEMP TABLE " + fast_table + " AS SELECT " + part_q + " FROM " + bounds_table +
	       " WHERE openivm_running_append;\n\n";
	sql += "CREATE OR REPLACE TEMP TABLE " + fallback_table + " AS SELECT " + part_q + " FROM " + bounds_table +
	       " WHERE NOT openivm_running_append;\n\n";
	string suffix_table;
	if (!plan.position_columns.empty()) {
		suffix_table = SqlUtils::QuoteIdentifier("openivm_run_suffix_" + view_name);
		string order = QualifiedColumn("d", plan.order_column) + (plan.nulls_first ? " NULLS FIRST" : " NULLS LAST");
		// Materialize positions once so repeated data/cascade statements use the
		// same peer order, independent of join or parallel scan scheduling.
		sql += "CREATE OR REPLACE TEMP TABLE " + suffix_table + " AS SELECT " +
		       SqlUtils::JoinQualifiedQuotedColumns(plan.source_columns, "d") + ", d." + openivm::MULTIPLICITY_COL +
		       ", d." + openivm::TIMESTAMP_COL +
		       ", "
		       "COALESCE(s.openivm_running_count,0) + ROW_NUMBER() OVER (PARTITION BY d." +
		       part_q + " ORDER BY " + order + ") AS " + SqlUtils::QuoteIdentifier(plan.suffix_position) + " FROM " +
		       delta_q + " d JOIN " + fast_table + " fk ON " + key_match_d_fk + " LEFT JOIN " + state_table +
		       " s ON d." + part_q + " IS NOT DISTINCT FROM s." + part_q + " WHERE " + delta_positive + ";\n\n";
		delta_q = suffix_table;
	}
	// Apply the partition restriction at the source, before blocking window operators.
	// The suffix parser proved that every window uses this same partition key.
	auto *scan = select->cte_map.map.empty() ? select : RunningSelect(*select->cte_map.map.begin()->second->query_node);
	D_ASSERT(scan && !scan->where_clause);
	auto &source = scan->from_table->Cast<BaseTableRef>();
	auto source_alias = source.alias.empty() ? source.Table().GetIdentifierName() : source.alias.GetIdentifierName();
	auto predicate = "EXISTS (SELECT 1 FROM " + fallback_table + " openivm_aff WHERE " +
	                 QualifiedColumn("openivm_aff", plan.partition_column) + " IS NOT DISTINCT FROM " +
	                 QualifiedColumn(source_alias, spec.source_column) + ")";
	auto filters = Parser::GetBuiltinParser().ParseExpressionList(predicate);
	scan->where_clause = std::move(filters[0]);
	string fallback_query = statement->ToString();
	OPENIVM_DEBUG_PRINT("[CompileWindowSuffixExtend] Pushed fallback partition filter into source scan\n");
	string fallback_keys = "SELECT " + part_q + " FROM " + fallback_table;
	string fallback_target_match =
	    SqlUtils::BuildNullSafeMatch(vector<string> {plan.partition_column}, "openivm_aff", "openivm_target");
	string fallback_recompute_match =
	    SqlUtils::BuildNullSafeMatch(vector<string> {plan.partition_column}, "openivm_aff", "openivm_recompute");
	if (emit_cascade_delta) {
		sql += BuildSnapshotDeltaRefreshSQL(
		    data_table, fallback_query, delta_table, old_temp_table, new_temp_table,
		    BuildAffectedTableFilter(vector<string> {plan.partition_column}, "openivm_target", fallback_table));
	} else {
		sql +=
		    BuildAffectedKeyRefreshSQL(data_table, fallback_query, fallback_keys, "openivm_target", "openivm_recompute",
		                               "openivm_aff", fallback_target_match, fallback_recompute_match);
	}

	auto emit_column_names = plan.output_columns.empty() ? visible_column_names : plan.output_columns;
	string insert_cols = SqlUtils::JoinQuotedColumns(emit_column_names);
	auto append_output = [](string &list, const string &expression, const string &name) {
		if (!list.empty()) {
			list += ", ";
		}
		list += expression + " AS " + SqlUtils::QuoteIdentifier(name);
	};
	string suffix_query;
	if (!plan.derived_exprs.empty()) {
		vector<const RunningWindowExpr *> level1_exprs;
		vector<const RunningWindowExpr *> level3_exprs;
		for (auto &expr : plan.window_exprs) {
			if (IsRunningDerivedArgument(expr, plan)) {
				if (expr.function_name != "max") {
					return "";
				}
				level3_exprs.push_back(&expr);
			} else {
				level1_exprs.push_back(&expr);
			}
		}
		if (level1_exprs.empty() || level3_exprs.empty()) {
			return "";
		}
		bool has_partition = false;
		bool has_order = false;
		for (auto &pass : plan.passthrough_columns) {
			has_partition = has_partition || StringUtil::CIEquals(pass.second, plan.partition_column);
			has_order = has_order || StringUtil::CIEquals(pass.second, plan.order_column);
		}
		if (!has_partition || !has_order) {
			return "";
		}
		string l1_select;

		for (auto &pass : plan.passthrough_columns) {
			append_output(l1_select, QualifiedColumn("d", pass.first), pass.second);
		}
		for (auto *expr : level1_exprs) {
			append_output(l1_select, RunningAdjustedExpr(*expr, plan), expr->output_column);
		}
		for (auto *expr : level3_exprs) {
			append_output(l1_select, QualifiedColumn("s", expr->output_column), RunningSeedColumn(*expr));
		}
		if (!plan.position_columns.empty()) {
			append_output(l1_select, QualifiedColumn("d", plan.suffix_position), plan.suffix_position);
		}
		string lflags_select = "*";
		for (auto &derived : plan.derived_exprs) {
			lflags_select += ", " + derived.expression + " AS " + SqlUtils::QuoteIdentifier(derived.output_column);
		}
		string l3_select;

		for (auto &pass : plan.passthrough_columns) {
			append_output(l3_select, QualifiedColumn("f", pass.second), pass.second);
		}
		for (auto *expr : level1_exprs) {
			append_output(l3_select, QualifiedColumn("f", expr->output_column), expr->output_column);
		}
		for (auto *expr : level3_exprs) {
			string local = RunningLocalExprFromAlias(*expr, plan, "f");
			string adjusted = RunningAdjustedExprWithSeed(*expr, local, QualifiedColumn("f", RunningSeedColumn(*expr)));
			if (adjusted.empty()) {
				return "";
			}
			append_output(l3_select, adjusted, expr->output_column);
		}
		for (auto &position : plan.position_columns) {
			append_output(l3_select, QualifiedColumn("f", plan.suffix_position), position);
		}
		string final_select = SqlUtils::JoinQualifiedQuotedColumns(emit_column_names, "r");
		string state_match = SqlUtils::BuildNullSafeMatch(vector<string> {plan.partition_column}, "d", "s");
		suffix_query = "WITH openivm_l1 AS (\n  SELECT " + l1_select + "\n  FROM " + delta_q + " d\n  JOIN " +
		               fast_table + " fk ON " + key_match_d_fk + "\n  LEFT JOIN " + state_table + " s ON " +
		               state_match + "\n  WHERE " + delta_positive + "\n), openivm_flags AS (\n  SELECT " +
		               lflags_select + "\n  FROM openivm_l1\n), openivm_l3 AS (\n  SELECT " + l3_select +
		               "\n  FROM openivm_flags f\n)\nSELECT " + final_select + "\nFROM openivm_l3 r";
	} else {
		string select_list;
		for (idx_t i = 0; i < emit_column_names.size(); i++) {
			if (i > 0) {
				select_list += ", ";
			}
			string expr_sql;
			for (auto &pass : plan.passthrough_columns) {
				if (StringUtil::CIEquals(emit_column_names[i], pass.second)) {
					expr_sql = QualifiedColumn("d", pass.first);
					break;
				}
			}
			for (auto &expr : plan.window_exprs) {
				if (StringUtil::CIEquals(emit_column_names[i], expr.output_column)) {
					expr_sql = RunningAdjustedExpr(expr, plan);
					break;
				}
			}
			for (auto &position : plan.position_columns) {
				if (StringUtil::CIEquals(emit_column_names[i], position)) {
					expr_sql = QualifiedColumn("d", plan.suffix_position);
				}
			}
			if (expr_sql.empty()) {
				return "";
			}
			select_list += expr_sql + " AS " + SqlUtils::QuoteIdentifier(emit_column_names[i]);
		}
		string state_match = SqlUtils::BuildNullSafeMatch(vector<string> {plan.partition_column}, "d", "s");
		suffix_query = "SELECT " + select_list + "\nFROM " + delta_q + " d\nJOIN " + fast_table + " fk ON " +
		               key_match_d_fk + "\nLEFT JOIN " + state_table + " s ON " + state_match + "\nWHERE " +
		               delta_positive;
	}
	// Materialize the computed suffix once, including its window calculations,
	// so data and cascade consumers share both the work and the chosen peer order.
	string result_table = SqlUtils::QuoteIdentifier("openivm_run_result_" + view_name);
	sql += "CREATE OR REPLACE TEMP TABLE " + result_table + " AS " + suffix_query + ";\n";
	sql += "INSERT INTO " + data_table + " (" + insert_cols + ") SELECT * FROM " + result_table + ";\n";
	if (emit_cascade_delta) {
		sql += "INSERT INTO " + delta_table + " SELECT *, CAST(1 AS INTEGER), " + string(openivm::UTC_NOW_SQL) +
		       " FROM " + result_table + ";\n";
	}
	for (auto &table :
	     {result_table, suffix_table, state_table, fallback_table, fast_table, bounds_table, affected_table}) {
		if (!table.empty()) {
			sql += "DROP TABLE IF EXISTS " + table + ";\n";
		}
	}
	OPENIVM_DEBUG_PRINT("[CompileWindowSuffixExtend] view=%s partition=%s order=%s window_exprs=%zu\n",
	                    view_name.c_str(), plan.partition_column.c_str(), plan.order_column.c_str(),
	                    plan.window_exprs.size());
	return sql;
}

static string CreateAuxTablePrefix(const string &target_table, bool replace) {
	return string(replace ? "CREATE OR REPLACE TABLE " : "CREATE TABLE IF NOT EXISTS ") + target_table;
}

// Returns the SELECT of the right side's row count and NULL-key count, shared by the semi/anti aux state and its
// stats table so both always agree.
static string RightStatsSelectSQL(const string &right_source, const string &right_alias, const string &right_filter,
                                  const string &null_aware_right_expr) {
	return "SELECT count(*)::BIGINT AS _right_count, count(*) FILTER (WHERE " + null_aware_right_expr +
	       " IS NULL)::BIGINT AS _right_null_count FROM " + right_source + " " + right_alias +
	       (right_filter.empty() ? "" : " WHERE " + right_filter);
}

static void BuildAliasedSourceLists(const vector<string> &cols, const vector<string> &source_exprs, string &select_list,
                                    string &group_list, const string &fallback_alias = string()) {
	select_list.clear();
	group_list.clear();
	for (idx_t i = 0; i < cols.size(); i++) {
		if (i > 0) {
			select_list += ", ";
			group_list += ", ";
		}
		// Without a source expression, use the column itself (qualified and quoted under an alias).
		string expr = i < source_exprs.size() && !source_exprs[i].empty() ? source_exprs[i]
		              : fallback_alias.empty()                            ? cols[i]
		                                       : fallback_alias + "." + SqlUtils::QuoteIdentifier(cols[i]);
		select_list += expr + " AS " + SqlUtils::QuoteIdentifier(cols[i]);
		group_list += expr;
	}
}

static bool VisitQualifiedAlias(ParsedExpression &expression, const string &alias, const string *replacement) {
	bool found = false;
	ParsedExpressionIterator::VisitExpressionMutable<ColumnRefExpression>(expression, [&](ColumnRefExpression &column) {
		if (column.ColumnNames().size() >= 2 &&
		    StringUtil::CIEquals(column.ColumnNames()[0].GetIdentifierName(), alias)) {
			found = true;
			if (replacement) {
				column.ColumnNamesMutable()[0] = Identifier(*replacement);
			}
		}
	});
	return found;
}

static string RewriteQualifiedAliasPrefix(const string &expr, const string &source_alias, const string &target_alias) {
	auto expressions = Parser::GetBuiltinParser().ParseExpressionList(expr);
	D_ASSERT(expressions.size() == 1);
	VisitQualifiedAlias(*expressions[0], source_alias, &target_alias);
	return RefreshExpressionSQL(*expressions[0]);
}

static bool ReferencesQualifiedAlias(const string &expr, const string &alias) {
	if (expr.empty()) {
		return false;
	}
	auto expressions = Parser::GetBuiltinParser().ParseExpressionList(expr);
	D_ASSERT(expressions.size() == 1);
	return VisitQualifiedAlias(*expressions[0], alias, nullptr);
}

// An uncorrelated NOT IN shares one set of right counts; a right filter or a NOT IN expression that
// reads the left tuple gives every tuple its own.
static bool CorrelatedRightCounts(const string &right_filter, const string &right_expr, const string &left_alias) {
	return ReferencesQualifiedAlias(right_filter, left_alias) || ReferencesQualifiedAlias(right_expr, left_alias);
}

// expr with the left alias renamed to target_alias; "true" for an empty expr (no condition).
static string RightConditionFor(const string &expr, const string &left_alias, const string &target_alias) {
	return expr.empty() ? "true" : RewriteQualifiedAliasPrefix(expr, left_alias, target_alias);
}

} // namespace

vector<string> PartitionOutputColumns(const vector<string> &partition_columns) {
	vector<string> output_columns;
	output_columns.reserve(partition_columns.size());
	for (auto &partition_column : partition_columns) {
		output_columns.push_back(RefreshMetadata::ParseWindowColumn(partition_column).first);
	}
	return output_columns;
}

string DistinctSelectionInputSQL(const RefreshMetadata::DistinctAuxMeta &meta, const string &candidate_table) {
	const auto count = "openivm_candidates." + SqlUtils::QuoteIdentifier(meta.InternalColumn("_count"));
	vector<string> columns;
	for (idx_t i = 0; i < meta.selected_source_columns.size(); i++) {
		columns.push_back("openivm_candidates." + SqlUtils::QuoteIdentifier(meta.cols[i]) + " AS " +
		                  SqlUtils::QuoteIdentifier(meta.selected_source_columns[i]));
	}
	auto candidates = "(SELECT " + StringUtil::Join(columns, ", ") + " FROM " + candidate_table +
	                  " openivm_candidates CROSS JOIN generate_series(1, " + count + ") openivm_copies WHERE " + count +
	                  " > 0)";
	return SqlUtils::ReplaceTableReferences(meta.selected_input_sql, "openivm_topk_candidates", candidates);
}

string BuildDistinctSelectionCreateSQL(const string &target_table, const RefreshMetadata::DistinctAuxMeta &meta,
                                       const string &candidate_table) {
	return "CREATE OR REPLACE TABLE " + target_table + " AS " + DistinctSelectionInputSQL(meta, candidate_table);
}

string BuildDistinctAuxStateCreateSQL(const string &target_table, const RefreshMetadata::DistinctAuxMeta &meta,
                                      const string &source_relation, bool replace) {
	const auto count_column = SqlUtils::QuoteIdentifier(meta.InternalColumn("_count"));
	string select_list;
	string group_list;
	BuildAliasedSourceLists(meta.cols, meta.source_exprs, select_list, group_list);
	string filter = meta.filter.empty() ? "" : " WHERE " + meta.filter;
	if (meta.representative_input) {
		const auto selected_column = SqlUtils::QuoteIdentifier(meta.InternalColumn("openivm_selected"));
		auto original_cols = SqlUtils::JoinQuotedColumns(meta.selected_source_columns);
		vector<string> selected_values {original_cols};
		vector<string> identity_match;
		for (idx_t i = 0; i < meta.selected_identity_exprs.size(); i++) {
			auto identity_column = SqlUtils::QuoteIdentifier(meta.cols[meta.selected_source_columns.size() + i]);
			selected_values.push_back(meta.selected_identity_exprs[i] + " AS " + identity_column);
			identity_match.push_back("r." + identity_column + " IS NOT DISTINCT FROM c." + identity_column);
		}
		return CreateAuxTablePrefix(target_table, replace) + " AS WITH openivm_input AS MATERIALIZED (SELECT " +
		       select_list + " FROM " + source_relation + filter + "), openivm_counts AS (SELECT " +
		       SqlUtils::JoinQuotedColumns(meta.cols) + ", COUNT(*)::BIGINT AS " + count_column +
		       " FROM openivm_input GROUP BY " + SqlUtils::JoinQuotedColumns(meta.cols) +
		       "), openivm_representatives AS (SELECT " + meta.RepresentativeKeys({}, true) +
		       " FROM openivm_input GROUP BY " + meta.RepresentativeKeys() + "), openivm_selected AS (SELECT " +
		       StringUtil::Join(selected_values, ", ") + " FROM openivm_representatives) SELECT c.*, (" +
		       StringUtil::Join(identity_match, " AND ") + ") AS " + selected_column +
		       " FROM openivm_counts c JOIN openivm_selected r ON " + meta.RepresentativeMatch("c", "r");
	}
	string counts = ", count(*)::BIGINT AS " + count_column;
	for (auto &entry : RefreshMetadata::DistinctSignCountColumns(meta)) {
		auto index = std::find(meta.cols.begin(), meta.cols.end(), entry.first) - meta.cols.begin();
		auto value = meta.source_exprs.empty() ? SqlUtils::QuoteIdentifier(entry.first) : meta.source_exprs[index];
		counts += ", COUNT(CASE WHEN " + SqlUtils::NegativeZeroSQL(value) + " THEN 1 ELSE NULL END)::BIGINT AS " +
		          SqlUtils::QuoteIdentifier(entry.second);
	}
	return CreateAuxTablePrefix(target_table, replace) + " AS SELECT " + select_list + counts + " FROM " +
	       source_relation + filter + " GROUP BY " + group_list;
}

string CompileDistinctIncremental(const string &view_name, const RefreshMetadata::DistinctAuxMeta &meta,
                                  const string &delta_source, const string &last_update,
                                  const vector<string> &column_names, AggregateGroupsOptions options,
                                  const DerivedAggregateOutputInfo &derived_outputs,
                                  const std::function<string(const string &)> &render_input_expression,
                                  const string &selected_input_relation) {
	const auto count_column = SqlUtils::QuoteIdentifier(meta.InternalColumn("_count"));
	const auto delta_count_column = SqlUtils::QuoteIdentifier(meta.InternalColumn("dmult"));
	const auto weight_column = SqlUtils::QuoteIdentifier(meta.InternalColumn("dd"));
	auto &aux_table = meta.aux_table;
	auto &distinct_cols = meta.cols;
	auto &source_exprs = meta.source_exprs;
	auto &filter_sql = meta.filter;
	auto &sum_arg = meta.sum_arg;
	auto &sum_out = meta.sum_out;
	if (distinct_cols.empty() || sum_arg.empty() || sum_out.empty()) {
		throw InternalException("CompileDistinctIncremental called with incomplete metadata for view '%s'", view_name);
	}
	auto &catalog_prefix = options.catalog_prefix;
	auto &group_columns = options.group_column_names;
	string aux_q = catalog_prefix + SqlUtils::QuoteIdentifier(aux_table);
	string delta_q = DeltaSourceRef(delta_source, catalog_prefix);
	string sum_arg_q = SqlUtils::QuoteIdentifier(sum_arg);

	string distinct_cols_csv = SqlUtils::JoinQuotedColumns(distinct_cols);
	string distinct_cols_csv_i = SqlUtils::JoinQualifiedQuotedColumns(distinct_cols, "i");
	string source_select;
	string source_group;
	BuildAliasedSourceLists(distinct_cols, source_exprs, source_select, source_group);

	string dinput_table = "openivm_dinput_" + view_name;
	string ts_filter = " WHERE " + SqlUtils::DeltaSinceWatermarkSQL(last_update);
	string filter_clause = filter_sql.empty() ? "" : " AND (" + filter_sql + ")";

	// One delta row per input tuple. Floating inputs also carry the weight of their
	// -0.0 rows: SQL equality groups both zeros, so the aux state counts the negative
	// ones and derives the stored representative from those counts.
	auto sign_counts = RefreshMetadata::DistinctSignCountColumns(meta);
	D_ASSERT(sign_counts.empty() || meta.selected_input_sql.empty());
	const string mult = openivm::MULTIPLICITY_COL;
	const string mult_sum = "CAST(SUM(" + mult + ") AS BIGINT)";
	vector<string> delta_states {mult_sum + " AS " + delta_count_column};
	vector<string> keep {mult_sum + " <> 0"};
	vector<string> state_names {count_column};
	vector<string> state_values {"i." + delta_count_column};
	vector<string> state_updates {count_column + " = _aux." + count_column + " + i." + delta_count_column};
	for (auto &entry : sign_counts) {
		auto counter = SqlUtils::QuoteIdentifier(entry.second);
		auto negative = "CAST(SUM(" + mult + " * CASE WHEN " +
		                SqlUtils::NegativeZeroSQL(SqlUtils::QuoteIdentifier(entry.first), options.dialect) +
		                " THEN 1 ELSE 0 END) AS BIGINT)";
		delta_states.push_back(negative + " AS " + counter);
		keep.push_back(negative + " <> 0");
		state_names.push_back(counter);
		state_values.push_back("i." + counter);
		state_updates.push_back(counter + " = COALESCE(_aux." + counter + ", 0) + i." + counter);
	}
	string dinput_query = "SELECT " + distinct_cols_csv + ", " + StringUtil::Join(delta_states, ", ") +
	                      " FROM (SELECT " + source_select + ", " + mult + " FROM " + delta_q + ts_filter +
	                      filter_clause + ") openivm_signed_input GROUP BY " + distinct_cols_csv + " HAVING " +
	                      StringUtil::Join(keep, " OR ");
	string sql =
	    "CREATE OR REPLACE TEMP TABLE " + SqlUtils::QuoteIdentifier(dinput_table) + " AS " + dinput_query + ";\n\n";

	string aux_match_aliased = SqlUtils::BuildNullSafeMatch(distinct_cols, "_aux", "i");
	string update_aux = "MERGE INTO " + aux_q + " _aux USING " + SqlUtils::QuoteIdentifier(dinput_table) + " i ON " +
	                    aux_match_aliased + "\nWHEN MATCHED THEN UPDATE SET " + StringUtil::Join(state_updates, ", ") +
	                    "\nWHEN NOT MATCHED AND i." + delta_count_column + " > 0 THEN INSERT (" + distinct_cols_csv +
	                    ", " + StringUtil::Join(state_names, ", ") + ") VALUES (" + distinct_cols_csv_i + ", " +
	                    StringUtil::Join(state_values, ", ") + ");\n\n";

	// Join each touched tuple to its aux state once. A tuple enters (+1) or leaves (-1)
	// the DISTINCT set when its support crosses zero; a floating zero whose representative
	// changes sign is retracted with its old sign and re-inserted with its new one.
	auto old_count = SqlUtils::QuoteIdentifier(meta.InternalColumn("openivm_old_count"));
	auto new_count = SqlUtils::QuoteIdentifier(meta.InternalColumn("openivm_new_count"));
	string old_count_value = "COALESCE(_aux." + count_column + ", 0)";
	vector<string> joined {distinct_cols_csv_i, old_count_value + " AS " + old_count,
	                       old_count_value + " + i." + delta_count_column + " AS " + new_count};
	vector<string> old_values;
	vector<string> new_values;
	vector<string> changes;
	for (idx_t index = 0; index < distinct_cols.size(); index++) {
		auto quoted = SqlUtils::QuoteIdentifier(distinct_cols[index]);
		auto sign = std::find_if(sign_counts.begin(), sign_counts.end(), [&](const pair<string, string> &entry) {
			return entry.first == distinct_cols[index];
		});
		if (sign == sign_counts.end()) {
			old_values.push_back(quoted);
			new_values.push_back(quoted);
			continue;
		}
		auto counter = SqlUtils::QuoteIdentifier(sign->second);
		auto negative = "COALESCE(_aux." + counter + ", 0)";
		auto old_value = SqlUtils::QuoteIdentifier(meta.InternalColumn("openivm_old_" + to_string(index)));
		auto new_value = SqlUtils::QuoteIdentifier(meta.InternalColumn("openivm_new_" + to_string(index)));
		joined.push_back(SqlUtils::FloatingRepresentativeSQL("_aux." + quoted, negative, old_count_value) + " AS " +
		                 old_value);
		joined.push_back(SqlUtils::FloatingRepresentativeSQL(
		                     "COALESCE(_aux." + quoted + ", i." + quoted + ")", negative + " + i." + counter,
		                     "(" + old_count_value + " + i." + delta_count_column + ")") +
		                 " AS " + new_value);
		old_values.push_back(old_value + " AS " + quoted);
		new_values.push_back(new_value + " AS " + quoted);
		// Both representatives share the zero value; only a sign-only change needs a retraction.
		changes.push_back(SqlUtils::NegativeZeroSQL(old_value, options.dialect) + " <> " +
		                  SqlUtils::NegativeZeroSQL(new_value, options.dialect));
	}
	auto changed = changes.empty() ? "FALSE" : StringUtil::Join(changes, " OR ");
	auto materialized = options.dialect == SqlDialect::DUCKDB ? "MATERIALIZED " : "";
	string ddist_cte = "WITH ddist AS (WITH openivm_dj AS " + string(materialized) + "(SELECT " +
	                   StringUtil::Join(joined, ", ") + " FROM " + SqlUtils::QuoteIdentifier(dinput_table) +
	                   " i LEFT JOIN " + aux_q + " _aux ON " + aux_match_aliased + ") SELECT " +
	                   StringUtil::Join(old_values, ", ") + ", -1::INTEGER AS " + weight_column +
	                   " FROM openivm_dj WHERE " + old_count + " > 0 AND (" + new_count + " <= 0 OR " + changed +
	                   ") UNION ALL SELECT " + StringUtil::Join(new_values, ", ") + ", 1::INTEGER AS " + weight_column +
	                   " FROM openivm_dj WHERE " + new_count + " > 0 AND (" + old_count + " = 0 OR " + changed + "))\n";
	OPENIVM_DEBUG_PRINT("[CompileDistinctIncremental] Maintaining sign counts for %zu DISTINCT inputs\n",
	                    sign_counts.size());
	auto selection_table = meta.SelectionTable();
	string selected_old = selection_table.empty() ? SqlUtils::QuoteIdentifier("openivm_selected_old_" + view_name)
	                                              : catalog_prefix + SqlUtils::QuoteIdentifier(selection_table);
	string selected_new = SqlUtils::QuoteIdentifier("openivm_selected_new_" + view_name);
	if (!meta.selected_input_sql.empty()) {
		// Differentiate the bounded input after integrating source deltas into its candidate bag.
		// Both eviction and refill rows reach the aggregate, even for an insert-only source batch.
		if (selection_table.empty()) {
			sql += "CREATE OR REPLACE TEMP TABLE " + selected_old + " AS " + meta.selected_input_sql + ";\n";
		}
		sql += update_aux;
		if (meta.representative_input) {
			const auto selected_column = SqlUtils::QuoteIdentifier(meta.InternalColumn("openivm_selected"));
			const auto chosen_column = SqlUtils::QuoteIdentifier(meta.InternalColumn("openivm_chosen"));
			vector<string> identity_columns;
			for (idx_t i = meta.selected_source_columns.size(); i < meta.cols.size(); i++) {
				identity_columns.push_back(meta.cols[i]);
			}
			string touched;
			if (!meta.repair_representative_collations) {
				touched = " SEMI JOIN " + SqlUtils::QuoteIdentifier(dinput_table) + " i ON " +
				          meta.RepresentativeMatch("a", "i");
			}
			// Retain a chosen tuple while it has support. Re-rank only delta-touched
			// equivalence classes after count integration; an upgrade corrects all old classes once.
			sql += "MERGE INTO " + aux_q + " a USING (SELECT a.*, ROW_NUMBER() OVER (PARTITION BY " +
			       meta.RepresentativeKeys("a") + " ORDER BY a." + selected_column + " DESC NULLS LAST, " +
			       SqlUtils::JoinQualifiedQuotedColumns(identity_columns, "a") + ") = 1 AS " + chosen_column +
			       " FROM " + aux_q + " a" + touched + " WHERE a." + count_column + " > 0) r ON " +
			       SqlUtils::BuildNullSafeMatch(meta.cols, "a", "r") + " WHEN MATCHED AND a." + selected_column +
			       " IS DISTINCT FROM r." + chosen_column + " THEN UPDATE SET " + selected_column + " = r." +
			       chosen_column + ";\n";
			OPENIVM_DEBUG_PRINT("[CompileDistinctIncremental] Retaining supported DISTINCT representatives\n");
		}
		sql += "CREATE OR REPLACE TEMP TABLE " + selected_new + " AS " + meta.selected_input_sql + ";\n";
		auto selected_rows = [&](const string &table) {
			vector<string> columns {"*"};
			for (idx_t i = 0; i < meta.selected_identity_exprs.size(); i++) {
				auto expression = render_input_expression ? render_input_expression(meta.selected_identity_exprs[i])
				                                          : meta.selected_identity_exprs[i];
				columns.push_back(
				    expression + " AS " +
				    SqlUtils::QuoteIdentifier(meta.InternalColumn("openivm_selected_identity_" + to_string(i))));
			}
			return "SELECT " + StringUtil::Join(columns, ", ") + " FROM " + table;
		};
		auto selected_columns = SqlUtils::JoinQuotedColumns(meta.selected_input_columns);
		ddist_cte = "WITH ddist AS (SELECT " + selected_columns + " , -1::INTEGER AS " + weight_column + " FROM (" +
		            selected_rows(selected_old) + " EXCEPT ALL " + selected_rows(selected_new) +
		            ") openivm_lost UNION ALL SELECT " + selected_columns + " , 1::INTEGER AS " + weight_column +
		            " FROM (" + selected_rows(selected_new) + " EXCEPT ALL " + selected_rows(selected_old) +
		            ") openivm_gained)\n";
		OPENIVM_DEBUG_PRINT("[CompileDistinctIncremental] Differentiating maintained selection for %s\n",
		                    view_name.c_str());
	}

	// DISTINCT emits signed tuple transitions. Feed their raw SUM/COUNT inputs to
	// the shared aggregate compiler, which owns NULL handling and output finalization.
	unordered_map<string, string> input_types;
	for (auto &input : derived_outputs.inputs) {
		input_types[input.output_column] = input.aggregate_type;
	}
	unordered_map<string, string> group_expressions;
	for (auto &group : meta.group_inputs) {
		group_expressions[group.output_column] = group.expression_sql;
	}
	bool finite_sum =
	    std::any_of(derived_outputs.inputs.begin(), derived_outputs.inputs.end(), [](const AggregateInput &input) {
		    return StringUtil::StartsWith(input.output_column, openivm::FINITE_SUM_COL_PREFIX);
	    });
	auto sum_input = meta.sum_input_expr.empty() ? sum_arg_q : meta.sum_input_expr;
	if (render_input_expression) {
		sum_input = render_input_expression(sum_input);
	}
	string finite_input =
	    "(" + sum_input + " < CAST('Infinity' AS DOUBLE) AND " + sum_input + " > CAST('-Infinity' AS DOUBLE))";
	// Returns the rendered source expression of a group column (the quoted column when it has none).
	// Renders a DuckDB expression over the input for the target dialect.
	auto render_input = [&](const string &value) {
		return render_input_expression ? render_input_expression(value) : value;
	};
	// The source expression of a group column (the quoted column when it has none), before rendering.
	auto raw_group_input = [&](const string &column) {
		auto group = group_expressions.find(column);
		return group == group_expressions.end() ? SqlUtils::QuoteIdentifier(column) : group->second;
	};
	auto group_input = [&](const string &column) {
		return render_input(raw_group_input(column));
	};
	vector<string> projections;
	for (idx_t i = 0; i < column_names.size(); i++) {
		auto &column = column_names[i];
		if (options.derived_output_expressions.count(column)) {
			continue;
		}
		string expression;
		auto input = input_types.find(column);
		if (std::find(group_columns.begin(), group_columns.end(), column) != group_columns.end()) {
			expression = group_input(column);
		} else if (column == openivm::MULTIPLICITY_COL) {
			expression = weight_column;
		} else if ((input != input_types.end() && input->second == "count_star") || column == openivm::COUNT_STAR_COL) {
			expression = "1";
		} else if (StringUtil::StartsWith(column, openivm::GROUP_SIGN_COUNT_COL_PREFIX)) {
			auto &key = IndexedStateColumn(column_names, column, openivm::GROUP_SIGN_COUNT_COL_PREFIX);
			expression =
			    "CASE WHEN " + SqlUtils::NegativeZeroSQL(group_input(key), options.dialect) + " THEN 1 ELSE 0 END";
		} else if (StringUtil::StartsWith(column, openivm::GROUP_NEGATIVE_ZERO_COUNT_COL_PREFIX) ||
		           StringUtil::StartsWith(column, openivm::GROUP_POSITIVE_ZERO_COUNT_COL_PREFIX)) {
			const bool negative = StringUtil::StartsWith(column, openivm::GROUP_NEGATIVE_ZERO_COUNT_COL_PREFIX);
			auto &key = IndexedStateColumn(column_names, column,
			                               negative ? openivm::GROUP_NEGATIVE_ZERO_COUNT_COL_PREFIX
			                                        : openivm::GROUP_POSITIVE_ZERO_COUNT_COL_PREFIX);
			auto key_index =
			    NumericCast<idx_t>(std::find(column_names.begin(), column_names.end(), key) - column_names.begin());
			// Nested zero-sign state is DuckDB-only (the native repair reads it); other targets count nothing.
			expression = options.dialect == SqlDialect::DUCKDB
			                 ? "CASE WHEN " +
			                       SqlUtils::NestedSignedZeroSQL(raw_group_input(key),
			                                                     options.column_types.at(key_index), negative) +
			                       " THEN 1 ELSE 0 END"
			                 : "0";
		} else if (StringUtil::StartsWith(column, openivm::NAN_COUNT_COL_PREFIX)) {
			expression = "CASE WHEN isnan(" + sum_input + ") THEN 1 ELSE 0 END";
		} else if (StringUtil::StartsWith(column, openivm::POS_INF_COUNT_COL_PREFIX) ||
		           StringUtil::StartsWith(column, openivm::NEG_INF_COUNT_COL_PREFIX)) {
			auto infinity = StringUtil::StartsWith(column, openivm::POS_INF_COUNT_COL_PREFIX)
			                    ? "CAST('Infinity' AS DOUBLE)"
			                    : "CAST('-Infinity' AS DOUBLE)";
			expression = "CASE WHEN " + sum_input + " = " + infinity + " THEN 1 ELSE 0 END";
		} else if ((input != input_types.end() && input->second == "count") ||
		           StringUtil::StartsWith(column, openivm::SUM_COUNT_COL_PREFIX)) {
			expression = finite_sum ? "CASE WHEN " + finite_input + " THEN 1 ELSE 0 END"
			                        : "CASE WHEN (" + sum_input + ") IS NULL THEN 0 ELSE 1 END";
		} else if ((input != input_types.end() && input->second == "sum") || column == sum_out) {
			expression = meta.sum_input_expr.empty()
			                 ? "CAST(" + sum_input + " AS " + options.column_types.at(i).ToString() + ")"
			                 : sum_input;
			if (finite_sum) {
				auto large = "abs(" + expression + ") >= " + Value::DOUBLE(openivm::FINITE_SUM_THRESHOLD).ToSQLString();
				expression = StringUtil::StartsWith(column, openivm::LARGE_SUM_COL_PREFIX)
				                 ? "CASE WHEN " + large + " THEN " + expression + " / " +
				                       Value::DOUBLE(openivm::FINITE_SUM_SCALE).ToSQLString() + " ELSE 0 END"
				                 : "CASE WHEN " + large + " THEN 0 ELSE " + expression + " END";
				expression = "CASE WHEN " + finite_input + " THEN " + expression + " ELSE NULL END";
			}
		} else {
			throw InternalException("Unrecognized DISTINCT aggregate state column '%s'", column);
		}
		projections.push_back(expression + " AS " + SqlUtils::QuoteIdentifier(column));
	}
	string post_filter = meta.post_filter;
	if (!post_filter.empty() && render_input_expression) {
		post_filter = render_input_expression(post_filter);
	}
	string raw_delta = "(" + ddist_cte + "SELECT " + StringUtil::Join(projections, ", ") + " FROM ddist WHERE " +
	                   weight_column + " <> 0" + (post_filter.empty() ? "" : " AND (" + post_filter + ")") + ")";
	auto render_repair = std::move(options.render_repair_query);
	options.render_repair_query = [&](const string &query, const string &scan_guard) {
		auto render = [&](const string &source) {
			return render_repair ? render_repair(source, scan_guard) : source;
		};
		if (!meta.selected_view_sql.empty()) {
			// The dialect renderer binds against the maintained candidates. The selection's
			// native stage exists only at execution time.
			auto &selected = render_repair ? selected_input_relation : selected_new;
			return render(
			    SqlUtils::ReplaceTableReferences(meta.selected_view_sql, "openivm_distinct_selected", selected));
		}
		if (!meta.selected_input_sql.empty()) {
			return render(UseDistinctRepresentatives(query, meta, aux_q));
		}
		// Tuple deltas still read the old aux state. Read the updated representatives
		// through an overlay only when repair runs, before committing the aux updates.
		auto dinput = render_repair ? "(" + dinput_query + ")" : SqlUtils::QuoteIdentifier(dinput_table);
		vector<string> adjusted;
		for (auto &column : distinct_cols) {
			auto name = SqlUtils::QuoteIdentifier(column);
			adjusted.push_back("COALESCE(_aux." + name + ", i." + name + ") AS " + name);
		}
		for (idx_t i = 0; i < state_names.size(); i++) {
			adjusted.push_back("COALESCE(_aux." + state_names[i] + ", 0) + " + state_values[i] + " AS " +
			                   state_names[i]);
		}
		// state_names always holds count_column, so the join is never empty.
		auto post_delta = "(SELECT " + SqlUtils::JoinQualifiedQuotedColumns(distinct_cols, "_aux") + ", _aux." +
		                  StringUtil::Join(state_names, ", _aux.");
		post_delta += " FROM " + aux_q + " _aux LEFT JOIN " + dinput + " i ON " + aux_match_aliased + " WHERE i." +
		              delta_count_column + " IS NULL UNION ALL SELECT " + StringUtil::Join(adjusted, ", ") + " FROM " +
		              dinput + " i LEFT JOIN " + aux_q + " _aux ON " + aux_match_aliased + ")";
		return render(UseDistinctRepresentatives(query, meta, post_delta));
	};
	string aggregate_sql =
	    group_columns.empty()
	        ? CompileSimpleAggregates(view_name, column_names, options.view_query_sql, false, "", catalog_prefix,
	                                  options.column_types, derived_outputs, options.render_derived_output,
	                                  options.dialect, options.nonfinite_repair_guard, options.render_repair_query)
	        : CompileAggregateGroups(view_name, column_names, options);
	string delta_view = catalog_prefix + SqlUtils::QuoteIdentifier(SqlUtils::DeltaName(view_name));
	sql += SqlUtils::ReplaceTableReferences(aggregate_sql, delta_view, raw_delta);

	if (meta.selected_input_sql.empty()) {
		sql += update_aux;
	} else {
		if (selection_table.empty()) {
			sql += "DROP TABLE " + selected_old + ";\n";
		} else {
			// Preserve the exact selection whose contribution is now integrated.
			sql += "DELETE FROM " + selected_old + ";\nINSERT INTO " + selected_old + " SELECT * FROM " + selected_new +
			       ";\n";
		}
		sql += "DROP TABLE " + selected_new + ";\n";
	}

	sql += "DELETE FROM " + aux_q + " WHERE " + count_column + " <= 0;\n\n";
	sql += "DROP TABLE IF EXISTS " + SqlUtils::QuoteIdentifier(dinput_table) + ";\n";

	OPENIVM_DEBUG_PRINT("[CompileDistinctIncremental] %zu distinct cols, %zu group cols, sum %s(%s)→%s, aux=%s\n",
	                    distinct_cols.size(), group_columns.size(), "SUM", sum_arg.c_str(), sum_out.c_str(),
	                    aux_table.c_str());
	return sql;
}

string BuildCountDistinctAuxStateCreateSQL(const string &target_table, const string &source_relation,
                                           const vector<string> &group_cols, const vector<string> &group_source_exprs,
                                           const string &distinct_col, const string &distinct_expr,
                                           const string &filter_sql, bool replace) {
	if (group_cols.empty() || group_cols.size() != group_source_exprs.size() || distinct_col.empty() ||
	    distinct_expr.empty()) {
		throw InternalException("BuildCountDistinctAuxStateCreateSQL called with incomplete metadata");
	}
	string select_list;
	string group_list;
	BuildAliasedSourceLists(group_cols, group_source_exprs, select_list, group_list);
	select_list += ", " + distinct_expr + " AS " + SqlUtils::QuoteIdentifier(distinct_col);
	group_list += ", " + distinct_expr;
	string filter = filter_sql.empty() ? "" : "(" + filter_sql + ") AND ";
	return CreateAuxTablePrefix(target_table, replace) + " AS SELECT " + select_list +
	       ", count(*)::BIGINT AS _count FROM " + source_relation + " WHERE " + filter + distinct_expr +
	       " IS NOT NULL GROUP BY " + group_list;
}

string CompileCountDistinctIncremental(const string &view_name, const string &aux_table, const string &delta_source,
                                       const string &last_update, const vector<string> &group_cols,
                                       const vector<string> &group_source_exprs, const string &distinct_col,
                                       const string &distinct_expr, const string &output_col,
                                       const string &count_star_col, const string &filter_sql,
                                       const vector<string> &column_names, const vector<LogicalType> &column_types,
                                       SqlDialect dialect, const string &catalog_prefix) {
	if (group_cols.empty() || group_cols.size() != group_source_exprs.size() || aux_table.empty() ||
	    delta_source.empty() || last_update.empty() || distinct_col.empty() || distinct_expr.empty() ||
	    output_col.empty()) {
		throw InternalException("CompileCountDistinctIncremental called with incomplete metadata for view '%s'",
		                        view_name);
	}
	string data_table = catalog_prefix + SqlUtils::QuoteIdentifier(IncrementalTableNames::DataTableName(view_name));
	string aux_q = catalog_prefix + SqlUtils::QuoteIdentifier(aux_table);
	string delta_q = DeltaSourceRef(delta_source, catalog_prefix);
	string dinput_table = SqlUtils::QuoteIdentifier("openivm_cd_dinput_" + view_name);
	string dgroups_table = SqlUtils::QuoteIdentifier("openivm_cd_dgroups_" + view_name);
	string dagg_table = SqlUtils::QuoteIdentifier("openivm_cd_dagg_" + view_name);
	string mul = string(openivm::MULTIPLICITY_COL);
	string ts_filter = SqlUtils::DeltaSinceWatermarkSQL(last_update);
	string base_filter = filter_sql.empty() ? ts_filter : ts_filter + " AND (" + filter_sql + ")";

	string group_select;
	string group_by;
	string group_csv = SqlUtils::JoinQuotedColumns(group_cols);
	string group_csv_i = SqlUtils::JoinQualifiedQuotedColumns(group_cols, "i");
	BuildAliasedSourceLists(group_cols, group_source_exprs, group_select, group_by);

	// Hidden zero-sign counts of floating group keys change with the rows a group holds, even when the group's row
	// and distinct counts do not, e.g. when its only [-0.0] row is replaced by a [0.0] one.
	auto group_sign_counts = IndexedStateColumnMap(column_names, openivm::GROUP_SIGN_COUNT_COL_PREFIX);
	auto negative_zero_counts = IndexedStateColumnMap(column_names, openivm::GROUP_NEGATIVE_ZERO_COUNT_COL_PREFIX);
	auto positive_zero_counts = IndexedStateColumnMap(column_names, openivm::GROUP_POSITIVE_ZERO_COUNT_COL_PREFIX);
	auto key_type = [&](const string &key) {
		auto column = std::find(column_names.begin(), column_names.end(), key);
		auto index = NumericCast<idx_t>(column - column_names.begin());
		if (column == column_names.end() || index >= column_types.size()) {
			throw InternalException("Floating group key %s has no stored type", key);
		}
		return column_types[index];
	};
	vector<string> sign_cols;
	string sign_deltas;
	string sign_selects;
	string sign_sums;
	string sign_changed;
	string sign_delta_changed;
	for (idx_t g = 0; g < group_cols.size(); g++) {
		auto &key = group_cols[g];
		auto value = "(" + group_source_exprs[g] + ")";
		auto add = [&](const unordered_map<string, string> &counts, const string &predicate) {
			auto entry = counts.find(key);
			if (entry == counts.end()) {
				return;
			}
			auto count = SqlUtils::QuoteIdentifier(entry->second);
			sign_cols.push_back(count);
			auto delta = "SUM(CASE WHEN " + predicate + " THEN " + mul + " ELSE 0 END)";
			sign_deltas += ", " + delta + "::BIGINT AS " + count;
			sign_delta_changed += " OR " + delta + " <> 0";
			sign_selects += ", 0::BIGINT AS " + count;
			sign_sums += ", SUM(" + count + ")::BIGINT AS " + count;
			sign_changed += " OR SUM(" + count + ") <> 0";
		};
		add(group_sign_counts, SqlUtils::NegativeZeroSQL(value));
		if (negative_zero_counts.count(key)) {
			// Nested zero-sign state is DuckDB-only (the native repair reads it); other targets count nothing.
			for (bool negative : {true, false}) {
				add(negative ? negative_zero_counts : positive_zero_counts,
				    dialect == SqlDialect::DUCKDB ? SqlUtils::NestedSignedZeroSQL(value, key_type(key), negative)
				                                  : "false");
			}
		}
	}
	string sign_cols_dg;
	for (auto &column : sign_cols) {
		sign_cols_dg += ", " + column;
	}

	string sql;
	sql += "CREATE OR REPLACE TEMP TABLE " + dinput_table + " AS\n  SELECT " + group_select + ", " + distinct_expr +
	       " AS " + SqlUtils::QuoteIdentifier(distinct_col) + ", SUM(" + mul + ")::BIGINT AS dmult\n  FROM " + delta_q +
	       "\n  WHERE " + base_filter + " AND " + distinct_expr + " IS NOT NULL\n  GROUP BY " + group_by + ", " +
	       distinct_expr + "\n  HAVING SUM(" + mul + ") <> 0;\n\n";
	sql += "CREATE OR REPLACE TEMP TABLE " + dgroups_table + " AS\n  SELECT " + group_select + ", SUM(" + mul +
	       ")::BIGINT AS d_count_star" + sign_deltas + "\n  FROM " + delta_q + "\n  WHERE " + base_filter +
	       "\n  GROUP BY " + group_by + "\n  HAVING SUM(" + mul + ") <> 0" + sign_delta_changed + ";\n\n";

	vector<string> aux_match_cols = group_cols;
	aux_match_cols.push_back(distinct_col);
	string aux_match = SqlUtils::BuildNullSafeMatch(aux_match_cols, "_aux", "i");
	sql += "CREATE OR REPLACE TEMP TABLE " + dagg_table + " AS\nWITH ddist AS (\n  SELECT " + group_csv_i +
	       ", CASE WHEN COALESCE(_aux._count, 0) = 0 AND i.dmult > 0 THEN 1 "
	       "WHEN COALESCE(_aux._count, 0) > 0 AND COALESCE(_aux._count, 0) + i.dmult <= 0 THEN -1 ELSE 0 END AS dd\n"
	       "  FROM " +
	       dinput_table + " i LEFT JOIN " + aux_q + " _aux ON " + aux_match + "\n), dcount AS (\n  SELECT " +
	       group_csv + ", SUM(dd)::BIGINT AS d_count_distinct, 0::BIGINT AS d_count_star" + sign_selects +
	       "\n  FROM ddist WHERE dd <> 0 GROUP BY " + group_csv + "\n  UNION ALL\n  SELECT " + group_csv +
	       ", 0::BIGINT AS d_count_distinct, d_count_star" + sign_cols_dg + " FROM " + dgroups_table + "\n)\nSELECT " +
	       group_csv +
	       ", SUM(d_count_distinct)::BIGINT AS d_count_distinct, SUM(d_count_star)::BIGINT AS d_count_star" +
	       sign_sums + "\nFROM dcount GROUP BY " + group_csv +
	       " HAVING SUM(d_count_distinct) <> 0 OR SUM(d_count_star) <> 0" + sign_changed + ";\n\n";

	string output_q = SqlUtils::QuoteIdentifier(output_col);
	string mv_match = SqlUtils::BuildNullSafeMatch(group_cols, "v", "d");
	string insert_cols = group_csv + ", " + output_q;
	string insert_vals = SqlUtils::JoinQualifiedQuotedColumns(group_cols, "d") + ", d.d_count_distinct";
	string update_set = output_q + " = COALESCE(v." + output_q + ", 0) + d.d_count_distinct";
	vector<string> aggregates {output_q};
	if (!count_star_col.empty()) {
		string count_q = SqlUtils::QuoteIdentifier(count_star_col);
		insert_cols += ", " + count_q;
		insert_vals += ", d.d_count_star";
		update_set += ", " + count_q + " = COALESCE(v." + count_q + ", 0) + d.d_count_star";
		aggregates.push_back(count_q);
	}
	for (auto &column : sign_cols) {
		insert_cols += ", " + column;
		insert_vals += ", d." + column;
		update_set += ", " + column + " = COALESCE(v." + column + ", 0) + d." + column;
		aggregates.push_back(column);
	}
	sql += "MERGE INTO " + data_table + " v USING " + dagg_table + " d ON " + mv_match +
	       "\nWHEN MATCHED THEN UPDATE SET " + update_set + "\nWHEN NOT MATCHED THEN INSERT (" + insert_cols +
	       ") VALUES (" + insert_vals + ");\n\n";
	auto emptied_group_col = count_star_col.empty() ? output_q : SqlUtils::QuoteIdentifier(count_star_col);
	sql += "DELETE FROM " + data_table + " WHERE " + emptied_group_col + " <= 0;\n\n";
	// A surviving zero key whose sign lost all support takes the sign its remaining rows hold.
	// The nested key repair is DuckDB SQL; other targets keep their stored representative, as on the DISTINCT path.
	const unordered_map<string, string> no_counts;
	sql += BuildGroupSignFixupSQL(data_table, group_cols, aggregates, group_sign_counts,
	                              dialect == SqlDialect::DUCKDB ? negative_zero_counts : no_counts,
	                              dialect == SqlDialect::DUCKDB ? positive_zero_counts : no_counts, key_type,
	                              count_star_col, dagg_table + " openivm_touched WHERE TRUE", dialect);
	sql += "MERGE INTO " + aux_q + " _aux USING " + dinput_table + " i ON " + aux_match +
	       "\nWHEN MATCHED THEN UPDATE SET _count = _aux._count + i.dmult\nWHEN NOT MATCHED AND i.dmult > 0 "
	       "THEN INSERT (" +
	       group_csv + ", " + SqlUtils::QuoteIdentifier(distinct_col) + ", _count) VALUES (" + group_csv_i + ", i." +
	       SqlUtils::QuoteIdentifier(distinct_col) + ", i.dmult);\n\n";
	sql += "DELETE FROM " + aux_q + " WHERE _count <= 0;\n\n";
	sql += "DROP TABLE IF EXISTS " + dinput_table + ";\nDROP TABLE IF EXISTS " + dgroups_table +
	       ";\nDROP TABLE IF EXISTS " + dagg_table + ";\n";

	OPENIVM_DEBUG_PRINT("[CompileCountDistinctIncremental] %zu group cols, distinct=%s, out=%s, aux=%s\n",
	                    group_cols.size(), distinct_expr.c_str(), output_col.c_str(), aux_table.c_str());
	return sql;
}

RowIdentity BindRefreshRowIdentity(ClientContext &context, SqlDialect dialect, const string &relation,
                                   const string &alias, const vector<string> &columns,
                                   const vector<string> &expressions) {
	RowIdentity identity {Settings::Get<DefaultCollationSetting>(context), dialect};
	if (dialect == SqlDialect::DUCKDB) {
		string select, unused;
		BuildAliasedSourceLists(columns, expressions, select, unused, alias);
		if (columns.empty()) {
			select = "*";
		}
		Parser parser(SqlUtils::BuiltinParserOptions(context));
		parser.ParseQuery("SELECT " + select + " FROM " + relation + " " + alias);
		Planner planner(context);
		planner.CreatePlan(std::move(parser.statements[0]));
		identity.columns = columns.empty() ? IdentifiersToStrings(planner.names) : columns;
		identity.types = std::move(planner.types);
	}
	return identity;
}

// Tuple unions in the aux state distinguish spellings, while join predicates and
// an explicit SELECT DISTINCT continue to use the user's SQL comparison.
static string SemiAntiTupleSet(const vector<string> &columns, const vector<LogicalType> &types,
                               const RowIdentity &identity, const vector<string> &arms) {
	auto csv = SqlUtils::JoinQuotedColumns(columns);
	auto keys = identity.KeyList(columns, types);
	if (keys == csv) {
		return StringUtil::Join(arms, "\nUNION\n");
	}
	return "SELECT " + identity.GroupedSelect(columns, types) + " FROM (" + StringUtil::Join(arms, "\nUNION ALL\n") +
	       ") openivm_saj_tuples GROUP BY " + keys;
}

string BuildSemiAntiAuxStateCreateSQL(const string &target_table, const string &left_source, const string &left_alias,
                                      const string &right_source, const string &right_alias, const string &predicate,
                                      const string &post_filter, const string &right_filter,
                                      const vector<string> &left_cols, const vector<string> &left_exprs, bool replace,
                                      bool null_aware, const string &null_aware_right_expr,
                                      const RowIdentity &identity) {
	string left_cols_csv = SqlUtils::JoinQuotedColumns(left_cols);
	auto types = identity.TypesOf(left_cols);
	string left_group = identity.KeyList(left_cols, types);
	string left_grouped = identity.GroupedSelect(left_cols, types);
	string match_group = identity.KeyList(left_cols, types, left_alias + ".");
	string match_grouped = identity.GroupedSelect(left_cols, types, left_alias + ".");
	string left_cols_lc = SqlUtils::JoinQualifiedQuotedColumns(left_cols, "lc");
	string left_cols_mc = SqlUtils::JoinQualifiedQuotedColumns(left_cols, "mc");
	string lc_mc_match = identity.Match(left_cols, types, "lc", "mc");
	string left_source_select;
	string unused_group_list;
	BuildAliasedSourceLists(left_cols, left_exprs, left_source_select, unused_group_list, left_alias);
	string left_source_filter = post_filter.empty() ? "" : " WHERE " + post_filter;
	string match_predicate = predicate + (right_filter.empty() ? "" : " AND (" + right_filter + ")");
	bool null_aware_anti = null_aware && !null_aware_right_expr.empty();
	bool correlated_right_filter =
	    null_aware_anti && CorrelatedRightCounts(right_filter, null_aware_right_expr, left_alias);
	string right_stats_cte;
	string right_stats_select;
	string right_stats_from;
	if (null_aware_anti) {
		if (correlated_right_filter) {
			string right_filter_lc = RightConditionFor(right_filter, left_alias, "lc");
			string right_expr_lc = RightConditionFor(null_aware_right_expr, left_alias, "lc");
			right_stats_select = ", (SELECT count(*)::BIGINT FROM " + right_source + " " + right_alias + " WHERE " +
			                     right_filter_lc + ") AS _right_count, (SELECT count(*) FILTER (WHERE " +
			                     right_expr_lc + " IS NULL)::BIGINT FROM " + right_source + " " + right_alias +
			                     " WHERE " + right_filter_lc + ") AS _right_null_count";
		} else {
			right_stats_cte = ", right_stats AS (" +
			                  RightStatsSelectSQL(right_source, right_alias, right_filter, null_aware_right_expr) + ")";
			right_stats_select = ", rs._right_count, rs._right_null_count";
			right_stats_from = " CROSS JOIN right_stats rs";
		}
	}
	return CreateAuxTablePrefix(target_table, replace) + " AS WITH left_source AS (SELECT " + left_source_select +
	       " FROM " + left_source + " " + left_alias + left_source_filter + "), left_counts AS (SELECT " +
	       left_grouped + ", count(*)::BIGINT AS _left_count FROM left_source GROUP BY " + left_group +
	       "), match_counts AS (SELECT " + match_grouped + ", count(*)::BIGINT AS _match_count FROM (SELECT " +
	       left_cols_csv + " FROM left_counts) " + left_alias + " JOIN " + right_source + " " + right_alias + " ON " +
	       match_predicate + " GROUP BY " + match_group + ")" + right_stats_cte + " SELECT " + left_cols_lc +
	       ", lc._left_count, coalesce(mc._match_count, 0)::BIGINT AS _match_count" + right_stats_select +
	       " FROM left_counts lc LEFT JOIN match_counts mc ON " + lc_mc_match + right_stats_from;
}

static unique_ptr<SelectStatement> ParseSemiAntiInput(const string &input) {
	// A refresh renders the same stored input several times; copying a parsed tree is cheaper than parsing.
	static std::mutex cache_lock;
	static unordered_map<string, unique_ptr<SelectStatement>> cache;
	{
		std::lock_guard<std::mutex> guard(cache_lock);
		auto entry = cache.find(input);
		if (entry != cache.end()) {
			return unique_ptr_cast<SQLStatement, SelectStatement>(entry->second->Copy());
		}
	}
	auto statement = SqlUtils::TryParseSelect("SELECT * FROM " + input + " openivm_input");
	if (!statement || statement->node->type != QueryNodeType::SELECT_NODE ||
	    statement->node->Cast<SelectNode>().from_table->type != TableReferenceType::SUBQUERY) {
		throw InternalException("Invalid derived semi/anti input: %s", input);
	}
	auto parsed = std::move(statement->node->Cast<SelectNode>().from_table->Cast<SubqueryRef>().subquery);
	std::lock_guard<std::mutex> guard(cache_lock);
	if (cache.size() >= 256) {
		cache.clear();
	}
	cache[input] = unique_ptr_cast<SQLStatement, SelectStatement>(parsed->Copy());
	return parsed;
}

using SemiAntiLeafSlot = reference<unique_ptr<TableRef>>;

static bool CollectSemiAntiLeaves(QueryNode &node, vector<SemiAntiLeafSlot> &leaves);

// The relations an input reads, in a fixed order, including those of expression subqueries.
// Returns false for a relation whose rows refresh cannot reconstruct (a CTE, table function, ...).
static bool CollectSemiAntiLeaves(ParsedExpression &expression, vector<SemiAntiLeafSlot> &leaves) {
	bool supported = true;
	ParsedExpressionIterator::VisitExpressionClassMutable(
	    expression, ExpressionClass::SUBQUERY, [&](ParsedExpression &subquery) {
		    supported =
		        CollectSemiAntiLeaves(*subquery.Cast<SubqueryExpression>().Subquery()->node, leaves) && supported;
	    });
	return supported;
}

static bool CollectSemiAntiLeaves(unique_ptr<TableRef> &slot, vector<SemiAntiLeafSlot> &leaves) {
	switch (slot->type) {
	case TableReferenceType::BASE_TABLE: {
		auto &base = slot->Cast<BaseTableRef>();
		leaves.push_back(slot);
		return !base.at_clause && base.column_name_alias.empty();
	}
	case TableReferenceType::EMPTY_FROM:
		return true;
	case TableReferenceType::EXPRESSION_LIST: {
		// A VALUES list is a constant relation; it has no delta.
		vector<SemiAntiLeafSlot> inner;
		for (auto &row : slot->Cast<ExpressionListRef>().values) {
			for (auto &value : row) {
				if (!CollectSemiAntiLeaves(*value, inner) || !inner.empty()) {
					return false;
				}
			}
		}
		return true;
	}
	case TableReferenceType::TABLE_FUNCTION: {
		// A series of constants (range, generate_series, unnest of constants) has no delta either.
		auto &function = slot->Cast<TableFunctionRef>();
		if (!function.function || function.function->GetExpressionType() != ExpressionType::FUNCTION ||
		    function.subquery) {
			return false;
		}
		auto &call = function.function->Cast<FunctionExpression>();
		auto name = StringUtil::Lower(call.FunctionName().GetIdentifierName());
		return call.GetQualifiedName().Catalog().empty() && call.GetQualifiedName().Schema().empty() &&
		       (name == "range" || name == "generate_series" || name == "unnest") && !call.HasSubquery();
	}
	case TableReferenceType::JOIN: {
		auto &join = slot->Cast<JoinRef>();
		bool supported = join.ref_type == JoinRefType::REGULAR || join.ref_type == JoinRefType::CROSS ||
		                 join.ref_type == JoinRefType::NATURAL;
		supported = CollectSemiAntiLeaves(join.left, leaves) && supported;
		supported = CollectSemiAntiLeaves(join.right, leaves) && supported;
		return (!join.condition || CollectSemiAntiLeaves(*join.condition, leaves)) && supported;
	}
	case TableReferenceType::SUBQUERY:
		return CollectSemiAntiLeaves(*slot->Cast<SubqueryRef>().subquery->node, leaves);
	default:
		return false;
	}
}

static bool CollectSemiAntiLeaves(QueryNode &node, vector<SemiAntiLeafSlot> &leaves) {
	if (!node.cte_map.map.empty()) {
		return false;
	}
	bool supported = true;
	if (node.type == QueryNodeType::SET_OPERATION_NODE) {
		for (auto &child : node.Cast<SetOperationNode>().children) {
			supported = CollectSemiAntiLeaves(*child, leaves) && supported;
		}
	} else if (node.type == QueryNodeType::SELECT_NODE) {
		supported = CollectSemiAntiLeaves(node.Cast<SelectNode>().from_table, leaves);
	} else {
		return false;
	}
	SqlUtils::ForEachNodeExpression(node, [&](ParsedExpression &expression) {
		supported = CollectSemiAntiLeaves(expression, leaves) && supported;
	});
	return supported;
}

static vector<SemiAntiLeafSlot> SemiAntiLeaves(SelectStatement &statement) {
	vector<SemiAntiLeafSlot> leaves;
	if (!CollectSemiAntiLeaves(*statement.node, leaves)) {
		throw InternalException("Unsupported relation in a derived semi/anti input");
	}
	return leaves;
}

static SemiAntiInputShape ClassifySemiAntiNode(QueryNode &node);

static SemiAntiInputShape ClassifySemiAntiExpression(ParsedExpression &expression) {
	// A subquery that reads no relation is a constant; one that does is not linear in it.
	SemiAntiInputShape shape = SemiAntiInputShape::LINEAR;
	ParsedExpressionIterator::VisitExpressionClassMutable(
	    expression, ExpressionClass::SUBQUERY, [&](ParsedExpression &subquery) {
		    vector<SemiAntiLeafSlot> leaves;
		    auto &node = *subquery.Cast<SubqueryExpression>().Subquery()->node;
		    auto inner = ClassifySemiAntiNode(node);
		    CollectSemiAntiLeaves(node, leaves);
		    inner = leaves.empty() ? inner : MinValue(inner, SemiAntiInputShape::NONLINEAR);
		    shape = MinValue(shape, inner);
	    });
	return expression.IsWindow() || expression.IsAggregate() ? MinValue(shape, SemiAntiInputShape::NONLINEAR) : shape;
}

static SemiAntiInputShape ClassifySemiAntiRef(TableRef &ref) {
	if (ref.type == TableReferenceType::JOIN) {
		auto &join = ref.Cast<JoinRef>();
		auto shape = MinValue(ClassifySemiAntiRef(*join.left), ClassifySemiAntiRef(*join.right));
		if (join.condition) {
			shape = MinValue(shape, ClassifySemiAntiExpression(*join.condition));
		}
		return join.type == JoinType::INNER ? shape : MinValue(shape, SemiAntiInputShape::NONLINEAR);
	}
	if (ref.type == TableReferenceType::SUBQUERY) {
		return ClassifySemiAntiNode(*ref.Cast<SubqueryRef>().subquery->node);
	}
	return SemiAntiInputShape::LINEAR;
}

static SemiAntiInputShape ClassifySemiAntiNode(QueryNode &node) {
	auto shape = node.modifiers.empty() ? SemiAntiInputShape::LINEAR : SemiAntiInputShape::NONLINEAR;
	if (node.type == QueryNodeType::SET_OPERATION_NODE) {
		auto &setop = node.Cast<SetOperationNode>();
		if (setop.setop_type != SetOperationType::UNION || !setop.setop_all) {
			shape = SemiAntiInputShape::NONLINEAR;
		}
		for (auto &child : setop.children) {
			shape = MinValue(shape, ClassifySemiAntiNode(*child));
			// Delta terms append weight columns to each branch, which a branch's star would misalign.
			if (child->type == QueryNodeType::SELECT_NODE) {
				for (auto &expression : child->Cast<SelectNode>().select_list) {
					if (expression->GetExpressionClass() == ExpressionClass::STAR) {
						shape = MinValue(shape, SemiAntiInputShape::NONLINEAR);
					}
				}
			}
		}
		return shape;
	}
	auto &select = node.Cast<SelectNode>();
	shape = MinValue(shape, ClassifySemiAntiRef(*select.from_table));
	if (!select.groups.group_expressions.empty() || select.having || select.qualify || select.sample) {
		shape = MinValue(shape, SemiAntiInputShape::NONLINEAR);
	}
	for (auto &expression : select.select_list) {
		shape = MinValue(shape, ClassifySemiAntiExpression(*expression));
	}
	if (select.where_clause) {
		shape = MinValue(shape, ClassifySemiAntiExpression(*select.where_clause));
	}
	return shape;
}

SemiAntiInputShape ClassifySemiAntiInput(const string &input) {
	auto statement = SqlUtils::TryParseSelect("SELECT * FROM " + input + " openivm_input");
	if (!statement) {
		return SemiAntiInputShape::UNSUPPORTED;
	}
	auto parsed = ParseSemiAntiInput(input);
	vector<SemiAntiLeafSlot> leaves;
	if (!CollectSemiAntiLeaves(*parsed->node, leaves) || leaves.size() > openivm::MAX_JOIN_TABLES) {
		return SemiAntiInputShape::UNSUPPORTED;
	}
	return ClassifySemiAntiNode(*parsed->node);
}

static constexpr const char *SEMI_ANTI_DELTA_MULT = "openivm_saj_dm";

static unique_ptr<ParsedExpression> SemiAntiProductColumn(const vector<string> &mults, const string &name) {
	auto product = mults.empty() ? "1" : StringUtil::Join(mults, " * ");
	auto statement = SqlUtils::TryParseSelect("SELECT (" + product + ")::INTEGER AS " + name);
	return std::move(statement->node->Cast<SelectNode>().select_list[0]);
}

// Multiplicity columns carried up a linear input, with those that carry the term's delta.
struct SemiAntiCarry {
	const unordered_map<TableRef *, string> &mults;
	unordered_set<string> delta_carriers;
	idx_t unions = 0;
};

static vector<string> CarrySemiAntiMultiplicities(TableRef &ref, SemiAntiCarry &carry);

static void CollectUnionBranches(QueryNode &node, vector<reference<SelectNode>> &branches) {
	if (node.type == QueryNodeType::SET_OPERATION_NODE) {
		for (auto &child : node.Cast<SetOperationNode>().children) {
			CollectUnionBranches(*child, branches);
		}
	} else {
		branches.push_back(node.Cast<SelectNode>());
	}
}

// Every branch of a UNION ALL exposes the product of its multiplicities as the same last column.
// When the term's delta leaf lies in one branch, the others do not change with it and are skipped;
// when it lies outside the union, every branch contributes.
static string CarrySemiAntiUnion(QueryNode &node, SemiAntiCarry &carry) {
	auto name = "openivm_saj_u" + std::to_string(carry.unions++);
	vector<reference<SelectNode>> branches;
	CollectUnionBranches(node, branches);
	vector<vector<string>> branch_mults;
	vector<bool> branch_delta;
	bool any_delta = false;
	for (auto &branch : branches) {
		branch_mults.push_back(CarrySemiAntiMultiplicities(*branch.get().from_table, carry));
		auto &branch_cols = branch_mults.back();
		branch_delta.push_back(std::any_of(branch_cols.begin(), branch_cols.end(),
		                                   [&](const string &mult) { return carry.delta_carriers.count(mult) > 0; }));
		any_delta = any_delta || branch_delta.back();
	}
	for (idx_t i = 0; i < branches.size(); i++) {
		auto &select = branches[i].get();
		select.select_list.push_back(SemiAntiProductColumn(branch_mults[i], name));
		if (any_delta && !branch_delta[i]) {
			select.where_clause =
			    std::move(SqlUtils::TryParseSelect("SELECT 1 WHERE false")->node->Cast<SelectNode>().where_clause);
		}
	}
	if (any_delta) {
		carry.delta_carriers.insert(name);
	}
	return name;
}

// Adds the multiplicity columns that leaves expose to every SELECT enclosing them.
static vector<string> CarrySemiAntiMultiplicities(TableRef &ref, SemiAntiCarry &carry) {
	vector<string> result;
	if (ref.type == TableReferenceType::JOIN) {
		auto &join = ref.Cast<JoinRef>();
		result = CarrySemiAntiMultiplicities(*join.left, carry);
		auto right = CarrySemiAntiMultiplicities(*join.right, carry);
		result.insert(result.end(), right.begin(), right.end());
	} else if (carry.mults.count(&ref)) {
		result.push_back(carry.mults.at(&ref));
	} else if (ref.type == TableReferenceType::SUBQUERY) {
		auto &node = *ref.Cast<SubqueryRef>().subquery->node;
		if (node.type == QueryNodeType::SET_OPERATION_NODE) {
			return {CarrySemiAntiUnion(node, carry)};
		}
		auto &select = node.Cast<SelectNode>();
		result = CarrySemiAntiMultiplicities(*select.from_table, carry);
		for (auto &mult : result) {
			select.select_list.push_back(make_uniq<ColumnRefExpression>(Identifier(mult)));
		}
	}
	return result;
}

// How a term reads one leaf: its current rows, its delta since the last refresh, its state before
// that delta as a signed Z-set (current rows minus the delta), or that state as a plain bag.
enum class SemiAntiLeafState : uint8_t { CURRENT, DELTA, OLD, OLD_BAG };

static string SemiAntiLeafDelta(const SemiAntiInputSource &source, const string &catalog_prefix,
                                const string &projection, const string &having) {
	string mult = string(openivm::MULTIPLICITY_COL);
	string delta = "SELECT * EXCLUDE (" + mult + ", " + string(openivm::TIMESTAMP_COL) + "), " + projection + " FROM " +
	               DeltaSourceRef(source.delta_sql, catalog_prefix) + " WHERE " +
	               SqlUtils::DeltaSinceWatermarkSQL(source.last_update);
	if (having.empty()) {
		return delta;
	}
	// Net rows of one sign, repeated by their count.
	return "SELECT * EXCLUDE (openivm_saj_n, generate_series) FROM (" + delta + " GROUP BY ALL HAVING " + having +
	       ") openivm_saj_net, generate_series(1, abs(openivm_saj_net.openivm_saj_n)::BIGINT)";
}

// The input reading leaf i as states[i]. For a linear input, mults receives the multiplicity
// columns of the leaves read as DELTA or OLD, whose product weighs each row.
static string RenderSemiAntiTerm(const SelectStatement &parsed, const vector<SemiAntiInputSource> &sources,
                                 const vector<SemiAntiLeafState> &states, const string &catalog_prefix,
                                 vector<string> &mults, const SemiAntiInputScope *scope = nullptr) {
	auto statement = unique_ptr_cast<SQLStatement, SelectStatement>(parsed.Copy());
	auto leaves = SemiAntiLeaves(*statement);
	if (leaves.size() != sources.size()) {
		throw InternalException("Derived semi/anti input has %llu leaves but %llu sources", leaves.size(),
		                        sources.size());
	}
	string mult_col = string(openivm::MULTIPLICITY_COL);
	unordered_map<TableRef *, string> leaf_mults;
	for (idx_t i = 0; i < leaves.size(); i++) {
		auto &slot = leaves[i].get();
		auto &base = slot->Cast<BaseTableRef>();
		auto alias = base.alias.empty() ? base.Table() : base.alias;
		auto state = states.empty() ? SemiAntiLeafState::CURRENT : states[i];
		string mult = state == SemiAntiLeafState::DELTA ? SEMI_ANTI_DELTA_MULT + std::to_string(i)
		              : state == SemiAntiLeafState::OLD ? "openivm_saj_m" + std::to_string(i)
		                                                : "";
		string relation =
		    "SELECT *" + string(mult.empty() ? "" : ", 1::INTEGER AS " + mult) + " FROM " + sources[i].table_sql;
		if (scope && !scope->leaf_cols[i].empty()) {
			// Only rows whose key is affected; a leaf joined on the key contributes only those.
			auto col = SqlUtils::QuoteIdentifier(scope->leaf_cols[i]);
			auto compared = scope->collation.empty() ? col : col + " COLLATE " + scope->collation;
			relation += " WHERE " + compared + " IN (" + scope->values + ")" +
			            (scope->with_null ? " OR " + col + " IS NULL" : "");
		}
		if (state == SemiAntiLeafState::DELTA) {
			relation = SemiAntiLeafDelta(sources[i], catalog_prefix, mult_col + " AS " + mult, "");
		} else if (state == SemiAntiLeafState::OLD) {
			relation += " UNION ALL BY NAME " +
			            SemiAntiLeafDelta(sources[i], catalog_prefix, "-" + mult_col + " AS " + mult, "");
		} else if (state == SemiAntiLeafState::OLD_BAG) {
			// Before the delta: current rows without the net insertions, plus the net deletions.
			auto &identity = sources[i].identity;
			auto csv = SqlUtils::JoinQuotedColumns(identity.columns);
			auto keys = identity.KeyList(identity.columns, identity.types);
			if (keys == csv) {
				auto net = "sum(" + mult_col + ") AS openivm_saj_n";
				relation = "SELECT * FROM (" + relation + " EXCEPT ALL " +
				           SemiAntiLeafDelta(sources[i], catalog_prefix, net, "sum(" + mult_col + ") > 0") +
				           ") openivm_saj_kept UNION ALL " +
				           SemiAntiLeafDelta(sources[i], catalog_prefix, net, "sum(" + mult_col + ") < 0");
			} else {
				// EXCEPT ALL can remove the wrong spelling under a collation. Consolidate current - delta
				// by physical row identity, then expand the old counts back to a bag.
				auto changes = SemiAntiLeafDelta(sources[i], catalog_prefix, "-" + mult_col + " AS openivm_saj_n", "");
				relation = "SELECT " + csv + " FROM (SELECT " +
				           identity.GroupedSelect(identity.columns, identity.types) +
				           ", sum(openivm_saj_n)::BIGINT AS openivm_saj_n FROM (" +
				           "SELECT *, 1::INTEGER AS openivm_saj_n FROM " + sources[i].table_sql +
				           " UNION ALL BY NAME " + changes + ") openivm_saj_signed GROUP BY " + keys +
				           ") openivm_saj_old_rows, generate_series(1, openivm_saj_n)";
			}
		}
		if (state == SemiAntiLeafState::CURRENT && (!scope || scope->leaf_cols[i].empty())) {
			// A current leaf is its resolved relation itself, which avoids parsing a subquery per leaf.
			vector<string> parts;
			try {
				parts = SqlUtils::ParseQualifiedIdentifier(sources[i].table_sql);
			} catch (const ParserException &) {
			}
			if (!parts.empty() && parts.size() <= 3) {
				auto current = make_uniq<BaseTableRef>();
				current->SetQualifiedName(Identifier(parts.size() == 3 ? parts[0] : string()),
				                          Identifier(parts.size() >= 2 ? parts[parts.size() - 2] : string()),
				                          Identifier(parts.back()));
				current->alias = alias;
				slot = std::move(current);
				continue;
			}
		}
		auto leaf = SqlUtils::TryParseSelect(relation);
		if (!leaf) {
			throw InternalException("Invalid derived semi/anti leaf relation: %s", relation);
		}
		slot = make_uniq<SubqueryRef>(std::move(leaf), alias);
		if (!mult.empty()) {
			leaf_mults[slot.get()] = mult;
		}
	}
	auto &select = statement->node->Cast<SelectNode>();
	if (!leaf_mults.empty()) {
		SemiAntiCarry carry {leaf_mults, {}, 0};
		for (auto &entry : leaf_mults) {
			if (StringUtil::StartsWith(entry.second, SEMI_ANTI_DELTA_MULT)) {
				carry.delta_carriers.insert(entry.second);
			}
		}
		mults = CarrySemiAntiMultiplicities(*select.from_table, carry);
		for (auto &m : mults) {
			select.select_list.push_back(make_uniq<ColumnRefExpression>(Identifier(m)));
		}
	}
	return statement->ToString();
}

// Key scoping of a non-linear input. Its rows change only where a changed leaf row's key does when
// the key column is equated, by join or filter conditions, with a column of every changed leaf and
// no operator relates rows of different keys (LIMIT, window, DISTINCT ON, grouping, set operations,
// subqueries over relations, or the key's leaf being null-extended by an outer join).
struct SemiAntiScopeAnalysis {
	unordered_map<TableRef *, idx_t> leaf_of;
	unordered_set<idx_t> nullable;
	using Column = pair<idx_t, string>;
	map<Column, vector<Column>> links;
	bool local = true;

	vector<string> ScopeColumns(const Column &key, idx_t leaf_count) {
		vector<string> columns(leaf_count);
		vector<Column> pending {key};
		std::set<Column> seen {key};
		for (idx_t i = 0; i < pending.size(); i++) {
			auto column = pending[i];
			if (columns[column.first].empty()) {
				columns[column.first] = column.second;
			}
			auto edges = links.find(column);
			if (edges != links.end()) {
				for (auto &target : edges->second) {
					if (seen.insert(target).second) {
						pending.push_back(target);
					}
				}
			}
		}
		return columns;
	}

	static void ScopeEntries(TableRef &ref, vector<pair<string, TableRef *>> &entries) {
		if (ref.type == TableReferenceType::JOIN) {
			ScopeEntries(*ref.Cast<JoinRef>().left, entries);
			ScopeEntries(*ref.Cast<JoinRef>().right, entries);
		} else if (!ref.alias.empty()) {
			entries.emplace_back(ref.alias.GetIdentifierName(), &ref);
		} else if (ref.type == TableReferenceType::BASE_TABLE) {
			entries.emplace_back(ref.Cast<BaseTableRef>().Table().GetIdentifierName(), &ref);
		}
	}

	// The leaf column a column reference names in a SELECT's FROM scope.
	bool Resolve(SelectNode &select, ParsedExpression &expression, pair<idx_t, string> &out) {
		if (expression.GetExpressionClass() != ExpressionClass::COLUMN_REF) {
			return false;
		}
		auto names = IdentifiersToStrings(expression.Cast<ColumnRefExpression>().ColumnNames());
		vector<pair<string, TableRef *>> entries;
		ScopeEntries(*select.from_table, entries);
		TableRef *entry = nullptr;
		if (names.size() == 1 && entries.size() == 1) {
			entry = entries[0].second;
		} else if (names.size() == 2) {
			for (auto &candidate : entries) {
				if (StringUtil::CIEquals(candidate.first, names[0])) {
					entry = candidate.second;
				}
			}
		}
		if (!entry) {
			return false;
		}
		auto &column = names.back();
		if (entry->type == TableReferenceType::BASE_TABLE) {
			if (!leaf_of.count(entry)) {
				return false;
			}
			out = {leaf_of[entry], StringUtil::Lower(column)};
			return true;
		}
		if (entry->type != TableReferenceType::SUBQUERY || !entry->column_name_alias.empty()) {
			return false;
		}
		auto &node = *entry->Cast<SubqueryRef>().subquery->node;
		if (node.type != QueryNodeType::SELECT_NODE) {
			return false;
		}
		auto &inner = node.Cast<SelectNode>();
		for (auto &item : inner.select_list) {
			if (item->GetExpressionClass() == ExpressionClass::STAR) {
				auto &star = item->Cast<StarExpression>();
				if (inner.select_list.size() == 1 && star.RelationName().empty() && star.ExcludeList().empty() &&
				    star.ReplaceList().empty() && star.RenameList().empty() && !star.IsColumns()) {
					ColumnRefExpression bare {Identifier(column)};
					return Resolve(inner, bare, out);
				}
				return false;
			}
			auto name =
			    item->GetAlias().empty() ? item->GetName().GetIdentifierName() : item->GetAlias().GetIdentifierName();
			if (StringUtil::CIEquals(name, column)) {
				return Resolve(inner, *item, out);
			}
		}
		return false;
	}

	// A LEFT JOIN preserves left rows even when its ON condition is false. Its
	// equalities can restrict which right rows may match a known left key, in that direction only.
	void Equate(SelectNode &select, ParsedExpression &condition, const vector<idx_t> *preserved = nullptr) {
		if (condition.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
			for (auto &child : condition.Cast<ConjunctionExpression>().GetChildren()) {
				Equate(select, *child, preserved);
			}
			return;
		}
		if (condition.GetExpressionType() != ExpressionType::COMPARE_EQUAL) {
			return;
		}
		auto &comparison = condition.Cast<ComparisonExpression>();
		Column left, right;
		if (!Resolve(select, *comparison.LeftMutable(), left) || !Resolve(select, *comparison.RightMutable(), right)) {
			return;
		}
		if (!preserved) {
			links[left].push_back(right);
			links[right].push_back(left);
			return;
		}
		auto is_preserved = [&](const Column &column) {
			return std::find(preserved->begin(), preserved->end(), column.first) != preserved->end();
		};
		if (is_preserved(left) && !is_preserved(right)) {
			links[left].push_back(right);
		} else if (is_preserved(right) && !is_preserved(left)) {
			links[right].push_back(left);
		}
	}

	void CollectLeaves(TableRef &ref, vector<idx_t> &out) {
		if (ref.type == TableReferenceType::JOIN) {
			CollectLeaves(*ref.Cast<JoinRef>().left, out);
			CollectLeaves(*ref.Cast<JoinRef>().right, out);
		} else if (leaf_of.count(&ref)) {
			out.push_back(leaf_of[&ref]);
		} else if (ref.type == TableReferenceType::SUBQUERY) {
			auto &node = *ref.Cast<SubqueryRef>().subquery->node;
			if (node.type == QueryNodeType::SELECT_NODE) {
				CollectLeaves(*node.Cast<SelectNode>().from_table, out);
			}
		}
	}

	void Walk(SelectNode &select, TableRef &ref) {
		if (ref.type == TableReferenceType::JOIN) {
			auto &join = ref.Cast<JoinRef>();
			if (join.type != JoinType::INNER && join.type != JoinType::LEFT) {
				local = false;
			}
			vector<idx_t> preserved;
			if (join.type == JoinType::LEFT) {
				vector<idx_t> null_side;
				CollectLeaves(*join.right, null_side);
				nullable.insert(null_side.begin(), null_side.end());
				CollectLeaves(*join.left, preserved);
			}
			Walk(select, *join.left);
			Walk(select, *join.right);
			if (join.condition) {
				Check(*join.condition);
				Equate(select, *join.condition, join.type == JoinType::LEFT ? &preserved : nullptr);
			}
		} else if (ref.type == TableReferenceType::SUBQUERY) {
			Walk(*ref.Cast<SubqueryRef>().subquery->node);
		}
	}

	void Check(ParsedExpression &expression) {
		if (expression.IsWindow() || expression.IsAggregate() || expression.HasSubquery()) {
			local = false;
		}
	}

	void Walk(QueryNode &node) {
		if (node.type != QueryNodeType::SELECT_NODE) {
			local = false;
			return;
		}
		auto &select = node.Cast<SelectNode>();
		for (auto &modifier : select.modifiers) {
			if (modifier->type == ResultModifierType::LIMIT_MODIFIER ||
			    modifier->type == ResultModifierType::LEGACY_LIMIT_PERCENT_MODIFIER ||
			    (modifier->type == ResultModifierType::DISTINCT_MODIFIER &&
			     !modifier->Cast<DistinctModifier>().distinct_on_targets.empty())) {
				local = false;
			}
		}
		if (!select.groups.group_expressions.empty() || select.having || select.qualify || select.sample) {
			local = false;
		}
		for (auto &item : select.select_list) {
			Check(*item);
		}
		Walk(select, *select.from_table);
		if (select.where_clause) {
			Check(*select.where_clause);
			Equate(select, *select.where_clause);
		}
	}
};

vector<string> SemiAntiInputScopeColumns(const string &input, const string &key_col) {
	auto statement = ParseSemiAntiInput(input);
	auto leaves = SemiAntiLeaves(*statement);
	SemiAntiScopeAnalysis analysis;
	for (idx_t i = 0; i < leaves.size(); i++) {
		analysis.leaf_of[leaves[i].get().get()] = i;
	}
	auto &root = statement->node->Cast<SelectNode>();
	analysis.Walk(root);
	pair<idx_t, string> key;
	ParsedExpression *key_expr = nullptr;
	for (auto &item : root.select_list) {
		if (StringUtil::CIEquals(item->GetAlias().GetIdentifierName(), key_col)) {
			key_expr = item.get();
		}
	}
	if (!analysis.local || !key_expr || !analysis.Resolve(root, *key_expr, key) || analysis.nullable.count(key.first)) {
		return {};
	}
	return analysis.ScopeColumns(key, leaves.size());
}

vector<string> SemiAntiInputSourceNames(const string &input) {
	auto statement = ParseSemiAntiInput(input);
	vector<string> names;
	for (auto &leaf : SemiAntiLeaves(*statement)) {
		auto unaliased = leaf.get()->Copy();
		unaliased->alias = Identifier();
		names.push_back(unaliased->ToString());
	}
	return names;
}

vector<string> SemiAntiInputColumns(const string &input) {
	vector<string> names;
	auto statement = ParseSemiAntiInput(input);
	for (auto &expression : statement->node->Cast<SelectNode>().select_list) {
		names.push_back(expression->GetAlias().empty() ? expression->GetName().GetIdentifierName()
		                                               : expression->GetAlias().GetIdentifierName());
	}
	return names;
}

string RenderSemiAntiInput(const string &input, const vector<SemiAntiInputSource> &sources) {
	vector<string> mults;
	return "(" + RenderSemiAntiTerm(*ParseSemiAntiInput(input), sources, {}, "", mults) + ")";
}

string SemiAntiInputRelation(const string &input, bool derived, const std::function<string(const string &)> &resolve) {
	if (!derived) {
		return resolve(input);
	}
	vector<SemiAntiInputSource> leaves;
	for (auto &leaf : SemiAntiInputSourceNames(input)) {
		leaves.push_back({resolve(leaf), "", ""});
	}
	return RenderSemiAntiInput(input, leaves);
}

string BuildSemiAntiInputDelta(const string &input, const vector<string> &cols,
                               const vector<SemiAntiInputSource> &sources, const string &last_update, bool linear,
                               const string &old_rows, const string &catalog_prefix, const SemiAntiInputScope *scope,
                               const RowIdentity &identity) {
	auto parsed = ParseSemiAntiInput(input);
	vector<idx_t> changed;
	for (idx_t i = 0; i < sources.size(); i++) {
		if (!sources[i].last_update.empty()) {
			changed.push_back(i);
		}
	}
	if (changed.empty()) {
		return "";
	}
	string cols_csv = SqlUtils::JoinQuotedColumns(cols);
	string signed_cols =
	    ", '" + SqlUtils::EscapeValue(last_update) + "'::TIMESTAMP AS " + string(openivm::TIMESTAMP_COL);
	vector<string> terms;
	if (linear) {
		// Telescoping over the changed leaves c_1..c_k, as for DuckLake joins: L(new) - L(old) is the
		// sum over t of L with c_<t new, c_t's delta and c_>t old, since L is linear in each leaf.
		for (idx_t t = 0; t < changed.size(); t++) {
			vector<SemiAntiLeafState> states(sources.size(), SemiAntiLeafState::CURRENT);
			states[changed[t]] = SemiAntiLeafState::DELTA;
			for (idx_t later = t + 1; later < changed.size(); later++) {
				states[changed[later]] = SemiAntiLeafState::OLD;
			}
			vector<string> mults;
			auto term = RenderSemiAntiTerm(*parsed, sources, states, catalog_prefix, mults);
			terms.push_back("SELECT " + cols_csv + ", (" + StringUtil::Join(mults, " * ") + ")::INTEGER AS " +
			                string(openivm::MULTIPLICITY_COL) + signed_cols + " FROM (" + term + ") openivm_saj_term");
		}
		OPENIVM_DEBUG_PRINT("[SEMI/ANTI] Linear input delta: %zu leaves, %zu changed\n", sources.size(),
		                    changed.size());
		return "(" + StringUtil::Join(terms, "\nUNION ALL\n") + ")";
	}
	// A non-linear input (DISTINCT, LIMIT, outer join, ...) is diffed: its current rows against the
	// stored old rows, or against the input over the leaves' states before their deltas.
	vector<string> no_mults;
	auto current = RenderSemiAntiTerm(*parsed, sources, {}, catalog_prefix, no_mults, scope);
	string old = old_rows;
	if (old.empty()) {
		vector<SemiAntiLeafState> states(sources.size(), SemiAntiLeafState::CURRENT);
		for (auto i : changed) {
			states[i] = SemiAntiLeafState::OLD_BAG;
		}
		old = "SELECT " + cols_csv + ", -1 FROM (" +
		      RenderSemiAntiTerm(*parsed, sources, states, catalog_prefix, no_mults) + ") openivm_saj_old";
	}
	OPENIVM_DEBUG_PRINT("[SEMI/ANTI] Non-linear input diff: %zu leaves, %zu changed\n", sources.size(), changed.size());
	auto types = identity.TypesOf(cols);
	return "(SELECT " + identity.GroupedSelect(cols, types) + ", sum(openivm_saj_d)::INTEGER AS " +
	       string(openivm::MULTIPLICITY_COL) + signed_cols + " FROM (SELECT " + cols_csv +
	       ", 1 AS openivm_saj_d FROM (" + current + ") openivm_saj_new UNION ALL " + old + ") GROUP BY " +
	       identity.KeyList(cols, types) + " HAVING sum(openivm_saj_d) <> 0)";
}

string BuildSemiAntiRightStatsCreateSQL(const string &target_table, const string &right_source,
                                        const string &right_alias, const string &right_filter,
                                        const string &null_aware_right_expr, bool replace) {
	return CreateAuxTablePrefix(target_table, replace) + " AS " +
	       RightStatsSelectSQL(right_source, right_alias, right_filter, null_aware_right_expr);
}

static string SemiAntiVisibleExpr(SemiAntiJoinType join_type, bool null_aware, const string &null_aware_left_col,
                                  const string &alias) {
	string prefix = alias.empty() ? "" : alias + ".";
	if (join_type != SemiAntiJoinType::ANTI) {
		return prefix + "_match_count > 0";
	}
	if (null_aware && !null_aware_left_col.empty()) {
		string left_not_null = "NOT coalesce(" + prefix + SqlUtils::QuoteIdentifier(null_aware_left_col) + ", true)";
		return prefix + "_match_count = 0 AND (" + prefix + "_right_count = 0 OR (" + left_not_null + " AND " + prefix +
		       "_right_null_count = 0))";
	}
	return prefix + "_match_count = 0";
}

// The data rows of the visible aux tuples; for SELECT DISTINCT each output once with its support count.
static string SemiAntiDataRowsSQL(const string &aux_table, const string &visible, const vector<string> &output_cols,
                                  bool distinct_output, const string &affected_filter) {
	string output_cur = SqlUtils::JoinQualifiedQuotedColumns(output_cols, "_cur");
	string where = " WHERE " + visible + " AND _cur._left_count > 0" + affected_filter;
	if (distinct_output) {
		return "SELECT " + output_cur + ", sum(_cur._left_count)::BIGINT AS " + string(openivm::DISTINCT_COUNT_COL) +
		       " FROM " + aux_table + " _cur" + where + " GROUP BY " + output_cur;
	}
	return "SELECT " + output_cur + " FROM " + aux_table + " _cur, generate_series(1, _cur._left_count::BIGINT)" +
	       where;
}

string BuildSemiAntiDataRowsSQL(const string &aux_table, SemiAntiJoinType join_type, const vector<string> &output_cols,
                                bool null_aware, const string &null_aware_left_col, bool distinct_output) {
	if (output_cols.empty()) {
		throw InternalException("BuildSemiAntiDataRowsSQL called without output columns");
	}
	string visible = SemiAntiVisibleExpr(join_type, null_aware, null_aware_left_col, "_cur");
	return SemiAntiDataRowsSQL(aux_table, visible, output_cols, distinct_output, "");
}

string BuildSemiAntiInitialDataSQL(const string &data_table, const string &aux_table, SemiAntiJoinType join_type,
                                   const vector<string> &left_cols, const vector<string> &output_cols, bool null_aware,
                                   const string &null_aware_left_col, bool distinct_output) {
	return "create table " + data_table + " as " +
	       BuildSemiAntiDataRowsSQL(aux_table, join_type, output_cols, null_aware, null_aware_left_col,
	                                distinct_output);
}

string CompileSemiAntiRecompute(const string &view_name, const string &aux_table, SemiAntiJoinType join_type,
                                const string &left_table, const string &left_alias, const string &right_table,
                                const string &right_alias, const string &predicate, const string &post_filter,
                                const string &right_filter, const vector<string> &left_cols,
                                const vector<string> &left_exprs, const vector<string> &output_cols,
                                const string &left_delta_source, const string &right_delta_source,
                                const string &left_last_update, const string &right_last_update,
                                const string &catalog_prefix, bool null_aware, const string &null_aware_left_col,
                                const string &null_aware_right_expr, bool distinct_output, const string &stats_table,
                                bool single_action_merge, bool has_right_delta, bool drop_temp_tables,
                                const RowIdentity &identity) {
	if (left_cols.empty() || output_cols.empty() || aux_table.empty() || right_delta_source.empty() ||
	    right_last_update.empty()) {
		throw InternalException("CompileSemiAntiRecompute called with incomplete metadata for view '%s'", view_name);
	}

	string data_table = catalog_prefix + SqlUtils::QuoteIdentifier(IncrementalTableNames::DataTableName(view_name));
	string aux_q = catalog_prefix + SqlUtils::QuoteIdentifier(aux_table);
	bool has_left_delta = !left_delta_source.empty() && !left_last_update.empty();
	string left_delta_q = DeltaSourceRef(left_delta_source, catalog_prefix);
	string right_delta_q = DeltaSourceRef(right_delta_source, catalog_prefix);
	string dleft_table = "openivm_saj_dleft_" + view_name;
	string dright_table = "openivm_saj_dright_" + view_name;
	string dright_stats_table = "openivm_saj_dright_stats_" + view_name;
	string right_stats_table = "openivm_saj_right_stats_" + view_name;
	string old_table = "openivm_saj_old_" + view_name;
	// The temp tables this program creates, dropped at its end when it runs in the caller's connection.
	vector<string> temp_tables;
	bool null_aware_anti = null_aware && join_type == SemiAntiJoinType::ANTI && !null_aware_left_col.empty() &&
	                       !null_aware_right_expr.empty();
	string visible = SemiAntiVisibleExpr(join_type, null_aware_anti, null_aware_left_col, "");
	string cur_visible = SemiAntiVisibleExpr(join_type, null_aware_anti, null_aware_left_col, "_cur");
	string left_delta_filter = post_filter.empty() ? "" : " AND (" + post_filter + ")";
	string match_predicate = predicate + (right_filter.empty() ? "" : " AND (" + right_filter + ")");
	string right_delta_filter = right_filter.empty() ? "" : " AND (" + right_filter + ")";
	string right_filter_sql = right_filter.empty() ? "" : " WHERE " + right_filter;
	bool correlated_right_filter =
	    null_aware_anti && CorrelatedRightCounts(right_filter, null_aware_right_expr, left_alias);

	string left_cols_csv = SqlUtils::JoinQuotedColumns(left_cols);
	const auto left_types = identity.TypesOf(left_cols);
	const auto output_types = identity.TypesOf(output_cols);
	auto left_group = identity.KeyList(left_cols, left_types);
	auto left_grouped = identity.GroupedSelect(left_cols, left_types);
	auto joined_group = identity.KeyList(left_cols, left_types, left_alias + ".");
	auto joined_grouped = identity.GroupedSelect(left_cols, left_types, left_alias + ".");
	auto left_match = [&](const string &a, const string &b) {
		return identity.Match(left_cols, left_types, a, b);
	};
	auto output_match = [&](const string &a, const string &b) {
		return identity.Match(output_cols, output_types, a, b);
	};
	string output_old = SqlUtils::JoinQualifiedQuotedColumns(output_cols, "_old");
	string output_cur = SqlUtils::JoinQualifiedQuotedColumns(output_cols, "_cur");

	string aff_cur_match = left_match("_aff", "_cur");
	string data_match = output_match("_v", "_d");
	string left_delta_select;
	string left_delta_group;
	BuildAliasedSourceLists(left_cols, left_exprs, left_delta_select, left_delta_group, left_alias);

	string left_ts = SqlUtils::DeltaSinceWatermarkSQL(left_last_update);
	string right_ts = SqlUtils::DeltaSinceWatermarkSQL(right_last_update, right_alias + ".");

	string old_q = SqlUtils::QuoteIdentifier(old_table);
	string dleft_q = SqlUtils::QuoteIdentifier(dleft_table);
	string dright_q = SqlUtils::QuoteIdentifier(dright_table);
	string dright_stats_q = SqlUtils::QuoteIdentifier(dright_stats_table);
	string right_stats_q = SqlUtils::QuoteIdentifier(right_stats_table);
	string net_q = SqlUtils::QuoteIdentifier("openivm_saj_net_" + view_name);
	string stats_q = catalog_prefix + SqlUtils::QuoteIdentifier(stats_table);
	string stats_crossing = "(rs._old_right_count = 0) <> (rs._right_count = 0) OR (rs._old_right_null_count = 0) <> "
	                        "(rs._right_null_count = 0)";
	string mult = string(openivm::MULTIPLICITY_COL);

	// Every step below reads only the left tuples a delta touches (aff), not the whole aux state.
	string sql;
	auto create_temp = [&](const string &name, const string &as_query) {
		temp_tables.push_back(name);
		sql += "CREATE OR REPLACE TEMP TABLE " + SqlUtils::QuoteIdentifier(name) + " AS" + as_query + ";\n\n";
	};
	// A side without changes reads an empty relation instead of a statement-built temp table.
	if (has_left_delta) {
		if (left_group != left_cols_csv) {
			create_temp(dleft_table,
			            "\n  SELECT " + left_grouped +
			                ", SUM(openivm_saj_weight)::BIGINT AS openivm_saj_dmult FROM (SELECT " + left_delta_select +
			                ", " + left_alias + "." + mult + " AS openivm_saj_weight FROM " + left_delta_q + " " +
			                left_alias + " WHERE " + left_alias + "." + left_ts + left_delta_filter +
			                ") openivm_saj_input GROUP BY " + left_group + " HAVING SUM(openivm_saj_weight) <> 0");
		} else {
			create_temp(dleft_table, "\n  SELECT " + left_delta_select + ", SUM(" + left_alias + "." + mult +
			                             ")::BIGINT AS openivm_saj_dmult\n  FROM " + left_delta_q + " " + left_alias +
			                             "\n  WHERE " + left_alias + "." + left_ts + left_delta_filter +
			                             "\n  GROUP BY " + left_delta_group + "\n  HAVING SUM(" + left_alias + "." +
			                             mult + ") <> 0");
		}
	} else {
		dleft_q = "(SELECT " + left_cols_csv + ", 0::BIGINT AS openivm_saj_dmult FROM " + aux_q + " WHERE false)";
	}
	if (has_right_delta) {
		create_temp(dright_table, "\n  SELECT " + joined_grouped + ", SUM(" + right_alias + "." + mult +
		                              ")::BIGINT AS openivm_saj_dmatch\n  FROM " + aux_q + " " + left_alias + " JOIN " +
		                              right_delta_q + " " + right_alias + " ON " + match_predicate + "\n  WHERE " +
		                              right_ts + "\n  GROUP BY " + joined_group + "\n  HAVING SUM(" + right_alias +
		                              "." + mult + ") <> 0");
	} else {
		dright_q = "(SELECT " + left_cols_csv + ", 0::BIGINT AS openivm_saj_dmatch FROM " + aux_q + " WHERE false)";
	}

	// Tuples whose visibility can change; with uncorrelated NOT IN statistics, every tuple when the
	// right side becomes empty or non-empty, or gains or loses NULLs.
	vector<string> key_arms {"SELECT " + left_cols_csv + " FROM " + dleft_q,
	                         "SELECT " + left_cols_csv + " FROM " + dright_q};
	vector<string> aff_arms = key_arms;
	if (null_aware_anti) {
		if (correlated_right_filter) {
			create_temp(dright_stats_table,
			            "\n  SELECT " + joined_grouped + ", SUM(" + right_alias + "." + mult +
			                ")::BIGINT AS d_right_count, SUM(CASE WHEN " + null_aware_right_expr + " IS NULL THEN " +
			                right_alias + "." + mult + " ELSE 0 END)::BIGINT AS d_right_null_count\n  FROM " + aux_q +
			                " " + left_alias + " JOIN " + right_delta_q + " " + right_alias + " ON " +
			                (right_filter.empty() ? string("true") : right_filter) + "\n  WHERE " + right_ts +
			                "\n  GROUP BY " + joined_group + "\n  HAVING SUM(" + right_alias + "." + mult +
			                ") <> 0 OR SUM(CASE WHEN " + null_aware_right_expr + " IS NULL THEN " + right_alias + "." +
			                mult + " ELSE 0 END) <> 0");
			auto stats_arm = "SELECT " + left_cols_csv + " FROM " + dright_stats_q;
			key_arms.push_back(stats_arm);
			aff_arms.push_back(std::move(stats_arm));
		} else {
			create_temp(dright_stats_table, "\n  SELECT COALESCE(SUM(" + right_alias + "." + mult +
			                                    "), 0)::BIGINT AS d_right_count, COALESCE(SUM(CASE WHEN " +
			                                    null_aware_right_expr + " IS NULL THEN " + right_alias + "." + mult +
			                                    " ELSE 0 END), 0)::BIGINT AS d_right_null_count\n  FROM " +
			                                    right_delta_q + " " + right_alias + "\n  WHERE " + right_ts +
			                                    right_delta_filter);
			if (stats_table.empty()) {
				throw InternalException("NOT IN view '%s' has no right-side statistics table", view_name);
			}
			create_temp(right_stats_table,
			            "\n  SELECT _right_count AS _old_right_count, _right_null_count AS _old_right_null_count, "
			            "_right_count + d_right_count AS _right_count, _right_null_count + d_right_null_count AS "
			            "_right_null_count FROM " +
			                stats_q + " CROSS JOIN " + dright_stats_q);
			sql += "UPDATE " + stats_q +
			       " SET _right_count = rs._right_count, _right_null_count = "
			       "rs._right_null_count FROM " +
			       right_stats_q + " rs;\n\n";
			aff_arms.push_back("SELECT " + left_cols_csv + " FROM " + aux_q + " WHERE EXISTS (SELECT 1 FROM " +
			                   right_stats_q + " rs WHERE " + stats_crossing + ")");
		}
	}
	create_temp(old_table, " SELECT _aux.*, (" +
	                           SemiAntiVisibleExpr(join_type, null_aware_anti, null_aware_left_col, "_aux") +
	                           ") AS openivm_saj_visible FROM " + aux_q + " _aux SEMI JOIN (" +
	                           SemiAntiTupleSet(left_cols, left_types, identity, aff_arms) + ") _aff ON " +
	                           left_match("_aff", "_aux"));

	if (null_aware_anti && !correlated_right_filter) {
		// Visibility reads only whether the counts are zero, so tuples change only when one crosses zero.
		sql += "UPDATE " + aux_q + " SET _right_count = rs._right_count, _right_null_count = rs._right_null_count " +
		       "FROM " + right_stats_q + " rs WHERE " + stats_crossing + ";\n\n";
	}

	// One MERGE applies every affected tuple's changes: it updates the counts, inserts new tuples with
	// their current matches, and removes tuples whose left rows are gone.
	string keys = SemiAntiTupleSet(left_cols, left_types, identity, key_arms);
	string set_stats;
	string insert_cols = left_cols_csv + ", _left_count, _match_count";
	string insert_values = SqlUtils::JoinQualifiedQuotedColumns(left_cols, "_d") +
	                       ", _d.openivm_saj_dmult, COALESCE(_d.new_match_count, 0)";
	string source_stats;
	string source_joins;
	if (null_aware_anti) {
		insert_cols += ", _right_count, _right_null_count";
		insert_values += ", _d.new_right_count, _d.new_right_null_count";
		if (correlated_right_filter) {
			source_joins += "\n  LEFT JOIN " + dright_stats_q + " st ON " + left_match("st", "k");
			set_stats = ", _right_count = _aux._right_count + COALESCE(_d.d_right_count, 0), _right_null_count = "
			            "_aux._right_null_count + COALESCE(_d.d_right_null_count, 0)";
			string right_filter_k = RightConditionFor(right_filter, left_alias, "k");
			string right_expr_k = RightConditionFor(null_aware_right_expr, left_alias, "k");
			source_stats = ", st.d_right_count, st.d_right_null_count, (SELECT count(*)::BIGINT FROM " + right_table +
			               " " + right_alias + " WHERE " + right_filter_k +
			               ") AS new_right_count, (SELECT count(*) FILTER (WHERE " + right_expr_k +
			               " IS NULL)::BIGINT FROM " + right_table + " " + right_alias + " WHERE " + right_filter_k +
			               ") AS new_right_null_count";
		} else {
			source_joins += "\n  CROSS JOIN " + right_stats_q + " rs";
			source_stats = ", rs._right_count AS new_right_count, rs._right_null_count AS new_right_null_count";
		}
	}
	string source = "SELECT " + SqlUtils::JoinQualifiedQuotedColumns(left_cols, "k") +
	                ", COALESCE(l.openivm_saj_dmult, 0)::BIGINT AS openivm_saj_dmult, COALESCE(r.openivm_saj_dmatch, "
	                "0)::BIGINT AS openivm_saj_dmatch, mc._match_count AS "
	                "new_match_count" +
	                source_stats + "\n  FROM (" + keys + ") k\n  LEFT JOIN " + dleft_q + " l ON " +
	                left_match("l", "k") + "\n  LEFT JOIN " + dright_q + " r ON " + left_match("r", "k") +
	                "\n  LEFT JOIN (SELECT " + joined_grouped + ", COUNT(*)::BIGINT AS _match_count FROM " + dleft_q +
	                " " + left_alias + " JOIN " + right_table + " " + right_alias + " ON " + match_predicate +
	                " GROUP BY " + joined_group + ") mc ON " + left_match("mc", "k") + source_joins;
	string aux_match = left_match("_aux", "_d");
	string set_counts = "_left_count = _aux._left_count + _d.openivm_saj_dmult, _match_count = _aux._match_count + "
	                    "_d.openivm_saj_dmatch" +
	                    set_stats;
	if (single_action_merge) {
		// A target whose MERGE takes one action (DuckLake) applies the same changes in steps.
		string changes_q = SqlUtils::QuoteIdentifier("openivm_saj_changes_" + view_name);
		create_temp("openivm_saj_changes_" + view_name, " " + source);
		sql += "MERGE INTO " + aux_q + " _aux USING " + changes_q + " _d ON " + aux_match +
		       "\nWHEN MATCHED THEN UPDATE SET " + set_counts + ";\n\n";
		sql += "INSERT INTO " + aux_q + " (" + insert_cols + ") SELECT " + insert_values + " FROM " + changes_q +
		       " _d WHERE _d.openivm_saj_dmult > 0 AND NOT EXISTS (SELECT 1 FROM " + old_q + " _aux WHERE " +
		       aux_match + ");\n\n";
		sql += "DELETE FROM " + aux_q + " WHERE _left_count <= 0;\n\n";
	} else {
		sql += "MERGE INTO " + aux_q + " _aux USING (\n  " + source + "\n) _d ON " + aux_match +
		       "\nWHEN MATCHED AND _aux._left_count + _d.openivm_saj_dmult <= 0 THEN DELETE\nWHEN MATCHED THEN UPDATE "
		       "SET " +
		       set_counts + "\nWHEN NOT MATCHED AND _d.openivm_saj_dmult > 0 THEN INSERT (" + insert_cols +
		       ") VALUES (" + insert_values + ");\n\n";
	}

	// The affected tuples now: those that existed before, and new ones.
	string cur_keys = SemiAntiTupleSet(
	    left_cols, left_types, identity,
	    {"SELECT " + left_cols_csv + " FROM " + old_q, "SELECT " + left_cols_csv + " FROM " + dleft_q});
	string cur_rows = aux_q + " _cur SEMI JOIN (" + cur_keys + ") _aff ON " + aff_cur_match;
	if (distinct_output) {
		// Each output of an affected tuple is recomputed from all aux tuples sharing it.
		string aff_out_q = SqlUtils::QuoteIdentifier("openivm_saj_aff_out_" + view_name);
		string aff_out_match = SqlUtils::BuildNullSafeMatch(output_cols, "_ao", "_d");
		create_temp("openivm_saj_aff_out_" + view_name, "\nSELECT " + output_old + " FROM " + old_q +
		                                                    " _old\nUNION\nSELECT " + output_cur + " FROM " + cur_rows);
		sql += "DELETE FROM " + data_table + " AS _d WHERE EXISTS (SELECT 1 FROM " + aff_out_q + " _ao WHERE " +
		       aff_out_match + ");\n\n";
		sql += "INSERT INTO " + data_table + " " +
		       SemiAntiDataRowsSQL(aux_q, cur_visible, output_cols, true,
		                           " AND EXISTS (SELECT 1 FROM " + aff_out_q + " _ao WHERE " +
		                               SqlUtils::BuildNullSafeMatch(output_cols, "_ao", "_cur") + ")") +
		       ";\n\n";
	} else {
		// The net change of each output: its visible rows now minus before.
		create_temp("openivm_saj_net_" + view_name,
		            "\nSELECT " + identity.GroupedSelect(output_cols, output_types) +
		                ", SUM(openivm_saj_cnt)::BIGINT AS openivm_saj_cnt FROM (\n  SELECT " + output_old +
		                ", -_old._left_count AS openivm_saj_cnt FROM " + old_q +
		                " _old WHERE _old.openivm_saj_visible AND _old._left_count > 0" + "\n  UNION ALL\n  SELECT " +
		                output_cur + ", _cur._left_count FROM " + cur_rows + "\n  WHERE " + cur_visible +
		                " AND _cur._left_count > 0\n) GROUP BY " + identity.KeyList(output_cols, output_types) +
		                " HAVING SUM(openivm_saj_cnt) <> 0");
		sql += "DELETE FROM " + data_table + " WHERE rowid IN (\n  SELECT _v.rowid FROM (\n    SELECT rowid, " +
		       SqlUtils::JoinQualifiedQuotedColumns(output_cols, "_r") + ", ROW_NUMBER() OVER (PARTITION BY " +
		       identity.KeyList(output_cols, output_types, "_r.") + " ORDER BY rowid) AS openivm_saj_rn FROM " +
		       data_table + " _r SEMI JOIN " + net_q + " _n ON " + output_match("_n", "_r") +
		       " AND _n.openivm_saj_cnt < 0\n  ) _v JOIN " + net_q + " _d ON " + data_match +
		       " WHERE _v.openivm_saj_rn <= -_d.openivm_saj_cnt\n);\n\n";
		sql += "INSERT INTO " + data_table + " SELECT " + SqlUtils::JoinQualifiedQuotedColumns(output_cols, "_n") +
		       " FROM " + net_q + " _n, generate_series(1, _n.openivm_saj_cnt) WHERE _n.openivm_saj_cnt > 0;\n\n";
	}

	// A refresh on its own connection ends the temp tables with it; a program that runs in the caller's
	// connection (transaction, pipeline) drops them.
	if (drop_temp_tables) {
		for (auto &name : temp_tables) {
			sql += "DROP TABLE IF EXISTS " + SqlUtils::QuoteIdentifier(name) + ";\n";
		}
	}

	OPENIVM_DEBUG_PRINT("[CompileSemiAntiRecompute] %s join, %zu left cols, aux=%s\n",
	                    SEMI_ANTI_JOIN_TYPE_NAMES[static_cast<idx_t>(join_type)], left_cols.size(), aux_table.c_str());
	return sql;
}

string BuildFilteredGroupCountAuxStateCreateSQL(const string &target_table, const string &source_table,
                                                const string &group_col, const string &sum_col,
                                                const string &source_group_expr, const string &source_sum_expr,
                                                const string &filter_sql, bool replace) {
	string group_q = SqlUtils::QuoteIdentifier(group_col);
	string sum_q = SqlUtils::QuoteIdentifier(sum_col);
	string group_expr = source_group_expr.empty() ? group_q : source_group_expr;
	string sum_expr = source_sum_expr.empty() ? sum_q : source_sum_expr;
	string filter = filter_sql.empty() ? "" : " WHERE " + filter_sql;
	return CreateAuxTablePrefix(target_table, replace) + " AS SELECT " + group_expr + " AS " + group_q + ", sum(" +
	       sum_expr + ") AS openivm_sum FROM " + source_table + filter + " GROUP BY " + group_expr;
}

string CompileFilteredGroupCount(const string &view_name, const string &aux_table, const string &delta_source,
                                 const string &last_update, const string &group_col, const string &sum_col,
                                 const string &source_group_expr, const string &source_sum_expr,
                                 const string &filter_sql, const string &output_col, const string &comparison_op,
                                 const string &threshold_sql, const string &catalog_prefix) {
	if (aux_table.empty() || delta_source.empty() || last_update.empty() || group_col.empty() || sum_col.empty() ||
	    output_col.empty() || comparison_op.empty() || threshold_sql.empty()) {
		throw InternalException("CompileFilteredGroupCount called with incomplete metadata for view '%s'", view_name);
	}

	string data_table = catalog_prefix + SqlUtils::QuoteIdentifier(IncrementalTableNames::DataTableName(view_name));
	string aux_q = catalog_prefix + SqlUtils::QuoteIdentifier(aux_table);
	string delta_q = DeltaSourceRef(delta_source, catalog_prefix);
	string dsum_table = "openivm_fgc_delta_" + view_name;
	string group_q = SqlUtils::QuoteIdentifier(group_col);
	string sum_q = SqlUtils::QuoteIdentifier(sum_col);
	string source_group = source_group_expr.empty() ? group_q : source_group_expr;
	string source_sum = source_sum_expr.empty() ? sum_q : source_sum_expr;
	string output_q = SqlUtils::QuoteIdentifier(output_col);
	string dsum_expr = "SUM(" + string(openivm::MULTIPLICITY_COL) + " * " + source_sum + ")";
	string old_sum = "COALESCE(_aux.openivm_sum, 0)";
	string new_sum = "(" + old_sum + " + d.openivm_delta_sum)";
	string old_visible = "CASE WHEN " + old_sum + " " + comparison_op + " " + threshold_sql + " THEN 1 ELSE 0 END";
	string new_visible = "CASE WHEN " + new_sum + " " + comparison_op + " " + threshold_sql + " THEN 1 ELSE 0 END";
	string aux_match = SqlUtils::BuildNullSafeMatch(vector<string> {group_col}, "_aux", "d");
	string filter = filter_sql.empty() ? "" : " AND (" + filter_sql + ")";

	string sql;
	sql += "CREATE OR REPLACE TEMP TABLE " + SqlUtils::QuoteIdentifier(dsum_table) + " AS\n  SELECT " + source_group +
	       " AS " + group_q + ", " + dsum_expr + " AS openivm_delta_sum\n  FROM " + delta_q + "\n  WHERE " +
	       SqlUtils::DeltaSinceWatermarkSQL(last_update) + filter + "\n  GROUP BY " + source_group + "\n  HAVING " +
	       dsum_expr + " <> 0;\n\n";

	sql += "WITH openivm_transition AS (\n  SELECT SUM((" + new_visible + ") - (" + old_visible +
	       ")) AS openivm_delta_count\n  FROM " + SqlUtils::QuoteIdentifier(dsum_table) + " d LEFT JOIN " + aux_q +
	       " _aux ON " + aux_match + "\n)\nUPDATE " + data_table + " SET " + output_q + " = COALESCE(" + output_q +
	       ", 0) + COALESCE((SELECT openivm_delta_count FROM openivm_transition), 0);\n\n";

	sql += "MERGE INTO " + aux_q + " _aux USING " + SqlUtils::QuoteIdentifier(dsum_table) + " d ON " + aux_match +
	       "\nWHEN MATCHED THEN UPDATE SET openivm_sum = COALESCE(_aux.openivm_sum, 0) + d.openivm_delta_sum\n"
	       "WHEN NOT MATCHED THEN INSERT (" +
	       group_q + ", openivm_sum) VALUES (d." + group_q + ", d.openivm_delta_sum);\n\n";

	sql += "DELETE FROM " + aux_q + " WHERE openivm_sum = 0;\n";
	sql += "DROP TABLE IF EXISTS " + SqlUtils::QuoteIdentifier(dsum_table) + ";\n";

	OPENIVM_DEBUG_PRINT("[CompileFilteredGroupCount] group=%s, sum=%s, op=%s, aux=%s, filter=%s\n", group_col.c_str(),
	                    sum_col.c_str(), comparison_op.c_str(), aux_table.c_str(), filter_sql.c_str());
	return sql;
}

string CompileWindowRecompute(const string &view_name, const string &view_query_sql, const string &delta_ts_filter,
                              const string &catalog_prefix, const vector<string> &partition_columns,
                              const vector<WindowPartitionDeltaSpec> &partition_delta_specs, bool emit_cascade_delta,
                              const string &affected_keys_sql, const vector<string> &column_names,
                              bool running_window_incremental, bool *uses_running_suffix, bool use_data_modifying_ctes,
                              bool isolate_affected_table) {
	if (uses_running_suffix) {
		*uses_running_suffix = false;
	}
	bool have_affected_keys = !affected_keys_sql.empty();
	if (!have_affected_keys && (partition_columns.empty() || partition_delta_specs.empty())) {
		// No PARTITION BY (global surrogate-key window) or no partition key resolvable in any
		// source delta table → nothing to scope the recompute to. Keep the cascade delta the
		// caller asked for so downstream MVs stay incremental.
		return CompileFullRecompute(view_name, view_query_sql, catalog_prefix, emit_cascade_delta);
	}
	if (running_window_incremental) {
		auto suffix_sql = BuildRunningWindowSuffixRefreshSQL(view_name, view_query_sql, delta_ts_filter, catalog_prefix,
		                                                     partition_columns, partition_delta_specs, column_names,
		                                                     emit_cascade_delta);
		if (!suffix_sql.empty()) {
			if (uses_running_suffix) {
				*uses_running_suffix = true;
			}
			return suffix_sql;
		}
	}
	string data_table = catalog_prefix + SqlUtils::QuoteIdentifier(IncrementalTableNames::DataTableName(view_name));
	string delta_where = delta_ts_filter.empty() ? "" : " WHERE " + delta_ts_filter;
	string affected_temp_table;
	if (have_affected_keys) {
		// An explicit transaction shares the caller's temporary catalog.
		affected_temp_table =
		    isolate_affected_table
		        ? SqlUtils::FullName(TEMP_CATALOG, DEFAULT_SCHEMA, "openivm_affected_" + NewCompilationId(view_name))
		        : SqlUtils::QuoteIdentifier("openivm_affected_" + view_name);
	}
	auto output_columns = PartitionOutputColumns(partition_columns);

	OPENIVM_DEBUG_PRINT(
	    "[CompileWindowRecompute] Partition columns: %zu, delta specs: %zu, lineage keys: %s, cascade delta: %s\n",
	    partition_columns.size(), partition_delta_specs.size(), have_affected_keys ? "yes" : "no",
	    emit_cascade_delta ? "enabled" : "disabled");
	if (!emit_cascade_delta) {
		if (!have_affected_keys) {
			string target_filter = BuildDeltaAffectedFilter(partition_delta_specs, delta_where, "openivm_target");
			string recompute_filter = BuildDeltaAffectedFilter(partition_delta_specs, delta_where, "openivm_recompute");
			return "DELETE FROM " + data_table + " AS openivm_target WHERE " + target_filter + ";\n" + "INSERT INTO " +
			       data_table + "\nSELECT * FROM (" + view_query_sql + ") openivm_recompute\nWHERE " +
			       recompute_filter + ";\n";
		}
		string target_match = SqlUtils::BuildNullSafeMatch(output_columns, "openivm_aff", "openivm_target");
		string recompute_match = SqlUtils::BuildNullSafeMatch(output_columns, "openivm_aff", "openivm_recompute");
		return BuildAffectedKeyRefreshSQL(data_table, view_query_sql, affected_keys_sql, "openivm_target",
		                                  "openivm_recompute", "openivm_aff", target_match, recompute_match,
		                                  affected_temp_table, {}, "", nullptr, {}, SqlDialect::DUCKDB,
		                                  !isolate_affected_table);
	}

	string delta_table = catalog_prefix + SqlUtils::QuoteIdentifier(SqlUtils::DeltaName(view_name));
	string old_temp_table = SqlUtils::QuoteIdentifier(string(openivm::TEMP_TABLE_PREFIX) + view_name);
	string new_temp_table = SqlUtils::QuoteIdentifier(string("openivm_new_") + view_name);
	string sql;
	if (have_affected_keys) {
		sql = isolate_affected_table ? "CREATE TEMP TABLE " : "CREATE OR REPLACE TEMP TABLE ";
		sql += affected_temp_table + " AS\n" + affected_keys_sql + ";\n\n";
	}
	string filter = have_affected_keys ? BuildAffectedTableFilter(output_columns, "openivm_target", affected_temp_table)
	                                   : BuildDeltaAffectedFilter(partition_delta_specs, delta_where, "openivm_target");
	sql += BuildSnapshotDeltaRefreshSQL(data_table, view_query_sql, delta_table, old_temp_table, new_temp_table, filter,
	                                    use_data_modifying_ctes);
	if (have_affected_keys) {
		sql += "\nDROP TABLE IF EXISTS " + affected_temp_table + ";\n";
	}
	return sql;
}

} // namespace duckdb
