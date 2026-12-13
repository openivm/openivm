#include "core/parser_sql_extractors.hpp"

#include <algorithm>
#include "core/openivm_constants.hpp"
#include "core/sql_utils.hpp"
#include "core/openivm_debug.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/expression/case_expression.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/collate_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/comparison_expression.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/lambda_expression.hpp"
#include "duckdb/parser/expression/operator_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckdb/parser/common_table_expression_info.hpp"
#include "duckdb/parser/statement/select_statement.hpp"

namespace duckdb {
namespace {

static SelectNode *AsSelect(QueryNode &node) {
	return node.type == QueryNodeType::SELECT_NODE ? &node.Cast<SelectNode>() : nullptr;
}

static string ExprSQL(optional_ptr<ParsedExpression> expression) {
	return expression ? expression->ToString() : "";
}

static bool ReadSource(TableRef &ref, string &table, string &alias) {
	if (ref.type != TableReferenceType::BASE_TABLE) {
		return false;
	}
	auto &base = ref.Cast<BaseTableRef>();
	if (base.at_clause || !base.column_name_alias.empty()) {
		return false;
	}
	auto unaliased = base.Copy();
	unaliased->alias.clear();
	table = unaliased->ToString();
	alias = base.alias.empty() ? base.Table().GetIdentifierName() : base.alias.GetIdentifierName();
	return true;
}

static bool ReadOutputs(SelectNode &select, vector<string> &names, vector<string> &expressions,
                        vector<vector<string>> &column_refs) {
	for (auto &expression : select.select_list) {
		if (expression->GetExpressionClass() == ExpressionClass::STAR) {
			auto &star = expression->Cast<StarExpression>();
			// The caller obtains the bound left-source columns for an unmodified star.
			return select.select_list.size() == 1 && star.ExcludeList().empty() && star.ReplaceList().empty() &&
			       star.RenameList().empty() && !star.Expression() && !star.IsColumns();
		}
		names.push_back(expression->GetName().GetIdentifierName());
		expressions.push_back(expression->ToString());
		column_refs.push_back(expression->GetExpressionClass() == ExpressionClass::COLUMN_REF
		                          ? IdentifiersToStrings(expression->Cast<ColumnRefExpression>().ColumnNames())
		                          : vector<string>());
	}
	return !names.empty();
}

static void CollectSelects(QueryNode &node, vector<SelectNode *> &result);

static void CollectSourceSelects(TableRef &ref, vector<SelectNode *> &result) {
	if (ref.type == TableReferenceType::SUBQUERY) {
		CollectSelects(*ref.Cast<SubqueryRef>().subquery->node, result);
	} else if (ref.type == TableReferenceType::JOIN) {
		auto &join = ref.Cast<JoinRef>();
		CollectSourceSelects(*join.left, result);
		CollectSourceSelects(*join.right, result);
	}
}

static void CollectSelects(QueryNode &node, vector<SelectNode *> &result) {
	if (auto select = AsSelect(node)) {
		result.push_back(select);
		CollectSourceSelects(*select->from_table, result);
	} else if (node.type == QueryNodeType::SET_OPERATION_NODE) {
		for (auto &child : node.Cast<SetOperationNode>().children) {
			CollectSelects(*child, result);
		}
	}
	for (auto &entry : node.cte_map.map) {
		CollectSelects(*entry.second->query_node, result);
	}
}

static vector<SelectNode *> Selects(QueryNode &root) {
	vector<SelectNode *> result;
	CollectSelects(root, result);
	return result;
}

static optional_ptr<FunctionExpression> MatchFunction(ParsedExpression &expression, const string &name) {
	if (expression.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return nullptr;
	}
	auto &function = expression.Cast<FunctionExpression>();
	return StringUtil::CIEquals(function.FunctionName().GetIdentifierName(), name) ? &function : nullptr;
}

static string ColumnName(const ParsedExpression &expression) {
	return expression.GetExpressionClass() == ExpressionClass::COLUMN_REF
	           ? expression.Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName()
	           : "";
}

static void Conjuncts(ParsedExpression &expression, vector<ParsedExpression *> &result) {
	if (expression.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
		for (auto &child : expression.Cast<ConjunctionExpression>().GetChildren()) {
			Conjuncts(*child, result);
		}
	} else {
		result.push_back(&expression);
	}
}

static string RenameQualifier(ParsedExpression &expression, const string &table, const string &alias,
                              const string &replacement) {
	auto copy = expression.Copy();
	ParsedExpressionIterator::VisitExpressionMutable<ColumnRefExpression>(*copy, [&](ColumnRefExpression &column) {
		if (column.ColumnNames().size() > 1 &&
		    (StringUtil::CIEquals(column.ColumnNames()[column.ColumnNames().size() - 2].GetIdentifierName(), alias) ||
		     StringUtil::CIEquals(column.ColumnNames()[column.ColumnNames().size() - 2].GetIdentifierName(),
		                          SqlUtils::LastIdentifierPart(table)))) {
			column.ColumnNamesMutable() = replacement.empty()
			                                  ? vector<Identifier> {column.GetColumnName()}
			                                  : vector<Identifier> {Identifier(replacement), column.GetColumnName()};
		}
	});
	return copy->ToString();
}

static bool ReadsRelations(QueryNode &node);

// Whether an expression has a subquery that reads a relation (one that reads none is a constant).
static bool ReadsRelations(ParsedExpression &expression) {
	bool reads = false;
	ParsedExpressionIterator::VisitExpressionClassMutable(
	    expression, ExpressionClass::SUBQUERY, [&](ParsedExpression &subquery) {
		    reads = reads || ReadsRelations(*subquery.Cast<SubqueryExpression>().Subquery()->node);
	    });
	return reads;
}

static bool ReadsRelations(QueryNode &node) {
	bool reads = false;
	ParsedExpressionIterator::EnumerateQueryNodeChildren(
	    node, [&](unique_ptr<ParsedExpression> &child) { reads = reads || ReadsRelations(*child); },
	    [&](TableRef &ref) { reads = reads || ref.type == TableReferenceType::BASE_TABLE; });
	return reads;
}

// Calls leaf on every relation slot a query reads, through joins, FROM subqueries, expression
// subqueries and set operations; leaf may replace the slot. With on_cte, CTE bodies are visited too,
// each after on_cte receives its name.
static void ForEachRelation(QueryNode &root, const std::function<void(unique_ptr<TableRef> &)> &leaf,
                            const std::function<void(const Identifier &)> &on_cte = nullptr) {
	std::function<void(QueryNode &)> visit_node;
	std::function<void(unique_ptr<TableRef> &)> visit_ref;
	auto visit_expression = [&](ParsedExpression &expression) {
		ParsedExpressionIterator::VisitExpressionClassMutable(
		    expression, ExpressionClass::SUBQUERY,
		    [&](ParsedExpression &subquery) { visit_node(*subquery.Cast<SubqueryExpression>().Subquery()->node); });
	};
	visit_ref = [&](unique_ptr<TableRef> &ref) {
		if (ref->type == TableReferenceType::JOIN) {
			auto &join = ref->Cast<JoinRef>();
			visit_ref(join.left);
			visit_ref(join.right);
			if (join.condition) {
				visit_expression(*join.condition);
			}
		} else if (ref->type == TableReferenceType::SUBQUERY) {
			visit_node(*ref->Cast<SubqueryRef>().subquery->node);
		} else {
			leaf(ref);
		}
	};
	visit_node = [&](QueryNode &node) {
		for (auto &entry : node.cte_map.map) {
			if (on_cte) {
				on_cte(entry.first);
				visit_node(*entry.second->query_node);
			}
		}
		if (node.type == QueryNodeType::SET_OPERATION_NODE) {
			for (auto &child : node.Cast<SetOperationNode>().children) {
				visit_node(*child);
			}
		} else if (node.type == QueryNodeType::SELECT_NODE) {
			visit_ref(node.Cast<SelectNode>().from_table);
		}
		SqlUtils::ForEachNodeExpression(node, visit_expression);
	};
	visit_node(root);
}

// Replaces each plain DuckDB view a query reads, also in its expression subqueries, with the view's
// query: refresh reads the deltas of the tables under it, which a view does not have. A chain of
// views is inlined to its end; `expanding` holds the views on the current chain.
static void InlinePlainViews(QueryNode &node, const std::function<string(const string &, string &)> &view_sql,
                             case_insensitive_set_t &expanding) {
	ForEachRelation(node, [&](unique_ptr<TableRef> &ref) {
		if (ref->type != TableReferenceType::BASE_TABLE || !view_sql) {
			return;
		}
		auto &base = ref->Cast<BaseTableRef>();
		auto relation = base.Copy();
		relation->alias = Identifier();
		relation->column_name_alias.clear();
		string view_name;
		auto sql = view_sql(relation->ToString(), view_name);
		if (sql.empty()) {
			return;
		}
		auto query = SqlUtils::TryParseSelect(sql);
		if (!query || base.at_clause) {
			throw BinderException("Cannot read plain view '%s' as a semi/anti input of a materialized view",
			                      relation->ToString());
		}
		if (!expanding.insert(view_name).second) {
			throw BinderException("Plain view '%s' reads itself", view_name);
		}
		InlinePlainViews(*query->node, view_sql, expanding);
		expanding.erase(view_name);
		auto inlined = make_uniq<SubqueryRef>(std::move(query), base.alias.empty() ? base.Table() : base.alias);
		inlined->column_name_alias = base.column_name_alias;
		ref = std::move(inlined);
	});
}

static void InlinePlainViews(QueryNode &node, const std::function<string(const string &, string &)> &view_sql) {
	case_insensitive_set_t expanding;
	InlinePlainViews(node, view_sql, expanding);
}

// Whether any expression of a SELECT (not its FROM tree) reads a relation through a subquery.
static bool ExpressionsReadRelations(SelectNode &select) {
	bool reads = false;
	SqlUtils::ForEachNodeExpression(select,
	                                [&](ParsedExpression &expression) { reads = reads || ReadsRelations(expression); });
	return reads;
}

static void CollectAliases(TableRef &ref, case_insensitive_set_t &aliases) {
	if (ref.type == TableReferenceType::JOIN) {
		CollectAliases(*ref.Cast<JoinRef>().left, aliases);
		CollectAliases(*ref.Cast<JoinRef>().right, aliases);
	} else if (!ref.alias.empty()) {
		aliases.insert(ref.alias.GetIdentifierName());
	} else if (ref.type == TableReferenceType::BASE_TABLE) {
		aliases.insert(ref.Cast<BaseTableRef>().Table().GetIdentifierName());
	}
}

// The FROM-tree relation named relation, or the whole tree when relation is empty.
static TableRef *StarSource(TableRef &ref, const string &relation) {
	if (relation.empty()) {
		return &ref;
	}
	if (ref.type == TableReferenceType::JOIN) {
		auto left = StarSource(*ref.Cast<JoinRef>().left, relation);
		return left ? left : StarSource(*ref.Cast<JoinRef>().right, relation);
	}
	case_insensitive_set_t aliases;
	CollectAliases(ref, aliases);
	return aliases.count(relation) ? &ref : nullptr;
}

// SELECT * over a FROM tree as qualified column references, so that same-named columns of
// joined relations stay apart. USING columns appear once.
static bool ExpandStar(TableRef &ref, const std::function<vector<string>(const string &)> &table_columns,
                       vector<string> &exprs, vector<string> &names) {
	if (ref.type == TableReferenceType::JOIN) {
		auto &join = ref.Cast<JoinRef>();
		vector<string> right_exprs;
		vector<string> right_names;
		if (join.ref_type == JoinRefType::NATURAL || !ExpandStar(*join.left, table_columns, exprs, names) ||
		    !ExpandStar(*join.right, table_columns, right_exprs, right_names)) {
			return false;
		}
		auto left_count = names.size();
		for (idx_t i = 0; i < right_names.size(); i++) {
			if (std::none_of(join.using_columns.begin(), join.using_columns.end(), [&](const Identifier &column) {
				    return StringUtil::CIEquals(column.GetIdentifierName(), right_names[i]);
			    })) {
				exprs.push_back(right_exprs[i]);
				names.push_back(right_names[i]);
				continue;
			}
			// A USING column appears once, merged as DuckDB merges it: the left value, the right one
			// for a RIGHT join, and the first non-NULL of both for a FULL join.
			for (idx_t j = 0; j < left_count; j++) {
				if (!StringUtil::CIEquals(names[j], right_names[i])) {
					continue;
				}
				if (join.type == JoinType::RIGHT) {
					exprs[j] = right_exprs[i];
				} else if (join.type == JoinType::OUTER) {
					exprs[j] = "COALESCE(" + exprs[j] + ", " + right_exprs[i] + ")";
				}
				break;
			}
		}
		return true;
	}
	case_insensitive_set_t aliases;
	CollectAliases(ref, aliases);
	if (aliases.size() != 1) {
		return false;
	}
	for (auto &name : table_columns(ref.ToString())) {
		exprs.push_back(SqlUtils::QuoteIdentifier(*aliases.begin()) + "." + SqlUtils::QuoteIdentifier(name));
		names.push_back(name);
	}
	return true;
}

} // namespace

bool ExtractInnerDistinct(const string &sql, vector<string> &out_cols) {
	auto statement = SqlUtils::TryParseSelect(sql);
	if (!statement) {
		return false;
	}
	SelectNode *distinct = nullptr;
	for (auto select : Selects(*statement->node)) {
		for (auto &modifier : select->modifiers) {
			if (modifier->type == ResultModifierType::DISTINCT_MODIFIER) {
				if (distinct || !modifier->Cast<DistinctModifier>().distinct_on_targets.empty()) {
					return false;
				}
				distinct = select;
			}
		}
	}
	if (!distinct || !distinct->groups.group_expressions.empty() || distinct->having) {
		return false;
	}
	// The bound input resolver handles projections, filters and limits in unary
	// source subqueries too; do not reject them before it can inspect the plan.
	auto source = distinct->from_table.get();
	while (source->type == TableReferenceType::SUBQUERY) {
		auto select = AsSelect(*source->Cast<SubqueryRef>().subquery->node);
		if (!select) {
			return false;
		}
		source = select->from_table.get();
	}
	string table, alias;
	if (!ReadSource(*source, table, alias)) {
		return false;
	}
	for (auto &expression : distinct->select_list) {
		if (expression->GetExpressionClass() == ExpressionClass::STAR) {
			return false;
		}
		out_cols.push_back(expression->GetName().GetIdentifierName());
	}
	QueryResult::DeduplicateColumns(out_cols);
	OPENIVM_DEBUG_PRINT("[EXTRACT] Parsed inner DISTINCT from %s\n", table.c_str());
	return !out_cols.empty();
}

static SelectNode *FindDistinctRepresentativeInput(QueryNode &query, idx_t columns) {
	SelectNode *distinct = nullptr;
	for (auto select : Selects(query)) {
		// Repeated DISTINCT expressions retain separate output positions, while
		// the parser deduplicates GROUP BY keys. A hidden count_star may follow.
		if (select->select_list.size() < columns) {
			continue;
		}
		bool groups_only = true;
		for (idx_t i = 0; i < columns; i++) {
			auto &expression = select->select_list[i];
			groups_only &= std::any_of(select->groups.group_expressions.begin(), select->groups.group_expressions.end(),
			                           [&](const auto &group) { return expression->Equals(*group); });
		}
		for (auto &group : select->groups.group_expressions) {
			bool projected = false;
			for (idx_t i = 0; i < columns; i++) {
				projected |= select->select_list[i]->Equals(*group);
			}
			groups_only &= projected;
		}
		for (idx_t i = columns; i < select->select_list.size(); i++) {
			auto count = MatchFunction(*select->select_list[i], "count_star");
			groups_only &= count && count->GetArguments().empty() && !count->Filter();
		}
		if (!groups_only) {
			continue;
		}
		if (distinct) {
			throw InternalException("Ambiguous DISTINCT representative input");
		}
		distinct = select;
	}
	return distinct;
}

vector<string> ReadDistinctRepresentativeCollations(const string &sql, idx_t columns) {
	if (sql.find("COLLATE") == string::npos && sql.find("collate") == string::npos) {
		return {};
	}
	auto statement = SqlUtils::TryParseSelect(sql);
	auto *distinct = statement ? FindDistinctRepresentativeInput(*statement->node, columns) : nullptr;
	if (!distinct) {
		return {};
	}
	vector<string> collations(columns);
	bool found = false;
	for (idx_t i = 0; i < columns; i++) {
		auto *expression = distinct->select_list[i].get();
		while (expression->GetExpressionClass() == ExpressionClass::CAST &&
		       StringUtil::CIEquals(expression->Cast<CastExpression>().TargetType().ToString(), "VARCHAR")) {
			expression = expression->Cast<CastExpression>().ChildMutable().get();
		}
		if (expression->GetExpressionClass() == ExpressionClass::COLLATE) {
			collations[i] = expression->Cast<CollateExpression>().Collation();
			found = true;
		}
	}
	return found ? std::move(collations) : vector<string>();
}

string UseDistinctRepresentatives(const string &sql, const RefreshMetadata::DistinctAuxMeta &meta,
                                  const string &aux_table) {
	const auto count_column = SqlUtils::QuoteIdentifier(meta.InternalColumn("_count"));
	const auto &columns = meta.representative_input ? meta.selected_source_columns : meta.cols;
	auto statement = SqlUtils::TryParseSelect(sql);
	D_ASSERT(statement);
	auto *distinct = FindDistinctRepresentativeInput(*statement->node, columns.size());
	if (!distinct) {
		throw InternalException("Missing DISTINCT representative input");
	}
	vector<string> outputs;
	auto sign_counts = RefreshMetadata::DistinctSignCountColumns(meta);
	for (idx_t i = 0; i < columns.size(); i++) {
		auto value = meta.representative_input ? meta.RepresentativeKey(i) : SqlUtils::QuoteIdentifier(columns[i]);
		for (const auto &entry : sign_counts) {
			if (entry.first == columns[i]) {
				value =
				    SqlUtils::FloatingRepresentativeSQL(value, SqlUtils::QuoteIdentifier(entry.second), count_column);
			}
		}
		outputs.push_back(value + " AS " +
		                  SqlUtils::QuoteIdentifier(distinct->select_list[i]->GetName().GetIdentifierName()));
	}
	for (idx_t i = columns.size(); i < distinct->select_list.size(); i++) {
		outputs.push_back(count_column + " AS " +
		                  SqlUtils::QuoteIdentifier(distinct->select_list[i]->GetName().GetIdentifierName()));
	}
	auto replacement = SqlUtils::TryParseSelect(
	    "SELECT " + StringUtil::Join(outputs, ", ") + " FROM " + aux_table + " WHERE " + count_column + " > 0" +
	    (meta.representative_input ? " AND " + SqlUtils::QuoteIdentifier(meta.InternalColumn("openivm_selected"))
	                               : ""));
	auto &selected = replacement->node->Cast<SelectNode>();
	distinct->select_list = std::move(selected.select_list);
	distinct->from_table = std::move(selected.from_table);
	distinct->where_clause = std::move(selected.where_clause);
	distinct->groups = std::move(selected.groups);
	OPENIVM_DEBUG_PRINT("[CREATE/REFRESH] Reading DISTINCT representatives from %s\n", aux_table.c_str());
	return statement->ToString();
}

bool ExtractCountDistinctAggregate(const string &sql, const vector<string> &group_columns,
                                   const vector<string> &output_names, CountDistinctExtract &out) {
	auto statement = SqlUtils::TryParseSelect(sql);
	auto select = statement ? AsSelect(*statement->node) : nullptr;
	string alias;
	if (!select || group_columns.empty() || select->groups.group_expressions.size() != group_columns.size() ||
	    !ReadSource(*select->from_table, out.source, alias)) {
		return false;
	}
	idx_t count_index = DConstants::INVALID_INDEX;
	for (idx_t i = 0; i < select->select_list.size(); i++) {
		auto count = MatchFunction(*select->select_list[i], "count");
		if (!count) {
			continue;
		}
		if (count_index != DConstants::INVALID_INDEX || !count->Distinct() || count->GetArguments().size() != 1 ||
		    count->Filter()) {
			return false;
		}
		count_index = i;
		out.distinct_expr = count->GetArguments()[0].GetExpression().ToString();
		out.distinct_col = ColumnName(count->GetArguments()[0].GetExpression());
		if (out.distinct_col.empty()) {
			out.distinct_col = "openivm_distinct_value";
		}
	}
	if (count_index == DConstants::INVALID_INDEX || count_index >= output_names.size()) {
		return false;
	}
	// The maintenance program updates only the distinct count and its hidden COUNT(*); every other output must be a
	// group key, or it would never change (e.g. a user COUNT(*) or SUM).
	for (idx_t i = 0; i < select->select_list.size(); i++) {
		if (i == count_index) {
			continue;
		}
		auto item = select->select_list[i]->Copy();
		item->ClearAlias();
		auto is_group = std::any_of(select->groups.group_expressions.begin(), select->groups.group_expressions.end(),
		                            [&](const unique_ptr<ParsedExpression> &group) {
			                            return group->ToString() == item->ToString() ||
			                                   (!ColumnName(*item).empty() &&
			                                    StringUtil::CIEquals(ColumnName(*item), ColumnName(*group)));
		                            });
		if (!is_group) {
			return false;
		}
	}
	out.output_col = output_names[count_index];
	out.filter = ExprSQL(select->where_clause);
	for (auto &group : select->groups.group_expressions) {
		out.group_exprs.push_back(group->ToString());
	}
	return true;
}

bool ExtractFilteredGroupCount(const string &sql, const vector<string> &output_names, FilteredGroupCountExtract &out) {
	auto statement = SqlUtils::TryParseSelect(sql);
	if (!statement || output_names.size() != 1) {
		return false;
	}
	auto selects = Selects(*statement->node);
	bool has_count = false;
	for (auto select : selects) {
		for (auto &expression : select->select_list) {
			has_count |= bool(MatchFunction(*expression, "count_star"));
		}
	}
	if (!has_count) {
		return false;
	}
	for (auto select : selects) {
		if (select->select_list.size() != 2 || select->groups.group_expressions.size() != 1) {
			continue;
		}
		string alias;
		if (!ReadSource(*select->from_table, out.source, alias)) {
			continue;
		}
		for (idx_t i = 0; i < 2; i++) {
			auto sum = MatchFunction(*select->select_list[i], "sum");
			if (!sum || sum->GetArguments().size() != 1 || sum->Distinct() || sum->Filter()) {
				continue;
			}
			out.group_col = ColumnName(*select->select_list[1 - i]);
			out.sum_col = ColumnName(sum->GetArguments()[0].GetExpression());
			out.sum_alias = select->select_list[i]->GetName().GetIdentifierName();
			if (out.group_col.empty() || out.sum_col.empty() ||
			    !StringUtil::CIEquals(ColumnName(*select->groups.group_expressions[0]), out.group_col)) {
				return false;
			}
			for (auto outer : selects) {
				if (!outer->where_clause || outer->where_clause->GetExpressionClass() != ExpressionClass::COMPARISON) {
					continue;
				}
				auto &comparison = outer->where_clause->Cast<ComparisonExpression>();
				if (!StringUtil::CIEquals(ColumnName(*comparison.LeftMutable()), out.sum_alias) ||
				    (comparison.GetExpressionType() != ExpressionType::COMPARE_LESSTHAN &&
				     comparison.GetExpressionType() != ExpressionType::COMPARE_GREATERTHAN) ||
				    comparison.Right().GetExpressionClass() != ExpressionClass::CONSTANT) {
					continue;
				}
				auto value = comparison.Right().Cast<ConstantExpression>().GetLiteral().ToValue();
				if (value.IsNull() || !value.type().IsNumeric() || value.GetValue<double>() != 0) {
					return false;
				}
				out.comparison_op = ExpressionTypeToOperator(comparison.GetExpressionType());
				out.threshold_sql = comparison.Right().ToString();
				out.output_col = output_names[0];
				out.filter = select->where_clause ? RenameQualifier(*select->where_clause, out.source, alias, "") : "";
				return true;
			}
		}
	}
	return false;
}

bool RewriteProjectedExistsLookups(SelectStatement &statement, bool &exceeds_join_limit,
                                   const DescribeLookupSource &describe) {
	auto select = AsSelect(*statement.node);
	if (!select || !select->from_table || select->from_table->sample || !select->modifiers.empty() ||
	    !select->groups.grouping_sets.empty() || select->aggregate_handling != AggregateHandling::STANDARD_HANDLING ||
	    select->having || select->qualify || select->sample) {
		return false;
	}
	string unused_table, left_alias;
	if (!ReadSource(*select->from_table, unused_table, left_alias)) {
		if (select->from_table->type != TableReferenceType::SUBQUERY || select->from_table->alias.empty()) {
			return false;
		}
		left_alias = select->from_table->alias.GetIdentifierName();
	}
	struct Lookup {
		ParsedExpression &projection;
		CaseCheck &check;
		SelectNode &right;
		const ColumnRefExpression &left_key;
		const ColumnRefExpression &right_key;
	};
	vector<Lookup> lookups;
	vector<StarExpression *> stars;
	auto contains_star = [](const ParsedExpression &expr) {
		bool found = false;
		ParsedExpressionIterator::VisitExpression<StarExpression>(expr, [&](const StarExpression &) { found = true; });
		return found;
	};
	for (auto &expression : select->select_list) {
		if (expression->GetExpressionClass() == ExpressionClass::STAR) {
			auto &star = expression->Cast<StarExpression>();
			if (!star.RelationName().empty() || star.IsColumns() || star.Expression() || !star.ExcludeList().empty() ||
			    !star.ReplaceList().empty() || !star.RenameList().empty()) {
				return false;
			}
			stars.push_back(&star);
			continue;
		}
		if (contains_star(*expression)) {
			return false;
		}
		idx_t subqueries = 0;
		ParsedExpressionIterator::VisitExpression<SubqueryExpression>(
		    *expression, [&](const SubqueryExpression &) { subqueries++; });
		if (!subqueries) {
			continue;
		}
		if (subqueries != 1 || expression->GetExpressionClass() != ExpressionClass::CASE) {
			return false;
		}
		auto &checks = expression->Cast<CaseExpression>().CaseChecksMutable();
		if (checks.size() != 1 || checks[0].when_expr->GetExpressionClass() != ExpressionClass::SUBQUERY) {
			return false;
		}
		auto &exists = checks[0].when_expr->Cast<SubqueryExpression>();
		if (exists.GetSubqueryType() != SubqueryType::EXISTS) {
			return false;
		}
		auto right = AsSelect(*exists.Subquery()->node);
		if (!right || !right->from_table || right->from_table->sample || !right->where_clause ||
		    right->where_clause->GetExpressionType() != ExpressionType::COMPARE_EQUAL || !right->modifiers.empty() ||
		    !right->groups.grouping_sets.empty() || right->aggregate_handling != AggregateHandling::STANDARD_HANDLING ||
		    right->having || right->qualify || right->sample || !right->cte_map.map.empty() ||
		    right->select_list.size() != 1 ||
		    right->select_list[0]->GetExpressionClass() != ExpressionClass::CONSTANT) {
			return false;
		}
		string right_alias;
		if (!ReadSource(*right->from_table, unused_table, right_alias) ||
		    StringUtil::CIEquals(left_alias, right_alias)) {
			return false;
		}
		auto &comparison = right->where_clause->Cast<ComparisonExpression>();
		auto qualified_key = [](const ParsedExpression &expr, const string &alias) -> const ColumnRefExpression * {
			if (expr.GetExpressionClass() != ExpressionClass::COLUMN_REF) {
				return nullptr;
			}
			auto &column = expr.Cast<ColumnRefExpression>();
			const auto &names = column.ColumnNames();
			return names.size() == 2 && StringUtil::CIEquals(names.front().GetIdentifierName(), alias) ? &column
			                                                                                           : nullptr;
		};
		const ParsedExpression *lhs = &comparison.Left();
		const ParsedExpression *rhs = &comparison.Right();
		if (!qualified_key(*lhs, left_alias)) {
			std::swap(lhs, rhs);
		}
		auto left_key = qualified_key(*lhs, left_alias);
		auto right_key = qualified_key(*rhs, right_alias);
		if (!left_key || !right_key) {
			return false;
		}
		lookups.push_back({*expression, checks[0], *right, *left_key, *right_key});
	}
	if (lookups.empty()) {
		return false;
	}
	// Each DISTINCT dimension is one join leaf, in addition to at least one fact leaf.
	if (lookups.size() >= openivm::MAX_JOIN_TABLES) {
		exceeds_join_limit = true;
		return false;
	}
	case_insensitive_set_t referenced_names;
	auto record_names = [&](const ParsedExpression &expr) {
		ParsedExpressionIterator::VisitExpression<ColumnRefExpression>(expr, [&](const ColumnRefExpression &column) {
			for (auto &part : column.ColumnNames()) {
				referenced_names.insert(part.GetIdentifierName());
			}
		});
	};
	for (auto &expression : select->select_list) {
		record_names(*expression);
	}
	if (select->where_clause) {
		bool has_subquery = false;
		ParsedExpressionIterator::VisitExpression<SubqueryExpression>(
		    *select->where_clause, [&](const SubqueryExpression &) { has_subquery = true; });
		if (has_subquery || contains_star(*select->where_clause)) {
			return false;
		}
		record_names(*select->where_clause);
	}
	idx_t fact_leaf_bound = 0;
	const auto left_types = describe(*select, *select->from_table, &fact_leaf_bound);
	if (fact_leaf_bound > openivm::MAX_JOIN_TABLES - lookups.size()) {
		exceeds_join_limit = true;
		return false;
	}
	for (auto &lookup : lookups) {
		const auto right_types = describe(*select, *lookup.right.from_table, nullptr);
		// A local struct field reference can take precedence over the correlated qualifier.
		if (right_types.count(left_alias)) {
			return false;
		}
		auto left = left_types.find(lookup.left_key.GetColumnName().GetIdentifierName());
		auto right = right_types.find(lookup.right_key.GetColumnName().GetIdentifierName());
		// DISTINCT must use the same equality as the join. Implicit coercion can
		// map distinct source keys such as '01' and '1' to the same match.
		if (left == left_types.end() || right == right_types.end() || left->second != right->second ||
		    (!left->second.IsIntegral() &&
		     (left->second.id() != LogicalTypeId::VARCHAR || !StringType::GetCollation(left->second).empty()))) {
			return false;
		}
	}
	for (auto star : stars) {
		star->RelationNameMutable() = Identifier(left_alias);
	}
	idx_t next_lookup = 0;
	for (auto &lookup : lookups) {
		string name;
		do {
			name = "openivm_exists_lookup_" + to_string(next_lookup++);
		} while (StringUtil::CIEquals(name, left_alias) || left_types.count(name) || referenced_names.count(name));
		Identifier key_name(name);
		auto keys = make_uniq<SelectNode>();
		keys->from_table = lookup.right.from_table->Copy();
		auto key = lookup.right_key.Copy();
		key->SetAlias(key_name);
		keys->select_list.push_back(std::move(key));
		keys->modifiers.push_back(make_uniq<DistinctModifier>());
		auto key_stmt = make_uniq<SelectStatement>();
		key_stmt->node = std::move(keys);
		auto joined_key = make_uniq<ColumnRefExpression>(key_name, key_name);
		auto join = make_uniq<JoinRef>();
		join->type = JoinType::LEFT;
		join->left = std::move(select->from_table);
		join->right = make_uniq<SubqueryRef>(std::move(key_stmt), key_name);
		join->condition =
		    make_uniq<ComparisonExpression>(ExpressionType::COMPARE_EQUAL, lookup.left_key.Copy(), joined_key->Copy());
		select->from_table = std::move(join);
		auto present = make_uniq<OperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL);
		present->GetChildrenMutable().push_back(std::move(joined_key));
		lookup.projection.SetAlias(lookup.projection.GetName());
		lookup.check.when_expr = std::move(present);
	}
	OPENIVM_DEBUG_PRINT("[CREATE MV] Rewrote %zu projected EXISTS lookups to distinct-key LEFT joins\n",
	                    lookups.size());
	return true;
}

// The EXISTS subquery of a `NOT EXISTS (...)` conjunct, or null.
static optional_ptr<SubqueryExpression> NotExistsSubquery(ParsedExpression &expression) {
	if (expression.GetExpressionClass() == ExpressionClass::SUBQUERY) {
		auto &subquery = expression.Cast<SubqueryExpression>();
		return subquery.GetSubqueryType() == SubqueryType::NOT_EXISTS ? &subquery : nullptr;
	}
	if (expression.GetExpressionType() != ExpressionType::OPERATOR_NOT) {
		return nullptr;
	}
	auto &children = expression.Cast<OperatorExpression>().GetChildrenMutable();
	if (children.size() != 1 || children[0]->GetExpressionClass() != ExpressionClass::SUBQUERY) {
		return nullptr;
	}
	auto &subquery = children[0]->Cast<SubqueryExpression>();
	return subquery.GetSubqueryType() == SubqueryType::EXISTS ? &subquery : nullptr;
}

// The qualifier of a two-part column reference, or empty.
static string ColumnQualifier(const ParsedExpression &expression) {
	if (expression.GetExpressionClass() != ExpressionClass::COLUMN_REF) {
		return "";
	}
	auto &names = expression.Cast<ColumnRefExpression>().ColumnNames();
	return names.size() == 2 ? names.front().GetIdentifierName() : "";
}

static void CollectReferencedNames(ParsedExpression &expression, case_insensitive_set_t &names) {
	ParsedExpressionIterator::VisitExpression<ColumnRefExpression>(expression, [&](const ColumnRefExpression &column) {
		for (auto &part : column.ColumnNames()) {
			names.insert(part.GetIdentifierName());
		}
	});
}

// `select ... FROM sources WHERE ... AND NOT EXISTS (SELECT <constant> FROM r WHERE r.k = s.k [AND <r-only>])`
// becomes `FROM sources LEFT JOIN (SELECT r.k AS key FROM r [WHERE <r-only>]) lookup ON s.k = lookup.key WHERE ...
// AND lookup.key IS NULL`. An equality never matches a NULL key, so the matched rows the filter removes are exactly
// the rows the anti join removes and duplicates of r need no DISTINCT.
// `select` with every enclosing CTE in scope, outermost first, so a probe binds names as the final query does.
// Null when a name is defined at two levels.
static unique_ptr<SelectNode> WithEnclosingCtes(const SelectNode &select,
                                                const vector<const CommonTableExpressionMap *> &scopes) {
	auto copy = unique_ptr_cast<QueryNode, SelectNode>(select.Copy());
	CommonTableExpressionMap merged;
	for (auto scope : scopes) {
		for (auto &entry : scope->map) {
			if (merged.map.contains(entry.first)) {
				return nullptr;
			}
			merged.map.insert(entry.first, entry.second->Copy());
		}
	}
	for (auto &entry : copy->cte_map.map) {
		if (merged.map.contains(entry.first)) {
			return nullptr;
		}
		merged.map.insert(entry.first, std::move(entry.second));
	}
	copy->cte_map = std::move(merged);
	return copy;
}

static bool RewriteAntiExistsConjuncts(SelectNode &select, idx_t &next_lookup, const DescribeLookupSource &describe,
                                       const vector<const CommonTableExpressionMap *> &scopes) {
	if (!select.from_table || !select.where_clause || select.from_table->sample || !select.modifiers.empty() ||
	    !select.groups.grouping_sets.empty() || select.aggregate_handling != AggregateHandling::STANDARD_HANDLING ||
	    select.having || select.qualify || select.sample) {
		return false;
	}
	for (auto &expression : select.select_list) {
		bool unqualified_star = false;
		ParsedExpressionIterator::VisitExpression<StarExpression>(*expression, [&](const StarExpression &star) {
			unqualified_star = unqualified_star || star.RelationName().empty();
		});
		// A lookup column would change the arity of `*`.
		if (unqualified_star) {
			return false;
		}
	}
	case_insensitive_set_t outer_aliases;
	CollectAliases(*select.from_table, outer_aliases);
	case_insensitive_set_t referenced_names = outer_aliases;
	for (auto &expression : select.select_list) {
		CollectReferencedNames(*expression, referenced_names);
	}
	CollectReferencedNames(*select.where_clause, referenced_names);

	vector<ParsedExpression *> conjuncts;
	Conjuncts(*select.where_clause, conjuncts);
	struct Lookup {
		ParsedExpression *conjunct;
		SelectNode *right;
		vector<pair<const ParsedExpression *, const ParsedExpression *>> keys; // (outer key, right key)
		vector<ParsedExpression *> right_filters;
	};
	vector<Lookup> lookups;
	vector<ParsedExpression *> kept;
	for (auto conjunct : conjuncts) {
		auto exists = NotExistsSubquery(*conjunct);
		auto right = exists ? AsSelect(*exists->Subquery()->node) : nullptr;
		string unused_table, right_alias;
		if (!right || !right->from_table || !right->where_clause || right->from_table->sample ||
		    !right->modifiers.empty() || !right->groups.grouping_sets.empty() ||
		    right->aggregate_handling != AggregateHandling::STANDARD_HANDLING || right->having || right->qualify ||
		    right->sample || !right->cte_map.map.empty() || right->select_list.size() != 1 ||
		    right->select_list[0]->GetExpressionClass() != ExpressionClass::CONSTANT ||
		    !ReadSource(*right->from_table, unused_table, right_alias) || outer_aliases.count(right_alias)) {
			kept.push_back(conjunct);
			continue;
		}
		Lookup lookup {conjunct, right, {}, {}};
		vector<ParsedExpression *> inner;
		Conjuncts(*right->where_clause, inner);
		bool supported = true;
		for (auto term : inner) {
			bool has_subquery = false;
			ParsedExpressionIterator::VisitExpression<SubqueryExpression>(
			    *term, [&](const SubqueryExpression &) { has_subquery = true; });
			if (has_subquery) {
				supported = false;
				break;
			}
			if (term->GetExpressionType() == ExpressionType::COMPARE_EQUAL) {
				auto &comparison = term->Cast<ComparisonExpression>();
				const ParsedExpression *outer = &comparison.Left();
				const ParsedExpression *inner_key = &comparison.Right();
				if (StringUtil::CIEquals(ColumnQualifier(*outer), right_alias)) {
					std::swap(outer, inner_key);
				}
				auto outer_qualifier = ColumnQualifier(*outer);
				if (StringUtil::CIEquals(ColumnQualifier(*inner_key), right_alias) &&
				    outer_aliases.count(outer_qualifier)) {
					lookup.keys.emplace_back(outer, inner_key);
					continue;
				}
			}
			// Every other term reads only the subquery's relation and stays inside the lookup.
			bool right_only = true;
			ParsedExpressionIterator::VisitExpression<ColumnRefExpression>(
			    *term, [&](const ColumnRefExpression &column) {
				    right_only = right_only && StringUtil::CIEquals(ColumnQualifier(column), right_alias);
			    });
			if (!right_only) {
				supported = false;
				break;
			}
			lookup.right_filters.push_back(term);
		}
		if (!supported || lookup.keys.empty()) {
			kept.push_back(conjunct);
			continue;
		}
		lookups.push_back(std::move(lookup));
	}
	if (lookups.empty()) {
		return false;
	}
	// Bind the sources to check what the parse tree cannot show. A branch that does not plan on its own (for
	// example one reading a CTE of an enclosing query) keeps its subqueries.
	auto scoped = WithEnclosingCtes(select, scopes);
	if (!scoped) {
		return false;
	}
	idx_t leaves = 0;
	case_insensitive_map_t<LogicalType> outer_columns;
	vector<case_insensitive_map_t<LogicalType>> right_columns;
	vector<idx_t> right_leaves(lookups.size(), 0);
	try {
		outer_columns = describe(*scoped, *select.from_table, &leaves);
		for (idx_t i = 0; i < lookups.size(); i++) {
			right_columns.push_back(describe(*scoped, *lookups[i].right->from_table, &right_leaves[i]));
		}
	} catch (std::exception &) {
		return false;
	}
	vector<Lookup> accepted;
	for (idx_t i = 0; i < lookups.size(); i++) {
		// A right-side column named like an outer alias (a STRUCT) takes precedence over the correlation. The
		// lookup's source adds its own join leaves (a view may join several tables) beside the FROM leaves.
		bool shadowed = std::any_of(lookups[i].keys.begin(), lookups[i].keys.end(), [&](const auto &key) {
			return right_columns[i].count(ColumnQualifier(*key.first)) > 0;
		});
		if (shadowed || leaves + right_leaves[i] > openivm::MAX_JOIN_TABLES) {
			kept.push_back(lookups[i].conjunct);
			continue;
		}
		leaves += right_leaves[i];
		accepted.push_back(std::move(lookups[i]));
	}
	if (accepted.empty()) {
		return false;
	}
	lookups = std::move(accepted);
	vector<unique_ptr<ParsedExpression>> filters;
	for (auto conjunct : kept) {
		filters.push_back(conjunct->Copy());
	}
	for (auto &lookup : lookups) {
		// Neither the lookup alias nor its key columns may collide with a name the branch reads or its sources expose.
		auto taken = [&](const string &candidate) {
			return referenced_names.count(candidate) || outer_columns.count(candidate);
		};
		auto available = [&](const string &candidate) {
			if (taken(candidate)) {
				return false;
			}
			for (idx_t i = 0; i < lookup.keys.size(); i++) {
				if (taken(candidate + "_" + to_string(i))) {
					return false;
				}
			}
			return true;
		};
		string name = "openivm_anti_lookup_" + to_string(next_lookup);
		next_lookup++;
		while (!available(name)) {
			name = "openivm_anti_lookup_" + to_string(next_lookup);
			next_lookup++;
		}
		Identifier alias(name);
		auto keys = make_uniq<SelectNode>();
		keys->from_table = lookup.right->from_table->Copy();
		unique_ptr<ParsedExpression> condition;
		for (idx_t i = 0; i < lookup.keys.size(); i++) {
			Identifier key_name(name + "_" + to_string(i));
			auto key = lookup.keys[i].second->Copy();
			key->SetAlias(key_name);
			keys->select_list.push_back(std::move(key));
			auto equal = make_uniq<ComparisonExpression>(ExpressionType::COMPARE_EQUAL, lookup.keys[i].first->Copy(),
			                                             make_uniq<ColumnRefExpression>(key_name, alias));
			if (condition) {
				condition = make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(condition),
				                                             std::move(equal));
			} else {
				condition = std::move(equal);
			}
		}
		for (auto filter : lookup.right_filters) {
			keys->where_clause =
			    keys->where_clause
			        ? unique_ptr<ParsedExpression>(make_uniq<ConjunctionExpression>(
			              ExpressionType::CONJUNCTION_AND, std::move(keys->where_clause), filter->Copy()))
			        : filter->Copy();
		}
		auto key_stmt = make_uniq<SelectStatement>();
		key_stmt->node = std::move(keys);
		auto join = make_uniq<JoinRef>();
		join->type = JoinType::LEFT;
		join->left = std::move(select.from_table);
		join->right = make_uniq<SubqueryRef>(std::move(key_stmt), alias);
		join->condition = std::move(condition);
		select.from_table = std::move(join);
		auto unmatched = make_uniq<OperatorExpression>(ExpressionType::OPERATOR_IS_NULL);
		unmatched->GetChildrenMutable().push_back(make_uniq<ColumnRefExpression>(Identifier(name + "_0"), alias));
		filters.push_back(std::move(unmatched));
	}
	select.where_clause = std::move(filters[0]);
	for (idx_t i = 1; i < filters.size(); i++) {
		select.where_clause = make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND,
		                                                       std::move(select.where_clause), std::move(filters[i]));
	}
	return true;
}

static bool RewriteUnionAntiExists(QueryNode &node, bool union_all_branch, idx_t &next_lookup,
                                   const DescribeLookupSource &describe,
                                   const vector<const CommonTableExpressionMap *> &scopes);

static bool RewriteUnionAntiExists(TableRef &ref, idx_t &next_lookup, const DescribeLookupSource &describe,
                                   const vector<const CommonTableExpressionMap *> &scopes) {
	if (ref.type == TableReferenceType::SUBQUERY) {
		return RewriteUnionAntiExists(*ref.Cast<SubqueryRef>().subquery->node, false, next_lookup, describe, scopes);
	}
	if (ref.type == TableReferenceType::JOIN) {
		auto &join = ref.Cast<JoinRef>();
		bool left = RewriteUnionAntiExists(*join.left, next_lookup, describe, scopes);
		return RewriteUnionAntiExists(*join.right, next_lookup, describe, scopes) || left;
	}
	return false;
}

// `scopes` holds the CTE maps of the enclosing nodes, outermost first; `node`'s own map is added for its children.
static bool RewriteUnionAntiExists(QueryNode &node, bool union_all_branch, idx_t &next_lookup,
                                   const DescribeLookupSource &describe,
                                   const vector<const CommonTableExpressionMap *> &scopes) {
	auto inner_scopes = scopes;
	if (!node.cte_map.map.empty()) {
		inner_scopes.push_back(&node.cte_map);
	}
	bool rewritten = false;
	bool recursive = std::any_of(node.cte_map.map.begin(), node.cte_map.map.end(), [](const auto &entry) {
		return entry.second->query_node->type == QueryNodeType::RECURSIVE_CTE_NODE;
	});
	// A CTE body sees the definitions before it, not itself or later ones: a name it shares with one of those reads
	// the enclosing scope or the catalog. Bodies of a recursive WITH see more and are left as they are.
	CommonTableExpressionMap preceding;
	auto body_scopes = scopes;
	body_scopes.push_back(&preceding);
	for (auto &entry : node.cte_map.map) {
		if (recursive) {
			break;
		}
		rewritten =
		    RewriteUnionAntiExists(*entry.second->query_node, false, next_lookup, describe, body_scopes) || rewritten;
		preceding.map.insert(entry.first, entry.second->Copy());
	}
	if (auto select = AsSelect(node)) {
		if (select->from_table) {
			rewritten = RewriteUnionAntiExists(*select->from_table, next_lookup, describe, inner_scopes) || rewritten;
		}
		if (union_all_branch) {
			// The branch's own WITH is part of `select` itself.
			rewritten = RewriteAntiExistsConjuncts(*select, next_lookup, describe, scopes) || rewritten;
		}
	} else if (node.type == QueryNodeType::SET_OPERATION_NODE) {
		auto &setop = node.Cast<SetOperationNode>();
		bool union_all = setop.setop_type == SetOperationType::UNION && setop.setop_all;
		for (auto &child : setop.children) {
			rewritten = RewriteUnionAntiExists(*child, union_all, next_lookup, describe, inner_scopes) || rewritten;
		}
	}
	return rewritten;
}

static bool InlineCommonTableExpressions(QueryNode &node);

bool RewriteUnionAntiExistsLookups(SelectStatement &statement, const DescribeLookupSource &describe) {
	idx_t next_lookup = 0;
	bool rewritten = RewriteUnionAntiExists(*statement.node, false, next_lookup, describe, {});
	if (rewritten) {
		OPENIVM_DEBUG_PRINT("[CREATE MV] Rewrote %llu NOT EXISTS lookups in UNION ALL branches to LEFT joins\n",
		                    static_cast<unsigned long long>(next_lookup));
	}
	return rewritten;
}

bool ExtractSemiAntiQuery(const string &sql, SemiAntiExtract &out,
                          const std::function<vector<string>(const string &table)> &table_columns,
                          const std::function<string(const string &relation, string &view_name)> &plain_view_sql) {
	auto &meta = out.meta;
	auto statement = SqlUtils::TryParseSelect(sql);
	auto select = statement ? AsSelect(*statement->node) : nullptr;
	// The extracted inputs become independent SQL statements, so follow CTE
	// references while they still have their original WITH scope.
	if (!select || !InlineCommonTableExpressions(*select) ||
	    !ReadOutputs(*select, meta.output_cols, out.output_exprs, out.output_refs)) {
		return false;
	}

	// An outer DISTINCT keeps each visible output once, in both the explicit join and the subquery forms.
	for (auto &modifier : select->modifiers) {
		if (modifier->type == ResultModifierType::DISTINCT_MODIFIER) {
			if (!modifier->Cast<DistinctModifier>().distinct_on_targets.empty()) {
				return false;
			}
			out.distinct_output = true;
		}
	}
	// Plain views are inlined before any part of the query is saved as SQL.
	InlinePlainViews(*select, plain_view_sql);
	if (select->from_table->type == TableReferenceType::JOIN) {
		auto &join = select->from_table->Cast<JoinRef>();
		if (join.type == JoinType::SEMI || join.type == JoinType::ANTI) {
			if (!join.condition && join.using_columns.empty()) {
				return false;
			}
			string table;
			string alias;
			// A WHERE that reads other relations makes the left side a derived input over them.
			bool where_reads_relations = select->where_clause && ReadsRelations(*select->where_clause);
			if (!ReadSource(*join.left, table, alias) || !ReadSource(*join.right, table, alias) ||
			    where_reads_relations) {
				// A side that is not one tracked table (an inlined plain view, a subquery or a join)
				// takes the [NOT] EXISTS form, which maintains derived inputs.
				case_insensitive_set_t left_aliases;
				case_insensitive_set_t right_aliases;
				CollectAliases(*join.left, left_aliases);
				CollectAliases(*join.right, right_aliases);
				string condition;
				if (join.condition) {
					condition = join.condition->ToString();
				} else if (left_aliases.size() == 1 && right_aliases.size() == 1) {
					vector<string> equalities;
					for (auto &column : join.using_columns) {
						auto quoted = SqlUtils::QuoteIdentifier(column);
						equalities.push_back(SqlUtils::QuoteIdentifier(*left_aliases.begin()) + "." + quoted + " = " +
						                     SqlUtils::QuoteIdentifier(*right_aliases.begin()) + "." + quoted);
					}
					condition = StringUtil::Join(equalities, " AND ");
				} else {
					return false;
				}
				auto rewritten = unique_ptr_cast<QueryNode, SelectNode>(select->Copy());
				auto exists = string(join.type == JoinType::ANTI ? "NOT " : "") + "EXISTS (SELECT 1 FROM " +
				              join.right->ToString() + " WHERE " + condition + ")";
				auto left = join.left->Copy();
				string where = exists;
				if (where_reads_relations) {
					// The filter moves into the left input, under the left side's one name; the outer
					// WHERE keeps only the [NOT] EXISTS.
					auto filtered = SqlUtils::TryParseSelect("SELECT * FROM " + join.left->ToString() + " WHERE " +
					                                         select->where_clause->ToString());
					if (left_aliases.size() != 1 || !filtered) {
						return false;
					}
					left = make_uniq<SubqueryRef>(std::move(filtered), Identifier(*left_aliases.begin()));
				} else if (select->where_clause) {
					where = "(" + select->where_clause->ToString() + ") AND " + exists;
				}
				auto filter = SqlUtils::TryParseSelect("SELECT 1 WHERE " + where);
				if (!filter) {
					return false;
				}
				rewritten->from_table = std::move(left);
				rewritten->where_clause = std::move(filter->node->Cast<SelectNode>().where_clause);
				OPENIVM_DEBUG_PRINT("[SEMI/ANTI] Explicit join over a derived input as EXISTS: %s\n",
				                    rewritten->ToString().c_str());
				out = SemiAntiExtract();
				return ExtractSemiAntiQuery(rewritten->ToString(), out, table_columns, plain_view_sql);
			}
			if (!ReadSource(*join.left, meta.left_table, meta.left_alias) ||
			    !ReadSource(*join.right, meta.right_table, meta.right_alias)) {
				return false;
			}
			meta.join_type = join.type == JoinType::SEMI ? SemiAntiJoinType::SEMI : SemiAntiJoinType::ANTI;
			if (join.condition) {
				meta.predicate = join.condition->ToString();
			} else {
				vector<string> equalities;
				for (const auto &column : join.using_columns) {
					auto quoted = SqlUtils::QuoteIdentifier(column);
					equalities.push_back(SqlUtils::QuoteIdentifier(meta.left_alias) + "." + quoted + " = " +
					                     SqlUtils::QuoteIdentifier(meta.right_alias) + "." + quoted);
				}
				meta.predicate = StringUtil::Join(equalities, " AND ");
				OPENIVM_DEBUG_PRINT("[SEMI/ANTI] Expanded USING predicate: %s\n", meta.predicate.c_str());
			}
			meta.post_filter = ExprSQL(select->where_clause);
			return true;
		}
	}
	if (!select->where_clause) {
		return false;
	}
	vector<ParsedExpression *> conjuncts;
	Conjuncts(*select->where_clause, conjuncts);
	SubqueryExpression *subquery = nullptr;
	bool anti = false;
	bool filter_reads_relations = false;
	vector<string> filters;
	for (auto expression : conjuncts) {
		bool negated = expression->GetExpressionType() == ExpressionType::OPERATOR_NOT;
		auto candidate = negated ? expression->Cast<OperatorExpression>().GetChildren()[0].get() : expression;
		if (candidate->GetExpressionClass() != ExpressionClass::SUBQUERY) {
			filter_reads_relations = filter_reads_relations || ReadsRelations(*expression);
			filters.push_back("(" + expression->ToString() + ")");
			continue;
		}
		if (subquery) {
			return false;
		}
		subquery = &candidate->Cast<SubqueryExpression>();
		anti = negated;
	}
	if (!subquery || (subquery->GetSubqueryType() != SubqueryType::EXISTS &&
	                  (subquery->GetSubqueryType() != SubqueryType::ANY ||
	                   subquery->GetComparisonType() != ExpressionType::COMPARE_EQUAL))) {
		return false;
	}
	auto right = AsSelect(*subquery->Subquery()->node);
	bool exists = subquery->GetSubqueryType() == SubqueryType::EXISTS;
	if (!right || (!exists && (!subquery->GetChild() || right->select_list.size() != 1))) {
		return false;
	}
	meta.join_type = anti ? SemiAntiJoinType::ANTI : SemiAntiJoinType::SEMI;
	meta.post_filter = StringUtil::Join(filters, " AND ");
	bool right_limited = std::any_of(right->modifiers.begin(), right->modifiers.end(), [](const auto &modifier) {
		return modifier->type == ResultModifierType::LIMIT_MODIFIER ||
		       modifier->type == ResultModifierType::LEGACY_LIMIT_PERCENT_MODIFIER;
	});
	// A relation that is not one tracked table, a subquery over relations or a LIMIT makes an input
	// derived: refresh then maintains it from the deltas of the relations under it (#225).
	bool simple_right = ReadSource(*right->from_table, meta.right_table, meta.right_alias) && !right_limited &&
	                    !ExpressionsReadRelations(*right);
	bool simple_left = ReadSource(*select->from_table, meta.left_table, meta.left_alias) && !filter_reads_relations;
	auto right_from = right->from_table->ToString();
	bool right_columns_known = bool(table_columns);
	if ((!simple_left || !simple_right) && !right_columns_known) {
		return false;
	}

	if (!simple_left) {
		out.left_is_subquery = true;
		out.left_from = select->from_table->ToString();
		out.left_filter = meta.post_filter;
		meta.post_filter.clear();
		meta.left_table.clear();
		meta.left_alias = "openivm_left";
		if (out.output_exprs.empty()) {
			out.star_output = true;
			// A qualified star (a.*) reads only the relation it names.
			auto source = StarSource(*select->from_table,
			                         select->select_list[0]->Cast<StarExpression>().RelationName().GetIdentifierName());
			if (!source || !ExpandStar(*source, table_columns, out.output_exprs, meta.output_cols)) {
				return false;
			}
			for (auto &name : meta.output_cols) {
				out.output_refs.push_back({name});
			}
		}
	}
	auto original_right_alias = meta.right_alias;
	case_insensitive_set_t right_aliases;
	CollectAliases(*right->from_table, right_aliases);
	if (!simple_right) {
		out.right_is_subquery = true;
		meta.right_table.clear();
		meta.right_alias = "openivm_right";
	}
	// Qualify bare subquery columns (right side when it has the column, else correlated) so the predicate
	// is unambiguous; a derived input exposes only its projected columns, so its references become those.
	auto right_columns =
	    right_columns_known ? table_columns(simple_right ? meta.right_table : right_from) : vector<string>();
	case_insensitive_set_t right_names(right_columns.begin(), right_columns.end());
	auto lift = [&](vector<pair<string, string>> &refs, const string &prefix, const string &source) {
		auto ref = std::find_if(refs.begin(), refs.end(),
		                        [&](const pair<string, string> &entry) { return entry.second == source; });
		if (ref == refs.end()) {
			refs.emplace_back(prefix + std::to_string(refs.size()), source);
			ref = refs.end() - 1;
		}
		return ref->first;
	};
	bool references_left = false;
	std::function<void(ParsedExpression &, const case_insensitive_set_t &, bool)> qualify;
	qualify = [&](ParsedExpression &expression, const case_insensitive_set_t &lambda_params, bool mutate) {
		if (expression.GetExpressionClass() == ExpressionClass::LAMBDA) {
			// Lambda parameters shadow columns inside the lambda body.
			string error;
			auto &lambda = expression.Cast<LambdaExpression>();
			auto params = lambda.ExtractColumnRefExpressions(error);
			if (error.empty()) {
				auto inner = lambda_params;
				for (auto &param : params) {
					inner.insert(param.get().Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName());
				}
				return qualify(*lambda.RightMutable(), inner, mutate);
			}
		} else if (expression.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
			auto &column = expression.Cast<ColumnRefExpression>();
			auto &names = column.ColumnNames();
			auto name = column.GetColumnName().GetIdentifierName();
			if (names.size() == 1 && lambda_params.count(name)) {
				return;
			}
			bool right_owned = names.size() == 1 ? right_names.count(name) > 0
			                                     : right_aliases.count(names[names.size() - 2].GetIdentifierName()) > 0;
			references_left = references_left || !right_owned;
			if (!mutate) {
				return;
			}
			bool simple = right_owned ? simple_right : simple_left;
			if (simple) {
				if (names.size() == 1) {
					column.ColumnNamesMutable() = {Identifier(right_owned ? original_right_alias : meta.left_alias),
					                               column.GetColumnName()};
				}
				return;
			}
			auto col = right_owned ? lift(out.right_refs, "openivm_saj_rref_", column.ToString())
			                       : lift(out.left_refs, "openivm_saj_ref_", column.ToString());
			column.ColumnNamesMutable() = {Identifier(right_owned ? meta.right_alias : meta.left_alias),
			                               Identifier(col)};
			return;
		}
		ParsedExpressionIterator::EnumerateChildren(
		    expression, [&](ParsedExpression &child) { qualify(child, lambda_params, mutate); });
	};
	// A derived right input holds its uncorrelated conditions; the correlated ones join it to the left.
	vector<string> correlated;
	if (right->where_clause) {
		vector<ParsedExpression *> right_conjuncts;
		Conjuncts(*right->where_clause, right_conjuncts);
		for (auto conjunct : right_conjuncts) {
			references_left = false;
			if (right_columns_known) {
				qualify(*conjunct, {}, false);
			}
			if (!simple_right && !references_left) {
				out.right_filter.push_back("(" + conjunct->ToString() + ")");
				continue;
			}
			if (!simple_right && (right_limited || ReadsRelations(*conjunct))) {
				return false;
			}
			if (right_columns_known) {
				qualify(*conjunct, {}, true);
			}
			correlated.push_back("(" + conjunct->ToString() + ")");
		}
	}
	auto right_condition = StringUtil::Join(correlated, " AND ");
	// Under a LIMIT the right subquery keeps its own select list, which its ORDER BY can name by position
	// or alias; the derived input reads its key from it (it has no correlated conditions).
	string limited_right;
	if (!simple_right && right_limited) {
		// The column alias names the key positionally, leaving the subquery's own names to its ORDER BY.
		string key = exists ? "" : ", openivm_saj_rsrc.openivm_saj_key AS openivm_saj_rref_key";
		limited_right = "(SELECT 1 AS openivm_saj_rone" + key + " FROM (" + right->ToString() + ") openivm_saj_rsrc" +
		                (exists ? "" : "(openivm_saj_key)") + ")";
	}
	// The derived right input: the right subquery projecting the right-side columns the semi/anti
	// condition uses, filtered by its uncorrelated conditions.
	auto build_right_input = [&]() {
		if (simple_right) {
			return true;
		}
		if (!limited_right.empty()) {
			meta.right_table = limited_right;
			return true;
		}
		auto input = unique_ptr_cast<QueryNode, SelectNode>(right->Copy());
		input->select_list.clear();
		input->where_clause.reset();
		auto projection = SqlUtils::TryParseSelect("SELECT 1 AS openivm_saj_rone");
		auto &projected = projection->node->Cast<SelectNode>().select_list;
		for (auto &ref : out.right_refs) {
			auto parsed =
			    SqlUtils::TryParseSelect("SELECT " + ref.second + " AS " + SqlUtils::QuoteIdentifier(ref.first));
			if (!parsed) {
				return false;
			}
			projected.push_back(std::move(parsed->node->Cast<SelectNode>().select_list[0]));
		}
		input->select_list = std::move(projected);
		if (!out.right_filter.empty()) {
			auto filter = SqlUtils::TryParseSelect("SELECT 1 WHERE " + StringUtil::Join(out.right_filter, " AND "));
			if (!filter) {
				return false;
			}
			input->where_clause = std::move(filter->node->Cast<SelectNode>().where_clause);
		}
		meta.right_table = "(" + input->ToString() + ")";
		return true;
	};
	if (exists) {
		meta.predicate = right_condition.empty() ? "true" : right_condition;
		return build_right_input();
	}
	if (simple_right) {
		meta.right_alias = "openivm_right";
	}
	if (right_columns_known) {
		qualify(*right->select_list[0], {}, true);
	}
	out.left_key_col = "openivm_saj_key";
	out.left_key_expr = simple_left
	                        ? RenameQualifier(*subquery->GetChild(), meta.left_table, meta.left_alias, meta.left_alias)
	                        : subquery->GetChild()->ToString();
	out.right_key_expr =
	    simple_right ? RenameQualifier(*right->select_list[0], meta.right_table, original_right_alias, meta.right_alias)
	    : limited_right.empty() ? right->select_list[0]->ToString()
	                            : meta.right_alias + ".openivm_saj_rref_key";
	meta.predicate = out.left_key_expr + " = " + out.right_key_expr;
	if (!right_condition.empty()) {
		auto condition = SqlUtils::TryParseSelect("SELECT 1 WHERE " + right_condition);
		meta.right_filter = simple_right ? RenameQualifier(*condition->node->Cast<SelectNode>().where_clause,
		                                                   meta.right_table, original_right_alias, meta.right_alias)
		                                 : right_condition;
	}
	if (!build_right_input()) {
		return false;
	}
	if (anti) {
		meta.null_aware = true;
		meta.null_aware_left_col = "openivm_not_in_lhs_is_null";
		out.null_aware_left_expr = "(" + out.left_key_expr + " IS NULL)";
		meta.null_aware_right_expr = out.right_key_expr;
	}
	OPENIVM_DEBUG_PRINT("[EXTRACT] Parsed %s membership query\n",
	                    SEMI_ANTI_JOIN_TYPE_NAMES[static_cast<idx_t>(meta.join_type)]);
	return true;
}

// Replaces each reference to a CTE with the CTE's query, as a subquery under the reference's name.
// A CTE is visible to the query and to later CTEs, not to its own body; inner WITHs shadow outer ones.
struct CteInliner {
	using Scope = case_insensitive_map_t<reference<CommonTableExpressionInfo>>;
	bool supported = true;

	void Inline(QueryNode &node, Scope scope) {
		for (auto &entry : node.cte_map.map) {
			auto &info = *entry.second;
			if (!info.query_node || info.query_node->type == QueryNodeType::RECURSIVE_CTE_NODE ||
			    !info.key_targets.empty() || !info.payload_aggregates.empty()) {
				supported = false;
				return;
			}
			Inline(*info.query_node, scope);
			scope.erase(entry.first.GetIdentifierName());
			scope.emplace(entry.first.GetIdentifierName(), info);
		}
		if (node.type == QueryNodeType::SET_OPERATION_NODE) {
			for (auto &child : node.Cast<SetOperationNode>().children) {
				Inline(*child, scope);
			}
		} else if (node.type == QueryNodeType::SELECT_NODE) {
			Inline(node.Cast<SelectNode>().from_table, scope);
		} else {
			supported = false;
			return;
		}
		SqlUtils::ForEachNodeExpression(node, [&](ParsedExpression &expression) { Inline(expression, scope); });
		node.cte_map.map.clear();
	}

	void Inline(ParsedExpression &expression, const Scope &scope) {
		ParsedExpressionIterator::VisitExpressionClassMutable(
		    expression, ExpressionClass::SUBQUERY,
		    [&](ParsedExpression &subquery) { Inline(*subquery.Cast<SubqueryExpression>().Subquery()->node, scope); });
	}

	void Inline(unique_ptr<TableRef> &ref, const Scope &scope) {
		if (ref->type == TableReferenceType::JOIN) {
			auto &join = ref->Cast<JoinRef>();
			Inline(join.left, scope);
			Inline(join.right, scope);
			if (join.condition) {
				Inline(*join.condition, scope);
			}
			return;
		}
		if (ref->type == TableReferenceType::SUBQUERY) {
			Inline(*ref->Cast<SubqueryRef>().subquery->node, scope);
			return;
		}
		if (ref->type == TableReferenceType::TABLE_FUNCTION) {
			auto &function = ref->Cast<TableFunctionRef>();
			if (function.function) {
				Inline(*function.function, scope);
			}
			return;
		}
		if (ref->type != TableReferenceType::BASE_TABLE) {
			return;
		}
		auto &base = ref->Cast<BaseTableRef>();
		auto entry = scope.find(base.Table().GetIdentifierName());
		if (!base.GetQualifiedName().Catalog().empty() || !base.GetQualifiedName().Schema().empty() ||
		    entry == scope.end()) {
			return;
		}
		auto &info = entry->second.get();
		auto query = make_uniq<SelectStatement>();
		query->node = info.query_node->Copy();
		auto inlined = make_uniq<SubqueryRef>(std::move(query), base.alias.empty() ? base.Table() : base.alias);
		inlined->column_name_alias = info.aliases;
		for (idx_t i = 0; i < base.column_name_alias.size(); i++) {
			if (i < inlined->column_name_alias.size()) {
				inlined->column_name_alias[i] = base.column_name_alias[i];
			} else {
				inlined->column_name_alias.push_back(base.column_name_alias[i]);
			}
		}
		ref = std::move(inlined);
	}
};

static bool InlineCommonTableExpressions(QueryNode &node) {
	CteInliner inliner;
	inliner.Inline(node, {});
	return inliner.supported;
}

string InlineCommonTableExpressions(const string &select_sql) {
	auto statement = SqlUtils::TryParseSelect(select_sql);
	return statement && InlineCommonTableExpressions(*statement->node) ? statement->ToString() : select_sql;
}

string QualifyRelations(const string &select_sql, const std::function<string(const BaseTableRef &relation)> &qualify) {
	auto statement = SqlUtils::TryParseSelect(select_sql);
	if (!statement) {
		return select_sql;
	}
	case_insensitive_set_t cte_names;
	ForEachRelation(
	    *statement->node,
	    [&](unique_ptr<TableRef> &ref) {
		    if (ref->type != TableReferenceType::BASE_TABLE) {
			    return;
		    }
		    auto &base = ref->Cast<BaseTableRef>();
		    auto relation = base.Copy();
		    relation->alias = Identifier();
		    relation->column_name_alias.clear();
		    auto &table = relation->Cast<BaseTableRef>();
		    if (table.at_clause ||
		        (cte_names.count(table.Table().GetIdentifierName()) && table.ToString().find('.') == string::npos)) {
			    return;
		    }
		    auto qualified = qualify(table);
		    vector<string> parts;
		    try {
			    parts = qualified.empty() ? vector<string>() : SqlUtils::ParseQualifiedIdentifier(qualified);
		    } catch (const ParserException &) {
		    }
		    if (parts.size() == 3) {
			    base.SetQualifiedName(Identifier(parts[0]), Identifier(parts[1]), Identifier(parts[2]));
			    if (base.alias.empty()) {
				    base.alias = table.Table();
			    }
		    }
	    },
	    [&](const Identifier &name) { cte_names.insert(name.GetIdentifierName()); });
	return statement->ToString();
}

} // namespace duckdb
