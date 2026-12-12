#include "upsert/refresh_compiler.hpp"

#include "core/openivm_constants.hpp"
#include "core/incremental_checker.hpp"
#include "core/openivm_debug.hpp"
#include "core/sql_utils.hpp"
#include "core/vector_utils.hpp"
#include "rules/column_hider.hpp"
#include "upsert/refresh_internal.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/scalar_macro_catalog_entry.hpp"
#include "duckdb/function/scalar_macro_function.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/parser/expression/case_expression.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/comparison_expression.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/operator_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/expressionlistref.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"
#include "duckdb/planner/planner.hpp"

#include <algorithm>
#include <cctype>
#include <limits>

namespace duckdb {

static constexpr idx_t GROUP_RECOMPUTE_DIFF_OCCURRENCE_THRESHOLD = 32;
static constexpr idx_t GROUP_RECOMPUTE_DIFF_SQL_BYTES_THRESHOLD = 16ULL * 1024ULL * 1024ULL;

static idx_t EstimateGroupRecomputeAffectedVariants(const vector<GroupRecomputeDeltaSpec> &delta_table_specs) {
	idx_t variants = 0;
	for (auto &spec : delta_table_specs) {
		variants += spec.source_occurrences == 0 ? 1 : spec.source_occurrences;
	}
	return variants;
}

static bool ShouldUseCurrentDiffGroupRecompute(const string &view_query_sql,
                                               const vector<GroupRecomputeDeltaSpec> &delta_table_specs) {
	idx_t variants = EstimateGroupRecomputeAffectedVariants(delta_table_specs);
	return variants >= GROUP_RECOMPUTE_DIFF_OCCURRENCE_THRESHOLD ||
	       variants * view_query_sql.size() >= GROUP_RECOMPUTE_DIFF_SQL_BYTES_THRESHOLD;
}

static bool HasHaving(QueryNode &node);

static bool ExpressionHasHaving(ParsedExpression &expression) {
	bool found = false;
	ParsedExpressionIterator::VisitExpressionClassMutable(
	    expression, ExpressionClass::SUBQUERY, [&](ParsedExpression &subquery) {
		    found = found || HasHaving(*subquery.Cast<SubqueryExpression>().Subquery()->node);
	    });
	return found;
}

// Whether any SELECT of the query, including CTE bodies, set operations and subqueries, has HAVING.
static bool HasHaving(QueryNode &node) {
	bool found = node.type == QueryNodeType::SELECT_NODE && node.Cast<SelectNode>().having;
	for (auto &cte : node.cte_map.map) {
		found = found || HasHaving(*cte.second->query_node);
	}
	if (node.type == QueryNodeType::SET_OPERATION_NODE) {
		for (auto &child : node.Cast<SetOperationNode>().children) {
			found = found || HasHaving(*child);
		}
	}
	ParsedExpressionIterator::EnumerateQueryNodeChildren(
	    node, [&](unique_ptr<ParsedExpression> &expression) { found = found || ExpressionHasHaving(*expression); },
	    [&](TableRef &ref) {
		    if (ref.type == TableReferenceType::SUBQUERY) {
			    found = found || HasHaving(*ref.Cast<SubqueryRef>().subquery->node);
		    }
	    });
	return found;
}

// Affected groups are found by evaluating the view over source deltas, where a predicate on an
// aggregate would test the delta's partial aggregate. Drop the top-level HAVING and WHERE
// clauses over grouped CTEs (LPTS's form of HAVING) to find a superset of affected groups.
// Returns false when another HAVING remains, so the caller diffs the current view instead.
static bool TryBuildGroupRecomputeAffectedQuery(const string &view_query_sql, string &affected_query_sql) {
	affected_query_sql = view_query_sql;
	auto parser = Parser::GetBuiltinParser();
	try {
		parser.ParseQuery(view_query_sql);
		if (parser.statements.size() != 1 || parser.statements[0]->type != StatementType::SELECT_STATEMENT) {
			return false;
		}
		auto &root = *parser.statements[0]->Cast<SelectStatement>().node;
		bool relaxed = false;
		auto &ctes = root.cte_map.map;
		auto relax_group_filter = [&](QueryNode &body) {
			if (body.type != QueryNodeType::SELECT_NODE) {
				return;
			}
			auto &filter = body.Cast<SelectNode>();
			if (!filter.where_clause || !filter.from_table ||
			    filter.from_table->type != TableReferenceType::BASE_TABLE) {
				return;
			}
			auto &source = filter.from_table->Cast<BaseTableRef>();
			auto aggregate = ctes.find(source.Table());
			if (!source.GetQualifiedName().Schema().GetIdentifierName().empty() || aggregate == ctes.end() ||
			    aggregate->second->query_node->type != QueryNodeType::SELECT_NODE ||
			    aggregate->second->query_node->Cast<SelectNode>().groups.group_expressions.empty()) {
				return;
			}
			filter.where_clause.reset();
			relaxed = true;
		};
		relax_group_filter(root);
		for (auto &cte : ctes) {
			relax_group_filter(*cte.second->query_node);
		}
		if (root.type == QueryNodeType::SELECT_NODE && root.Cast<SelectNode>().having) {
			root.Cast<SelectNode>().having.reset();
			relaxed = true;
		}
		if (HasHaving(root)) {
			return false;
		}
		if (relaxed) {
			affected_query_sql = parser.statements[0]->ToString();
		}
	} catch (const std::exception &) {
		return false;
	}
	return true;
}

// A joined tuple survives in a candidate superset only when the joins consume rows
// positively. Reject subqueries, outer joins and other row-selecting join types.
static bool IsPositiveJoinInput(const TableRef &ref) {
	if (ref.type == TableReferenceType::BASE_TABLE) {
		return true;
	}
	if (ref.type != TableReferenceType::JOIN) {
		return false;
	}
	auto &join = ref.Cast<JoinRef>();
	return join.type == JoinType::INNER &&
	       (join.ref_type == JoinRefType::REGULAR || join.ref_type == JoinRefType::CROSS) &&
	       (!join.condition || !join.condition->HasSubquery()) && IsPositiveJoinInput(*join.left) &&
	       IsPositiveJoinInput(*join.right);
}

static bool IsPositiveJoinSelect(const SelectNode &select) {
	return select.from_table && IsPositiveJoinInput(*select.from_table) && select.modifiers.empty() && !select.having &&
	       !select.qualify && !select.sample && (!select.where_clause || !select.where_clause->HasSubquery());
}

// Every function call in the expression tree, including those nested in other calls.
static void CollectFunctions(const ParsedExpression &expression,
                             vector<reference<const FunctionExpression>> &functions) {
	if (expression.GetExpressionClass() == ExpressionClass::FUNCTION) {
		functions.emplace_back(expression.Cast<FunctionExpression>());
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expression, [&](const ParsedExpression &child) { CollectFunctions(child, functions); });
}

// Whether every function is a consistent scalar function (no aggregate or volatile function).
static bool AreConsistentScalarFunctions(ClientContext &context,
                                         const vector<reference<const FunctionExpression>> &functions) {
	if (functions.empty()) {
		return true;
	}
	bool scalar = false;
	context.RunFunctionInTransaction([&] {
		scalar = std::all_of(functions.begin(), functions.end(), [&](const FunctionExpression &function) {
			EntryLookupInfo lookup(CatalogType::SCALAR_FUNCTION_ENTRY, function.GetQualifiedName());
			auto entry = Catalog::GetEntry(context, lookup, OnEntryNotFound::RETURN_NULL);
			if (!entry || entry->type != CatalogType::SCALAR_FUNCTION_ENTRY) {
				return false;
			}
			auto &overloads = entry->Cast<ScalarFunctionCatalogEntry>().functions.functions;
			return std::all_of(overloads.begin(), overloads.end(), [](const auto &overload) {
				return overload->GetStability() == FunctionStability::CONSISTENT;
			});
		});
	});
	return scalar;
}

static bool CanIncludeDeletedJoinRows(ClientContext &context, QueryNode &root, const vector<string> &group_columns) {
	if (root.type != QueryNodeType::SELECT_NODE) {
		return false;
	}
	auto &select = root.Cast<SelectNode>();
	auto &groups = select.groups.group_expressions;
	if (!IsPositiveJoinSelect(select) || groups.empty() || select.groups.grouping_sets.size() != 1) {
		return false;
	}
	for (auto &name : group_columns) {
		auto key = std::find_if(select.select_list.begin(), select.select_list.end(), [&](const auto &expr) {
			return StringUtil::CIEquals(expr->GetName().GetIdentifierName(), name);
		});
		// The same row-local expression yields the same key on an old joined tuple.
		if (key == select.select_list.end() || (*key)->HasSubquery() ||
		    std::none_of(groups.begin(), groups.end(), [&](const auto &group) { return (*key)->Equals(*group); })) {
			return false;
		}
	}
	// A lower projection may compute a key before the join. Its expressions must
	// be row-local: an ungrouped aggregate changes when its input is widened.
	vector<reference<const FunctionExpression>> functions;
	for (auto &cte : root.cte_map.map) {
		auto &node = *cte.second->query_node;
		if (node.type != QueryNodeType::SELECT_NODE || !node.cte_map.map.empty()) {
			return false;
		}
		auto &input = node.Cast<SelectNode>();
		if (!IsPositiveJoinSelect(input) || !input.groups.group_expressions.empty()) {
			return false;
		}
		for (auto &expr : input.select_list) {
			if (expr->IsWindow() || expr->HasSubquery() || expr->GetExpressionClass() == ExpressionClass::STAR) {
				return false;
			}
			CollectFunctions(*expr, functions);
		}
	}
	return AreConsistentScalarFunctions(context, functions);
}

// Stands for the substituted delta occurrence while a variant is parsed.
static constexpr const char *DELTA_PROBE = "openivm_affected_delta_probe";
static constexpr const char *MARK_JOIN_MARKER = "__mark_join_marker";
static constexpr const char *ANY_MARKER = "openivm_any_marker";
static constexpr const char *MATCHED_FLAG = "openivm_matched";
static constexpr const char *EXTEND_FLAG = "openivm_extend";
// Whether a reference names a source: its trailing name parts match the source's case-insensitively,
// as SqlUtils::ReplaceEachTableReference matches them.
static bool MatchesSourceName(const QualifiedName &name, const QualifiedName &source) {
	auto &path = name.Path();
	auto &parts = source.Path();
	if (parts.empty() || path.size() < parts.size()) {
		return false;
	}
	for (idx_t part = 0; part < parts.size(); part++) {
		if (!StringUtil::CIEquals(path[path.size() - parts.size() + part].GetIdentifierName(),
		                          parts[part].GetIdentifierName())) {
			return false;
		}
	}
	return true;
}

// What a subtree reads of the substituted delta: nothing, only rows derived row by row from
// changed rows, or values (aggregates, windows, LIMIT, null extension, set difference) that the
// changed rows do not bound.
enum class DeltaTaint : uint8_t { NONE, CHANGED_ROWS, DERIVED };

static bool IsSetDifference(const SetOperationNode &node) {
	return node.setop_type == SetOperationType::EXCEPT || node.setop_type == SetOperationType::INTERSECT;
}

static bool DeduplicatesRows(const SelectNode &node) {
	return !node.groups.group_expressions.empty() ||
	       std::any_of(node.modifiers.begin(), node.modifiers.end(),
	                   [](const auto &modifier) { return modifier->type == ResultModifierType::DISTINCT_MODIFIER; });
}

static void ReplaceDeltaProbe(QueryNode &node, TableRef &delta);

// Whether a change on that side of the join changes which rows are null-extended.
static bool IsNullSupplying(JoinType type, bool right) {
	return type == JoinType::OUTER || type == (right ? JoinType::LEFT : JoinType::RIGHT);
}

static bool IsProbe(const BaseTableRef &table) {
	return table.GetQualifiedName().Schema().GetIdentifierName().empty() &&
	       table.Table().GetIdentifierName() == DELTA_PROBE;
}

// Delta substitution reads only a source's changed rows. Above them, a SEMI/ANTI/MARK join
// does not filter the changed rows the way it filters the view rows:
// - a changed right row changes the membership of the left rows it matches, so an ANTI join
//   becomes a SEMI join, and a MARK join (NOT IN, null-aware) keeps the left rows whose marker
//   is not FALSE, as a NULL comparison makes the marker NULL;
// - a join whose right side may have changed in this refresh but does not read the delta is
//   dropped: its rows may have passed against the old right side. A right side that reads no
//   changed source filters old and new rows alike and is kept.
// The view then tests a marker taking all three values, so a row passes whatever it tests.
// A change on the null-supplying side of an outer join is handled by RewriteNullExtension.
// This yields a superset of the affected groups. The rows it adds were never evaluated by the
// view, so the caller guards their expressions with TRY.
class FilteringJoinAffectedRewriter {
public:
	FilteringJoinAffectedRewriter(ClientContext &context, vector<QualifiedName> changed_sources,
	                              optional_ptr<TableRef> source = nullptr)
	    : context(context), changed_sources(std::move(changed_sources)), source(source) {
	}

	//! False when no superset of the affected groups can be derived.
	bool Rewrite(QueryNode &node, bool root) {
		MarkNullSideCtes(node, in_null_side);
		for (auto cte = node.cte_map.map.rbegin(); cte != node.cte_map.map.rend(); cte++) {
			auto name = StringUtil::Lower(cte->first.GetIdentifierName());
			MarkNullSideCtes(*cte->second->query_node, null_side_ctes.count(name) > 0);
		}
		CommonTableExpressionMap original_ctes;
		for (auto &cte : node.cte_map.map) {
			auto &body = *cte.second->query_node;
			cte_columns[cte.first.GetIdentifierName()] = cte.second->aliases;
			// Whether the CTE may change is a property of the view, before any join is dropped.
			bool may_change = MayChange(body);
			auto original = source ? cte.second->Copy() : nullptr;
			idx_t before = rewrites;
			bool outer_in_null_side = in_null_side;
			in_null_side = null_side_ctes.count(StringUtil::Lower(cte.first.GetIdentifierName())) > 0;
			bool rewritten = Rewrite(body, false);
			in_null_side = outer_in_null_side;
			if (!rewritten) {
				return false;
			}
			auto taint = TaintOf(body);
			bool reads_rewrite = ReadsRewrite(body);
			if (original) {
				if (taint == DeltaTaint::CHANGED_ROWS && !cte.second->aliases.empty() &&
				    !ExpandDistinctCandidates(cte.second->query_node, *original->query_node, original_ctes,
				                              cte.second->aliases)) {
					return false;
				}
				original_ctes.map.insert(cte.first, std::move(original));
			}
			ctes[cte.first.GetIdentifierName()] = {taint, may_change, rewrites != before || reads_rewrite};
		}
		if (node.type == QueryNodeType::SET_OPERATION_NODE) {
			auto &set_operation = node.Cast<SetOperationNode>();
			bool difference = IsSetDifference(set_operation);
			row_local_view = row_local_view && !difference;
			for (auto &child : set_operation.children) {
				idx_t before = rewrites;
				if (!Rewrite(*child, root) || (difference && (rewrites != before || ReadsRewrite(*child)))) {
					return false;
				}
			}
			if (source && !root && !difference && !set_operation.setop_all &&
			    TaintOf(set_operation) != DeltaTaint::NONE) {
				set_operation.setop_all = true;
				rewrites++;
			}
			return true;
		}
		if (node.type != QueryNodeType::SELECT_NODE) {
			row_local_view = false;
			return true;
		}
		auto &select = node.Cast<SelectNode>();
		bool row_local = root ? !HasSubquery(select) : IsRowLocal(select);
		row_local_view = row_local_view && row_local;
		// Deduplicating delta rows can merge their old and new representations (-0.0 and 0.0) that a
		// later expression tells apart; discovery tolerates duplicates, so keep every delta row.
		if (!root && row_local && DeduplicatesRows(select) && select.from_table &&
		    TaintOf(*select.from_table) != DeltaTaint::NONE) {
			select.modifiers.clear();
			select.groups = GroupByNode();
			rewrites++;
		}
		has_group_expressions |= !select.groups.group_expressions.empty();
		idx_t pending_before = pending_markers.size();
		idx_t before = rewrites;
		if (select.from_table && !Rewrite(select.from_table, true)) {
			return false;
		}
		// Partial or superset rows change the values an aggregate below the root, a window or a
		// subquery computes.
		if (!row_local && (rewrites != before || ReadsRewrite(select) || TaintOf(select) != DeltaTaint::NONE)) {
			return false;
		}
		if (pending_markers.size() > pending_before + 1) {
			return false;
		}
		if (pending_markers.size() > pending_before) {
			FilterByAnyMarker(select);
		}
		return RewriteNullExtension(select);
	}

	//! Whether delta substitution needs a proof: an active derived input or a filtering/outer join
	//! may yield values that cannot be discovered by evaluating the query over the changed rows.
	bool NeedsRewrite(QueryNode &node, bool root = true) {
		bool needs_rewrite = false;
		for (auto &cte : node.cte_map.map) {
			ctes[cte.first.GetIdentifierName()].may_change = MayChange(*cte.second->query_node);
			needs_rewrite |= NeedsRewrite(*cte.second->query_node, false);
		}
		if (node.type == QueryNodeType::SET_OPERATION_NODE) {
			auto &setop = node.Cast<SetOperationNode>();
			bool dedup = !root && !IsSetDifference(setop) && !setop.setop_all && MayChange(setop);
			has_changed_deduplication |= dedup;
			for (auto &child : setop.children) {
				needs_rewrite |= NeedsRewrite(*child, root);
			}
			return needs_rewrite;
		}
		if (node.type != QueryNodeType::SELECT_NODE) {
			return true;
		}
		auto &select = node.Cast<SelectNode>();
		if (!root && MayChange(select)) {
			bool dedup = DeduplicatesRows(select);
			has_changed_deduplication |= dedup;
			needs_rewrite |= !IsRowLocal(select);
		}
		return (select.from_table && NeedsRewrite(*select.from_table)) || needs_rewrite;
	}

	bool has_group_expressions = false;
	bool has_changed_deduplication = false;
	bool has_join = false;
	bool uses_mark_probe = false;
	//! A null-supplying side was rewritten by RewriteNullExtension.
	bool null_extended = false;
	//! Conditions of null-extended joins.
	unordered_set<const ParsedExpression *> null_extended_conditions;
	//! No subquery expression or non-row-local SELECT below the root.
	bool row_local_view = true;
	idx_t rewrites = 0;

private:
	// An untouched SQL-equal row can take over as the representative of an affected class.
	// Recover those candidates locally before the surrounding query can distinguish them.
	bool ExpandDistinctCandidates(unique_ptr<QueryNode> &changed, QueryNode &original,
	                              const CommonTableExpressionMap &original_ctes, const vector<Identifier> &aliases) {
		auto candidates = original.Copy();
		if (candidates->type == QueryNodeType::SET_OPERATION_NODE) {
			auto &setop = candidates->Cast<SetOperationNode>();
			if (IsSetDifference(setop) || setop.setop_all) {
				return true;
			}
			setop.setop_all = true;
		} else if (candidates->type == QueryNodeType::SELECT_NODE && IsRowLocal(candidates->Cast<SelectNode>()) &&
		           DeduplicatesRows(candidates->Cast<SelectNode>())) {
			auto &select = candidates->Cast<SelectNode>();
			select.modifiers.clear();
			select.groups = GroupByNode();
		} else {
			return true;
		}
		vector<string> columns;
		for (const auto &alias : aliases) {
			columns.push_back(alias.GetIdentifierName());
		}
		string cols = SqlUtils::JoinQuotedColumns(columns);
		const string current_name = "openivm_distinct_current";
		const string changed_name = "openivm_distinct_changed";
		// Keep the current CTE chain scoped to this side of the probe.
		auto original_rows = make_uniq<SelectStatement>();
		original_rows->node = std::move(candidates);
		SelectNode current;
		current.cte_map = original_ctes.Copy();
		current.select_list.push_back(make_uniq<StarExpression>());
		current.from_table = make_uniq<SubqueryRef>(std::move(original_rows), Identifier(current_name));
		ReplaceDeltaProbe(current, *source);
		auto expanded = SqlUtils::TryParseSelect("WITH " + changed_name + "(" + cols + ") AS (" + changed->ToString() +
		                                         ") SELECT * FROM " + changed_name + " UNION ALL SELECT " +
		                                         current_name + ".* FROM (" + current.ToString() + ") AS " +
		                                         current_name + "(" + cols + ") SEMI JOIN " + changed_name + " ON " +
		                                         SqlUtils::BuildNullSafeMatch(columns, current_name, changed_name));
		if (!expanded) {
			return false;
		}
		changed = std::move(expanded->node);
		rewrites++;
		return true;
	}

	void FilterByAnyMarker(SelectNode &select) {
		bool filter = pending_markers.back();
		pending_markers.pop_back();
		ForEachExpression(select, [](ParsedExpression &expression) {
			ParsedExpressionIterator::VisitExpressionMutable<ColumnRefExpression>(
			    expression, [](ColumnRefExpression &column) {
				    if (!column.IsQualified() &&
				        StringUtil::CIEquals(column.GetColumnName().GetIdentifierName(), MARK_JOIN_MARKER)) {
					    column.ColumnNamesMutable() = {Identifier(ANY_MARKER)};
				    }
			    });
		});
		if (filter) {
			unique_ptr<ParsedExpression> keep = make_uniq<ComparisonExpression>(
			    ExpressionType::COMPARE_DISTINCT_FROM, make_uniq<ColumnRefExpression>(MARK_JOIN_MARKER),
			    ConstantExpression::Boolean(false));
			if (select.where_clause) {
				keep = make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(select.where_clause),
				                                        std::move(keep));
			}
			select.where_clause = std::move(keep);
		}
	}

	struct NullExtensionPlan {
		bool rewrite = false;
		bool supported = true;
		//! Null-supplying sides read `CASE WHEN matched THEN col END`.
		bool case_left = false;
		bool case_right = false;
		//! Preserved sides also yield each row's null-extended row.
		bool extend_left = false;
		bool extend_right = false;
		JoinType type = JoinType::INVALID;
	};

	// Substituting the delta for the null-supplying side D of `P LEFT JOIN D ON c` misses the null
	// extension of the P rows that match the delta (#204), and other changed sources in D can hide one.
	// - D reads the delta: D is crossed with `(VALUES (TRUE), (FALSE)) m(matched)` and its columns read
	//   `CASE WHEN m.matched THEN col END`; an untainted P is no longer preserved, as its unmatched rows
	//   are unchanged (LEFT becomes INNER, FULL keeps the delta side).
	// - D reads another changed source, and P carries the delta or the join feeds a null-supplying
	//   input: P is crossed with `(VALUES (TRUE), (NULL)) e(extend)` and the condition gets `AND
	//   e.extend`, so its NULL copy is always null-extended. Otherwise D's own variant finds them.
	// Both stay hash joins on c.
	NullExtensionPlan PlanNullExtension(JoinRef &join) {
		NullExtensionPlan plan;
		bool left_null = IsRightOuterJoin(join.type);
		bool right_null = IsLeftOuterJoin(join.type);
		bool left_changes = left_null && MayChange(*join.left);
		bool right_changes = right_null && MayChange(*join.right);
		if (!left_changes && !right_changes) {
			return plan;
		}
		auto left = TaintOf(*join.left);
		auto right = TaintOf(*join.right);
		bool keep_left = right_null && !(left == DeltaTaint::NONE && right != DeltaTaint::NONE);
		bool keep_right = left_null && !(right == DeltaTaint::NONE && left != DeltaTaint::NONE);
		plan.case_left = left_null && left != DeltaTaint::NONE;
		plan.case_right = right_null && right != DeltaTaint::NONE;
		plan.extend_left =
		    keep_left && right_changes && right == DeltaTaint::NONE && (left != DeltaTaint::NONE || in_null_side);
		plan.extend_right =
		    keep_right && left_changes && left == DeltaTaint::NONE && (right != DeltaTaint::NONE || in_null_side);
		plan.rewrite = plan.case_left || plan.case_right || plan.extend_left || plan.extend_right;
		// As for SEMI/ANTI/MARK joins, a derived null side does not bound the changed rows.
		bool derived =
		    (plan.case_left && left == DeltaTaint::DERIVED) || (plan.case_right && right == DeltaTaint::DERIVED);
		plan.supported = join.ref_type == JoinRefType::REGULAR && join.condition && !derived &&
		                 (left == DeltaTaint::NONE || right == DeltaTaint::NONE);
		plan.type = keep_left && keep_right ? JoinType::OUTER
		            : keep_left             ? JoinType::LEFT
		            : keep_right            ? JoinType::RIGHT
		                                    : JoinType::INNER;
		return plan;
	}

	bool RewriteNullExtension(SelectNode &select) {
		if (!select.from_table || select.from_table->type != TableReferenceType::JOIN) {
			return true;
		}
		auto &join = select.from_table->Cast<JoinRef>();
		auto plan = PlanNullExtension(join);
		if (!plan.rewrite || !plan.supported) {
			return !plan.rewrite;
		}
		vector<Identifier> names;
		for (auto &expression : select.select_list) {
			// Keep the output name of a column that becomes a CASE expression.
			bool column = expression->GetExpressionClass() == ExpressionClass::COLUMN_REF;
			names.push_back(expression->HasAlias() ? expression->GetAlias()
			                : column               ? expression->GetName()
			                                       : Identifier());
		}
		for (auto side : {&join.left, &join.right}) {
			bool left_side = side == &join.left;
			if (left_side ? plan.case_left : plan.case_right) {
				auto flag = left_side ? "openivm_null_extension_left" : "openivm_null_extension_right";
				case_insensitive_set_t aliases;
				CollectAliases(**side, aliases);
				optional_ptr<const vector<Identifier>> columns;
				if ((*side)->type == TableReferenceType::BASE_TABLE) {
					auto &table = (*side)->Cast<BaseTableRef>();
					auto entry = cte_columns.find(table.Table().GetIdentifierName());
					if (table.GetQualifiedName().Path().size() == 1 && entry != cte_columns.end() &&
					    !entry->second.empty()) {
						columns = entry->second;
					}
				}
				bool supported = true;
				auto null_extend = [&](unique_ptr<ParsedExpression> &expression) {
					supported = supported && NullExtendColumns(expression, aliases, columns, flag);
				};
				for (auto &expression : select.select_list) {
					null_extend(expression);
				}
				for (auto &expression : select.groups.group_expressions) {
					null_extend(expression);
				}
				for (auto expression : {&select.where_clause, &select.having, &select.qualify}) {
					if (*expression) {
						null_extend(*expression);
					}
				}
				if (!supported) {
					return false;
				}
				*side = CrossJoinValues(std::move(*side), flag, MATCHED_FLAG, "TF");
			}
			if (left_side ? plan.extend_left : plan.extend_right) {
				auto alias = left_side ? "openivm_extend_left" : "openivm_extend_right";
				*side = CrossJoinValues(std::move(*side), alias, EXTEND_FLAG, "TN");
				join.condition = make_uniq<ConjunctionExpression>(
				    ExpressionType::CONJUNCTION_AND, std::move(join.condition),
				    make_uniq<ColumnRefExpression>(Identifier(EXTEND_FLAG), Identifier(alias)));
			}
		}
		for (idx_t i = 0; i < names.size(); i++) {
			if (!names[i].empty()) {
				select.select_list[i]->SetAlias(names[i]);
			}
		}
		null_extended = true;
		null_extended_conditions.insert(join.condition.get());
		join.type = plan.type;
		return true;
	}

	// CTEs that a null-supplying input of an outer join reads, directly or through other CTEs.
	void MarkNullSideCtes(QueryNode &node, bool inside) {
		if (node.type == QueryNodeType::SET_OPERATION_NODE) {
			for (auto &child : node.Cast<SetOperationNode>().children) {
				MarkNullSideCtes(*child, inside);
			}
		} else if (node.type == QueryNodeType::SELECT_NODE && node.Cast<SelectNode>().from_table) {
			MarkNullSideCtes(*node.Cast<SelectNode>().from_table, inside);
		}
	}

	void MarkNullSideCtes(TableRef &ref, bool inside) {
		if (ref.type == TableReferenceType::BASE_TABLE) {
			auto &table = ref.Cast<BaseTableRef>();
			if (inside && table.GetQualifiedName().Path().size() == 1) {
				null_side_ctes.insert(StringUtil::Lower(table.Table().GetIdentifierName()));
			}
		} else if (ref.type == TableReferenceType::JOIN) {
			auto &join = ref.Cast<JoinRef>();
			MarkNullSideCtes(*join.left, inside || IsRightOuterJoin(join.type));
			MarkNullSideCtes(*join.right, inside || IsLeftOuterJoin(join.type));
		} else if (ref.type == TableReferenceType::SUBQUERY) {
			MarkNullSideCtes(*ref.Cast<SubqueryRef>().subquery->node, inside);
		}
	}

	bool NeedsRewrite(TableRef &ref) {
		if (ref.type == TableReferenceType::SUBQUERY) {
			return NeedsRewrite(*ref.Cast<SubqueryRef>().subquery->node, false);
		}
		if (ref.type != TableReferenceType::JOIN) {
			return false;
		}
		auto &join = ref.Cast<JoinRef>();
		bool filtering = join.type == JoinType::SEMI || join.type == JoinType::ANTI || join.type == JoinType::MARK;
		bool may_share_probe = join.type == JoinType::INNER && MayChange(*join.left) && MayChange(*join.right);
		bool needs_rewrite = NeedsRewrite(*join.left);
		needs_rewrite |= NeedsRewrite(*join.right);
		return filtering || (IsRightOuterJoin(join.type) && MayChange(*join.left)) ||
		       (IsLeftOuterJoin(join.type) && MayChange(*join.right)) || may_share_probe || needs_rewrite;
	}

	// The aliases that qualify the columns of a FROM subtree.
	static void CollectAliases(const TableRef &ref, case_insensitive_set_t &aliases) {
		if (ref.type == TableReferenceType::JOIN) {
			auto &join = ref.Cast<JoinRef>();
			CollectAliases(*join.left, aliases);
			CollectAliases(*join.right, aliases);
		} else if (!ref.alias.empty()) {
			aliases.insert(ref.alias.GetIdentifierName());
		} else if (ref.type == TableReferenceType::BASE_TABLE) {
			aliases.insert(ref.Cast<BaseTableRef>().Table().GetIdentifierName());
		}
	}

	// Reads each null-side column as NULL unless the row is matched; the qualified flag is not
	// attributed to the other side by its later pass. False when a column cannot be attributed.
	static bool NullExtendColumns(unique_ptr<ParsedExpression> &expression, const case_insensitive_set_t &aliases,
	                              optional_ptr<const vector<Identifier>> columns, const char *flag_alias) {
		auto expression_class = expression->GetExpressionClass();
		if (expression_class == ExpressionClass::SUBQUERY || expression_class == ExpressionClass::STAR) {
			return false;
		}
		if (expression_class != ExpressionClass::COLUMN_REF) {
			bool supported = true;
			ParsedExpressionIterator::EnumerateChildren(*expression, [&](unique_ptr<ParsedExpression> &child) {
				supported = supported && NullExtendColumns(child, aliases, columns, flag_alias);
			});
			return supported;
		}
		auto &column = expression->Cast<ColumnRefExpression>();
		auto &names = column.ColumnNames();
		bool null_side;
		if (column.IsQualified()) {
			null_side = aliases.count(names[names.size() - 2].GetIdentifierName()) > 0;
		} else if (!columns) {
			return false;
		} else {
			null_side = std::any_of(columns->begin(), columns->end(), [&](const Identifier &name) {
				return StringUtil::CIEquals(name.GetIdentifierName(), column.GetColumnName().GetIdentifierName());
			});
		}
		if (null_side) {
			auto when_matched = make_uniq<CaseExpression>();
			when_matched->CaseChecksMutable().emplace_back();
			when_matched->CaseChecksMutable().back().when_expr =
			    make_uniq<ColumnRefExpression>(Identifier(MATCHED_FLAG), Identifier(flag_alias));
			when_matched->CaseChecksMutable().back().then_expr = std::move(expression);
			when_matched->ElseMutable() = ConstantExpression::Null();
			expression = std::move(when_matched);
		}
		return true;
	}

	struct CteState {
		DeltaTaint taint = DeltaTaint::NONE;
		bool may_change = false;
		bool rewritten = false;
	};

	bool HasSubquery(SelectNode &select) {
		bool found = false;
		ForEachExpression(select, [&](ParsedExpression &expression) { found = found || expression.HasSubquery(); });
		return found;
	}

	template <class CALLBACK>
	static void ForEachExpression(SelectNode &select, CALLBACK &&callback) {
		for (auto &expression : select.select_list) {
			callback(*expression);
		}
		for (auto &expression : select.groups.group_expressions) {
			callback(*expression);
		}
		for (auto expression : {&select.where_clause, &select.having, &select.qualify}) {
			if (*expression) {
				callback(**expression);
			}
		}
	}

	// Whether a base table of the subtree, including those read by subquery expressions, satisfies `leaf`.
	template <class LEAF>
	bool AnyTable(QueryNode &node, LEAF &&leaf) {
		if (node.type == QueryNodeType::SET_OPERATION_NODE) {
			auto &children = node.Cast<SetOperationNode>().children;
			return std::any_of(children.begin(), children.end(), [&](auto &child) { return AnyTable(*child, leaf); });
		}
		if (node.type != QueryNodeType::SELECT_NODE) {
			return false;
		}
		auto &select = node.Cast<SelectNode>();
		bool found = select.from_table && AnyTable(*select.from_table, leaf);
		ForEachExpression(select, [&](ParsedExpression &expression) {
			ParsedExpressionIterator::VisitExpressionClassMutable(
			    expression, ExpressionClass::SUBQUERY, [&](ParsedExpression &subquery) {
				    found = found || AnyTable(*subquery.Cast<SubqueryExpression>().Subquery()->node, leaf);
			    });
		});
		return found;
	}

	template <class LEAF>
	bool AnyTable(TableRef &ref, LEAF &&leaf) {
		switch (ref.type) {
		case TableReferenceType::BASE_TABLE:
			return leaf(ref.Cast<BaseTableRef>());
		case TableReferenceType::JOIN:
			return AnyTable(*ref.Cast<JoinRef>().left, leaf) || AnyTable(*ref.Cast<JoinRef>().right, leaf);
		case TableReferenceType::SUBQUERY:
			return AnyTable(*ref.Cast<SubqueryRef>().subquery->node, leaf);
		default:
			return false;
		}
	}

	//! The CTE a base table reference names, if any.
	optional_ptr<CteState> Cte(const BaseTableRef &table) {
		if (!table.GetQualifiedName().Schema().GetIdentifierName().empty()) {
			return nullptr;
		}
		auto entry = ctes.find(table.Table().GetIdentifierName());
		return entry == ctes.end() ? nullptr : &entry->second;
	}

	// Whether the subtree reads a source with pending changes, so its old and new rows may differ.
	template <class NODE>
	bool MayChange(NODE &node) {
		return AnyTable(node, [&](BaseTableRef &table) {
			if (IsProbe(table)) {
				return true;
			}
			if (auto cte = Cte(table)) {
				return cte->may_change;
			}
			auto &name = table.GetQualifiedName();
			return std::any_of(changed_sources.begin(), changed_sources.end(), [&](const QualifiedName &source) {
				return StringUtil::CIEquals(source.Catalog().GetIdentifierName(), name.Catalog().GetIdentifierName()) &&
				       StringUtil::CIEquals(source.Schema().GetIdentifierName(), name.Schema().GetIdentifierName()) &&
				       StringUtil::CIEquals(source.Name().GetIdentifierName(), name.Name().GetIdentifierName());
			});
		});
	}

	template <class NODE>
	bool ReadsRewrite(NODE &node) {
		return AnyTable(node, [&](BaseTableRef &table) {
			auto cte = Cte(table);
			return cte && cte->rewritten;
		});
	}

	// Each output row depends on one input row only (DISTINCT and key-only GROUP BY deduplicate).
	bool IsRowLocal(SelectNode &select) {
		auto &grouping_sets = select.groups.grouping_sets;
		bool row_local_groups = grouping_sets.empty() || (grouping_sets.size() == 1 && !grouping_sets.front().empty());
		if (select.having || select.qualify || select.sample || !row_local_groups || HasSubquery(select)) {
			return false;
		}
		for (auto &modifier : select.modifiers) {
			if (modifier->type == ResultModifierType::DISTINCT_MODIFIER) {
				if (!modifier->Cast<DistinctModifier>().distinct_on_targets.empty()) {
					return false;
				}
			} else if (modifier->type != ResultModifierType::ORDER_MODIFIER) {
				return false;
			}
		}
		bool window = false;
		vector<reference<const FunctionExpression>> functions;
		ForEachExpression(select, [&](ParsedExpression &expression) {
			window = window || expression.IsWindow();
			CollectFunctions(expression, functions);
		});
		return !window && AreConsistentScalarFunctions(context, functions);
	}

	DeltaTaint TaintOf(QueryNode &node) {
		if (node.type == QueryNodeType::SET_OPERATION_NODE) {
			auto &set_operation = node.Cast<SetOperationNode>();
			auto result = DeltaTaint::NONE;
			for (auto &child : set_operation.children) {
				result = std::max(result, TaintOf(*child));
			}
			return result != DeltaTaint::NONE && IsSetDifference(set_operation) ? DeltaTaint::DERIVED : result;
		}
		if (node.type != QueryNodeType::SELECT_NODE) {
			return DeltaTaint::NONE;
		}
		auto &select = node.Cast<SelectNode>();
		auto result = select.from_table ? TaintOf(*select.from_table) : DeltaTaint::NONE;
		ForEachExpression(select, [&](ParsedExpression &expression) {
			ParsedExpressionIterator::VisitExpressionClassMutable(
			    expression, ExpressionClass::SUBQUERY, [&](ParsedExpression &subquery) {
				    if (TaintOf(*subquery.Cast<SubqueryExpression>().Subquery()->node) != DeltaTaint::NONE) {
					    result = DeltaTaint::DERIVED;
				    }
			    });
		});
		return result == DeltaTaint::CHANGED_ROWS && !IsRowLocal(select) ? DeltaTaint::DERIVED : result;
	}

	DeltaTaint TaintOf(TableRef &ref) {
		switch (ref.type) {
		case TableReferenceType::BASE_TABLE: {
			auto &table = ref.Cast<BaseTableRef>();
			auto cte = Cte(table);
			return IsProbe(table) ? DeltaTaint::CHANGED_ROWS : cte ? cte->taint : DeltaTaint::NONE;
		}
		case TableReferenceType::JOIN: {
			auto &join = ref.Cast<JoinRef>();
			auto left = TaintOf(*join.left);
			auto right = TaintOf(*join.right);
			if ((IsNullSupplying(join.type, false) && left != DeltaTaint::NONE) ||
			    (IsNullSupplying(join.type, true) && right != DeltaTaint::NONE)) {
				return DeltaTaint::DERIVED;
			}
			return std::max(left, right);
		}
		case TableReferenceType::SUBQUERY:
			return TaintOf(*ref.Cast<SubqueryRef>().subquery->node);
		default:
			return DeltaTaint::NONE;
		}
	}

	//! `input CROSS JOIN (VALUES ...) alias(column)`, one row per code: T = TRUE, F = FALSE, N = NULL.
	static unique_ptr<TableRef> CrossJoinValues(unique_ptr<TableRef> input, const char *alias, const char *column,
	                                            const string &codes) {
		auto values = make_uniq<ExpressionListRef>();
		values->alias = Identifier(alias);
		values->expected_names.emplace_back(column);
		for (auto code : codes) {
			values->values.emplace_back();
			values->values.back().push_back(code == 'N' ? ConstantExpression::Null()
			                                            : ConstantExpression::Boolean(code == 'T'));
		}
		auto cross = make_uniq<JoinRef>(JoinRefType::CROSS);
		cross->left = std::move(input);
		cross->right = std::move(values);
		return std::move(cross);
	}

	//! `top`: the FROM clause of a SELECT, where RewriteNullExtension rewrites an outer join.
	bool Rewrite(unique_ptr<TableRef> &ref, bool top) {
		if (ref->type == TableReferenceType::SUBQUERY) {
			return Rewrite(*ref->Cast<SubqueryRef>().subquery->node, false);
		}
		if (ref->type != TableReferenceType::JOIN) {
			return true;
		}
		has_join = true;
		auto &join = ref->Cast<JoinRef>();
		bool right_may_change = MayChange(*join.right);
		idx_t before = rewrites;
		if (!Rewrite(join.left, false)) {
			return false;
		}
		bool left_rewritten = rewrites != before || ReadsRewrite(*join.left);
		before = rewrites;
		if (!Rewrite(join.right, false)) {
			return false;
		}
		bool right_rewritten = rewrites != before || ReadsRewrite(*join.right);
		// Superset rows on the null-supplying side hide the null-extended rows of the view.
		if ((right_rewritten && IsNullSupplying(join.type, true)) ||
		    (left_rewritten && IsNullSupplying(join.type, false))) {
			return false;
		}
		if (IsNullSupplying(join.type, true) || IsNullSupplying(join.type, false)) {
			// RewriteNullExtension recovers the null extension a widened null-supplying side hides.
			// It rewrites a SELECT's FROM join; a nested one falls back to the current-view diff.
			row_local_view = row_local_view && join.ref_type == JoinRefType::REGULAR && join.condition;
			auto plan = PlanNullExtension(join);
			return !plan.rewrite || (top && plan.supported);
		}
		bool filtering = join.ref_type == JoinRefType::REGULAR &&
		                 (join.type == JoinType::SEMI || join.type == JoinType::ANTI || join.type == JoinType::MARK);
		if (!filtering) {
			// A shared CTE can make one substituted occurrence feed both join inputs.
			// Reading changed rows on both sides misses pairs with an unchanged row.
			return join.type != JoinType::INNER || TaintOf(*join.left) == DeltaTaint::NONE ||
			       TaintOf(*join.right) == DeltaTaint::NONE;
		}
		auto left = TaintOf(*join.left);
		auto right = TaintOf(*join.right);
		if ((left != DeltaTaint::NONE && right != DeltaTaint::NONE) || left == DeltaTaint::DERIVED ||
		    right == DeltaTaint::DERIVED) {
			return false;
		}
		if ((right != DeltaTaint::NONE && join.type == JoinType::SEMI) ||
		    (right == DeltaTaint::NONE && !right_may_change)) {
			return true;
		}
		rewrites++;
		bool mark = join.type == JoinType::MARK;
		if (right == DeltaTaint::NONE) {
			ref = std::move(join.left);
		} else if (!mark) {
			join.type = JoinType::SEMI;
		}
		if (mark) {
			// A kept MARK join stays a hash join; its marker then filters the affected rows.
			uses_mark_probe |= right != DeltaTaint::NONE;
			pending_markers.push_back(right != DeltaTaint::NONE);
			ref = CrossJoinValues(std::move(ref), "openivm_any_mark", ANY_MARKER, "TFN");
		}
		return true;
	}

	ClientContext &context;
	vector<QualifiedName> changed_sources;
	optional_ptr<TableRef> source;
	case_insensitive_map_t<CteState> ctes;
	case_insensitive_map_t<vector<Identifier>> cte_columns;
	unordered_set<string> null_side_ctes;
	//! The SELECT being rewritten is read by a null-supplying input of an outer join.
	bool in_null_side = false;
	//! Per rewritten MARK join: whether the enclosing SELECT keeps only rows whose marker is not FALSE.
	vector<bool> pending_markers;
};

// TRY is scalar and cannot contain a volatile function or a subquery. A macro can
// stand for any of those, so check its expression and defaults before wrapping it.
static bool CanGuardExpression(ClientContext &context, const ParsedExpression &expression,
                               unordered_set<const MacroFunction *> &expanding) {
	if (expression.IsWindow() || expression.HasSubquery()) {
		return false;
	}
	if (expression.GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto &call = expression.Cast<FunctionExpression>();
		EntryLookupInfo lookup(CatalogType::SCALAR_FUNCTION_ENTRY, call.GetQualifiedName());
		auto entry = Catalog::GetEntry(context, lookup, OnEntryNotFound::RETURN_NULL);
		if (!entry) {
			return false;
		}
		if (entry->type == CatalogType::SCALAR_FUNCTION_ENTRY) {
			auto &overloads = entry->Cast<ScalarFunctionCatalogEntry>().functions.functions;
			if (std::any_of(overloads.begin(), overloads.end(), [](const auto &overload) {
				    return overload->GetStability() == FunctionStability::VOLATILE;
			    })) {
				return false;
			}
		} else if (entry->type == CatalogType::MACRO_ENTRY) {
			for (auto &definition : entry->Cast<ScalarMacroCatalogEntry>().macros) {
				if (!expanding.insert(definition.get()).second) {
					return false;
				}
				auto &macro = definition->Cast<ScalarMacroFunction>();
				bool safe = CanGuardExpression(context, *macro.expression, expanding);
				for (auto &parameter : macro.default_parameters) {
					safe = safe && CanGuardExpression(context, *parameter.second, expanding);
				}
				expanding.erase(definition.get());
				if (!safe) {
					return false;
				}
			}
		} else {
			return false;
		}
	}
	bool safe = true;
	ParsedExpressionIterator::EnumerateChildren(expression, [&](const ParsedExpression &child) {
		safe = safe && CanGuardExpression(context, child, expanding);
	});
	return safe;
}

// Rows the rewrite adds were never evaluated by the view, so an expression over them may fail
// (e.g. a cast of a value the view always filtered out). Rows of the view's old or new state
// evaluate as before; TRY only turns failures on the added rows into NULL.
static bool GuardExpression(ClientContext &context, unique_ptr<ParsedExpression> &expression, bool guard_groups) {
	if (expression->IsScalar() && !expression->HasSubquery()) {
		return false;
	}
	bool guarded = false;
	auto guard_child = [&](unique_ptr<ParsedExpression> &child) {
		guarded |= GuardExpression(context, child, guard_groups);
	};
	auto expression_class = expression->GetExpressionClass();
	bool may_fail = expression_class == ExpressionClass::FUNCTION ||
	                (expression_class == ExpressionClass::CAST && !expression->Cast<CastExpression>().IsTryCast());
	if (expression_class == ExpressionClass::SUBQUERY) {
		ParsedExpressionIterator::EnumerateQueryNodeChildren(*expression->Cast<SubqueryExpression>().Subquery()->node,
		                                                     guard_child);
	}
	if (may_fail) {
		unordered_set<const MacroFunction *> expanding;
		context.RunFunctionInTransaction([&] { may_fail = CanGuardExpression(context, *expression, expanding); });
	}
	if (!may_fail) {
		ParsedExpressionIterator::EnumerateChildren(*expression, guard_child);
		return guarded;
	}
	if (guard_groups) {
		// A group expression can also be a subtree of a larger SELECT expression.
		// Guard both occurrences the same way so the binder can still match them.
		ParsedExpressionIterator::EnumerateChildren(*expression, guard_child);
	}
	// Keep the output name; GROUP BY matches select-list expressions regardless of alias.
	auto name = expression->GetName();
	expression->ClearAlias();
	expression = make_uniq<OperatorExpression>(ExpressionType::OPERATOR_TRY, std::move(expression));
	expression->SetAlias(std::move(name));
	return true;
}

struct FilteringJoinVariant {
	//! A SEMI/ANTI/MARK or outer join: old tuples can need deleted rows of other sources.
	bool has_join = false;
	//! Widening with deleted rows is sound only when every input below the root is row-local.
	bool row_local_view = false;
};

static bool DeduplicationMayChangeIdentity(const LogicalOperator &node, const string &collation) {
	bool deduplicates =
	    node.type == LogicalOperatorType::LOGICAL_DISTINCT ||
	    (node.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY && node.expressions.empty() &&
	     !node.Cast<LogicalAggregate>().groups.empty()) ||
	    (node.type == LogicalOperatorType::LOGICAL_UNION && !node.Cast<LogicalSetOperation>().setop_all);
	if (deduplicates && std::any_of(node.types.begin(), node.types.end(), [&](const LogicalType &type) {
		    return SqlUtils::EqualityCanHideValueIdentity(type) || SqlUtils::ContainsCollatedString(type, collation);
	    })) {
		return true;
	}
	return std::any_of(node.children.begin(), node.children.end(),
	                   [&](const auto &child) { return DeduplicationMayChangeIdentity(*child, collation); });
}

static bool DeduplicationMayChangeIdentity(ClientContext &context, SelectStatement &query) {
	bool result = false;
	context.RunFunctionInTransaction([&] {
		Planner planner(context);
		planner.CreatePlan(query.Copy());
		planner.plan->ResolveOperatorTypes();
		result = DeduplicationMayChangeIdentity(*planner.plan, Settings::Get<DefaultCollationSetting>(context));
	});
	return result;
}

// Whether the view may join a derived input or contain a filtering/outer join. A false positive only costs a parse.
static bool MayHaveAffectedVariantRewrite(const string &sql) {
	auto lower = StringUtil::Lower(sql);
	return StringUtil::Contains(lower, "join") || StringUtil::Contains(lower, "(type mark)");
}

// A joined derived input must produce row deltas, even when its plan was stored as an
// aggregate or a window by LPTS. Trace the CTE references as well as inline subqueries.
enum class ProjectionInput : uint8_t { ROW_LOCAL, DERIVED, JOINED_DERIVED };
using ProjectionCteInputs = case_insensitive_map_t<ProjectionInput>;

static ProjectionInput ReadProjectionInput(QueryNode &node, const ProjectionCteInputs &parent_ctes);

static ProjectionInput ReadProjectionInput(TableRef &ref, const ProjectionCteInputs &ctes) {
	switch (ref.type) {
	case TableReferenceType::BASE_TABLE: {
		auto &table = ref.Cast<BaseTableRef>();
		if (!table.GetQualifiedName().Schema().GetIdentifierName().empty()) {
			return ProjectionInput::ROW_LOCAL;
		}
		auto cte = ctes.find(table.Table().GetIdentifierName());
		return cte == ctes.end() ? ProjectionInput::ROW_LOCAL : cte->second;
	}
	case TableReferenceType::SUBQUERY:
		return ReadProjectionInput(*ref.Cast<SubqueryRef>().subquery->node, ctes);
	case TableReferenceType::JOIN: {
		auto &join = ref.Cast<JoinRef>();
		auto children = std::max(ReadProjectionInput(*join.left, ctes), ReadProjectionInput(*join.right, ctes));
		if (join.type == JoinType::INNER && children == ProjectionInput::DERIVED) {
			return ProjectionInput::JOINED_DERIVED;
		}
		// FULL JOIN projections use the hidden keys in BuildFullOuterProjectionRefresh.
		if (join.type == JoinType::LEFT || join.type == JoinType::RIGHT) {
			return std::max(children, ProjectionInput::DERIVED);
		}
		return children;
	}
	default:
		return ProjectionInput::ROW_LOCAL;
	}
}

static ProjectionInput ReadProjectionInput(QueryNode &node, const ProjectionCteInputs &parent_ctes) {
	ProjectionCteInputs nested_ctes;
	if (!node.cte_map.map.empty()) {
		nested_ctes = parent_ctes;
		for (auto &cte : node.cte_map.map) {
			auto input = ReadProjectionInput(*cte.second->query_node, nested_ctes);
			nested_ctes[cte.first.GetIdentifierName()] = input;
		}
	}
	auto &ctes = node.cte_map.map.empty() ? parent_ctes : nested_ctes;
	auto result = ProjectionInput::ROW_LOCAL;
	if (node.type == QueryNodeType::SET_OPERATION_NODE) {
		auto &setop = node.Cast<SetOperationNode>();
		result = setop.setop_all ? ProjectionInput::ROW_LOCAL : ProjectionInput::DERIVED;
		for (auto &child : setop.children) {
			result = std::max(result, ReadProjectionInput(*child, ctes));
		}
	} else if (node.type == QueryNodeType::SELECT_NODE) {
		auto &select = node.Cast<SelectNode>();
		if (select.from_table) {
			result = ReadProjectionInput(*select.from_table, ctes);
		}
		if (DeduplicatesRows(select) || std::any_of(select.select_list.begin(), select.select_list.end(),
		                                            [](const auto &expression) { return expression->IsWindow(); })) {
			result = std::max(result, ProjectionInput::DERIVED);
		}
	}
	return result;
}

bool HasDerivedProjectionJoinInput(const string &sql, bool has_outer_join) {
	auto lower = StringUtil::Lower(sql);
	auto first_join = lower.find("join");
	if (first_join == string::npos ||
	    !(StringUtil::Contains(lower, "group") || StringUtil::Contains(lower, "distinct") ||
	      StringUtil::Contains(lower, "over") || StringUtil::Contains(lower, "union") ||
	      (has_outer_join && lower.find("join", first_join + 4) != string::npos))) {
		return false;
	}
	auto view = SqlUtils::TryParseSelect(sql);
	return view && ReadProjectionInput(*view->node, {}) == ProjectionInput::JOINED_DERIVED;
}

// Makes every `(SELECT * FROM DELTA_PROBE)` read the delta rows instead.
static void ReplaceDeltaProbe(QueryNode &node, TableRef &delta) {
	ParsedExpressionIterator::EnumerateQueryNodeChildren(
	    node,
	    [&](unique_ptr<ParsedExpression> &expression) {
		    ParsedExpressionIterator::VisitExpressionClassMutable(
		        *expression, ExpressionClass::SUBQUERY, [&](ParsedExpression &subquery) {
			        ReplaceDeltaProbe(*subquery.Cast<SubqueryExpression>().Subquery()->node, delta);
		        });
	    },
	    [&](TableRef &ref) {
		    if (ref.type != TableReferenceType::SUBQUERY) {
			    return;
		    }
		    auto &probe = *ref.Cast<SubqueryRef>().subquery->node;
		    if (probe.type != QueryNodeType::SELECT_NODE) {
			    return;
		    }
		    auto &from = probe.Cast<SelectNode>().from_table;
		    if (from && from->type == TableReferenceType::BASE_TABLE && IsProbe(from->Cast<BaseTableRef>())) {
			    from = delta.Copy();
		    }
	    });
}

// The FROM of `SELECT * FROM <sql>`, or null when it does not parse.
static unique_ptr<TableRef> ParseTableRef(const string &sql) {
	auto parser = Parser::GetBuiltinParser();
	try {
		parser.ParseQuery("SELECT * FROM " + sql);
	} catch (const std::exception &) {
		return nullptr;
	}
	auto &node = *parser.statements[0]->Cast<SelectStatement>().node;
	return node.type == QueryNodeType::SELECT_NODE ? std::move(node.Cast<SelectNode>().from_table) : nullptr;
}

// Rewrites a variant with DELTA_PROBE in place of one source occurrence and substitutes the delta.
// Sets `variant_sql` only when the rewriter changed it. False when no superset can be derived.
static bool RewriteAffectedVariant(ClientContext &context, SelectStatement &variant, TableRef &delta,
                                   optional_ptr<TableRef> source, const vector<QualifiedName> &changed_sources,
                                   bool may_widen, SqlDialect dialect, FilteringJoinVariant &result,
                                   string &variant_sql) {
	auto &root = *variant.node;
	FilteringJoinAffectedRewriter rewriter(context, changed_sources, source);
	if (!rewriter.Rewrite(root, true) || (dialect == SqlDialect::SPARK && rewriter.uses_mark_probe)) {
		return false;
	}
	result.has_join = rewriter.has_join;
	result.row_local_view = rewriter.row_local_view;
	bool rewritten = rewriter.rewrites > 0 || rewriter.null_extended;
	bool widens = may_widen && result.has_join && result.row_local_view;
	bool guarded = false;
	if (rewritten || widens) {
		OPENIVM_DEBUG_PRINT("[CompileGroupRecompute] Rewrote %llu affected-row operations over a delta\n",
		                    static_cast<unsigned long long>(rewriter.rewrites));
		// The condition of a single rewritten outer join still compares the original row pairs
		// unless a filter was dropped or another input was widened.
		bool exempt = !widens && rewriter.rewrites == 0 && rewriter.null_extended_conditions.size() == 1;
		ParsedExpressionIterator::EnumerateQueryNodeChildren(root, [&](unique_ptr<ParsedExpression> &expression) {
			if (!exempt || !rewriter.null_extended_conditions.count(expression.get())) {
				guarded |= GuardExpression(context, expression, rewriter.has_group_expressions);
			}
		});
		if (guarded && dialect == SqlDialect::SPARK) {
			return false; // Spark has no generic TRY.
		}
	}
	if (rewritten || guarded) {
		ReplaceDeltaProbe(root, delta);
		variant_sql = variant.ToString();
	}
	return true;
}

static bool HasExpressionSubquery(QueryNode &node) {
	bool found = false;
	ParsedExpressionIterator::EnumerateQueryNodeChildren(
	    node, [&](unique_ptr<ParsedExpression> &expression) { found = found || expression->HasSubquery(); },
	    [](TableRef &) {});
	return found;
}

// A source's references in the text order SqlUtils::ReplaceEachTableReference numbers them, which
// the visit follows when no expression holds a subquery. Empty when one has an AT clause, which the
// textual substitution keeps beside its replacement.
static vector<reference<unique_ptr<TableRef>>> CollectSourceOccurrences(SelectStatement &statement,
                                                                        const QualifiedName &source) {
	vector<reference<unique_ptr<TableRef>>> occurrences;
	bool time_travel = false;
	SqlUtils::RewriteSourceReferences(statement, [&](unique_ptr<TableRef> &ref) {
		auto &table = ref->Cast<BaseTableRef>();
		if (MatchesSourceName(table.GetQualifiedName(), source)) {
			time_travel = time_travel || table.at_clause;
			occurrences.emplace_back(ref);
		}
	});
	return time_travel ? vector<reference<unique_ptr<TableRef>>>() : occurrences;
}

// `(SELECT * FROM DELTA_PROBE) AS <alias>`, keeping the reference's alias or implicit alias.
static void ReplaceWithDeltaProbe(unique_ptr<TableRef> &ref) {
	auto probe = make_uniq<SelectNode>();
	probe->select_list.push_back(make_uniq<StarExpression>());
	auto probe_table = make_uniq<BaseTableRef>();
	probe_table->SetTable(Identifier(DELTA_PROBE));
	probe->from_table = std::move(probe_table);
	auto statement = make_uniq<SelectStatement>();
	statement->node = std::move(probe);
	auto alias = ref->alias.empty() ? ref->Cast<BaseTableRef>().Table() : ref->alias;
	auto subquery = make_uniq<SubqueryRef>(std::move(statement), alias);
	subquery->column_name_alias = std::move(ref->column_name_alias);
	ref = std::move(subquery);
}

static string AffectedGroupFilter(const string &affected_temp, const vector<string> &group_columns,
                                  SqlDialect dialect) {
	return "EXISTS (\n  SELECT 1 FROM " + affected_temp + " AS openivm_aff WHERE " +
	       SqlUtils::BuildNullSafeKeyPredicate(group_columns, "openivm_aff.", "openivm_target.", dialect) + "\n)";
}

// Materializes the affected groups, replaces their rows with the recomputed ones, and emits the
// exact old/new rows of those groups into the view delta for downstream views.
static string BuildAffectedGroupCascadeSQL(const string &view_name, const string &data_table,
                                           const string &recompute_query, const string &affected_temp,
                                           const string &affected_subquery, const vector<string> &group_columns,
                                           const string &catalog_prefix, SqlDialect dialect) {
	string delta_table = catalog_prefix + SqlUtils::QuoteIdentifier(SqlUtils::DeltaName(view_name));
	string old_temp = SqlUtils::QuoteIdentifier(string(openivm::TEMP_TABLE_PREFIX) + view_name);
	string new_temp = SqlUtils::QuoteIdentifier("openivm_new_" + view_name);
	old_temp = QualifySparkRefreshStage(old_temp, data_table, dialect);
	new_temp = QualifySparkRefreshStage(new_temp, data_table, dialect);
	return BuildRefreshStageSQL(affected_temp, affected_subquery, dialect) +
	       BuildSnapshotDeltaRefreshSQL(data_table, recompute_query, delta_table, old_temp, new_temp,
	                                    AffectedGroupFilter(affected_temp, group_columns, dialect), false, dialect) +
	       "DROP TABLE IF EXISTS " + affected_temp + ";\n";
}

static string BuildAffectedGroupRecomputeSQL(const string &view_name, const string &data_table,
                                             const string &view_query_sql, const string &affected_subquery,
                                             const string &affected_temp, const vector<string> &keys,
                                             const GroupRecomputeOutputOptions &output, SqlDialect dialect) {
	string recompute_temp = output.indexed ? SqlUtils::QuoteIdentifier("openivm_recompute_" + view_name) : "";
	if (output.publication_scope) {
		output.publication_scope->columns = keys;
	}
	auto match = SqlUtils::BuildNullSafeKeyPredicate(keys, "openivm_aff.", "openivm_tgt.", dialect);
	const vector<string> no_keys;
	return BuildAffectedKeyRefreshSQL(data_table, view_query_sql, affected_subquery, "openivm_tgt", "AS openivm_tgt",
	                                  "openivm_aff", match, match, affected_temp, output.indexed ? keys : no_keys,
	                                  recompute_temp, output.publication_scope, output.data_columns, dialect,
	                                  /*replace_affected_table=*/true, output.data_column_types);
}

// Columns whose equal values can differ in representation (-0.0 and 0.0), so the current diff
// also replaces groups whose rows change only in such a value.
static string RepresentationWitnesses(ClientContext &context, const string &data_table, SqlDialect dialect) {
	auto table = ParseTableRef(data_table);
	string witnesses;
	if (!table || table->type != TableReferenceType::BASE_TABLE) {
		return witnesses;
	}
	context.RunFunctionInTransaction([&] {
		EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, table->Cast<BaseTableRef>().GetQualifiedName());
		auto entry = Catalog::GetEntry(context, lookup, OnEntryNotFound::RETURN_NULL);
		if (!entry || entry->type != CatalogType::TABLE_ENTRY) {
			return;
		}
		for (auto &column : entry->Cast<TableCatalogEntry>().GetColumns().Logical()) {
			auto name = SqlUtils::QuoteIdentifier(column.GetName().GetIdentifierName(), dialect);
			auto type = column.GetType();
			auto witness = SqlUtils::ValueIdentitySQL(name, type);
			if (dialect != SqlDialect::DUCKDB && StringUtil::StartsWith(witness, "openivm_internal_value_key(")) {
				if (dialect == SqlDialect::SPARK) {
					auto spark_name = DialectQuoteIdent(column.GetName().GetIdentifierName(), dialect);
					witness = type.id() == LogicalTypeId::INTERVAL ? "CAST(" + spark_name + " AS STRING)"
					                                               : SqlUtils::SparkFloatingValueSQL(spark_name, type);
					if (witness != spark_name) {
						witnesses += ", " + witness;
						continue;
					}
				}
				throw NotImplementedException(
				    "Lossless group-recompute identity for this type requires native DuckDB execution");
			}
			if (!witness.empty()) {
				witnesses += ", " + witness;
			}
		}
	});
	return witnesses;
}

static string BuildCurrentDiffGroupRecomputeSQL(const string &view_name, const string &data_table,
                                                const string &view_query_sql, const vector<string> &group_columns,
                                                const RowIdentity &identity, const string &catalog_prefix = "",
                                                bool emit_cascade_delta = false, const string &witnesses = "",
                                                const GroupRecomputeOutputOptions &output = {}) {
	auto dialect = identity.dialect;
	string current_temp = SqlUtils::QuoteIdentifier("openivm_current_" + view_name);
	current_temp = QualifySparkRefreshStage(current_temp, data_table, dialect);
	string affected_temp = SqlUtils::QuoteIdentifier("openivm_affected_" + view_name);
	affected_temp = QualifySparkRefreshStage(affected_temp, data_table, dialect);
	// A group whose stored row differs only by case under the view's collation has still changed.
	string rows = identity.DiffSelect(group_columns) + witnesses + " FROM ";
	string changed_groups = "SELECT DISTINCT " + SqlUtils::JoinQuotedColumns(group_columns, dialect) + "\nFROM (\n  (" +
	                        rows + current_temp + " EXCEPT ALL " + rows + data_table + ")\n  UNION ALL\n  (" + rows +
	                        data_table + " EXCEPT ALL " + rows + current_temp + ")\n) openivm_changed";
	string current_rows = "SELECT * FROM " + current_temp;
	string sql = BuildRefreshStageSQL(current_temp, view_query_sql, dialect);
	if (emit_cascade_delta) {
		sql += BuildAffectedGroupCascadeSQL(view_name, data_table, current_rows, affected_temp, changed_groups,
		                                    group_columns, catalog_prefix, dialect);
	} else {
		sql += BuildAffectedGroupRecomputeSQL(view_name, data_table, current_rows, changed_groups, affected_temp,
		                                      group_columns, output, dialect);
	}
	return sql + "DROP TABLE IF EXISTS " + current_temp + ";\n";
}

static string BuildUpdatedAggregateColumn(const string &col) {
	return "COALESCE(v." + col + " + d." + col + ", v." + col + ", d." + col + ")";
}

static string BuildNullableSum(const string &sum_expr, const string &count_expr) {
	return "CASE WHEN " + count_expr + " = 0 THEN NULL ELSE " + sum_expr + " END";
}

static string BuildNullSafeExtremumUpdate(const string &col, const string &fn) {
	return "CASE WHEN v." + col + " IS NULL THEN d." + col + " WHEN d." + col + " IS NULL THEN v." + col + " ELSE " +
	       fn + "(v." + col + ", d." + col + ") END";
}

static string SubstituteDerivedOutputColumns(const string &expression_sql,
                                             const unordered_map<string, string> &replacements) {
	const string prefix = "SELECT ";
	auto parser = Parser::GetBuiltinParser();
	parser.ParseQuery(prefix + expression_sql);
	D_ASSERT(parser.statements.size() == 1);
	auto &select = parser.statements[0]->Cast<SelectStatement>().node->Cast<SelectNode>();
	D_ASSERT(select.select_list.size() == 1);
	vector<pair<QueryLocation, const string *>> edits;
	ParsedExpressionIterator::VisitExpressionMutable<ColumnRefExpression>(
	    *select.select_list[0], [&](ColumnRefExpression &column) {
		    if (column.IsQualified()) {
			    return;
		    }
		    auto replacement = replacements.find(column.GetColumnName().GetIdentifierName());
		    if (replacement != replacements.end()) {
			    auto location = column.GetQueryLocation();
			    D_ASSERT(location.IsValid() && location.length > 0 && location.Start() >= prefix.size());
			    edits.emplace_back(location, &replacement->second);
		    }
	    });
	// Only column-reference spans are replaced. Preserve named argument labels,
	// type-field names, literals, and function syntax verbatim.
	std::sort(edits.begin(), edits.end(),
	          [](const auto &left, const auto &right) { return left.first.Start() > right.first.Start(); });
	string result = expression_sql;
	for (auto &edit : edits) {
		result.replace(edit.first.Start() - prefix.size(), edit.first.length, "(" + *edit.second + ")");
	}
	return result;
}

static string BuildAvgFormula(const string &sum_expr, const string &count_expr) {
	return sum_expr + "::DOUBLE / NULLIF(" + count_expr + ", 0)";
}

// NULL when there are too few rows (none for population, one or fewer for sample), matching the native
// aggregates. GREATEST clamps tiny negative variances from floating-point cancellation before sqrt().
// Per-alias flags decoded from a STDDEV/VARIANCE sum-of-squares prefix.
struct VarianceKind {
	bool needs_sqrt;    // true if stddev (not variance)
	bool is_population; // true if population variant
};

static string BuildGuardedVarianceFormula(const string &sum_expr, const string &sum_sq_expr, const string &count_expr,
                                          const VarianceKind &kind) {
	string denom = kind.is_population ? count_expr : "(" + count_expr + " - 1)";
	string variance = "GREATEST(((" + sum_sq_expr + ") - (" + sum_expr + ") * (" + sum_expr + ") / (" + count_expr +
	                  ")) / " + denom + ", 0::DOUBLE)";
	return "CASE WHEN " + count_expr + " > " + (kind.is_population ? "0" : "1") + " THEN " +
	       (kind.needs_sqrt ? "sqrt(" + variance + ")" : variance) + " ELSE NULL END";
}

/// Detect AVG and STDDEV/VARIANCE decomposition columns from the column list.
/// AVG(x) is stored as openivm_sum_<alias>, openivm_count_<alias>, and <alias>.
/// STDDEV/VARIANCE(x) adds a sum-of-squares column with a prefix encoding the
/// function type:
///   openivm_sum_sq_  = stddev_samp (apply sqrt, denominator N-1)
///   openivm_var_sq_  = var_samp    (no sqrt, denominator N-1)
///   openivm_sum_sqp_ = stddev_pop  (apply sqrt, denominator N)
///   openivm_var_sqp_ = var_pop     (no sqrt, denominator N)
struct DerivedAggDecomposition {
	unordered_set<string> derived_cols;        // aliases to skip in MERGE
	unordered_map<string, string> sum_cols;    // alias → openivm_sum_<alias>
	unordered_map<string, string> sum_sq_cols; // alias → openivm_*_sq*_<alias>
	unordered_map<string, string> count_cols;  // alias → openivm_count_<alias>
	// Per-alias flags decoded from the sum_sq prefix; set for every alias in sum_sq_cols
	unordered_map<string, VarianceKind> variance_kinds;
};

/// Try to match a column against a prefix. Returns the alias suffix if matched,
/// empty string otherwise.
static string MatchPrefix(const string &col, const string &prefix) {
	if (col.size() > prefix.size() && col.substr(0, prefix.size()) == prefix) {
		return col.substr(prefix.size());
	}
	return "";
}

static bool IsDecomposedAggregateType(const string &aggregate_type) {
	static const unordered_set<string> DECOMPOSED_TYPES = {"avg",      "stddev",   "stddev_samp", "stddev_pop",
	                                                       "variance", "var_samp", "var_pop"};
	return DECOMPOSED_TYPES.count(aggregate_type);
}

static DerivedAggDecomposition DetectDerivedAggColumns(const vector<string> &columns) {
	enum class HelperKind { SUM_SQ, SUM, COUNT };
	struct HelperPrefix {
		const char *prefix;
		HelperKind kind;
		VarianceKind variance;
	};
	// Sum-of-squares prefixes extend openivm_sum_/openivm_var_, so they must match before SUM.
	static const HelperPrefix PREFIXES[] = {
	    {openivm::SUM_SQP_COL_PREFIX, HelperKind::SUM_SQ, {true, true}},
	    {openivm::VAR_SQP_COL_PREFIX, HelperKind::SUM_SQ, {false, true}},
	    {openivm::SUM_SQ_COL_PREFIX, HelperKind::SUM_SQ, {true, false}},
	    {openivm::VAR_SQ_COL_PREFIX, HelperKind::SUM_SQ, {false, false}},
	    {openivm::SUM_COL_PREFIX, HelperKind::SUM, {false, false}},
	    {openivm::COUNT_COL_PREFIX, HelperKind::COUNT, {false, false}},
	};
	DerivedAggDecomposition result;
	for (auto &col : columns) {
		for (auto &entry : PREFIXES) {
			string alias = MatchPrefix(col, entry.prefix);
			if (alias.empty()) {
				continue;
			}
			if (entry.kind == HelperKind::SUM_SQ) {
				result.sum_sq_cols[alias] = col;
				result.variance_kinds[alias] = entry.variance;
			} else {
				(entry.kind == HelperKind::SUM ? result.sum_cols : result.count_cols)[alias] = col;
			}
			break;
		}
	}
	// A column is derived if it has at least SUM + COUNT
	for (auto &entry : result.sum_cols) {
		if (result.count_cols.count(entry.first)) {
			result.derived_cols.insert(entry.first);
		}
	}
	return result;
}

const string &IndexedStateColumn(const vector<string> &columns, const string &state_column, const string &prefix) {
	D_ASSERT(StringUtil::StartsWith(state_column, prefix));
	idx_t index = 0;
	if (state_column.size() == prefix.size()) {
		throw InternalException("Invalid indexed aggregate state column '%s'", state_column);
	}
	for (idx_t i = prefix.size(); i < state_column.size(); i++) {
		if (!std::isdigit(static_cast<unsigned char>(state_column[i])) ||
		    index > (std::numeric_limits<idx_t>::max() - (state_column[i] - '0')) / 10) {
			throw InternalException("Invalid indexed aggregate state column '%s'", state_column);
		}
		index = index * 10 + state_column[i] - '0';
	}
	if (index >= columns.size()) {
		throw InternalException("Invalid indexed aggregate state column '%s'", state_column);
	}
	return columns[index];
}

unordered_map<string, string> IndexedStateColumnMap(const vector<string> &columns, const string &prefix) {
	unordered_map<string, string> result;
	for (auto &column : columns) {
		if (StringUtil::StartsWith(column, prefix)) {
			result[IndexedStateColumn(columns, column, prefix)] = column;
		}
	}
	return result;
}

unordered_map<string, string> DetectIndexedStateColumns(const vector<string> &columns, const string &prefix,
                                                        SqlDialect dialect) {
	unordered_map<string, string> result;
	for (auto &entry : IndexedStateColumnMap(columns, prefix)) {
		result[SqlUtils::QuoteIdentifier(entry.first, dialect)] = SqlUtils::QuoteIdentifier(entry.second, dialect);
	}
	return result;
}

static string NonFiniteAggregatePredicate(const vector<string> &columns,
                                          const std::function<string(const string &)> &value, SqlDialect dialect) {
	vector<string> tests;
	for (auto &column : columns) {
		auto expression = value(column);
		if (dialect == SqlDialect::DUCKDB) {
			tests.push_back("NOT isfinite(" + expression + ")");
		} else if (dialect == SqlDialect::POSTGRES) {
			tests.push_back("((" + expression + ") = CAST('NaN' AS DOUBLE PRECISION) OR abs(" + expression +
			                ") = CAST('Infinity' AS DOUBLE PRECISION))");
		} else {
			tests.push_back("(isnan(" + expression + ") OR abs(" + expression + ") = CAST('Infinity' AS DOUBLE))");
		}
	}
	return StringUtil::Join(tests, " OR ");
}

static string NonFiniteAggregatePredicate(const vector<string> &columns, const string &alias, SqlDialect dialect) {
	return NonFiniteAggregatePredicate(
	    columns, [&](const string &column) { return alias + DialectQuoteIdent(column, dialect); }, dialect);
}

static string CompileNonFiniteAggregateRepair(const string &data_table, const string &view_query_sql,
                                              const string &delta, const string &timestamp_filter,
                                              const vector<string> &columns, const vector<string> &keys,
                                              const vector<string> &floating_states, NonFiniteRepairGuard guard,
                                              SqlDialect dialect, const AggregateRepairQueryRenderer &render_query,
                                              const unordered_map<string, string> &repaired_outputs = {}) {
	if (floating_states.empty() || view_query_sql.empty()) {
		return "";
	}
	auto key_match = [&](const string &left, const string &right) {
		if (keys.empty()) {
			return string("true");
		}
		return StringUtil::Join(keys, keys.size(), " AND ", [&](const string &key) {
			auto name = DialectQuoteIdent(key, dialect);
			return left + "." + name + " IS NOT DISTINCT FROM " + right + "." + name;
		});
	};
	vector<string> assignments;
	for (auto &column : columns) {
		if (std::find(keys.begin(), keys.end(), column) == keys.end() && column != openivm::MULTIPLICITY_COL) {
			auto name = DialectQuoteIdent(column, dialect);
			auto output = repaired_outputs.find(column);
			assignments.push_back(name + " = " +
			                      (output == repaired_outputs.end() ? "openivm_repaired." + name : output->second));
		}
	}
	// The materialized delta includes retractions caused by join membership.
	auto affected = "SELECT 1 FROM " + delta + " openivm_changed WHERE " + key_match("openivm_bad", "openivm_changed");
	if (!timestamp_filter.empty()) {
		affected += " AND (" + timestamp_filter + ")";
	}
	auto bad_state = NonFiniteAggregatePredicate(floating_states, "openivm_bad.", dialect);
	auto affected_bad_rows =
	    " FROM " + data_table + " openivm_bad WHERE (" + bad_state + ") AND EXISTS (" + affected + ")";
	auto affected_bad = "SELECT 1" + affected_bad_rows;
	string query;
	if (guard == NonFiniteRepairGuard::PROBE) {
		query = "SELECT EXISTS (" + affected_bad + ") AS " + NONFINITE_REPAIR_FLAG + ";\n";
	}
	if (guard != NonFiniteRepairGuard::NONE) {
		query += string(NONFINITE_REPAIR_MARKER) + "\n";
	}
	string scope_cte, scan_guard;
	if (dialect != SqlDialect::DUCKDB && render_query) {
		// Exports execute as SQL statements. Use the same runtime scope to guard source scans and repair rows.
		auto scope_columns = keys.empty() ? "1" : StringUtil::Join(keys, keys.size(), ", ", [&](const string &key) {
			return "openivm_bad." + DialectQuoteIdent(key, dialect);
		});
		scope_cte = "WITH openivm_repair_scope AS (SELECT " + scope_columns + affected_bad_rows + ") ";
		scan_guard = "EXISTS (SELECT 1 FROM openivm_repair_scope)";
		affected_bad = "SELECT 1 FROM openivm_repair_scope openivm_bad WHERE true";
		OPENIVM_DEBUG_PRINT("[UPSERT] Guarded compiled non-finite repair scans\n");
	}
	auto repair_source =
	    SqlUtils::StripTrailingSemicolon(render_query ? render_query(view_query_sql, scan_guard) : view_query_sql);
	return query + "MERGE INTO " + data_table + " openivm_target USING (" + scope_cte +
	       "SELECT openivm_fresh.* FROM (" + repair_source + ") openivm_fresh WHERE EXISTS (" + affected_bad + " AND " +
	       key_match("openivm_fresh", "openivm_bad") + ")) openivm_repaired ON " +
	       key_match("openivm_target", "openivm_repaired") + " WHEN MATCHED THEN UPDATE SET " +
	       StringUtil::Join(assignments, ", ") + ";\n";
}

// SQL equality merges -0.0 and +0.0 into one group, and neither the incremental MERGE nor the
// keyed upsert rewrites a matched key. Keep a stored zero key's sign while that sign has support and
// flip it once its last supporting row disappears. Only groups in the delta can lose support, which
// also keeps every flipped key inside the publication scope. Assigning the complete row lets the
// insert rule turn this into delete-and-insert, since an in-place update drops SQL-equal assignments.
// A nested key flips all its zeros to +0.0 once no row holds a -0.0 leaf, and to -0.0 once none holds a +0.0 one.
// Then every row agrees on the sign of every zero leaf; keys whose rows mix signs keep their representative.
string BuildGroupSignFixupSQL(const string &data_table, const vector<string> &keys, const vector<string> &aggregates,
                              const unordered_map<string, string> &group_sign_counts,
                              const unordered_map<string, string> &negative_zero_counts,
                              const unordered_map<string, string> &positive_zero_counts,
                              const std::function<LogicalType(const string &)> &key_type,
                              const string &group_count_column, const string &delta_rows, SqlDialect dialect,
                              const DerivedKeyOutput &derive) {
	vector<string> flips;
	vector<string> assignments;
	unordered_map<string, string> key_values;
	for (auto &key : keys) {
		auto quoted_key = SqlUtils::QuoteIdentifier(key, dialect);
		key_values[key] = quoted_key;
		auto negative_zeros = negative_zero_counts.find(key);
		auto positive_zeros = positive_zero_counts.find(key);
		if (negative_zeros != negative_zero_counts.end() && positive_zeros != positive_zero_counts.end() &&
		    dialect == SqlDialect::DUCKDB) {
			auto type = key_type(key);
			auto negative_count = SqlUtils::QuoteIdentifier(negative_zeros->second, dialect);
			auto positive_count = SqlUtils::QuoteIdentifier(positive_zeros->second, dialect);
			auto to_positive =
			    "(" + negative_count + " = 0 AND " + SqlUtils::NestedSignedZeroSQL(quoted_key, type, true) + ")";
			auto to_negative =
			    "(" + positive_count + " = 0 AND " + SqlUtils::NestedSignedZeroSQL(quoted_key, type, false) + ")";
			key_values[key] = SqlUtils::NestedZeroRepresentativeSQL(quoted_key, type, negative_count, positive_count);
			assignments.push_back(quoted_key + " = " + key_values[key]);
			flips.push_back(to_positive);
			flips.push_back(to_negative);
			continue;
		}
		auto count = group_sign_counts.find(key);
		if (count == group_sign_counts.end()) {
			assignments.push_back(quoted_key + " = " + quoted_key);
			continue;
		}
		if (group_count_column.empty()) {
			throw InternalException("Floating group key %s has no group count to anchor its sign", quoted_key);
		}
		auto negative = SqlUtils::QuoteIdentifier(count->second, dialect);
		auto is_negative = SqlUtils::NegativeZeroSQL(quoted_key, dialect);
		auto flip = "(" + quoted_key + " = 0 AND CASE WHEN " + negative + " = 0 THEN " + is_negative + " ELSE " +
		            negative + " = " + SqlUtils::QuoteIdentifier(group_count_column, dialect) + " AND NOT " +
		            is_negative + " END)";
		key_values[key] = "CASE WHEN " + flip + " THEN -" + quoted_key + " ELSE " + quoted_key + " END";
		assignments.push_back(quoted_key + " = " + key_values[key]);
		flips.push_back(flip);
	}
	if (flips.empty()) {
		return "";
	}
	// An output derived from the keys takes its value from the repaired keys: the MERGE's write of it can be
	// SQL-equal to the stored value, e.g. {'a': -0.0} over {'a': 0.0}, which an in-place update drops.
	for (auto &column : aggregates) {
		auto value = derive ? derive(column, key_values) : string();
		assignments.push_back(column + " = " + (value.empty() ? column : value));
	}
	OPENIVM_DEBUG_PRINT("[CompileAggregateGroups] maintaining zero signs of %zu floating keys\n", flips.size());
	return "UPDATE " + data_table + " AS openivm_target SET " + StringUtil::Join(assignments, ", ") + " WHERE (" +
	       StringUtil::Join(flips, " OR ") + ") AND EXISTS (SELECT 1 FROM " + delta_rows + " AND " +
	       SqlUtils::BuildNullSafeKeyPredicate(keys, "openivm_target.", "openivm_touched.", dialect) + ");\n";
}

string CompileAggregateGroups(const string &view_name, const vector<string> &column_names,
                              const AggregateGroupsOptions &options, AggregateGroupsOutcome *outcome) {
	const bool insert_only = options.insert_only;
	const bool has_minmax = options.has_minmax;
	auto &delta_ts_filter = options.delta_ts_filter;
	auto &aggregate_types = options.aggregate_types;
	auto is_preserved_side = [&](const string &c) {
		return std::find(options.preserved_side_cols.begin(), options.preserved_side_cols.end(), c) !=
		       options.preserved_side_cols.end();
	};
	string data_table =
	    options.catalog_prefix + SqlUtils::QuoteIdentifier(IncrementalTableNames::DataTableName(view_name));
	string delta_view = options.catalog_prefix + SqlUtils::QuoteIdentifier(SqlUtils::DeltaName(view_name));

	// Extract GROUP BY keys: from index (standard path) or from metadata (DuckLake fallback)
	vector<string> keys;
	if (options.unique_index) {
		for (auto key_id : options.unique_index->Cast<IndexCatalogEntry>().column_ids) {
			keys.push_back(column_names[key_id]);
		}
	} else {
		// No index (e.g. DuckLake) — use group column names from metadata
		keys = options.group_column_names;
	}

	vector<pair<string, LogicalType>> collated_keys;
	if (SqlUtils::ContainsCollatedString(LogicalType::VARCHAR, options.row_identity.collation)) {
		auto types = options.row_identity.TypesOf(keys);
		for (idx_t i = 0; i < keys.size(); i++) {
			if (SqlUtils::IsCollatedString(types[i], "")) {
				collated_keys.emplace_back(keys[i], types[i]);
			}
		}
	}
	auto group_key = [&](const string &column, const string &prefix) {
		auto value = prefix + SqlUtils::QuoteIdentifier(column, options.dialect);
		auto bound = std::find_if(collated_keys.begin(), collated_keys.end(),
		                          [&](const auto &entry) { return StringUtil::CIEquals(column, entry.first); });
		return bound == collated_keys.end() ? value : options.row_identity.CollatedKeySQL(value, bound->second);
	};
	// Without collated keys these reduce to the plain null-safe key match and quoted key list.
	auto group_match = [&](const string &left, const string &right) {
		return StringUtil::Join(keys, keys.size(), " AND ", [&](const string &column) {
			return group_key(column, left) + " IS NOT DISTINCT FROM " + group_key(column, right);
		});
	};
	const auto group_keys =
	    StringUtil::Join(keys, keys.size(), ", ", [&](const string &column) { return group_key(column, ""); });
	const auto projected_keys = StringUtil::Join(keys, keys.size(), ", ", [&](const string &column) {
		auto quoted = SqlUtils::QuoteIdentifier(column, options.dialect);
		auto key = group_key(column, "");
		return key == quoted ? quoted : key + " AS " + quoted;
	});

	unordered_set<std::string> keys_set(keys.begin(), keys.end());
	vector<string> aggregates;
	unordered_map<string, string> aggregate_raw_names;
	unordered_map<string, string> quoted_derived_output_expressions;
	const bool use_derived_output_merge = options.derived_output_expressions_complete &&
	                                      !options.derived_output_expressions.empty() && (!has_minmax || insert_only);
	if (use_derived_output_merge) {
		for (auto &entry : options.derived_output_expressions) {
			quoted_derived_output_expressions[SqlUtils::QuoteIdentifier(entry.first, options.dialect)] = entry.second;
		}
		OPENIVM_DEBUG_PRINT("[CompileAggregateGroups] insert-only derived-output MERGE for '%s' (%zu outputs)\n",
		                    view_name.c_str(), quoted_derived_output_expressions.size());
	}
	// Parallel: true if the matching aggregate column has a non-summable delta type
	// (VARCHAR CASE output, 'GC' literal, UPPER(group_col), LIST(col), etc.).
	unordered_set<string> non_summable_columns;
	for (size_t i = 0; i < column_names.size(); i++) {
		const auto &column = column_names[i];
		if (keys_set.find(column) == keys_set.end() && column != string(openivm::MULTIPLICITY_COL)) {
			string quoted_column = SqlUtils::QuoteIdentifier(column, options.dialect);
			aggregates.push_back(quoted_column);
			aggregate_raw_names[quoted_column] = column;
			if (i < options.column_types.size() && !options.column_types[i].IsNumeric() &&
			    !quoted_derived_output_expressions.count(quoted_column)) {
				non_summable_columns.insert(quoted_column);
			}
		}
	}
	// A non-summable non-key column can't be maintained by the delta-sum MERGE path.
	// Fall back to group-recompute: delete affected groups, re-insert from view query.
	// This is correct for VARCHAR literals, string functions of group keys, LIST
	// aggregates, and CASE over aggregates alike. Slower than MERGE, faster than
	// full recompute (only affected groups are re-evaluated).
	bool needs_group_recompute = options.force_group_recompute;
	if (insert_only && has_minmax && !options.derived_output_expressions_complete) {
		needs_group_recompute = true;
		OPENIVM_DEBUG_PRINT("[CompileAggregateGroups] incomplete derived-output metadata for '%s' → group-recompute\n",
		                    view_name.c_str());
	}
	if (options.force_group_recompute) {
		OPENIVM_DEBUG_PRINT("[CompileAggregateGroups] caller requires affected-group recompute\n");
	}

	auto decomp = DetectDerivedAggColumns(aggregates);
	auto sum_null_count_cols = DetectIndexedStateColumns(column_names, openivm::SUM_COUNT_COL_PREFIX, options.dialect);

	// Detect AVG/STDDEV-derived columns that can't be maintained incrementally.
	//
	// Case 1 — "orphan derived": hidden openivm_sum_<alias> + openivm_count_<alias> exist
	// but no user-visible column has that alias. Happens when the user wraps
	// AVG/STDDEV in a non-pass-through expression at the top SELECT so the
	// top-level alias diverges from the CTE's alias (query_0540 shape:
	// CTE `avg_bal` → top `ROUND(avg_bal, 2) AS avg`). The MERGE formula
	// `avg = openivm_sum_avg / openivm_count_avg` can't reconstruct ROUND without
	// re-deriving.
	//
	// Case 2 — "computed over derived": the view has derived aggregates AND a
	// non-derived, non-hidden, non-key, non-multiplicity column with no matching
	// aggregate_types entry. That column is a pure SELECT-list expression over
	// the aggregates (query_1307 shape: `ROUND(avg_b / NULLIF(std_b, 0), 4) AS cv`).
	// There is no aggregate function producing it, so summing deltas is wrong.
	//
	// Group-recompute (delete affected groups, re-insert via the full view query)
	// is correct in both cases because it preserves the expression semantics.
	unordered_set<string> aggregate_set(aggregates.begin(), aggregates.end());
	bool has_orphan_derived = false;
	for (auto &alias : decomp.derived_cols) {
		if (!aggregate_set.count(SqlUtils::QuoteIdentifier(alias, options.dialect)) && !aggregate_set.count(alias)) {
			has_orphan_derived = true;
			OPENIVM_DEBUG_PRINT("[CompileAggregateGroups] Orphan derived alias '%s' → group-recompute\n",
			                    alias.c_str());
			break;
		}
	}
	// Case 2 — "computed over aggregates": the plan has MORE aggregate expressions
	// than the view has user-visible aggregate columns (excluding keys, hidden,
	// derived, multiplicity). Happens when SELECT-list expressions *consume*
	// aggregates without exposing them directly — e.g. query_1307
	// (`ROUND(avg_b / NULLIF(std_b, 0), 4) AS cv` alongside avg_b and std_b) or
	// query_1987 (`ROUND(SUM(C_BALANCE) / NULLIF(COUNT(C_ID), 0), 2) AS avg_bal`,
	// one output column but two underlying aggregates).
	//
	// Detection: count non-key, non-hidden, non-derived columns vs. the number of
	// aggregate_types entries that are NOT decomposed (AVG/STDDEV become hidden
	// columns, so those entries do not correspond to user columns). If the type
	// count exceeds the column count, at least one aggregate is consumed inside a
	// computed expression — sum-of-deltas is wrong for that expression.
	bool has_computed_over_derived = false;
	if (!aggregate_types.empty()) {
		// Pass 1 — "type excess": more non-decomposed aggregate types than
		// aggregate columns (INCLUDING hidden helpers like openivm_match_count and
		// openivm_*) means at least one aggregate is consumed inside a computed
		// expression (query_1987 `ROUND(SUM(x) / COUNT(y), 2) AS avg_bal`, two
		// underlying aggregates but one output column). Hidden helper columns get
		// counted because they DO correspond to aggregate_types entries (e.g.
		// RewriteLeftJoinMatchCount adds a real COUNT to the plan).
		auto non_decomposed_type_count =
		    static_cast<idx_t>(std::count_if(aggregate_types.begin(), aggregate_types.end(),
		                                     [](const string &t) { return !IsDecomposedAggregateType(t); }));
		idx_t total_agg_col_count = 0;
		for (auto &column : aggregates) {
			// Derived user columns (avg_b, std_b) don't consume aggregate_types slots —
			// their hidden openivm_sum_* / openivm_count_* companions do.
			// Decomposed aggregate hidden columns are counted against the decomposed
			// aggregate_types entries (avg, stddev) which we *did not* count above.
			// (SUM_COL_PREFIX also covers the SUM_SQ/SUM_SQP sum-of-squares helpers.)
			// Same — the COUNT half of an AVG/STDDEV decomposition.
			// SUM NULL-state counts are injected after AnalyzePlan captures
			// aggregate_types, so they do not consume a metadata slot.
			// openivm_match_count / openivm_right_match_count are added by
			// RewriteLeftJoinMatchCount *after* AnalyzePlan captures aggregate_types,
			// so aggregate_types does NOT include them. Exclude them here for a
			// like-with-like comparison.
			if (decomp.derived_cols.count(column) || StringUtil::StartsWith(column, openivm::SUM_COL_PREFIX) ||
			    StringUtil::StartsWith(column, openivm::COUNT_COL_PREFIX) ||
			    StringUtil::StartsWith(column, openivm::SUM_COUNT_COL_PREFIX) || column == openivm::MATCH_COUNT_COL ||
			    column == openivm::RIGHT_MATCH_COUNT_COL) {
				continue;
			}
			total_agg_col_count++;
		}
		if (non_decomposed_type_count > total_agg_col_count) {
			has_computed_over_derived = true;
			OPENIVM_DEBUG_PRINT("[CompileAggregateGroups] %llu non-decomposed aggregate types > %llu agg columns "
			                    "→ group-recompute\n",
			                    (unsigned long long)non_decomposed_type_count, (unsigned long long)total_agg_col_count);
		}
		// Pass 2 — "column orphan": when derived aggregates exist, any non-derived,
		// non-hidden column that has no aggregate_types entry to consume (after
		// skipping decomposed ones) is a computed expression over the derived
		// aggregates (query_1307 `ROUND(avg_b / NULLIF(std_b, 0), 4) AS cv`).
		if (!has_computed_over_derived && !decomp.derived_cols.empty()) {
			idx_t probe_idx = 0;
			for (auto &column : aggregates) {
				if (decomp.derived_cols.count(column) || (column.find("openivm_") != string::npos &&
				                                          column.find(openivm::SORT_VALUE_PREFIX) == string::npos)) {
					continue;
				}
				while (probe_idx < aggregate_types.size() && IsDecomposedAggregateType(aggregate_types[probe_idx])) {
					probe_idx++;
				}
				if (probe_idx >= aggregate_types.size()) {
					has_computed_over_derived = true;
					OPENIVM_DEBUG_PRINT("[CompileAggregateGroups] Column orphan '%s' over derived aggregates "
					                    "→ group-recompute\n",
					                    column.c_str());
					break;
				}
				probe_idx++;
			}
		}
	}

	// The Larson & Zhou LEFT JOIN template below has its own column formulas.
	// Until it reconstructs projected expressions and insert-only extrema from
	// the same expression map, keep these shapes on the exact affected-group
	// recompute path.
	const string match_count_col = SqlUtils::QuoteIdentifier(string(openivm::MATCH_COUNT_COL));
	const bool has_match_count = aggregate_set.count(match_count_col) > 0;
	if (has_match_count && (use_derived_output_merge || (insert_only && has_minmax))) {
		needs_group_recompute = true;
		OPENIVM_DEBUG_PRINT("[CompileAggregateGroups] LEFT JOIN fast-path formula is not supported for '%s' "
		                    "→ group-recompute\n",
		                    view_name.c_str());
	}
	if (has_orphan_derived || has_computed_over_derived) {
		// Metadata can contain a formula for one projection while omitting a
		// renamed AVG. Every output needs a known aggregate or finalizer.
		bool all_outputs_bound = false;
		if (use_derived_output_merge) {
			unordered_set<string> bound_outputs;
			for (auto &input : options.aggregate_inputs) {
				bound_outputs.insert(SqlUtils::QuoteIdentifier(input.output_column, options.dialect));
			}
			all_outputs_bound = std::all_of(aggregates.begin(), aggregates.end(), [&](const string &column) {
				return bound_outputs.count(column) || decomp.derived_cols.count(column) ||
				       quoted_derived_output_expressions.count(column);
			});
		}
		needs_group_recompute |= !all_outputs_bound;
	}

	// has_minmax=true is set by TWO unrelated conditions in the classifier:
	//   (a) the view has an actual MIN/MAX/ARG_MIN/ARG_MAX aggregate — insert-only can use
	//       GREATEST/LEAST in MERGE (fast path for MIN/MAX), mixed needs group-recompute.
	//       For ARG_MIN/ARG_MAX/ANY_VALUE the caller always passes insert_only=false via has_argminmax,
	//       so (has_minmax && !insert_only) below handles group-recompute — this block
	//       correctly stays quiet (has_real_minmax=true) to avoid double-triggering.
	//   (b) the view has a LEFT/RIGHT/OUTER JOIN + a "computed" aggregate
	//       argument (COALESCE/CASE/constant/non-BCR), which breaks the
	//       Larson & Zhou MERGE template — group-recompute is REQUIRED for
	//       every delta shape, including insert-only. See the classifier
	//       comment in parser.cpp (`query_1502/1696/1746/1749`).
	// Distinguish: case (a) has "min"/"max" or a recompute-only aggregate in aggregate_types;
	// case (b) does not. Force group-recompute for (b) since the MERGE path produces
	// incorrect MV state when a new right-side row converts an existing
	// NULL-padded LEFT JOIN row into a match.
	if (has_minmax && std::none_of(aggregate_types.begin(), aggregate_types.end(), [](const string &t) {
		    return t == "min" || t == "max" || IsRecomputeOnlyAggregate(t);
	    })) {
		needs_group_recompute = true;
		OPENIVM_DEBUG_PRINT("[CompileAggregateGroups] has_minmax=true with no MIN/MAX in agg_types — LEFT JOIN + "
		                    "computed aggregate case → group-recompute\n");
	}

	// Build per-column aggregate type map from metadata (for insert-only MIN/MAX).
	// aggregate_types aligns with aggregate expressions in the rewritten plan:
	// one entry per BoundAggregateExpression (excludes AVG/STDDEV-derived cols which are projections).
	// Build per-column aggregate type map from aggregate_types metadata.
	// aggregate_types has one entry per ORIGINAL aggregate expression (before plan rewrites).
	// Decomposed aggregates (avg, stddev, variance) are replaced by hidden columns in the
	// plan rewrite, so we skip their entries to keep the mapping aligned with user-visible columns.
	unordered_map<string, string> col_agg_type;
	if (options.derived_output_expressions_complete && !options.aggregate_inputs.empty()) {
		for (auto &input : options.aggregate_inputs) {
			col_agg_type[SqlUtils::QuoteIdentifier(input.output_column, options.dialect)] = input.aggregate_type;
		}
	} else if (!aggregate_types.empty()) {
		idx_t type_idx = 0;
		for (auto &column : aggregates) {
			if (quoted_derived_output_expressions.count(column) || decomp.derived_cols.count(column) ||
			    (column.find("openivm_") != string::npos && column.find(openivm::SORT_VALUE_PREFIX) == string::npos)) {
				continue;
			}
			// Skip decomposed aggregate_types entries (avg → SUM+COUNT hidden cols)
			while (type_idx < aggregate_types.size() && IsDecomposedAggregateType(aggregate_types[type_idx])) {
				type_idx++;
			}
			if (type_idx < aggregate_types.size()) {
				col_agg_type[column] = aggregate_types[type_idx++];
			}
		}
		OPENIVM_DEBUG_PRINT("[CompileAggregateGroups] agg_type map: %zu entries from %zu types, %zu aggregates\n",
		                    col_agg_type.size(), aggregate_types.size(), aggregates.size());
	}
	auto agg_type_of = [&](const string &column) {
		auto entry = col_agg_type.find(column);
		return entry == col_agg_type.end() ? string() : entry->second;
	};

	// Non-numeric aggregates normally cannot use the delta-sum MERGE. A
	// caller-proven insert-only MIN/MAX is different: its delta is consolidated
	// with MIN/MAX and merged with LEAST/GREATEST, which is valid for ordered
	// types such as TIMESTAMP as well as numeric types.
	auto is_insert_only_extremum = [&](const string &column) {
		auto agg_type = agg_type_of(column);
		return insert_only && (agg_type == "min" || agg_type == "max");
	};
	if (!std::all_of(non_summable_columns.begin(), non_summable_columns.end(), is_insert_only_extremum)) {
		needs_group_recompute = true;
	}

	string group_count_column;
	for (auto &input : col_agg_type) {
		if (input.second == "count_star") {
			group_count_column = aggregate_raw_names.at(input.first);
			break;
		}
	}
	// A rewritten DISTINCT anchors its rows with its own COUNT(*).
	for (auto count_column : {openivm::COUNT_STAR_COL, openivm::DISTINCT_COUNT_COL}) {
		if (group_count_column.empty() &&
		    std::find(column_names.begin(), column_names.end(), count_column) != column_names.end()) {
			group_count_column = count_column;
		}
	}
	auto group_sign_counts =
	    DetectIndexedStateColumns(column_names, openivm::GROUP_SIGN_COUNT_COL_PREFIX, options.dialect);
	auto negative_zero_counts =
	    DetectIndexedStateColumns(column_names, openivm::GROUP_NEGATIVE_ZERO_COUNT_COL_PREFIX, options.dialect);
	auto positive_zero_counts =
	    DetectIndexedStateColumns(column_names, openivm::GROUP_POSITIVE_ZERO_COUNT_COL_PREFIX, options.dialect);
	auto key_type = [&](const string &key) {
		auto column = std::find(column_names.begin(), column_names.end(), key);
		auto index = NumericCast<idx_t>(column - column_names.begin());
		if (column == column_names.end() || index >= options.column_types.size()) {
			throw InternalException("Nested group key %s has no stored type", key);
		}
		return options.column_types[index];
	};
	// Insertions only add support, so an insert-only refresh never flips a stored zero key.
	string sign_fixup;
	if (!insert_only) {
		auto delta_rows = delta_view + " openivm_touched WHERE " + (delta_ts_filter.empty() ? "TRUE" : delta_ts_filter);
		auto derive = [&](const string &column, const unordered_map<string, string> &key_values) {
			auto derived = quoted_derived_output_expressions.find(column);
			if (derived == quoted_derived_output_expressions.end()) {
				return string();
			}
			unordered_map<string, string> values;
			for (auto &name : column_names) {
				auto key_value = key_values.find(name);
				values[name] = key_value != key_values.end() ? "(" + key_value->second + ")"
				                                             : SqlUtils::QuoteIdentifier(name, options.dialect);
			}
			auto rendered = options.render_derived_output ? options.render_derived_output(derived->second, values)
			                                              : SubstituteDerivedOutputColumns(derived->second, values);
			// Like the MERGE's finalization: a group emptied by this refresh is deleted afterwards, so it must not
			// evaluate its outputs over a zero count.
			return group_count_column.empty()
			           ? rendered
			           : "CASE WHEN " + SqlUtils::QuoteIdentifier(group_count_column, options.dialect) + " > 0 THEN " +
			                 rendered + " ELSE NULL END";
		};
		sign_fixup = BuildGroupSignFixupSQL(
		    data_table, keys, aggregates, IndexedStateColumnMap(column_names, openivm::GROUP_SIGN_COUNT_COL_PREFIX),
		    IndexedStateColumnMap(column_names, openivm::GROUP_NEGATIVE_ZERO_COUNT_COL_PREFIX),
		    IndexedStateColumnMap(column_names, openivm::GROUP_POSITIVE_ZERO_COUNT_COL_PREFIX), key_type,
		    group_count_column, delta_rows, options.dialect, derive);
	}

	if (needs_group_recompute || (has_minmax && !insert_only)) {
		// Tell the caller this call recomputes affected groups from the base tables rather than
		// applying delta arithmetic. Callers that inject extra delta-table rows purely to correct the
		// MERGE arithmetic (e.g. the LEFT JOIN pipeline secondary delta) should skip that injection
		// here: group-recompute rebuilds each affected group from the base tables, so the correction
		// is recomputed anyway and the extra rows only widen the affected-group set.
		if (outcome) {
			outcome->used_group_recompute = true;
		}
		// Cascade-delta dispatch: when the caller (refresh_sql.cpp) requested cascade-delta
		// emission AND we have the inputs CompileGroupRecompute needs (non-empty group_columns,
		// non-empty delta_specs), route through the snapshot+signed-multiset path so the
		// downstream cascade-delta is built from real old/new view-query rows instead of the
		// LPTS sum-delta + NULL companion pair (which is wrong for MIN/MAX and breaks
		// SIMPLE_PROJECTION-with-JOIN downstreams).
		if (options.cascade_delta_specs && !options.cascade_delta_specs->empty() &&
		    !options.group_column_names.empty()) {
			OPENIVM_DEBUG_PRINT("[CompileAggregateGroups] cascade-delta requested + recompute branch → dispatching "
			                    "to CompileGroupRecompute(emit_cascade_delta=true)\n");
			if (outcome) {
				outcome->handled_cascade_delta = true;
			}
			D_ASSERT(options.cascade_context);
			GroupRecomputeOutputOptions output;
			if (options.render_recompute_query) {
				output.data_columns = SqlUtils::WithoutMultiplicity(column_names);
				output.render_query = options.render_recompute_query;
			}
			return CompileGroupRecompute(*options.cascade_context, view_name, options.view_query_sql,
			                             options.group_column_names, *options.cascade_delta_specs,
			                             options.catalog_prefix,
			                             /*emit_cascade_delta=*/true, GroupRecomputeAffectedMode::SOURCE_DELTA, "",
			                             true, options.row_identity, output);
		}
		// Group-recompute strategy: delete affected groups, re-insert from original query.
		// Always triggered by non-summable columns (LIST aggregates, VARCHAR literals,
		// CASE results, etc.) — even in insert-only mode, the MERGE path emits
		// `sum(case mult=false then -<col> else <col> end)` which fails type-checking
		// for VARCHAR etc. regardless of whether the negative branch is reached.
		// For MIN/MAX without non-summable cols, insert_only uses GREATEST/LEAST in
		// the MERGE path below.
		string rendered_recompute;
		if (options.render_recompute_query) {
			rendered_recompute =
			    options.render_recompute_query(options.view_query_sql, SqlUtils::WithoutMultiplicity(column_names));
		}
		const auto &recompute_query = rendered_recompute.empty() ? options.view_query_sql : rendered_recompute;
		if (options.use_current_diff_affected_keys && !options.view_query_sql.empty()) {
			OPENIVM_DEBUG_PRINT("[CompileAggregateGroups] using current-diff affected keys for '%s'\n",
			                    view_name.c_str());
			return BuildCurrentDiffGroupRecomputeSQL(view_name, data_table, recompute_query, keys,
			                                         options.row_identity) +
			       sign_fixup;
		}
		string match_delete = group_match("openivm_aff.", "openivm_tgt.");
		string match_insert = group_match("openivm_aff.", "openivm_recompute.");
		string delta_where = delta_ts_filter.empty() ? "" : " WHERE " + delta_ts_filter;
		string affected = "select distinct " + projected_keys + " from " + delta_view + delta_where;
		// options.unique_index non-null means the DATA table carries the UNIQUE index that
		// parser.cpp creates for AGGREGATE_GROUP / AGGREGATE_HAVING views. DuckDB's on-disk unique
		// index keeps deleted keys for constraint checking within a transaction, so the plain
		// DELETE-then-INSERT form raises a spurious duplicate-key error for every group that survives
		// the recompute. Use the upsert form there. Without the index (DuckLake, options.group_column_names
		// fallback) the keyed upsert is not usable, and plain DELETE+INSERT is already safe.
		vector<string> upsert_keys;
		string recompute_temp;
		vector<LogicalType> upsert_types;
		if (options.unique_index) {
			upsert_keys = keys;
			recompute_temp = SqlUtils::QuoteIdentifier("openivm_recompute_" + view_name);
			// The sign fix-up is DuckDB SQL; it only needs the types of the floating keys.
			for (idx_t i = 0; i < column_names.size() && i < options.column_types.size(); i++) {
				if (column_names[i] != openivm::MULTIPLICITY_COL && options.dialect == SqlDialect::DUCKDB) {
					upsert_types.push_back(options.column_types[i]);
				}
			}
		}
		// Recomputed rows carry the base query's zero-key representative and the outputs derived from it.
		// The keyed upsert never rewrites a matched key, so it adopts the recomputed key sign; the
		// delta-driven sign fix-up would keep the stored sign while the derived outputs change. Other
		// dialects keep the delta-driven fix-up.
		return BuildAffectedKeyRefreshSQL(data_table, recompute_query, "  " + affected, "openivm_tgt",
		                                  "openivm_recompute", "openivm_aff", match_delete, match_insert,
		                                  /*affected_temp_table=*/"", upsert_keys, recompute_temp, nullptr,
		                                  SqlUtils::WithoutMultiplicity(column_names), options.dialect,
		                                  /*replace_affected_table=*/true, upsert_types) +
		       (upsert_types.empty() ? sign_fixup : "");
	}

	// CTE: consolidate deltas per group
	string cte_select_string = "select ";
	cte_select_string += projected_keys + ", ";
	for (auto &column : aggregates) {
		if (quoted_derived_output_expressions.count(column)) {
			continue;
		}
		if (is_insert_only_extremum(column)) {
			// Insert-only MIN: consolidate with MIN (new min can only be <= current)
			// Insert-only MAX: consolidate with MAX (new max can only be >= current)
			cte_select_string += "\n\t" + agg_type_of(column) + "(" + column + ") as " + column + ", ";
		} else {
			// Z-set bag-aware sum: weight w∈ℤ scales the column value before SUM.
			cte_select_string = cte_select_string + "\n\tsum(" + string(openivm::MULTIPLICITY_COL) + " * " + column +
			                    ") as " + column + ", ";
		}
	}
	cte_select_string.erase(cte_select_string.size() - 2, 2);
	cte_select_string += "\n";
	string cte_from_string = "from " + delta_view;
	if (!delta_ts_filter.empty()) {
		cte_from_string += " WHERE " + delta_ts_filter;
	}
	cte_from_string += "\n";
	string cte_group_by_string = "group by " + group_keys;

	string cte_body = cte_select_string + cte_from_string + cte_group_by_string;

	// MERGE updates existing groups and inserts new groups.
	// Uses IS NOT DISTINCT FROM for NULL-safe key matching.
	string on_clause = group_match("v.", "d.");

	auto &derived_cols = decomp.derived_cols;
	auto &d_sum_cols = decomp.sum_cols;
	auto &d_sum_sq_cols = decomp.sum_sq_cols;
	auto &d_count_cols = decomp.count_cols;

	unordered_map<string, string> updated_column_expressions;
	unordered_map<string, string> inserted_column_expressions;
	for (auto &key : keys) {
		updated_column_expressions[key] = "d." + SqlUtils::QuoteIdentifier(key, options.dialect);
		inserted_column_expressions[key] = "d." + SqlUtils::QuoteIdentifier(key, options.dialect);
	}
	for (auto &column : aggregates) {
		if (quoted_derived_output_expressions.count(column)) {
			continue;
		}
		const string &raw_column = aggregate_raw_names.at(column);
		if (derived_cols.count(column)) {
			string sum_col = d_sum_cols.count(column) ? d_sum_cols.at(column) : "";
			string count_col = d_count_cols.count(column) ? d_count_cols.at(column) : "";
			if (sum_col.empty() || count_col.empty()) {
				updated_column_expressions[raw_column] = BuildUpdatedAggregateColumn(column);
				inserted_column_expressions[raw_column] = "d." + column;
				continue;
			}
			if (d_sum_sq_cols.count(column)) {
				string sum_sq_col = d_sum_sq_cols.at(column);
				auto &kind = decomp.variance_kinds.at(column);
				updated_column_expressions[raw_column] = BuildGuardedVarianceFormula(
				    BuildUpdatedAggregateColumn(sum_col), BuildUpdatedAggregateColumn(sum_sq_col),
				    BuildUpdatedAggregateColumn(count_col), kind);
				inserted_column_expressions[raw_column] =
				    BuildGuardedVarianceFormula("d." + sum_col, "d." + sum_sq_col, "d." + count_col, kind);
			} else {
				updated_column_expressions[raw_column] =
				    BuildAvgFormula(BuildUpdatedAggregateColumn(sum_col), BuildUpdatedAggregateColumn(count_col));
				inserted_column_expressions[raw_column] = BuildAvgFormula("d." + sum_col, "d." + count_col);
			}
		} else {
			inserted_column_expressions[raw_column] = "d." + column;
			string agg_type = agg_type_of(column);
			auto sum_count = sum_null_count_cols.find(column);
			if (sum_count != sum_null_count_cols.end()) {
				updated_column_expressions[raw_column] = BuildNullableSum(
				    BuildUpdatedAggregateColumn(column), BuildUpdatedAggregateColumn(sum_count->second));
				inserted_column_expressions[raw_column] = BuildNullableSum("d." + column, "d." + sum_count->second);
			} else if (insert_only && agg_type == "min") {
				updated_column_expressions[raw_column] = BuildNullSafeExtremumUpdate(column, "LEAST");
			} else if (insert_only && agg_type == "max") {
				updated_column_expressions[raw_column] = BuildNullSafeExtremumUpdate(column, "GREATEST");
			} else {
				updated_column_expressions[raw_column] = BuildUpdatedAggregateColumn(column);
			}
		}
	}

	string group_count = group_count_column.empty() ? "" : updated_column_expressions.at(group_count_column);
	for (auto &key : keys) {
		auto quoted_key = SqlUtils::QuoteIdentifier(key, options.dialect);
		auto count = group_sign_counts.find(quoted_key);
		if (count != group_sign_counts.end()) {
			// Derived outputs observe the representative the sign fix-up stores.
			updated_column_expressions[key] = SqlUtils::FloatingRepresentativeSQL(
			    "COALESCE(v." + quoted_key + ", d." + quoted_key + ")",
			    updated_column_expressions.at(aggregate_raw_names.at(count->second)), group_count);
			continue;
		}
		auto negative_zeros = negative_zero_counts.find(quoted_key);
		auto positive_zeros = positive_zero_counts.find(quoted_key);
		if (negative_zeros != negative_zero_counts.end() && positive_zeros != positive_zero_counts.end() &&
		    options.dialect == SqlDialect::DUCKDB) {
			// Likewise for a nested key: derived outputs read the representative its sign fix-up stores.
			updated_column_expressions[key] = SqlUtils::NestedZeroRepresentativeSQL(
			    "COALESCE(v." + quoted_key + ", d." + quoted_key + ")", key_type(key),
			    updated_column_expressions.at(aggregate_raw_names.at(negative_zeros->second)),
			    updated_column_expressions.at(aggregate_raw_names.at(positive_zeros->second)));
		}
	}

	vector<string> floating_states;
	for (idx_t i = 0; i < column_names.size() && i < options.column_types.size(); i++) {
		auto &name = column_names[i];
		auto column = SqlUtils::QuoteIdentifier(name, options.dialect);
		auto aggregate = col_agg_type.find(column);
		bool extremum = aggregate != col_agg_type.end() && (aggregate->second == "min" || aggregate->second == "max");
		if (options.column_types[i].IsFloating() && !keys_set.count(name) &&
		    !quoted_derived_output_expressions.count(column) && !derived_cols.count(column) &&
		    updated_column_expressions.count(name) && !extremum) {
			floating_states.push_back(name);
		}
	}
	auto defer_nonfinite_finalization = [&](const unordered_map<string, string> &values, const string &expression) {
		if (floating_states.empty() || options.view_query_sql.empty()) {
			return expression;
		}
		auto nonfinite = NonFiniteAggregatePredicate(
		    floating_states, [&](const string &column) { return values.at(column); }, options.dialect);
		// The repair evaluates the output against fresh state. Do not evaluate
		// expressions such as casts against the transient NaN from signed updates.
		return "CASE WHEN " + nonfinite + " THEN NULL ELSE " + expression + " END";
	};

	// Delta evaluates the selected MERGE action. Reuse its lookup when the key
	// needs no stored representative or outer-join state.
	const bool finalize_in_actions = options.spark_merge_actions && insert_only && !has_match_count &&
	                                 group_sign_counts.empty() && negative_zero_counts.empty() &&
	                                 !quoted_derived_output_expressions.empty();
	auto render_finalized = [&](const string &expression, const unordered_map<string, string> &values,
	                            const string &count) {
		auto rendered = options.render_derived_output ? options.render_derived_output(expression, values)
		                                              : SubstituteDerivedOutputColumns(expression, values);
		// Groups whose count reaches zero are removed after the merge.
		return count.empty() ? rendered : "CASE WHEN " + count + " > 0 THEN " + rendered + " ELSE NULL END";
	};

	string merge_source = "refresh_cte";
	if (!quoted_derived_output_expressions.empty()) {
		// SUM(delta) can widen COUNT's BIGINT state to HUGEINT. Finalize with
		// the stored input types so type-sensitive functions keep their semantics.
		for (idx_t i = 0; i < column_names.size() && i < options.column_types.size(); i++) {
			auto &name = column_names[i];
			auto input = updated_column_expressions.find(name);
			if (input != updated_column_expressions.end() && !keys_set.count(name) &&
			    options.column_types[i].id() == LogicalTypeId::BIGINT) {
				input->second = "CAST(" + input->second + " AS BIGINT)";
				if (finalize_in_actions) {
					auto &insert = inserted_column_expressions.at(name);
					insert = "CAST(" + insert + " AS BIGINT)";
				}
			}
		}
		if (!finalize_in_actions) {
			vector<string> projections {"d.*"};
			for (auto &column : aggregates) {
				auto derived = quoted_derived_output_expressions.find(column);
				if (derived != quoted_derived_output_expressions.end()) {
					auto expression = render_finalized(derived->second, updated_column_expressions, group_count);
					projections.push_back(defer_nonfinite_finalization(updated_column_expressions, expression) +
					                      " AS " + column);
				}
			}
			// DuckDB may evaluate INSERT expressions for matched rows. Use the
			// actual resulting state for the derived value in both actions.
			merge_source = "(SELECT " + StringUtil::Join(projections, ", ") + " FROM refresh_cte d LEFT JOIN " +
			               data_table + " v ON " + on_clause + ")";
		}
	}
	const string inserted_count =
	    finalize_in_actions && !group_count_column.empty() ? inserted_column_expressions.at(group_count_column) : "";
	// Build update_set and insert_vals in the SAME column order as aggregates.
	// Derived columns (AVG, STDDEV, VARIANCE) get their formula inline rather
	// than being appended at the end — this ensures INSERT column/value alignment.
	string update_set;
	string insert_vals;
	for (auto &column : aggregates) {
		if (!update_set.empty()) {
			update_set += ", ";
			insert_vals += ", ";
		}
		auto derived = quoted_derived_output_expressions.find(column);
		if (derived != quoted_derived_output_expressions.end()) {
			update_set += column + " = ";
			if (finalize_in_actions) {
				update_set += defer_nonfinite_finalization(
				    updated_column_expressions,
				    render_finalized(derived->second, updated_column_expressions, group_count));
				insert_vals += defer_nonfinite_finalization(
				    inserted_column_expressions,
				    render_finalized(derived->second, inserted_column_expressions, inserted_count));
			} else {
				update_set += "d." + column;
				insert_vals += "d." + column;
			}
		} else {
			const string &raw_column = aggregate_raw_names.at(column);
			update_set += column + " = " + updated_column_expressions.at(raw_column);
			insert_vals += inserted_column_expressions.at(raw_column);
		}
	}
	string insert_cols = SqlUtils::JoinQuotedColumns(keys, options.dialect) + ", " + StringUtil::Join(aggregates, ", ");

	if (has_match_count) {
		// Larson & Zhou LEFT JOIN MERGE: single WHEN MATCHED with CASE WHEN expressions.
		//
		// Column classification under LEFT JOIN:
		//   (a) count_star — COUNT(*) counts every LEFT JOIN output row, including the
		//       NULL-padded row emitted when a left-side row has no match. It is
		//       left-side-driven: a matched→unmatched transition *does not zero* it;
		//       instead, count_star = #left_rows_in_group (= #NULL-padded rows).
		//       Always apply the normal aggregate update — no CASE gating.
		//   (b) right-side aggregates — COUNT(right_col), SUM(right_col), AVG(right_col),
		//       etc. When mc_new = 0, these must reset to 0/NULL because the NULL-padded
		//       row contributes NULL for right_col. Use the CASE gating.
		//   (c) left-side (preserved-side) aggregates — SUM(left_col), AVG(left_col), etc.
		//       Identified by is_preserved_side() below and given the ungated update like
		//       (a), since they don't change when mc_new transitions. Separately, the
		//       classifier (OuterJoinAggregateNeedsRecompute in parser_plan_helpers.cpp)
		//       sends computed aggregate children (e.g. SUM(COALESCE(r.x, 0))) and
		//       non-pass-through projection wrappers over non-group bindings (e.g.
		//       COALESCE(SUM(r.x), 0)) to GROUP_RECOMPUTE, so those never reach this code.
		string mc_new = "(COALESCE(v." + match_count_col + ", 0) + d." + match_count_col + ")";
		update_set.clear();
		insert_vals.clear();
		for (auto &col : aggregates) {
			if (!update_set.empty()) {
				update_set += ", ";
				insert_vals += ", ";
			}
			if (col == match_count_col) {
				update_set += col + " = " + mc_new;
				insert_vals += "d." + col;
				continue;
			}
			string agg_type = agg_type_of(col);
			// Match the hidden openivm_count_star column by NAME as well: it has no col_agg_type entry,
			// so the agg_type test alone never caught it and it fell through to the gated branch, which
			// zeroes it on a >0 -> 0 match transition. It counts LEFT JOIN OUTPUT rows, so the
			// NULL-padded row keeps it at 1 and it must follow the left side.
			if (agg_type == "count_star" || col == string(openivm::COUNT_STAR_COL) ||
			    is_preserved_side(aggregate_raw_names.at(col))) {
				// count_star and preserved/left-side COUNT columns are left-side-driven: a right-side
				// match_count transition must NOT zero them. Always apply the normal aggregate update.
				update_set += col + " = " + BuildUpdatedAggregateColumn(col);
				insert_vals += "d." + col;
				continue;
			}
			// Determine if this column should be 0 (count-like) or NULL (sum-like) when unmatched.
			// Check both the aggregate_types metadata AND the hidden column prefix
			// (hidden openivm_count_* columns from AVG/STDDEV decomposition don't have agg_type entries).
			bool is_count = (agg_type == "count" || col.find(string(openivm::COUNT_COL_PREFIX)) == 0 ||
			                 col.find(string(openivm::SUM_COUNT_COL_PREFIX)) == 0);
			string null_val = is_count ? "0" : "NULL";
			// Three-way CASE:
			//   mc_new > 0: group has matches (now or after delta). Normal aggregate update.
			//   v.match_count = 0: group was unmatched and stays unmatched (mc_new implied 0).
			//     Preserve v.col — the CREATE-time value already reflects the NULL-padded row
			//     semantics for this column, including any projection-folded constants like
			//     SUM(COALESCE(x, 0)) = 0 or COUNT(right_col) = 0. Resetting to null_val would
			//     wipe legitimate folded values (a SUM(COALESCE(o.x, 0)) stored as 0 at CREATE
			//     must not become NULL after a zero-net delta pass). Covered by the Fix E cases in
			//     test/sql/left_join.test.
			//   else: transition from matched to unmatched (v.mc > 0, d.mc = -v.mc). Right-side
			//     data is gone; reset to null_val. Folded projections such as
			//     SUM(COALESCE(r.x, 0)) or COALESCE(SUM(r.x), 0) would need 0 instead of NULL
			//     here, but the classifier (OuterJoinAggregateNeedsRecompute) sends those
			//     shapes to GROUP_RECOMPUTE, so this branch never sees them.
			// New groups insert the delta value when matched and null_val otherwise.
			string matched_update = BuildUpdatedAggregateColumn(col);
			string matched_insert = "d." + col;
			auto sum_count = sum_null_count_cols.find(col);
			if (sum_count != sum_null_count_cols.end()) {
				matched_update = BuildNullableSum(matched_update, BuildUpdatedAggregateColumn(sum_count->second));
				matched_insert = BuildNullableSum(matched_insert, "d." + sum_count->second);
			}
			update_set += col + " = CASE WHEN " + mc_new + " > 0 THEN " + matched_update + " WHEN COALESCE(v." +
			              match_count_col + ", 0) = 0 THEN v." + col + " ELSE " + null_val + " END";
			insert_vals +=
			    "CASE WHEN d." + match_count_col + " > 0 THEN " + matched_insert + " ELSE " + null_val + " END";
		}
	}
	// Delete empty groups — a group is empty iff its row count is 0. We can only detect
	// this when the MV has a COUNT-type aggregate (either an explicit COUNT(*) / COUNT(x),
	// or a hidden count from AVG/STDDEV decomposition). For MVs with only SUM-style
	// aggregates, `SUM=0` does NOT mean the group is empty — e.g.
	//   SUM(CASE WHEN C_BALANCE < 0 THEN C_YTD_PAYMENT ELSE 0 END)
	// legitimately returns 0 for every row when C_YTD_PAYMENT is always 0. Skip the
	// cleanup in that case to avoid deleting valid rows.
	// Also skip when insert_only (groups can't reach zero from inserts alone).
	//
	// LEFT JOIN views (openivm_match_count present): a preserved-side row with no match legitimately has
	// inner-side COUNT = 0 and would look "empty", so inner-side counts alone cannot decide emptiness;
	// skipping these views would leave genuinely emptied groups behind as zeroed rows. The discriminator
	// is the OUTPUT-row count: a NULL-padded group still has count_star >= 1, whereas a group with no
	// preserved-side rows left has count_star = 0. Since the predicate ANDs every count column, the
	// NULL-padded case is preserved as long as count_star is among them -- so LEFT JOIN views are
	// included when a count_star-type column anchors the predicate, and skipped otherwise.
	// This relies on count_star actually counting NULL-padded output rows, which requires the
	// secondary delta to emit the reappearance row at EVERY level including a single LEFT JOIN.
	vector<string> count_cols;
	string count_star_anchor;
	if (!insert_only) {
		// Find COUNT-type columns. aggregate_types is parallel to the user-facing aggregate
		// list; col_agg_type maps column name -> aggregate function. Also consider hidden
		// openivm_count_<N> columns from AVG/STDDEV decomposition.
		for (auto &entry : col_agg_type) {
			if (entry.second == "count" || entry.second == "count_star") {
				count_cols.push_back(entry.first);
			}
		}
		for (auto &column : aggregates) {
			if (column.rfind(openivm::COUNT_COL_PREFIX, 0) == 0 || column == openivm::COUNT_STAR_COL ||
			    column == openivm::DISTINCT_COUNT_COL) {
				count_cols.push_back(column);
			}
		}
		// LEFT JOIN views may only be cleaned up when an output-row count anchors the predicate.
		for (auto &c : count_cols) {
			auto it = col_agg_type.find(c);
			if (c == string(openivm::COUNT_STAR_COL) || (it != col_agg_type.end() && it->second == "count_star")) {
				count_star_anchor = c;
				break;
			}
		}
		if (has_match_count && count_star_anchor.empty()) {
			count_cols.clear();
			OPENIVM_DEBUG_PRINT("[CompileAggregateGroups] LEFT JOIN view without a count_star anchor — skipping "
			                    "empty-group cleanup so NULL-padded groups are not deleted\n");
		}
	}
	auto empty_group = [&](const std::function<string(const string &)> &count) {
		return StringUtil::Join(count_cols, count_cols.size(), " and ",
		                        [&](const string &col) { return "COALESCE(" + count(col) + ", 0) = 0"; });
	};
	// Without LEFT JOIN gating every count column takes its plain updated value, so the MERGE itself
	// removes emptied groups and skips empty new ones instead of a later scan of the whole data table.
	// Every other count counts a subset of COUNT(*)'s rows, so COUNT(*) alone decides emptiness; one
	// short condition keeps the MERGE as cheap to plan as the statement it replaces.
	bool merge_removes_empty_groups = options.multi_action_merge && !count_star_anchor.empty() && !has_match_count;
	string delete_empty_groups, insert_condition;
	if (merge_removes_empty_groups) {
		delete_empty_groups = "\nWHEN MATCHED AND COALESCE(v." + count_star_anchor + ", 0) + COALESCE(d." +
		                      count_star_anchor + ", 0) = 0 THEN DELETE";
		insert_condition = " AND COALESCE(d." + count_star_anchor + ", 0) <> 0";
	}
	auto key_insert_values = StringUtil::Join(keys, keys.size(), ", ", [&](const string &key) {
		return "d." + SqlUtils::QuoteIdentifier(key, options.dialect);
	});
	unordered_map<string, string> repaired_outputs;
	if (!floating_states.empty() && !quoted_derived_output_expressions.empty()) {
		unordered_map<string, string> inputs;
		for (auto &name : column_names) {
			auto prefix = keys_set.count(name) ? "openivm_target." : "openivm_repaired.";
			inputs[name] = prefix + DialectQuoteIdent(name, options.dialect);
		}
		for (auto &output : quoted_derived_output_expressions) {
			repaired_outputs[aggregate_raw_names.at(output.first)] = render_finalized(output.second, inputs, "");
		}
	}
	auto repair = CompileNonFiniteAggregateRepair(data_table, options.view_query_sql, delta_view, delta_ts_filter,
	                                              column_names, keys, floating_states, options.nonfinite_repair_guard,
	                                              options.dialect, options.render_repair_query, repaired_outputs);
	string returning;
	if (!repair.empty() && options.nonfinite_repair_guard == NonFiniteRepairGuard::RETURNING) {
		returning = " RETURNING (" + NonFiniteAggregatePredicate(floating_states, "v.", options.dialect) + ") AS " +
		            NONFINITE_REPAIR_FLAG;
	}
	string merge_query = "WITH refresh_cte AS (\n" + cte_body + ")\n" + "MERGE INTO " + data_table + " v USING " +
	                     merge_source + " d\nON " + on_clause + delete_empty_groups +
	                     "\nWHEN MATCHED THEN UPDATE SET " + update_set + "\nWHEN NOT MATCHED" + insert_condition +
	                     " THEN INSERT (" + insert_cols + ") VALUES (" + key_insert_values + ", " + insert_vals + ")" +
	                     returning + ";\n" + sign_fixup;

	string upsert_query = merge_query + "\n";
	bool rowid_available = std::none_of(column_names.begin(), column_names.end(), [](const string &column) {
		return StringUtil::CIEquals(column, "rowid") || StringUtil::CIEquals(column, "__openivm_target_rowid");
	});
	if (insert_only && options.use_ducklake_rowid_upsert && rowid_available && !has_match_count &&
	    !(options.cascade_delta_specs && options.inline_cascade_delta)) {
		// DuckLake MERGE scans the full target even for a small delta. Stage the
		// matched rowids once, then let UPDATE and INSERT consume that small table.
		string matched = SqlUtils::QuoteIdentifier("openivm_rowid_matches_" + view_name);
		string target_rowid = SqlUtils::QuoteIdentifier("__openivm_target_rowid");
		OPENIVM_DEBUG_PRINT("[CompileAggregateGroups] staging DuckLake rowid upsert for '%s'\n", view_name.c_str());
		upsert_query = "CREATE TEMP TABLE " + matched + " AS WITH refresh_cte AS (\n" + cte_body +
		               ")\nSELECT d.*, v.rowid AS " + target_rowid + " FROM " + merge_source + " d LEFT JOIN " +
		               data_table + " v ON " + on_clause + ";\n" + "UPDATE " + data_table + " v SET " + update_set +
		               " FROM " + matched + " d WHERE v.rowid = d." + target_rowid + ";\n" + "INSERT INTO " +
		               data_table + " (" + insert_cols + ") SELECT " + key_insert_values + ", " + insert_vals +
		               " FROM " + matched + " d WHERE d." + target_rowid + " IS NULL;\n" + "DROP TABLE " + matched +
		               ";\n";
	}
	upsert_query += repair;
	if (insert_only && options.cascade_delta_specs && options.inline_cascade_delta) {
		// The inline companion emitted by refresh_sql.cpp is a compact aggregate-delta
		// encoding (-1 NULL marker + positive delta). That is enough for downstream SUM/COUNT,
		// but not for arbitrary downstream consumers and MIN/MAX. Keep the fast MERGE for this
		// MV, then replace the delta view with a true -old/+new affected-group multiset.
		string marker_predicate = string(openivm::MULTIPLICITY_COL) + " < 0";
		for (auto &column : aggregates) {
			marker_predicate += " AND " + column + " IS NULL";
		}
		auto signed_delta =
		    BuildAffectedGroupSignedDelta(data_table, delta_view, keys, column_names, delta_ts_filter,
		                                  view_name + "_merge", /*persistent_scratch=*/true, options.dialect);
		upsert_query = "DELETE FROM " + delta_view + " WHERE " + marker_predicate +
		               (delta_ts_filter.empty() ? "" : " AND " + delta_ts_filter) + ";\n" + signed_delta.snapshot +
		               merge_query + "\n" + repair + signed_delta.publish;
	}

	if (!count_cols.empty() && !merge_removes_empty_groups) {
		upsert_query +=
		    "\ndelete from " + data_table + " where " + empty_group([](const string &col) { return col; }) + ";\n";
	}
	return upsert_query;
}

bool ScalarAggregateNeedsOutputBindings(const vector<string> &column_names,
                                        const DerivedAggregateOutputInfo &derived_outputs) {
	if (std::none_of(column_names.begin(), column_names.end(),
	                 [](const string &name) { return StringUtil::StartsWith(name, openivm::SUM_COL_PREFIX); })) {
		return false;
	}
	case_insensitive_set_t bound_names;
	if (derived_outputs.complete) {
		for (auto &input : derived_outputs.inputs) {
			bound_names.insert(input.output_column);
		}
		for (auto &output : derived_outputs.outputs) {
			bound_names.insert(output.output_column);
		}
	}
	const string *unbound = nullptr;
	for (auto &name : column_names) {
		if (!IncrementalTableNames::IsInternalColumn(name) && !bound_names.count(name)) {
			if (unbound) {
				return true;
			}
			unbound = &name;
		}
	}
	if (!unbound) {
		return false;
	}
	// Legacy metadata omitted direct decomposed outputs. A single unresolved column can
	// use the one matching pair of helpers; multiple pairs can also have swapped aliases.
	auto decomp = DetectDerivedAggColumns(column_names);
	return decomp.derived_cols.size() != 1 || !decomp.derived_cols.count(*unbound);
}

string CompileSimpleAggregates(const string &view_name, const vector<string> &column_names,
                               const string &view_query_sql, bool has_minmax, const string &delta_ts_filter,
                               const string &catalog_prefix, const vector<LogicalType> &column_types,
                               const DerivedAggregateOutputInfo &derived_outputs,
                               const DerivedAggregateOutputRenderer &render_derived_output, SqlDialect dialect,
                               NonFiniteRepairGuard repair_guard,
                               const AggregateRepairQueryRenderer &render_repair_query) {
	string data_table = catalog_prefix + SqlUtils::QuoteIdentifier(IncrementalTableNames::DataTableName(view_name));
	unordered_set<string> derived_columns;
	if (derived_outputs.complete) {
		for (auto &output : derived_outputs.outputs) {
			derived_columns.insert(output.output_column);
		}
	}

	// Any non-summable column (VARCHAR literal, CASE result, LIST) forces a full
	// MV recompute — the `sum(case mult=false then -<col> else <col> end)` path
	// can't type-check negation or list-zip element-wise for these types.
	// SIMPLE_AGGREGATE has no GROUP BY, so recompute the whole MV.
	bool has_non_summable_col = false;
	for (size_t i = 0; i < column_names.size() && i < column_types.size(); i++) {
		auto &name = column_names[i];
		if (name != string(openivm::MULTIPLICITY_COL) && name != string(openivm::TIMESTAMP_COL) &&
		    !derived_columns.count(name) && !column_types[i].IsNumeric()) {
			has_non_summable_col = true;
			break;
		}
	}
	if (has_minmax || has_non_summable_col) {
		return "DELETE FROM " + data_table + ";\nINSERT INTO " + data_table + " " + view_query_sql + ";\n";
	}

	string delta_view = catalog_prefix + SqlUtils::QuoteIdentifier(SqlUtils::DeltaName(view_name));
	string mul = string(openivm::MULTIPLICITY_COL);
	string ts_where = delta_ts_filter.empty() ? "" : " WHERE " + delta_ts_filter;

	auto decomp = DetectDerivedAggColumns(column_names);
	auto sum_null_count_cols = DetectIndexedStateColumns(column_names, openivm::SUM_COUNT_COL_PREFIX, dialect);
	auto &d_derived = decomp.derived_cols;
	auto &d_sum = decomp.sum_cols;
	auto &d_sum_sq = decomp.sum_sq_cols;
	auto &d_count = decomp.count_cols;
	if (derived_outputs.complete) {
		for (auto &input : derived_outputs.inputs) {
			// A real additive output can have the same name as a decomposed helper's suffix.
			d_derived.erase(input.output_column);
		}
	}

	// Single CTE consolidates all delta columns in one pass.
	string cte = "WITH openivm_delta AS (\n  SELECT ";
	string update_set;
	bool first = true;

	for (auto &raw_col : column_names) {
		if (raw_col == mul || d_derived.count(raw_col) || derived_columns.count(raw_col)) {
			continue; // skip multiplicity and derived columns (AVG, STDDEV, VARIANCE)
		}
		string column = SqlUtils::QuoteIdentifier(raw_col, dialect);
		string delta_column = SqlUtils::QuoteIdentifier("d_" + raw_col, dialect);
		if (!first) {
			cte += ",\n    ";
			update_set += ",\n  ";
		}
		first = false;
		// Z-set bag-aware sum: weight w∈ℤ scales the column value before SUM.
		cte += "SUM(" + mul + " * " + column + ") AS " + delta_column;
		string updated = "COALESCE(" + column + ", 0) + COALESCE((SELECT " + delta_column + " FROM openivm_delta), 0)";
		auto sum_count = sum_null_count_cols.find(column);
		if (sum_count != sum_null_count_cols.end()) {
			auto &count_col = sum_count->second;
			updated = BuildNullableSum(updated, "COALESCE(" + count_col + ", 0) + COALESCE((SELECT d_" + count_col +
			                                        " FROM openivm_delta), 0)");
		}
		update_set += column + " = " + updated;
	}
	cte += "\n  FROM " + delta_view + ts_where + "\n)\n";

	string result = first ? "" : cte + "UPDATE " + data_table + " SET\n  " + update_set + ";\n";

	// Only the additive state can lose information during the signed update.
	vector<string> floating_states;
	for (idx_t i = 0; i < column_names.size() && i < column_types.size(); i++) {
		auto &name = column_names[i];
		if (column_types[i].IsFloating() && !d_derived.count(name) && !derived_columns.count(name)) {
			floating_states.push_back(name);
		}
	}
	auto repair = CompileNonFiniteAggregateRepair(data_table, view_query_sql, delta_view, delta_ts_filter, column_names,
	                                              {}, floating_states, repair_guard, dialect, render_repair_query);
	if (!repair.empty() && repair_guard == NonFiniteRepairGuard::RETURNING && !result.empty()) {
		result.insert(result.rfind(';'), " RETURNING (" + NonFiniteAggregatePredicate(floating_states, "", dialect) +
		                                     ") AS " + NONFINITE_REPAIR_FLAG);
	}
	result += repair;

	// Recompute derived columns (AVG, STDDEV/VARIANCE) from updated hidden columns
	for (auto &entry : d_sum) {
		auto &alias = entry.first;
		auto sum_col = SqlUtils::QuoteIdentifier(entry.second, dialect);
		if (!d_derived.count(alias) || derived_columns.count(alias) ||
		    std::find(column_names.begin(), column_names.end(), alias) == column_names.end()) {
			continue;
		}
		string count_col = SqlUtils::QuoteIdentifier(d_count[alias], dialect);
		string formula;
		if (d_sum_sq.count(alias)) {
			// STDDEV/VARIANCE: recompute from sum, sum_sq, count
			formula = BuildGuardedVarianceFormula(sum_col, SqlUtils::QuoteIdentifier(d_sum_sq.at(alias), dialect),
			                                      count_col, decomp.variance_kinds.at(alias));
		} else {
			// AVG: recompute from sum/count
			formula = BuildAvgFormula(sum_col, count_col);
		}
		result +=
		    "UPDATE " + data_table + " SET " + SqlUtils::QuoteIdentifier(alias, dialect) + " = " + formula + ";\n";
	}
	if (!derived_columns.empty()) {
		vector<string> assignments;
		for (auto &output : derived_outputs.outputs) {
			auto expression =
			    render_derived_output ? render_derived_output(output.expression_sql, {}) : output.expression_sql;
			assignments.push_back(SqlUtils::QuoteIdentifier(output.output_column, dialect) + " = " + expression);
		}
		result += "UPDATE " + data_table + " SET " + StringUtil::Join(assignments, ", ") + ";\n";
		OPENIVM_DEBUG_PRINT("[CompileSimpleAggregates] Finalized %zu derived outputs from updated state\n",
		                    assignments.size());
	}

	return result;
}

string CompileProjectionsFilters(const string &view_name, const vector<string> &column_names,
                                 const vector<LogicalType> &column_types, const string &delta_ts_filter,
                                 const string &catalog_prefix, bool insert_only, string *appended_rows,
                                 const RowIdentity &identity) {
	string data_table = catalog_prefix + SqlUtils::QuoteIdentifier(IncrementalTableNames::DataTableName(view_name));
	string delta_view = catalog_prefix + SqlUtils::QuoteIdentifier(SqlUtils::DeltaName(view_name));
	return CompileProjectionDelta(data_table, delta_view, column_names, column_types, delta_ts_filter, insert_only,
	                              appended_rows, identity);
}

string CompileProjectionDelta(const string &data_table, const string &delta_view, const vector<string> &column_names,
                              const vector<LogicalType> &column_types, const string &delta_ts_filter, bool insert_only,
                              string *appended_rows, const RowIdentity &identity, bool name_insert_columns,
                              const string &net_table) {
	string mul = string(openivm::MULTIPLICITY_COL);
	string ts_where = delta_ts_filter.empty() ? "" : " WHERE " + delta_ts_filter;

	auto data_columns = SqlUtils::WithoutMultiplicity(column_names);
	if (data_columns.empty()) {
		throw InvalidInputException("Cannot compile projection refresh for table '%s': delta relation '%s' has no "
		                            "user-visible columns",
		                            data_table, delta_view);
	}
	string select_columns = SqlUtils::JoinQuotedColumns(data_columns, identity.dialect);
	auto insert_target = name_insert_columns ? data_table + " (" + select_columns + ")" : data_table;
	string delete_candidate_columns = SqlUtils::JoinQualifiedAliasedColumns(data_columns, "v", identity.dialect);

	if (insert_only) {
		// Insert-only fast path: append projected delta rows directly. Do not run the signed net
		// consolidation/delete path here; byte-identical duplicates are distinct bag entries and
		// must be appended once per positive multiplicity.
		string mul_filter = delta_ts_filter.empty() ? "WHERE " + mul + " > 0" : ts_where + " AND " + mul + " > 0";
		string rows = "SELECT " + select_columns + "\nFROM " + delta_view + "\nCROSS JOIN generate_series(1, " + mul +
		              "::BIGINT)\n" + mul_filter;
		if (appended_rows) {
			*appended_rows = rows;
		}
		return "INSERT INTO " + insert_target + " " + rows + ";\n";
	}

	// Consolidate and delete copies by the same representation-aware identity. SQL equality
	// merges values that projections can still tell apart: collated strings, signed zeros,
	// interval components and such values nested in composite types.
	D_ASSERT(column_names.size() == column_types.size());
	const bool native = identity.dialect == SqlDialect::DUCKDB;
	vector<string> net_columns, group_keys, row_keys, match_keys, identity_filters;
	string identity_columns;
	idx_t next_identity_index = 0;
	for (idx_t index = 0; index < column_names.size(); index++) {
		if (column_names[index] == mul) {
			continue;
		}
		auto column = SqlUtils::QuoteIdentifier(column_names[index], identity.dialect);
		const auto &type = column_types[index];
		if (native && type.id() == LogicalTypeId::VARCHAR &&
		    SqlUtils::ContainsCollatedString(type, identity.collation)) {
			// Group, match and rank collated strings by their bytes alone. This keeps distinct spellings apart
			// and avoids applying the collation to every row of the view while joining it.
			auto binary = [](const string &value) {
				return "(" + value + ") COLLATE \"binary\"";
			};
			net_columns.push_back(binary(column) + " AS " + column);
			group_keys.push_back(binary(column));
			row_keys.push_back(binary(column));
			match_keys.push_back(binary("v." + column) + " IS NOT DISTINCT FROM " + binary("d." + column));
			continue;
		}
		net_columns.push_back(column);
		group_keys.push_back(column);
		row_keys.push_back(column);
		match_keys.push_back("v." + column + " IS NOT DISTINCT FROM d." + column);
		auto comparison_key = [&](const string &value) {
			return SqlUtils::ComparisonIdentitySQL(value, type, identity.dialect, identity.collation);
		};
		auto unqualified = comparison_key(column);
		if (unqualified.empty()) {
			continue;
		}
		group_keys.push_back(unqualified);
		if (!native) {
			match_keys.push_back("(" + comparison_key("v." + column) + ") IS NOT DISTINCT FROM (" +
			                     comparison_key("d." + column) + ")");
			row_keys.push_back(unqualified);
			continue;
		}
		// Carry the identity of each net tuple, and compare it only on rows that already match it
		// under SQL equality, so the materialized view is not scanned with the identity function.
		string alias;
		do {
			alias = "openivm_identity_" + to_string(next_identity_index++);
		} while (ContainsCI(data_columns, alias));
		auto identity_column = SqlUtils::QuoteIdentifier(alias);
		net_columns.push_back(unqualified + " AS " + identity_column);
		identity_columns += ", d." + identity_column;
		row_keys.push_back(identity_column);
		identity_filters.push_back("(" + unqualified + ") IS NOT DISTINCT FROM " + identity_column);
	}
	OPENIVM_DEBUG_PRINT("[CompileProjectionDelta] Compiled representation-aware tuple consolidation for %s (%zu "
	                    "identity filters)\n",
	                    data_table.c_str(), identity_filters.size());

	// Consolidate deltas into net changes per distinct tuple (1 pass over delta_view).
	// _net > 0 = net insertions, _net < 0 = net deletions. With integer weights this is
	// just SUM(weight) — no CASE round-trip needed.
	string cte_body = "SELECT " + StringUtil::Join(net_columns, ", ") + ",\n    SUM(" + mul + ") AS _net\n  FROM " +
	                  delta_view + ts_where + "\n  GROUP BY " + StringUtil::Join(group_keys, ", ") + "\n  HAVING SUM(" +
	                  mul + ") != 0";
	string prepare_net;
	if (!net_table.empty()) {
		// Shared publication consumes the same net tuples that drive this upsert.
		prepare_net = "CREATE TEMP TABLE " + net_table + " AS " + cte_body + ";\n";
		cte_body = "SELECT * FROM " + net_table;
	}

	// DELETE: remove exactly |_net| copies per tuple using rowid + ROW_NUMBER. Join
	// negative net tuples to the MV first so duplicate ranking only touches affected
	// candidates, not the whole materialized view.
	string matches = "  SELECT v.rowid, " + delete_candidate_columns + ", d._net" + identity_columns + "\n  FROM " +
	                 data_table + " v JOIN openivm_delete_net d ON " + StringUtil::Join(match_keys, " AND ");
	string candidates = identity_filters.empty()
	                        ? "openivm_delete_candidates AS (\n" + matches + "\n)"
	                        : "openivm_delete_matches AS MATERIALIZED (\n" + matches +
	                              "\n), openivm_delete_candidates AS (\n  SELECT * FROM openivm_delete_matches WHERE " +
	                              StringUtil::Join(identity_filters, " AND ") + "\n)";
	string delete_query = "WITH openivm_net AS (\n  " + cte_body +
	                      "\n)\n"
	                      ", openivm_delete_net AS (\n"
	                      "  SELECT * FROM openivm_net WHERE _net < 0\n"
	                      "), " +
	                      candidates +
	                      ", openivm_ranked_deletes AS (\n"
	                      "  SELECT rowid, _net,\n"
	                      "    ROW_NUMBER() OVER (PARTITION BY " +
	                      StringUtil::Join(row_keys, ", ") +
	                      " ORDER BY rowid) AS _rn\n"
	                      "  FROM openivm_delete_candidates\n"
	                      ")\n"
	                      "DELETE FROM " +
	                      data_table +
	                      " WHERE rowid IN (\n"
	                      "  SELECT rowid FROM openivm_ranked_deletes WHERE _rn <= -_net\n"
	                      ");\n\n";

	// INSERT: replicate each net-insert tuple _net times using generate_series.
	string insert_query = "WITH openivm_net AS (\n  " + cte_body +
	                      "\n)\n"
	                      "INSERT INTO " +
	                      insert_target + " SELECT " + select_columns +
	                      "\nFROM openivm_net, generate_series(1, openivm_net._net::BIGINT)\nWHERE "
	                      "openivm_net._net > 0;\n";

	return prepare_net + delete_query + insert_query;
}

string CompileFullRecompute(const string &view_name, const string &view_query_sql, const string &catalog_prefix,
                            bool emit_cascade_delta, const vector<string> &unique_keys, const vector<string> &columns,
                            const vector<LogicalType> &column_types) {
	string data_table = catalog_prefix + SqlUtils::QuoteIdentifier(IncrementalTableNames::DataTableName(view_name));
	string recompute_temp;
	if (!unique_keys.empty()) {
		recompute_temp = SqlUtils::QuoteIdentifier("openivm_full_recompute_" + view_name);
	}
	if (!emit_cascade_delta) {
		return SqlUtils::BuildFullRecomputeSQL(data_table, view_query_sql, unique_keys, recompute_temp, columns,
		                                       column_types);
	}
	string delta_table = catalog_prefix + SqlUtils::QuoteIdentifier(SqlUtils::DeltaName(view_name));
	string old_temp_table = SqlUtils::QuoteIdentifier(string(openivm::TEMP_TABLE_PREFIX) + view_name);
	string new_temp_table = SqlUtils::QuoteIdentifier(string("openivm_new_") + view_name);
	string sql =
	    "CREATE OR REPLACE TEMP TABLE " + old_temp_table + " AS\nSELECT * FROM " + data_table + " openivm_old;\n\n";
	sql += "CREATE OR REPLACE TEMP TABLE " + new_temp_table + " AS\nSELECT * FROM (" + view_query_sql +
	       ") openivm_recompute;\n\n";
	sql += SqlUtils::BuildFullRecomputeSQL(data_table, "SELECT * FROM " + new_temp_table, unique_keys, recompute_temp,
	                                       columns, column_types);
	sql += "\n" + BuildSignedMultisetDeltaInsertSQL(delta_table, old_temp_table, new_temp_table);
	sql += "DROP TABLE IF EXISTS " + old_temp_table + ";\nDROP TABLE IF EXISTS " + new_temp_table + ";\n";
	OPENIVM_DEBUG_PRINT("[CompileFullRecompute] unscopable recompute for '%s' — emitting signed whole-view cascade "
	                    "delta\n",
	                    view_name.c_str());
	return sql;
}

static string BuildUnionDeltaAffectedKeys(const string &view_query_sql, const string &group_csv,
                                          const vector<GroupRecomputeDeltaSpec> &delta_table_specs) {
	string delta_query = view_query_sql;
	for (auto &spec : delta_table_specs) {
		auto next =
		    SqlUtils::ReplaceTableReferences(delta_query, spec.source_sql, BuildGroupRecomputeDeltaRowsSQL(spec));
		if (next == delta_query) {
			return "";
		}
		delta_query = std::move(next);
	}
	return "SELECT DISTINCT " + group_csv + " FROM (" + delta_query + ") openivm_union_delta_keys";
}

string CompileGroupRecompute(ClientContext &context, const string &view_name, const string &view_query_sql,
                             const vector<string> &group_columns,
                             const vector<GroupRecomputeDeltaSpec> &delta_table_specs, const string &catalog_prefix,
                             bool emit_cascade_delta, GroupRecomputeAffectedMode affected_mode,
                             const string &affected_query_sql, bool has_source_deletes, const RowIdentity &identity,
                             const GroupRecomputeOutputOptions &output) {
	auto dialect = identity.dialect;
	string data_table = catalog_prefix + SqlUtils::QuoteIdentifier(IncrementalTableNames::DataTableName(view_name));
	// A renderer translates the stored DuckDB query for a non-DuckDB target; the cascade statements around it are
	// shared by every target.
	D_ASSERT(!output.render_query || (affected_mode != GroupRecomputeAffectedMode::DIRECT_SOURCE_KEYS &&
	                                  (!emit_cascade_delta || dialect == SqlDialect::SPARK)));
	vector<GroupRecomputeScanGuard> scan_guards;

	// No GROUP BY columns or no source deltas registered → can't scope; fall back to full.
	// A cascade delta was still requested, so emit the whole-view signed delta rather than
	// silently producing a program with no `openivm_delta_<view>` rows.
	if (group_columns.empty() || delta_table_specs.empty()) {
		return CompileFullRecompute(view_name, view_query_sql, catalog_prefix, emit_cascade_delta);
	}

	string group_csv = SqlUtils::JoinQuotedColumns(group_columns);
	auto current_diff = [&]() {
		string rendered;
		const auto &query = output.render_query ? (rendered = output.render_query(view_query_sql, output.data_columns))
		                                        : view_query_sql;
		const auto &identity_source = output.identity_source.empty() ? data_table : output.identity_source;
		return BuildCurrentDiffGroupRecomputeSQL(view_name, data_table, query, group_columns, identity, catalog_prefix,
		                                         emit_cascade_delta,
		                                         RepresentationWitnesses(context, identity_source, dialect), output);
	};

	string affected_temp_table = SqlUtils::QuoteIdentifier("openivm_affected_" + view_name);
	string recompute_query = view_query_sql;
	auto render_queries = [&](string &affected_query) {
		if (output.render_query) {
			recompute_query = output.render_query(recompute_query, output.data_columns);
			affected_query = output.render_query(affected_query, group_columns);
		}
	};
	if (affected_mode == GroupRecomputeAffectedMode::UNION_DELTA_KEYS) {
		// In a row-local UNION tree, any changed output key comes from an old or new delta image.
		// Current rows of every arm still participate in repairing affected keys.
		if (affected_query_sql.empty() && Settings::Get<DefaultCollationSetting>(context).empty()) {
			auto affected_keys = BuildUnionDeltaAffectedKeys(view_query_sql, group_csv, delta_table_specs);
			if (!affected_keys.empty()) {
				if (emit_cascade_delta) {
					render_queries(affected_keys);
					auto affected = QualifySparkRefreshStage(affected_temp_table, data_table, dialect);
					return BuildAffectedGroupCascadeSQL(view_name, data_table, recompute_query, affected, affected_keys,
					                                    group_columns, catalog_prefix, dialect);
				}
				render_queries(affected_keys);
				// Spark lowers the UNION affected-key table to a session-local view.
				auto match =
				    SqlUtils::BuildNullSafeKeyPredicate(group_columns, "openivm_aff.", "openivm_tgt.", dialect);
				return BuildAffectedKeyRefreshSQL(data_table, recompute_query, affected_keys, "openivm_tgt",
				                                  "AS openivm_tgt", "openivm_aff", match, match, affected_temp_table);
			}
		}
		affected_mode = GroupRecomputeAffectedMode::SOURCE_DELTA_RELAX_AGGREGATE_FILTER;
	}
	// DIRECT_SOURCE_KEYS embeds this relation in the recompute query as well as its final filter.
	affected_temp_table = QualifySparkRefreshStage(affected_temp_table, data_table, dialect);
	if (affected_query_sql.empty() && affected_mode != GroupRecomputeAffectedMode::DIRECT_SOURCE_KEYS &&
	    ShouldUseCurrentDiffGroupRecompute(view_query_sql, delta_table_specs)) {
		OPENIVM_DEBUG_PRINT("[CompileGroupRecompute] using current-diff affected keys for large affected query\n");
		return current_diff();
	}
	if (affected_mode == GroupRecomputeAffectedMode::CURRENT_DIFF) {
		OPENIVM_DEBUG_PRINT("[CompileGroupRecompute] using current-diff affected keys from model metadata\n");
		return current_diff();
	}
	string affected_view_query_sql = affected_query_sql.empty() ? view_query_sql : affected_query_sql;
	if (affected_mode == GroupRecomputeAffectedMode::SOURCE_DELTA_RELAX_AGGREGATE_FILTER &&
	    !TryBuildGroupRecomputeAffectedQuery(view_query_sql, affected_view_query_sql)) {
		OPENIVM_DEBUG_PRINT("[CompileGroupRecompute] using current-diff affected keys; aggregate filter relaxation "
		                    "was ambiguous\n");
		return current_diff();
	}

	const bool check_deleted_join_rows =
	    has_source_deletes && affected_mode == GroupRecomputeAffectedMode::SOURCE_DELTA && affected_query_sql.empty() &&
	    EstimateGroupRecomputeAffectedVariants(delta_table_specs) > 1;
	const bool check_variants = affected_mode != GroupRecomputeAffectedMode::DIRECT_SOURCE_KEYS &&
	                            MayHaveAffectedVariantRewrite(affected_view_query_sql);
	unique_ptr<SelectStatement> view_tree;
	if (check_deleted_join_rows || check_variants) {
		view_tree = SqlUtils::TryParseSelect(affected_view_query_sql);
		if (!view_tree) {
			return current_diff();
		}
	}
	const bool include_deleted_join_rows =
	    check_deleted_join_rows && CanIncludeDeletedJoinRows(context, *view_tree->node, group_columns);
	if (include_deleted_join_rows) {
		OPENIVM_DEBUG_PRINT("[CompileGroupRecompute] Including deleted rows in join key discovery for %s\n",
		                    view_name.c_str());
	}
	// Sources with pending changes, which can hide or reveal a null extension in every variant.
	vector<QualifiedName> changed_sources;
	for (auto &spec : delta_table_specs) {
		auto source = ParseTableRef(spec.source_sql);
		if (!source || source->type != TableReferenceType::BASE_TABLE) {
			return current_diff();
		}
		changed_sources.push_back(source->Cast<BaseTableRef>().GetQualifiedName());
	}
	bool needs_deleted_rows = has_source_deletes && EstimateGroupRecomputeAffectedVariants(delta_table_specs) > 1;
	// Each variant needing the rewriter is a copy of the parsed view; the others keep textual substitution.
	bool rewrite_variants = false;
	bool parse_each_variant = false;
	bool expand_distinct_candidates = false;
	if (check_variants && !include_deleted_join_rows) {
		// Subquery expressions (only in original-SQL views) can reorder occurrences and hide joins from
		// NeedsRewrite, so such views parse each textual variant.
		parse_each_variant = HasExpressionSubquery(*view_tree->node);
		FilteringJoinAffectedRewriter analysis(context, changed_sources);
		rewrite_variants = analysis.NeedsRewrite(*view_tree->node) || parse_each_variant;
		expand_distinct_candidates =
		    analysis.has_changed_deduplication && DeduplicationMayChangeIdentity(context, *view_tree);
		rewrite_variants |= expand_distinct_candidates;
		if (!rewrite_variants) {
			// Nothing changes, so the plain view gives the join flags for widening.
			if (!analysis.Rewrite(*view_tree->node, true)) {
				return current_diff();
			}
			if (needs_deleted_rows && analysis.has_join) {
				if (!analysis.row_local_view) {
					return current_diff();
				}
				// Widened variants can reach tuples absent from both complete snapshots.
				// Pass them through the same expression guards as null-extension rewrites.
				rewrite_variants = true;
			}
		}
	}
	// For each source, the view over its delta rows (one variant per occurrence) yields the affected keys.
	string affected_subquery;
	for (size_t i = 0; i < delta_table_specs.size(); i++) {
		const auto &spec = delta_table_specs[i];
		const string &base = spec.base_table;

		string delta_subselect = BuildGroupRecomputeDeltaRowsSQL(spec);
		if (affected_mode == GroupRecomputeAffectedMode::DIRECT_SOURCE_KEYS) {
			// Both signs/images participate: deleting a maximum or moving a key
			// must repair the old group as well as any new group. Do not run the
			// view predicate against delta rows to discover affected keys.
			if (!affected_subquery.empty()) {
				affected_subquery += "\n  UNION\n  ";
			}
			if (!spec.source_key.empty() && group_columns.size() != 1) {
				throw InternalException("Expected one output partition key for group-recompute source %s", base);
			}
			auto source_key = SqlUtils::QuoteIdentifier(spec.source_key);
			auto output_key = SqlUtils::QuoteIdentifier(group_columns.front());
			auto key_projection = spec.source_key.empty() ? group_csv : source_key + " AS " + output_key;
			affected_subquery +=
			    "SELECT DISTINCT " + key_projection + " FROM " + delta_subselect + " openivm_source_keys";
			// The key-locality proof allows restriction of every source occurrence,
			// including below aggregates; do not rely on backend semi-join pushdown.
			const string &source_full = spec.source_sql;
			if (output.render_guarded_query) {
				// The target renders the stored query itself; each scan of the source gets the same restriction.
				auto source = ParseTableRef(source_full);
				if (!source || source->type != TableReferenceType::BASE_TABLE) {
					throw InternalException("Group-recompute source %s is not a table", source_full);
				}
				GroupRecomputeScanGuard guard;
				for (auto &part : source->Cast<BaseTableRef>().GetQualifiedName().Path()) {
					guard.source_path.push_back(part.GetIdentifierName());
				}
				guard.predicate = [&, spec, output_key](const string &qualifier) {
					auto match = spec.source_key.empty()
					                 ? SqlUtils::BuildNullSafeKeyPredicate(group_columns, "openivm_aff.",
					                                                       qualifier + ".", dialect)
					                 : "openivm_aff." + output_key + " IS NOT DISTINCT FROM " + qualifier + "." +
					                       SqlUtils::QuoteIdentifier(spec.source_key, dialect);
					return "EXISTS (SELECT 1 FROM " + affected_temp_table + " AS openivm_aff WHERE " + match + ")";
				};
				scan_guards.push_back(std::move(guard));
				continue;
			}
			string source_ref = SqlUtils::FindTableReference(view_query_sql, source_full);
			if (source_ref.empty()) {
				source_ref = SqlUtils::FindTableReference(view_query_sql, SqlUtils::QuoteIdentifier(base));
			}
			if (source_ref.empty()) {
				throw InternalException("Missing group-recompute source %s in %s", source_full, view_name);
			}
			auto source_match = spec.source_key.empty()
			                        ? SqlUtils::BuildNullSafeMatch(group_columns, "openivm_aff", "openivm_src")
			                        : "openivm_aff." + output_key + " IS NOT DISTINCT FROM openivm_src." + source_key;
			string restricted_source = "(SELECT * FROM " + source_ref + " AS openivm_src WHERE EXISTS (SELECT 1 FROM " +
			                           affected_temp_table + " AS openivm_aff WHERE " + source_match + "))";
			recompute_query = SqlUtils::ReplaceTableReferences(recompute_query, source_ref, restricted_source);
			continue;
		}

		// Replace one scan at a time, including each arm of a self-join. Source
		// references have already been catalog-qualified, including legacy SQL.
		auto filtered_variants =
		    SqlUtils::ReplaceEachTableReference(affected_view_query_sql, spec.source_sql, delta_subselect);
		// Old tuples through SEMI/ANTI/MARK or outer joins can need deleted rows of the other sources,
		// as for inner joins; widening is sound only when every input below the root is row-local.
		auto widen = [&](const FilteringJoinVariant &joins) {
			return needs_deleted_rows && joins.has_join && joins.row_local_view;
		};
		bool widen_deleted = include_deleted_join_rows;
		if (view_tree && rewrite_variants) {
			auto delta = ParseTableRef(delta_subselect);
			auto source_table = expand_distinct_candidates ? ParseTableRef(spec.source_sql) : nullptr;
			if (!delta || (expand_distinct_candidates && !source_table)) {
				return current_diff();
			}
			string probe = string("(SELECT * FROM ") + DELTA_PROBE + ")";
			bool structural = !parse_each_variant && CollectSourceOccurrences(*view_tree, changed_sources[i]).size() ==
			                                             filtered_variants.size();
			vector<string> probe_variants;
			if (!structural) {
				probe_variants = SqlUtils::ReplaceEachTableReference(affected_view_query_sql, spec.source_sql, probe);
			}
			for (idx_t occurrence = 0; occurrence < filtered_variants.size(); occurrence++) {
				unique_ptr<SelectStatement> variant;
				if (structural) {
					// A copy of the view parsed once, with this occurrence as the delta probe.
					variant = unique_ptr_cast<SQLStatement, SelectStatement>(view_tree->Copy());
					ReplaceWithDeltaProbe(CollectSourceOccurrences(*variant, changed_sources[i])[occurrence].get());
#ifdef DEBUG
					auto text_variant = SqlUtils::TryParseSelect(SqlUtils::ReplaceEachTableReference(
					    affected_view_query_sql, spec.source_sql, probe)[occurrence]);
					D_ASSERT(text_variant && text_variant->ToString() == variant->ToString());
#endif
				} else {
					variant = SqlUtils::TryParseSelect(probe_variants[occurrence]);
					if (!variant) {
						return current_diff();
					}
				}
				// Decided per refresh: only sources with pending deltas get a variant, so the stored
				// group_recompute_affected_mode stays source_delta.
				FilteringJoinVariant joins;
				if (!RewriteAffectedVariant(context, *variant, *delta, source_table.get(), changed_sources,
				                            needs_deleted_rows, dialect, joins, filtered_variants[occurrence]) ||
				    (needs_deleted_rows && joins.has_join && !joins.row_local_view && !include_deleted_join_rows)) {
					OPENIVM_DEBUG_PRINT("[CompileGroupRecompute] using current-diff affected keys; no affected-row "
					                    "superset through a derived input or join\n");
					return current_diff();
				}
				widen_deleted = widen_deleted || widen(joins);
			}
		}
		if (filtered_variants.empty()) {
			filtered_variants.push_back(affected_view_query_sql);
		}

		for (idx_t occurrence = 0; occurrence < filtered_variants.size(); occurrence++) {
			if (!affected_query_sql.empty() || widen_deleted) {
				// A deleted join tuple can need deleted rows on several source occurrences.
				// Current rows already contain new images; a DISTINCT ON discovery query
				// retains its existing wider support for finding candidate winners.
				for (const auto &other : delta_table_specs) {
					string source_ref = SqlUtils::FindTableReference(filtered_variants[occurrence], other.source_sql);
					if (source_ref.empty()) {
						continue;
					}
					string candidates = "(SELECT * FROM " + source_ref + " UNION ALL SELECT * FROM " +
					                    BuildGroupRecomputeDeltaRowsSQL(other, widen_deleted) + ")";
					filtered_variants[occurrence] =
					    SqlUtils::ReplaceTableReferences(filtered_variants[occurrence], source_ref, candidates);
				}
			}
			if (!affected_subquery.empty()) {
				affected_subquery += "\n  UNION\n  ";
			} else {
				affected_subquery += "  ";
			}
			affected_subquery += "SELECT DISTINCT " + group_csv + " FROM (" + filtered_variants[occurrence] +
			                     ") openivm_src_" + to_string(i) + "_" + to_string(occurrence);
		}
	}

	// EXISTS-based, NULL-safe match (IS NOT DISTINCT FROM). The affected-keys subquery is shared by
	// DELETE and INSERT, so materialize it once per refresh instead of recomputing the same delta-
	// scoped view query twice.
	OPENIVM_DEBUG_PRINT("[CompileGroupRecompute] %zu group cols, %zu source deltas, cascade delta: %s\n",
	                    group_columns.size(), delta_table_specs.size(), emit_cascade_delta ? "enabled" : "disabled");
	render_queries(affected_subquery);
	if (output.render_guarded_query && affected_mode == GroupRecomputeAffectedMode::DIRECT_SOURCE_KEYS) {
		recompute_query = output.render_guarded_query(view_query_sql, output.data_columns, scan_guards);
		affected_subquery = output.render_guarded_query(affected_subquery, group_columns, {});
	}
	if (!emit_cascade_delta) {
		return BuildAffectedGroupRecomputeSQL(view_name, data_table, recompute_query, affected_subquery,
		                                      affected_temp_table, group_columns, output, dialect);
	}

	return BuildAffectedGroupCascadeSQL(view_name, data_table, recompute_query, affected_temp_table, affected_subquery,
	                                    group_columns, catalog_prefix, dialect);
}

} // namespace duckdb
