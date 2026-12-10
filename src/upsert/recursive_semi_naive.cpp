#include "upsert/recursive_semi_naive.hpp"

#include "core/openivm_constants.hpp"
#include "core/incremental_checker.hpp"
#include "core/openivm_debug.hpp"
#include "core/sql_utils.hpp"
#include "upsert/refresh_internal.hpp"
#include "duckdb/catalog/catalog_entry.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/query_node/recursive_cte_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/planner.hpp"

namespace duckdb {

namespace {

// Semi-naive maintenance of a linear recursive CTE under inserts.
//
// C is the stored closure, a fixed point of base and step over the old sources. After inserts every new fact
// has a derivation f0 -> f1 -> ... -> fn whose first fact outside C either comes from base or from step applied
// to a fact of C, and in both cases reads at least one inserted row (otherwise it would already be in C). So the
// new facts are the closure of
//     seed = (each base term and each step-over-C term with one source occurrence read from its inserted rows) \ C
// under step over the current sources, restricted to facts outside C. Every fact reached this way is derivable
// from the current sources, so the result is exact.

struct RecursiveShape {
	RecursiveCTENode *cte = nullptr;
	SelectNode *base = nullptr;
	SelectNode *step = nullptr;
	string cte_name;
};

bool IsCteReference(const TableRef &ref, const string &cte_name) {
	if (ref.type != TableReferenceType::BASE_TABLE) {
		return false;
	}
	auto &name = ref.Cast<BaseTableRef>().GetQualifiedName();
	return name.Catalog().GetIdentifierName().empty() && name.Schema().GetIdentifierName().empty() &&
	       StringUtil::CIEquals(name.Name().GetIdentifierName(), cte_name);
}

bool ExpressionIsPlain(ParsedExpression &expression) {
	auto expression_class = expression.GetExpressionClass();
	if (expression_class == ExpressionClass::SUBQUERY || expression_class == ExpressionClass::WINDOW) {
		return false;
	}
	// Refresh replaces each source with a subquery aliased by the table name, so a reference qualified by
	// schema or catalog (main.e.src) would no longer bind. Struct field access has the same shape and is
	// rejected with it.
	if (expression_class == ExpressionClass::COLUMN_REF &&
	    expression.Cast<ColumnRefExpression>().ColumnNames().size() > 2) {
		return false;
	}
	bool plain = true;
	ParsedExpressionIterator::EnumerateChildren(
	    expression, [&](ParsedExpression &child) { plain = plain && ExpressionIsPlain(child); });
	return plain;
}

// Only base tables under inner joins: a LEFT JOIN, LATERAL or ASOF join is not monotone in every input.
bool TableRefIsPlain(TableRef &ref, const string &cte_name, idx_t &cte_references) {
	if (ref.sample) {
		return false;
	}
	switch (ref.type) {
	case TableReferenceType::BASE_TABLE: {
		auto &table = ref.Cast<BaseTableRef>();
		if (table.at_clause) {
			return false;
		}
		if (IsCteReference(ref, cte_name)) {
			cte_references++;
		}
		return true;
	}
	case TableReferenceType::JOIN: {
		auto &join = ref.Cast<JoinRef>();
		if (join.type != JoinType::INNER ||
		    (join.ref_type != JoinRefType::REGULAR && join.ref_type != JoinRefType::CROSS) || !join.left ||
		    !join.right || (join.condition && !ExpressionIsPlain(*join.condition))) {
			return false;
		}
		return TableRefIsPlain(*join.left, cte_name, cte_references) &&
		       TableRefIsPlain(*join.right, cte_name, cte_references);
	}
	default:
		return false;
	}
}

SelectNode *PlainSelect(QueryNode &node, const string &cte_name, idx_t &cte_references) {
	if (node.type != QueryNodeType::SELECT_NODE || !node.modifiers.empty() || !node.cte_map.map.empty()) {
		return nullptr;
	}
	auto &select = node.Cast<SelectNode>();
	if (!select.from_table || !select.groups.group_expressions.empty() || !select.groups.grouping_sets.empty() ||
	    select.having || select.qualify || select.sample ||
	    select.aggregate_handling != AggregateHandling::STANDARD_HANDLING) {
		return nullptr;
	}
	for (auto &expression : select.select_list) {
		if (!ExpressionIsPlain(*expression)) {
			return nullptr;
		}
	}
	if (select.where_clause && !ExpressionIsPlain(*select.where_clause)) {
		return nullptr;
	}
	return TableRefIsPlain(*select.from_table, cte_name, cte_references) ? &select : nullptr;
}

bool MatchShape(SelectStatement &statement, RecursiveShape &shape) {
	if (!statement.node || statement.node->type != QueryNodeType::SELECT_NODE) {
		return false;
	}
	auto &outer = statement.node->Cast<SelectNode>();
	if (outer.cte_map.map.size() != 1 || !outer.modifiers.empty() || outer.where_clause ||
	    !outer.groups.group_expressions.empty() || !outer.groups.grouping_sets.empty() || outer.having ||
	    outer.qualify || outer.sample || !outer.from_table || outer.select_list.size() != 1) {
		return false;
	}
	auto &info = *outer.cte_map.map.begin()->second;
	if (!info.query_node || info.query_node->type != QueryNodeType::RECURSIVE_CTE_NODE) {
		return false;
	}
	auto &cte = info.query_node->Cast<RecursiveCTENode>();
	if (cte.union_all || !cte.key_targets.empty() || !cte.left || !cte.right || !cte.modifiers.empty()) {
		return false;
	}
	shape.cte = &cte;
	shape.cte_name = cte.ctename.GetIdentifierName();
	// The data table must hold the closure itself: SELECT * FROM c.
	if (!IsCteReference(*outer.from_table, shape.cte_name) || outer.from_table->sample ||
	    !outer.from_table->column_name_alias.empty()) {
		return false;
	}
	auto &projection = *outer.select_list[0];
	if (projection.GetExpressionClass() != ExpressionClass::STAR || !projection.GetAlias().empty()) {
		return false;
	}
	auto &star = projection.Cast<StarExpression>();
	if (!star.RelationName().GetIdentifierName().empty() || !star.ExcludeList().empty() ||
	    !star.ReplaceList().empty() || !star.RenameList().empty() || star.Expression() || star.IsColumns()) {
		return false;
	}
	idx_t base_references = 0;
	idx_t step_references = 0;
	shape.base = PlainSelect(*cte.left, shape.cte_name, base_references);
	shape.step = PlainSelect(*cte.right, shape.cte_name, step_references);
	// Linear recursion: the step reads the closure exactly once, the base not at all.
	return shape.base && shape.step && base_references == 0 && step_references == 1;
}

// Aggregates without GROUP BY and other non-monotone operators only show in the bound plan, and so do volatile
// functions: the stored closure keeps the values random(), now() and the like returned when it was computed, so
// those views stay on full refresh.
bool PlanIsMonotone(LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
	case LogicalOperatorType::LOGICAL_WINDOW:
	case LogicalOperatorType::LOGICAL_DISTINCT:
	case LogicalOperatorType::LOGICAL_LIMIT:
	case LogicalOperatorType::LOGICAL_ORDER_BY:
	case LogicalOperatorType::LOGICAL_TOP_N:
	case LogicalOperatorType::LOGICAL_SAMPLE:
	case LogicalOperatorType::LOGICAL_UNNEST:
		return false;
	default:
		break;
	}
	bool consistent = true;
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *root) {
		ExpressionIterator::EnumerateExpression(
		    *root, [&](const Expression &expression) { consistent = consistent && !IsVolatileExpression(expression); });
	});
	if (!consistent) {
		return false;
	}
	for (auto &child : op.children) {
		if (!PlanIsMonotone(*child)) {
			return false;
		}
	}
	return true;
}

void VisitTableRefs(unique_ptr<TableRef> &ref, const std::function<void(unique_ptr<TableRef> &)> &callback) {
	if (ref->type == TableReferenceType::JOIN) {
		auto &join = ref->Cast<JoinRef>();
		VisitTableRefs(join.left, callback);
		VisitTableRefs(join.right, callback);
		return;
	}
	callback(ref);
}

unique_ptr<TableRef> SubqueryFromSQL(const string &sql, const TableRef &original, const Identifier &default_alias) {
	auto statement = SqlUtils::TryParseSelect(sql);
	if (!statement) {
		throw InternalException("Recursive semi-naive refresh produced unparsable SQL: %s", sql);
	}
	auto alias = original.alias.GetIdentifierName().empty() ? default_alias : original.alias;
	auto subquery = make_uniq<SubqueryRef>(std::move(statement), alias);
	subquery->column_name_alias = original.column_name_alias;
	return std::move(subquery);
}

string QuotedColumnList(const vector<string> &columns, const string &qualifier = "") {
	string list;
	for (auto &column : columns) {
		if (!list.empty()) {
			list += ", ";
		}
		if (!qualifier.empty()) {
			list += qualifier + ".";
		}
		list += SqlUtils::QuoteIdentifier(column);
	}
	return list;
}

} // namespace

bool IsSemiNaiveRecursiveView(ClientContext &context, const string &sql) {
	auto statement = SqlUtils::TryParseSelect(sql);
	RecursiveShape shape;
	if (!statement || !MatchShape(*statement, shape)) {
		return false;
	}
	try {
		Planner planner(context);
		// The stored closure is reused across refreshes, so its binding must not change without a source delta.
		// Macros, views and functions outside the built-in catalog can be redefined in place, so a query that
		// binds one stays on full refresh, which rebinds and keeps a binding proof.
		bool replaceable_binding = false;
		planner.binder->SetCatalogLookupCallback([&](CatalogEntry &entry) {
			switch (entry.type) {
			case CatalogType::VIEW_ENTRY:
			case CatalogType::MACRO_ENTRY:
			case CatalogType::TABLE_MACRO_ENTRY:
				replaceable_binding = true;
				break;
			case CatalogType::SCALAR_FUNCTION_ENTRY:
			case CatalogType::AGGREGATE_FUNCTION_ENTRY:
			case CatalogType::TABLE_FUNCTION_ENTRY:
				replaceable_binding = replaceable_binding || !entry.internal;
				break;
			default:
				break;
			}
		});
		planner.CreatePlan(statement->Copy());
		if (replaceable_binding || planner.properties.always_require_rebind) {
			OPENIVM_DEBUG_PRINT(
			    "[RECURSIVE] Recursive CTE binds a macro, view or user function; keeping FULL_REFRESH\n");
			return false;
		}
		if (!planner.plan || !PlanIsMonotone(*planner.plan)) {
			OPENIVM_DEBUG_PRINT(
			    "[RECURSIVE] Recursive CTE has a non-monotone operator or a volatile function; keeping FULL_REFRESH\n");
			return false;
		}
	} catch (std::exception &) {
		return false;
	}
	OPENIVM_DEBUG_PRINT("[RECURSIVE] Linear recursive CTE '%s' qualifies for semi-naive refresh\n",
	                    shape.cte_name.c_str());
	return true;
}

string BuildRecursiveSemiNaiveInsertSQL(const string &view_query_sql, const vector<GroupRecomputeDeltaSpec> &specs,
                                        const string &data_table, const vector<string> &columns,
                                        const vector<LogicalType> &types) {
	auto statement = SqlUtils::TryParseSelect(view_query_sql);
	RecursiveShape shape;
	if (!statement || !MatchShape(*statement, shape) || columns.empty() || types.size() != columns.size() ||
	    (!shape.cte->aliases.empty() && shape.cte->aliases.size() != columns.size())) {
		return "";
	}
	auto find_spec = [&](const TableRef &ref) -> const GroupRecomputeDeltaSpec * {
		auto &name = ref.Cast<BaseTableRef>().GetQualifiedName();
		auto full_name = SqlUtils::FullName(name.Catalog().GetIdentifierName(), name.Schema().GetIdentifierName(),
		                                    name.Name().GetIdentifierName());
		for (auto &spec : specs) {
			if (!spec.is_ducklake && StringUtil::CIEquals(spec.source_sql, full_name)) {
				return &spec;
			}
		}
		return nullptr;
	};
	const Identifier cte_identifier(shape.cte_name);
	const string old_rows_sql = "SELECT " + QuotedColumnList(columns) + " FROM " + data_table;
	const string new_name = "openivm_rec_new";

	// One term per source occurrence: that occurrence reads its inserted rows, the others the current table.
	vector<string> seed_terms;
	bool resolved = true;
	auto add_terms = [&](SelectNode &node, bool reads_closure) {
		idx_t occurrences = 0;
		VisitTableRefs(node.from_table, [&](unique_ptr<TableRef> &ref) {
			if (IsCteReference(*ref, shape.cte_name)) {
				return;
			}
			resolved = resolved && find_spec(*ref);
			occurrences++;
		});
		for (idx_t target = 0; resolved && target < occurrences; target++) {
			auto term = node.Copy();
			auto &select = term->Cast<SelectNode>();
			idx_t index = 0;
			VisitTableRefs(select.from_table, [&](unique_ptr<TableRef> &ref) {
				if (IsCteReference(*ref, shape.cte_name)) {
					if (reads_closure) {
						ref = SubqueryFromSQL(old_rows_sql, *ref, cte_identifier);
					}
					return;
				}
				if (index++ != target) {
					return;
				}
				auto &spec = *find_spec(*ref);
				auto rows = BuildStandardDeltaRowsSQL(spec.delta_table_sql, spec.last_update,
				                                      string(openivm::MULTIPLICITY_COL) + " > 0");
				// BuildStandardDeltaRowsSQL parenthesizes its SELECT.
				ref = SubqueryFromSQL(rows.substr(1, rows.size() - 2), *ref,
				                      ref->Cast<BaseTableRef>().GetQualifiedName().Name());
			});
			seed_terms.push_back(select.ToString());
		}
	};
	add_terms(*shape.base, false);
	add_terms(*shape.step, true);
	if (!resolved || seed_terms.empty()) {
		OPENIVM_DEBUG_PRINT("[RECURSIVE] A source of '%s' has no delta table; falling back to full refresh\n",
		                    shape.cte_name.c_str());
		return "";
	}

	// The recursive member: step over the facts found so far and the current sources.
	auto recursive_step = shape.step->Copy();
	VisitTableRefs(recursive_step->Cast<SelectNode>().from_table, [&](unique_ptr<TableRef> &ref) {
		if (!IsCteReference(*ref, shape.cte_name)) {
			return;
		}
		auto replacement = make_uniq<BaseTableRef>();
		replacement->SetTable(Identifier(new_name));
		replacement->alias = ref->alias.GetIdentifierName().empty() ? cte_identifier : ref->alias;
		replacement->column_name_alias = ref->column_name_alias;
		ref = std::move(replacement);
	});

	auto columns_sql = QuotedColumnList(columns);
	// The original recursive UNION casts both arms to the CTE's column types before it deduplicates, and the
	// data table has those types. Cast every term on its own, before any UNION and before the membership check:
	// a step like n + 0.6 over an INT closure then compares as the stored INT value, and a BIGINT base term is
	// never widened to DOUBLE by a UNION with a DOUBLE step term, which would lose precision.
	auto cast_to_closure_types = [&](const string &inner_sql, const string &alias) {
		string list;
		for (idx_t i = 0; i < columns.size(); i++) {
			auto quoted = SqlUtils::QuoteIdentifier(columns[i]);
			list += (list.empty() ? "" : ", ") + string("CAST(") + alias + "." + quoted + " AS " + types[i].ToString() +
			        ") AS " + quoted;
		}
		return "SELECT " + list + " FROM (" + inner_sql + ") " + alias + "(" + columns_sql + ")";
	};
	auto not_in_closure = [&](const string &alias) {
		string predicate;
		for (auto &column : columns) {
			if (!predicate.empty()) {
				predicate += " AND ";
			}
			auto quoted = SqlUtils::QuoteIdentifier(column);
			predicate += "openivm_rec_old." + quoted + " IS NOT DISTINCT FROM " + alias + "." + quoted;
		}
		return "NOT EXISTS (SELECT 1 FROM " + data_table + " openivm_rec_old WHERE " + predicate + ")";
	};
	string seed_sql;
	for (idx_t i = 0; i < seed_terms.size(); i++) {
		seed_sql += (seed_sql.empty() ? "" : "\n    UNION\n    ") +
		            cast_to_closure_types(seed_terms[i], "openivm_rec_seed_raw" + to_string(i));
	}
	auto sql = "INSERT INTO " + data_table + " (" + columns_sql + ")\nWITH RECURSIVE " + new_name + "(" + columns_sql +
	           ") AS (\n  SELECT * FROM (\n    " + seed_sql + "\n  ) openivm_rec_seed\n  WHERE " +
	           not_in_closure("openivm_rec_seed") + "\n  UNION\n  SELECT * FROM (" +
	           cast_to_closure_types(recursive_step->ToString(), "openivm_rec_step_raw") +
	           ") openivm_rec_step\n  WHERE " + not_in_closure("openivm_rec_step") + "\n)\nSELECT " + columns_sql +
	           " FROM " + new_name + ";\n";
	OPENIVM_DEBUG_PRINT("[RECURSIVE] Semi-naive insert for '%s':\n%s\n", shape.cte_name.c_str(), sql.c_str());
	return sql;
}

} // namespace duckdb
