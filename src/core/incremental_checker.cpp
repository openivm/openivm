#include "core/incremental_checker.hpp"
#include "core/openivm_debug.hpp"
#include "core/spark_expression_marker.hpp"
#include "core/sql_utils.hpp"
#include "core/vector_utils.hpp"

#include "duckdb/catalog/catalog_entry/scalar_macro_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_macro_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/common/hash_functions.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/common/enums/on_entry_not_found.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/function/scalar_macro_function.hpp"
#include "duckdb/function/table_macro_function.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_unnest_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/logical_operator_repeatability.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_distinct.hpp"
#include "duckdb/planner/operator/logical_sample.hpp"
#include "duckdb/planner/operator/logical_window.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"

#include <algorithm>
#include <functional>
#include <unordered_set>

namespace duckdb {

static const unordered_set<string> &GetSupportedAggregates() {
	static const unordered_set<string> kSet = {
	    "count_star", "count",    "sum",      "min",     "max",      "avg",     "list",    "stddev",  "stddev_samp",
	    "stddev_pop", "variance", "var_samp", "var_pop", "bool_and", "bool_or", "arg_min", "arg_max", "any_value"};
	return kSet;
}

static const unordered_set<string> &GetSqlValueFunctionNames() {
	static const unordered_set<string> kNames = {
	    "current_catalog", "current_date", "current_role",   "current_schema", "current_time", "current_timestamp",
	    "current_user",    "localtime",    "localtimestamp", "session_user",   "user"};
	return kNames;
}

static bool IsQueryDependentFunction(const FunctionExpression &function) {
	static const unordered_set<string> kNames = {"current_date",
	                                             "current_localtime",
	                                             "current_localtimestamp",
	                                             "get_current_time",
	                                             "get_current_timestamp",
	                                             "now",
	                                             "today",
	                                             "transaction_timestamp"};
	const auto name = StringUtil::Lower(function.FunctionName().GetIdentifierName());
	// age() with one argument subtracts it from the current date.
	return kNames.find(name) != kNames.end() || (name == "age" && function.GetArguments().size() == 1);
}

static bool IsLocalTimestampType(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_SEC:
		return true;
	default:
		return false;
	}
}

static bool IsTimestampTZType(const LogicalType &type) {
	return type.id() == LogicalTypeId::TIMESTAMP_TZ || type.id() == LogicalTypeId::TIMESTAMP_TZ_NS;
}

// ICU's timezone(zone, value), also spelled AT TIME ZONE, is CONSISTENT_WITHIN_QUERY because it reads the session
// Calendar, which a recorded TimeZone pins. TIME WITH TIME ZONE stays volatile: its offset depends on the date.
static bool IsConstantZoneTimezone(const BoundFunctionExpression &bound) {
	auto &children = bound.GetChildren();
	if (bound.Function().GetStability() != FunctionStability::CONSISTENT_WITHIN_QUERY ||
	    !StringUtil::CIEquals(bound.Function().GetName().GetIdentifierName(), "timezone") || children.size() != 2 ||
	    children[0]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
		return false;
	}
	auto &zone = children[0]->Cast<BoundConstantExpression>().GetValue();
	auto &value_type = children[1]->GetReturnType();
	return zone.type().id() == LogicalTypeId::VARCHAR && !zone.IsNull() &&
	       (IsLocalTimestampType(value_type) || IsTimestampTZType(value_type));
}

class QueryDependentBindingDetector {
public:
	QueryDependentBindingDetector(LogicalOperator &plan_p, Binder &binder_p) : plan(plan_p), binder(binder_p) {
	}

	bool HasQueryDependentValue(QueryNode &query) {
		identifier_set_t parameters;
		return HasQueryDependentValue(query, parameters, false);
	}

	// A plain view or table macro is bound from its own copy of the query, which the outer query text does not show.
	bool BodyHasQueryDependentValue(CatalogEntry &entry) {
		identifier_set_t parameters;
		if (entry.type == CatalogType::VIEW_ENTRY) {
			auto &query = entry.Cast<ViewCatalogEntry>().GetQuery();
			return HasQueryDependentValue(*query.node, parameters, true);
		}
		if (entry.type != CatalogType::TABLE_MACRO_ENTRY) {
			return false;
		}
		for (auto &macro : entry.Cast<TableMacroCatalogEntry>().macros) {
			identifier_set_t macro_parameters;
			for (auto &parameter : macro->parameters) {
				macro_parameters.insert(parameter->Cast<ColumnRefExpression>().GetColumnName());
			}
			if (HasQueryDependentValue(*macro->Cast<TableMacroFunction>().query_node, macro_parameters, true)) {
				return true;
			}
		}
		return false;
	}

private:
	bool IsBoundColumn(QueryLocation location) {
		if (!location.IsValid()) {
			return false;
		}
		if (!bound_column_locations) {
			bound_column_locations = make_uniq<unordered_set<uint32_t>>();
			CollectBoundColumnLocations(plan);
		}
		return bound_column_locations->find(location.Start()) != bound_column_locations->end();
	}

	void CollectBoundColumnLocations(LogicalOperator &op) {
		LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *expression) {
			if (!expression || !*expression) {
				return;
			}
			ExpressionIterator::EnumerateExpression(*expression, [&](Expression &child) {
				if (child.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF && child.HasQueryLocation()) {
					bound_column_locations->insert(child.GetQueryLocation().Start());
				}
			});
		});
		for (auto &child : op.children) {
			CollectBoundColumnLocations(*child);
		}
	}

	bool HasQueryDependentValue(QueryNode &query, const identifier_set_t &macro_parameters, bool macro_body) {
		bool found = false;
		ParsedExpressionIterator::EnumerateQueryNodeChildren(query, [&](unique_ptr<ParsedExpression> &expression) {
			if (!found && expression && HasQueryDependentValue(*expression, macro_parameters, macro_body)) {
				found = true;
			}
		});
		return found;
	}

	bool MacroHasQueryDependentValue(FunctionExpression &function) {
		auto macro_name = function.GetQualifiedName().ToString();
		if (!visited_macros.insert(macro_name).second) {
			return false;
		}
		auto entry = binder.GetCatalogEntry(EntryLookupInfo(CatalogType::MACRO_ENTRY, function.GetQualifiedName()),
		                                    OnEntryNotFound::RETURN_NULL);
		if (!entry || entry->type != CatalogType::MACRO_ENTRY) {
			return false;
		}
		for (auto &macro : entry->Cast<ScalarMacroCatalogEntry>().macros) {
			if (macro->type != MacroType::SCALAR_MACRO) {
				continue;
			}
			identifier_set_t parameters;
			for (auto &parameter : macro->parameters) {
				parameters.insert(parameter->Cast<ColumnRefExpression>().GetColumnName());
			}
			if (HasQueryDependentValue(*macro->Cast<ScalarMacroFunction>().expression, parameters, true)) {
				return true;
			}
		}
		return false;
	}

	bool HasQueryDependentValue(ParsedExpression &expression, const identifier_set_t &macro_parameters,
	                            bool macro_body) {
		if (expression.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
			auto &column = expression.Cast<ColumnRefExpression>();
			if (!column.IsQualified() && macro_parameters.find(column.GetColumnName()) == macro_parameters.end() &&
			    GetSqlValueFunctionNames().find(StringUtil::Lower(column.GetColumnName().GetIdentifierName())) !=
			        GetSqlValueFunctionNames().end() &&
			    (macro_body || !IsBoundColumn(column.GetQueryLocation()))) {
				return true;
			}
		}
		if (expression.GetExpressionClass() == ExpressionClass::FUNCTION) {
			auto &function = expression.Cast<FunctionExpression>();
			if (IsQueryDependentFunction(function) || MacroHasQueryDependentValue(function)) {
				return true;
			}
		}
		if (expression.GetExpressionClass() == ExpressionClass::SUBQUERY) {
			auto &subquery = expression.Cast<SubqueryExpression>().Subquery();
			if (subquery && HasQueryDependentValue(*subquery->node, macro_parameters, macro_body)) {
				return true;
			}
		}
		bool found = false;
		ParsedExpressionIterator::EnumerateChildren(expression, [&](ParsedExpression &child) {
			if (!found && HasQueryDependentValue(child, macro_parameters, macro_body)) {
				found = true;
			}
		});
		return found;
	}

	LogicalOperator &plan;
	Binder &binder;
	unique_ptr<unordered_set<uint32_t>> bound_column_locations;
	unordered_set<string> visited_macros;
};

static bool HasConstantZoneTimezone(LogicalOperator &op) {
	bool found = false;
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *root) {
		ExpressionIterator::EnumerateExpression(*root, [&](Expression &child) {
			found = found || (child.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
			                  IsConstantZoneTimezone(child.Cast<BoundFunctionExpression>()));
		});
	});
	return found || std::any_of(op.children.begin(), op.children.end(),
	                            [](const auto &child) { return HasConstantZoneTimezone(*child); });
}

bool HasQueryDependentBinding(QueryNode &query, LogicalOperator &plan, Binder &binder, bool always_require_rebind,
                              const vector<reference<CatalogEntry>> &bound_entries) {
	// A constant-zone timezone() makes a view incremental, so a current-date value folded into its plan would be
	// kept. Look for one even without a rebind flag (age() sets none) and inside view and table macro bodies.
	const bool constant_zone = HasConstantZoneTimezone(plan);
	if (!always_require_rebind && !constant_zone) {
		return false;
	}
	QueryDependentBindingDetector detector(plan, binder);
	if (detector.HasQueryDependentValue(query)) {
		return true;
	}
	return constant_zone && std::any_of(bound_entries.begin(), bound_entries.end(), [&](CatalogEntry &entry) {
		       return !entry.internal && detector.BodyHasQueryDependentValue(entry);
	       });
}

static bool WindowColumn(const Expression &expr, string &name) {
	if (expr.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
		return false;
	}
	auto &column = expr.Cast<BoundColumnRefExpression>();
	name = column.GetAlias().GetIdentifierName().empty() ? column.GetName().GetIdentifierName()
	                                                     : column.GetAlias().GetIdentifierName();
	return !name.empty();
}

static bool SameWindowColumns(const vector<string> &left, const vector<string> &right) {
	return left.size() == right.size() &&
	       std::equal(left.begin(), left.end(), right.begin(),
	                  [](const string &l, const string &r) { return StringUtil::CIEquals(l, r); });
}

static vector<string> IntersectWindowColumns(const vector<string> &left, const vector<string> &right) {
	vector<string> intersection;
	for (auto &left_column : left) {
		if (ContainsCI(right, left_column)) {
			intersection.push_back(left_column);
		}
	}
	return intersection;
}

// Fold one window's partition/order keys into result. Row keys stay usable only while every window
// uses the same partition and order columns; the partition keys shrink to those all windows share.
static void MergeWindowKeys(PlanAnalysis &result, bool first, vector<string> partitions, vector<string> orders,
                            bool row_key_compatible) {
	if (first) {
		result.window_partition_columns = std::move(partitions);
		result.window_order_columns = std::move(orders);
	} else {
		row_key_compatible = row_key_compatible && result.window_row_key_compatible &&
		                     SameWindowColumns(result.window_partition_columns, partitions) &&
		                     SameWindowColumns(result.window_order_columns, orders);
		result.window_partition_columns = IntersectWindowColumns(result.window_partition_columns, partitions);
	}
	result.window_row_key_compatible = row_key_compatible;
	if (!row_key_compatible) {
		result.window_order_columns.clear();
	}
}

static bool HasSimpleOrderBy(const vector<BoundOrderByNode> &orders) {
	for (auto &order : orders) {
		if (order.expression->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
			return false;
		}
		auto &column = order.expression->Cast<BoundColumnRefExpression>();
		if (column.GetAlias().GetIdentifierName().empty() && column.GetName().empty()) {
			return false;
		}
	}
	return true;
}

static bool AnyExpression(unique_ptr<Expression> &root, const std::function<bool(const Expression &)> &predicate) {
	bool found = false;
	ExpressionIterator::EnumerateExpression(root, [&](const Expression &child) { found = found || predicate(child); });
	return found;
}

static optional<bool> TimestampLiteralVolatility(const BoundFunctionExpression &cast) {
	if (cast.GetReturnType() != LogicalType::TIMESTAMP_TZ || !BoundCastExpression::IsCast(cast)) {
		return {};
	}
	auto &child = BoundCastExpression::Child(cast);
	if (child.GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
		return {};
	}
	auto &value = child.Cast<BoundConstantExpression>().GetValue();
	if (value.type() != LogicalType::VARCHAR || value.IsNull()) {
		return {};
	}
	auto &literal = StringValue::Get(value);
	timestamp_t timestamp;
	string_t timezone {};
	bool has_offset = false;
	if (Timestamp::TryConvertTimestampTZ(literal.data(), literal.size(), timestamp, true, has_offset, timezone) !=
	    TimestampCastResult::SUCCESS) {
		return {};
	}
	if (has_offset) {
		return false;
	}
	if (timestamp.IsFinite() && timezone.Empty()) {
		// DuckDB 2.0.0 can report this cast as consistent even though it reads TimeZone.
		OPENIVM_DEBUG_PRINT("[INCREMENTAL CHECKER] Timestamp literal depends on the session time zone\n");
		return true;
	}
	return {};
}

// ICU binds these casts to the session TimeZone, which lowers them to CONSISTENT_WITHIN_QUERY. A cast of the
// result of now() or another volatile child is still volatile through that child.
static bool IsTimeZoneCast(const BoundFunctionExpression &cast) {
	if (!BoundCastExpression::IsCast(cast) ||
	    cast.Function().GetStability() != FunctionStability::CONSISTENT_WITHIN_QUERY) {
		return false;
	}
	auto source = BoundCastExpression::SourceType(cast);
	auto &target = BoundCastExpression::TargetType(cast);
	return (IsLocalTimestampType(source) && IsTimestampTZType(target)) ||
	       (IsTimestampTZType(source) && IsLocalTimestampType(target));
}

bool IsVolatileExpression(const Expression &expr, bool pinned_timezone) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return false;
	}
	auto &bound = expr.Cast<BoundFunctionExpression>();
	auto &function = bound.Function();
	auto &name = function.GetName().GetIdentifierName();
	if (StringUtil::StartsWith(name, "__internal_compress") || StringUtil::StartsWith(name, "__internal_decompress") ||
	    name == "error") {
		return false;
	}
	if (auto timestamp_volatility = TimestampLiteralVolatility(bound)) {
		return *timestamp_volatility && !pinned_timezone;
	}
	// age() with one argument subtracts it from the current date, but DuckDB registers no stability for it.
	if (name == "age" && bound.GetChildren().size() == 1) {
		return true;
	}
	if (pinned_timezone && (IsTimeZoneCast(bound) || IsConstantZoneTimezone(bound))) {
		return false;
	}
	return function.GetStability() != FunctionStability::CONSISTENT && !IsSparkExpressionMarker(bound);
}

static bool HasVolatileExpression(unique_ptr<Expression> &root, bool pinned_timezone) {
	return AnyExpression(root, [&](const Expression &expr) { return IsVolatileExpression(expr, pinned_timezone); });
}

static bool HasStableTrackedInputs(LogicalOperator &op, const case_insensitive_set_t &tracked_sources,
                                   bool pinned_timezone) {
	// Even seeded samples can depend on physical row groups. Secure views can
	// depend on privileges outside the captured inputs.
	if (op.type == LogicalOperatorType::LOGICAL_SAMPLE || op.type == LogicalOperatorType::LOGICAL_SECURE_VIEW) {
		return false;
	}
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		auto table = get.GetTable();
		if (get.extra_info.sample_options || !table || !table->IsDuckTable() ||
		    !tracked_sources.count(
		        SqlUtils::FullName(table->ParentCatalog().GetName(), table->ParentSchema().name, table->name))) {
			return false;
		}
	}
	bool stable = true;
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *root) {
		stable = stable && !(*root)->RequiresRebind() && !HasVolatileExpression(*root, pinned_timezone);
	});
	return stable && std::all_of(op.children.begin(), op.children.end(), [&](const auto &child) {
		       return HasStableTrackedInputs(*child, tracked_sources, pinned_timezone);
	       });
}

string FullRefreshPlanSignature(ClientContext &context, const string &query,
                                const case_insensitive_set_t &tracked_sources, bool pinned_timezone) {
	if (tracked_sources.empty()) {
		return "";
	}
	// Rebind before skipping. A macro, SQL view, implicit cast or ordering
	// setting can change the plan without writing a source delta.
	try {
		auto statement = SqlUtils::TryParseSelect(query);
		if (!statement) {
			return "";
		}
		Planner planner(context);
		bool uses_builtin_functions = true;
		planner.binder->SetCatalogLookupCallback([&](CatalogEntry &entry) {
			if (entry.type == CatalogType::SCALAR_FUNCTION_ENTRY ||
			    entry.type == CatalogType::AGGREGATE_FUNCTION_ENTRY) {
				uses_builtin_functions = uses_builtin_functions && entry.internal;
			}
		});
		planner.CreatePlan(std::move(statement));
		if (!uses_builtin_functions || planner.properties.always_require_rebind ||
		    !HasStableTrackedInputs(*planner.plan, tracked_sources, pinned_timezone) ||
		    !LogicalSubtreeIsRepeatable(*planner.plan)) {
			return "";
		}
		MemoryStream stream;
		BinarySerializer serializer(stream);
		serializer.GetSerializationData().Set<ClientContext &>(context);
		serializer.Begin();
		planner.plan->Serialize(serializer);
		serializer.End();
		hash_bytes digest;
		hash_str encoded;
		sha256(*context.db->GetMbedTLSUtil(false), stream.GetData(), stream.GetPosition(), digest);
		hex256(digest, encoded);
		return string(DuckDB::LibraryVersion()) + "/" + SqlUtils::GetStringSetting(context, "TimeZone") + "/" +
		       string(reinterpret_cast<const char *>(encoded), sizeof(encoded));
	} catch (const Exception &ex) {
		OPENIVM_DEBUG_PRINT("[REFRESH] Could not prove a repeatable full-refresh binding: %s\n", ex.what());
		return "";
	}
}

static bool IsNonFoldableUnnestExpression(const Expression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_UNNEST) {
		return false;
	}
	auto &unnest = expr.Cast<BoundUnnestExpression>();
	return !unnest.Child() || !unnest.Child()->IsFoldable();
}

// Safety facts that propagate from a materialized CTE body regardless of how the outer query consumes it.
// Unsupported constructs propagate through incremental_compatible instead.
static bool PlanAnalysis::*const NON_LOCAL_FACTS[] = {
    &PlanAnalysis::found_asof_join, &PlanAnalysis::found_positional_join, &PlanAnalysis::found_sample};

// Query-shape facts a pass-through CTE consumer inherits from the body.
static bool PlanAnalysis::*const SHAPE_FACTS[] = {&PlanAnalysis::found_aggregation,
                                                  &PlanAnalysis::found_projection,
                                                  &PlanAnalysis::found_having,
                                                  &PlanAnalysis::found_distinct_on,
                                                  &PlanAnalysis::found_distinct,
                                                  &PlanAnalysis::found_union_distinct,
                                                  &PlanAnalysis::found_minmax,
                                                  &PlanAnalysis::found_list,
                                                  &PlanAnalysis::found_retained_aggregate_filter,
                                                  &PlanAnalysis::found_left_join,
                                                  &PlanAnalysis::found_full_outer,
                                                  &PlanAnalysis::found_semi_anti_join,
                                                  &PlanAnalysis::found_join,
                                                  &PlanAnalysis::found_delim_join,
                                                  &PlanAnalysis::found_single_join,
                                                  &PlanAnalysis::found_window,
                                                  &PlanAnalysis::found_count_distinct,
                                                  &PlanAnalysis::found_grouping_sets,
                                                  &PlanAnalysis::found_nested_aggregate};

void AnalyzePlanOperator(LogicalOperator &op, PlanAnalysis &result, bool pinned_timezone) {
	auto *node = &op;
	// Join predicates and sort keys are stored outside op.expressions.
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *root) {
		if (HasVolatileExpression(*root, pinned_timezone)) {
			auto text = (*root)->ToString();
			result.MarkIncompatible("non-deterministic expression " +
			                        (text.size() > 80 ? text.substr(0, 77) + "..." : text));
		}
	});
	switch (node->type) {
	// Infrastructure nodes — always compatible, no metadata
	case LogicalOperatorType::LOGICAL_CREATE_TABLE:
	case LogicalOperatorType::LOGICAL_INSERT:
	case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
	case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
	case LogicalOperatorType::LOGICAL_GET:
	case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
	case LogicalOperatorType::LOGICAL_CHUNK_GET:
	case LogicalOperatorType::LOGICAL_DELIM_GET:
	case LogicalOperatorType::LOGICAL_CTE_REF:
	case LogicalOperatorType::LOGICAL_ORDER_BY:
	case LogicalOperatorType::LOGICAL_UNNEST:
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
		break;

	case LogicalOperatorType::LOGICAL_FILTER:
		// Detect HAVING: a FILTER above an AGGREGATE
		if (!node->children.empty() && node->children[0]->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
			result.found_having = true;
		}
		break;

	case LogicalOperatorType::LOGICAL_PROJECTION:
		result.found_projection = true;
		if (std::any_of(node->expressions.begin(), node->expressions.end(),
		                [&](auto &expr) { return AnyExpression(expr, IsNonFoldableUnnestExpression); })) {
			result.MarkIncompatible("UNNEST of a non-constant list");
		}
		break;

	case LogicalOperatorType::LOGICAL_UNION:
		if (!node->Cast<LogicalSetOperation>().setop_all) {
			result.found_distinct = true;
			result.found_union_distinct = true;
		}
		break;

	case LogicalOperatorType::LOGICAL_SAMPLE: {
		result.found_sample = true;
		auto &sample = node->Cast<LogicalSample>();
		if (!sample.sample_options || !sample.sample_options->seed.IsValid()) {
			result.MarkIncompatible("SAMPLE without a fixed seed");
		}
		break;
	}

	case LogicalOperatorType::LOGICAL_DISTINCT: {
		result.found_distinct = true;
		// DuckDB 2 represents UNION DISTINCT as DISTINCT over UNION ALL.
		if (!node->children.empty() && node->children[0]->type == LogicalOperatorType::LOGICAL_UNION) {
			result.found_union_distinct = true;
		}
		// DISTINCT columns become group-by keys after IVM rewrite
		auto &distinct_node = node->Cast<LogicalDistinct>();
		result.found_distinct_on |= distinct_node.distinct_type == DistinctType::DISTINCT_ON;
		if (!distinct_node.distinct_targets.empty()) {
			for (auto &target : distinct_node.distinct_targets) {
				result.aggregate_columns.emplace_back(target->GetName());
			}
		} else {
			// Plain DISTINCT: all child output columns are keys
			for (idx_t i = 0; i < node->children[0]->types.size(); i++) {
				result.aggregate_columns.emplace_back("col" + to_string(i));
			}
		}
		break;
	}

	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_ASOF_JOIN:
	case LogicalOperatorType::LOGICAL_ANY_JOIN:
	case LogicalOperatorType::LOGICAL_DEPENDENT_JOIN:
	case LogicalOperatorType::LOGICAL_DELIM_JOIN:
	case LogicalOperatorType::LOGICAL_JOIN:
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT: {
		result.found_join = true;
		if (node->type == LogicalOperatorType::LOGICAL_ASOF_JOIN) {
			result.found_asof_join = true;
		}
		if (node->type == LogicalOperatorType::LOGICAL_DEPENDENT_JOIN ||
		    node->type == LogicalOperatorType::LOGICAL_DELIM_JOIN) {
			result.found_delim_join = true;
		}
		if (auto *join = dynamic_cast<LogicalJoin *>(node)) {
			auto type = join->join_type;
			if (type != JoinType::INNER && type != JoinType::LEFT && type != JoinType::RIGHT &&
			    type != JoinType::OUTER && type != JoinType::SEMI && type != JoinType::ANTI && type != JoinType::MARK &&
			    type != JoinType::SINGLE) {
				result.MarkIncompatible(JoinTypeToString(type) + " join");
			}
			result.found_single_join |= type == JoinType::SINGLE;
			result.found_semi_anti_join |= type == JoinType::SEMI || type == JoinType::ANTI || type == JoinType::MARK;
			result.found_left_join |= type == JoinType::LEFT || type == JoinType::RIGHT || type == JoinType::OUTER;
			result.found_full_outer |= type == JoinType::OUTER;
		}
		break;
	}

	case LogicalOperatorType::LOGICAL_POSITIONAL_JOIN:
		result.found_join = true;
		result.found_positional_join = true;
		break;

	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
		result.found_aggregation = true;
		auto &agg = node->Cast<LogicalAggregate>();
		// GROUPING SETS / ROLLUP / CUBE produce multiple grouping_sets entries.
		// Routed to RECOMPUTE (full DELETE+INSERT with empty-delta skip) in the parser.
		if (agg.grouping_sets.size() > 1) {
			result.found_grouping_sets = true;
		}
		const auto &supported = GetSupportedAggregates();
		for (auto &expr : agg.expressions) {
			if (expr->GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE) {
				auto &bound_agg = expr->Cast<BoundAggregateExpression>();
				const auto &name = bound_agg.Function().GetName().GetIdentifierName();
				// A scalar subquery's FIRST is supported below an outer aggregate.
				const bool supported_aggregate =
				    supported.count(name) || (name == "first" && result.group_index.IsValid());
				if (!supported_aggregate) {
					result.MarkIncompatible("aggregate " + name);
				}
				// COUNT(DISTINCT x) can't be summed from delta counts, but group-recompute
				// (delete affected groups + re-insert from original query) is correct.
				if (bound_agg.IsDistinct()) {
					result.found_count_distinct = true;
				}
				if (bound_agg.GetFilter()) {
					// Recompute affected groups with the native FILTER when NULL masking
					// cannot preserve the aggregate's semantics.
					if (supported_aggregate) {
						result.found_retained_aggregate_filter = true;
					} else {
						result.MarkIncompatible("FILTER on aggregate " + name);
					}
				}
				result.found_minmax |= name == "min" || name == "max" || IsRecomputeOnlyAggregate(name);
				// LIST aggregates aren't element-wise summable — different deltas
				// produce lists of different lengths/contents. Mark the view so the
				// upsert compiler uses group-recompute (delete affected groups,
				// re-insert from the original query) rather than the failing
				// list_reduce/lambda path.
				result.found_list |= name == "list";
				// Record aggregate function types only for the outermost aggregate in the plan.
				// Nested aggregates (CTE re-aggregate, subquery-join inner agg) would misalign
				// aggregate_types with the output column count and confuse CompileAggregateGroups.
				// Compatibility flags (found_minmax, found_list, found_count_distinct) are
				// recorded for all aggregates above so unsafe inner aggs still gate classification.
				if (!result.group_index.IsValid()) {
					result.aggregate_types.push_back(name);
				}
			}
		}
		// Record group count and group_index for the outermost (first-found) aggregate only.
		// In plans with nested aggregates the DFS visits the outer aggregate first; overwriting
		// with an inner aggregate's binding causes find_group_cols to miss the top projection.
		if (!result.group_index.IsValid()) {
			result.group_count = agg.groups.size();
			result.group_index = agg.group_index;
		} else {
			// A second aggregate node below the outermost one → nested aggregate pattern.
			// COUNT(*)/COUNT(x) in the outer aggregate counts inner-group rows, not source rows,
			// so the standard linear delta rule is incorrect. Route to group-recompute.
			result.found_nested_aggregate = true;
		}
		break;
	}

	case LogicalOperatorType::LOGICAL_WINDOW: {
		bool first_window_expression = !result.found_window;
		result.found_window = true;
		auto &window = node->Cast<LogicalWindow>();
		// Extract the common PARTITION BY columns from all window expressions. A
		// changed row can affect its entire partition in every window, so the safe
		// partial-recompute scope is the intersection of their partition keys. A
		// union would select too narrow a scope when windows partition differently.
		// Also retain
		// a common simple PARTITION BY + ORDER BY key when every window agrees. The
		// latter lets DuckLake pair old/new row occurrences without assuming that the
		// key is unique; differing or computed window keys keep the existing
		// partition-recompute path.
		for (auto &expr : window.expressions) {
			if (expr->GetExpressionClass() == ExpressionClass::BOUND_WINDOW) {
				auto &win_expr = expr->Cast<BoundWindowExpression>();
				vector<string> current_partitions;
				vector<string> current_orders;
				bool current_row_key_compatible = true;
				for (auto &part : win_expr.Partitions()) {
					string col_name;
					if (!WindowColumn(*part, col_name)) {
						current_row_key_compatible = false;
						col_name = part->GetName().GetIdentifierName();
					}
					current_partitions.push_back(col_name);
				}
				for (auto &order : win_expr.OrderBy()) {
					string col_name;
					if (!WindowColumn(*order.expression, col_name)) {
						current_row_key_compatible = false;
						break;
					}
					current_orders.push_back(col_name);
				}
				if (current_partitions.empty() || current_orders.empty()) {
					current_row_key_compatible = false;
				}
				MergeWindowKeys(result, first_window_expression, std::move(current_partitions),
				                std::move(current_orders), current_row_key_compatible);
				first_window_expression = false;
			}
		}
		break;
	}

	case LogicalOperatorType::LOGICAL_TOP_N: {
		// Function/CASE/cast order expressions need a projection alias before they can
		// be emitted in the user-facing top-k view.
		auto &top_n = node->Cast<LogicalTopN>();
		if (!HasSimpleOrderBy(top_n.orders)) {
			result.MarkIncompatible("LIMIT ordered by a computed expression");
		}
		break;
	}

	case LogicalOperatorType::LOGICAL_LIMIT: {
		// Ordered top-k is maintained over an unlimited backing table and the
		// ORDER BY/LIMIT is applied by the user-facing view. A standalone LIMIT
		// remains in the backing-table plan; maintaining only its current rows
		// cannot refill the boundary after a deletion, so it requires full refresh.
		if (node->children.empty() || node->children[0]->type != LogicalOperatorType::LOGICAL_ORDER_BY) {
			result.MarkIncompatible("LIMIT without ORDER BY");
		}
		break;
	}

	default:
		result.MarkIncompatible("operator " + LogicalOperatorToString(node->type));
		break;
	}
}

// Facts of aggregates and windows below a top-k. The delta rule diffs the whole selection over current and pre-delta
// base tables, so the operators above consume a row delta: these must not choose the view's refresh type, and the
// aggregate or window metadata above must not be replaced by theirs.
static bool PlanAnalysis::*const TOPK_INPUT_LOCAL_FACTS[] = {
    &PlanAnalysis::found_aggregation,     &PlanAnalysis::found_having,
    &PlanAnalysis::found_minmax,          &PlanAnalysis::found_list,
    &PlanAnalysis::found_window,          &PlanAnalysis::found_retained_aggregate_filter,
    &PlanAnalysis::found_count_distinct,  &PlanAnalysis::found_grouping_sets,
    &PlanAnalysis::found_nested_aggregate};

void MergeTopKInputAnalysis(PlanAnalysis &result, const PlanAnalysis &input) {
	// DISTINCT and join facts still reach the view: maintained DISTINCT selections (DISTINCT_INCREMENTAL) and join
	// metadata depend on them. Unsupported constructs still make the view non-incremental.
	result.MergeCompatibility(input);
	for (auto fact : NON_LOCAL_FACTS) {
		result.*fact = result.*fact || input.*fact;
	}
	for (auto fact : SHAPE_FACTS) {
		if (std::find(std::begin(TOPK_INPUT_LOCAL_FACTS), std::end(TOPK_INPUT_LOCAL_FACTS), fact) ==
		    std::end(TOPK_INPUT_LOCAL_FACTS)) {
			result.*fact = result.*fact || input.*fact;
		}
	}
}

void MergeMaterializedCteBodyAnalysis(PlanAnalysis &result, PlanAnalysis body) {
	const bool outer_passthrough = !result.found_aggregation && !result.found_distinct && !result.found_join;
	result.MergeCompatibility(body);
	for (auto fact : NON_LOCAL_FACTS) {
		result.*fact = result.*fact || body.*fact;
	}
	// A window body is maintained by partition, as when the CTE is inlined.
	if (body.found_window) {
		MergeWindowKeys(result, !result.found_window, std::move(body.window_partition_columns),
		                std::move(body.window_order_columns), body.window_row_key_compatible);
	}
	if (!outer_passthrough) {
		// An aggregating body under a join or outer aggregate is a nested aggregate even
		// though the consumer keeps its own group keys: the delta rule cannot treat it
		// as a projection (#203). The classifier then recomputes affected groups.
		if (body.found_aggregation) {
			result.found_aggregation = true;
			result.found_nested_aggregate = true;
		}
		// found_distinct stays local: a join above the only DISTINCT keeps group recompute
		// rather than the single-source DISTINCT aux state.
		for (auto fact : {&PlanAnalysis::found_window, &PlanAnalysis::found_minmax, &PlanAnalysis::found_list,
		                  &PlanAnalysis::found_count_distinct}) {
			result.*fact = result.*fact || body.*fact;
		}
		return;
	}
	for (auto fact : SHAPE_FACTS) {
		result.*fact = result.*fact || body.*fact;
	}
	D_ASSERT(result.aggregate_columns.empty());
	result.aggregate_columns = std::move(body.aggregate_columns);
	result.aggregate_types = std::move(body.aggregate_types);
	result.group_count = body.group_count;
	result.group_index = body.group_index;
}

} // namespace duckdb
