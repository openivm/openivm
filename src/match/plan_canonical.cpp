#include "match/plan_canonical.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/common/types/hash.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "rules/column_hider.hpp"

namespace duckdb {
namespace openivm {

using Op = LogicalOperatorType;

static optional_idx SourceColumn(const Expression &expression, LogicalGet &scan) {
	if (expression.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
	    expression.GetReturnType() != LogicalType::INTEGER) {
		return {};
	}
	auto &ref = expression.Cast<BoundColumnRefExpression>();
	auto &binding = ref.Binding();
	auto index = binding.column_index.GetIndex();
	if (ref.Depth() || binding.table_index != scan.table_index || index >= scan.GetColumnIds().size()) {
		return {};
	}
	auto &id = scan.GetColumnIds()[index];
	if (!id.HasPrimaryIndex() || id.HasChildren() || id.GetPrimaryIndex() >= scan.returned_types.size()) {
		return {};
	}
	return optional_idx(id.GetPrimaryIndex());
}

// The key is an exact, versioned encoding of this restricted tree, never a hash-only comparison.
// Only statement-local binding numbers and output aliases are normalized away.
CanonicalPlanResult PlanCanonicalizer::Canonicalize(LogicalOperator &plan, const string &catalog) {
	if (plan.type != Op::LOGICAL_PROJECTION || plan.children.size() != 1 ||
	    plan.children[0]->type != Op::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		return {};
	}
	auto &agg = plan.children[0]->Cast<LogicalAggregate>();
	if (agg.children.size() != 1 || agg.children[0]->type != Op::LOGICAL_GET || agg.groups.empty() ||
	    agg.expressions.empty() || !agg.grouping_functions.empty() || agg.grouping_sets.size() > 1 ||
	    (!agg.grouping_sets.empty() && agg.grouping_sets[0].size() != agg.groups.size())) {
		return {};
	}
	auto &scan = agg.children[0]->Cast<LogicalGet>();
	auto table = scan.GetTable();
	if (!table || table->ParentCatalog().GetCatalogType() != "duckdb" || !table->ParentCatalog().InMemory() ||
	    table->ParentCatalog().GetName().GetIdentifierName() != catalog ||
	    table->ParentSchema().name != DEFAULT_SCHEMA || table->temporary || table->internal ||
	    IncrementalTableNames::IsMaintenanceTable(table->name.GetIdentifierName()) || scan.at_clause ||
	    scan.table_filters.HasFilters() || scan.dynamic_filters || scan.extra_info.sample_options ||
	    !scan.projection_ids.empty() || !scan.scan_partition_indices.empty() || !scan.children.empty() ||
	    scan.has_pushed_projection || scan.ordinality_idx.IsValid()) {
		return {};
	}
	string key = "ivm1/t" + to_string(table->oid);
	for (auto &group : agg.groups) {
		auto id = SourceColumn(*group, scan);
		if (!id.IsValid()) {
			return {};
		}
		key += "/g" + to_string(id.GetIndex());
	}
	for (auto &expr : agg.expressions) {
		if (expr->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
			return {};
		}
		auto &call = expr->Cast<BoundAggregateExpression>();
		auto &fn = call.Function();
		auto &args = call.GetChildren();
		if (call.IsDistinct() || call.GetFilter() || call.GetOrderBys() ||
		    call.StateExportMode() != AggregateStateExportMode::NONE ||
		    (!fn.GetCatalogName().empty() && fn.GetCatalogName() != "system")) {
			return {};
		}
		if (fn.GetName() == "count_star" && args.empty()) {
			key += "/count_star";
			continue;
		}
		if (args.size() != 1 || (fn.GetName() != "sum" && fn.GetName() != "count")) {
			return {};
		}
		auto id = SourceColumn(*args[0], scan);
		if (!id.IsValid()) {
			return {};
		}
		key += "/" + fn.GetName().GetIdentifierName() + ":" + to_string(id.GetIndex());
	}
	auto bindings = agg.GetColumnBindings();
	if (plan.expressions.size() != bindings.size()) {
		return {};
	}
	for (idx_t i = 0; i < bindings.size(); i++) {
		auto &expr = *plan.expressions[i];
		if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			return {};
		}
		auto &ref = expr.Cast<BoundColumnRefExpression>();
		if (ref.Depth() || ref.Binding() != bindings[i]) {
			return {};
		}
		key += "/" + ref.GetReturnType().ToString();
	}
	return {Hash(key.data(), key.size()), std::move(key), table};
}

} // namespace openivm
} // namespace duckdb
