#include "lpts_expression_renderer.hpp"
#include "compile_facts.hpp"
#include "delta/operators/join.hpp"
#include "delta/operators/ducklake_join.hpp"
#include "core/refresh_locks.hpp"
#include "core/openivm_constants.hpp"
#include "core/openivm_debug.hpp"
#include "core/plan_rewrite_internal.hpp"
#include "core/sql_utils.hpp"
#include "upsert/refresh_index_regen.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/parser/constraint.hpp"
#include "duckdb/parser/constraints/foreign_key_constraint.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_join.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"
#include "storage/ducklake_scan.hpp"

#include "core/transaction_program.hpp"

#include <algorithm>
#include <bitset>
#include <map>
#include <tuple>

namespace duckdb {

// A leaf's scan with its source's watermark, for key-domain probes. An empty last_update disables probing it.
struct JoinProbeSource {
	LogicalGet *get;
	// Qualified physical delta; it may sit in an internal schema rather than beside the source.
	string delta_table_sql;
	string last_update;
};

static string QualifyColumn(const string &alias, const string &column_name) {
	return alias + "." + SqlUtils::QuoteIdentifier(column_name);
}

static string BuildPushedFilterSQL(ClientContext &context, LogicalGet &get, const string &alias) {
	LptsExpressionRenderer renderer(context, SqlDialect::DUCKDB, {});
	return StringUtil::Join(renderer.ScanFiltersToSql(get, alias + "."), " AND ");
}

static string DeltaJoinProbeSQL(const string &relation_sql) {
	return "SELECT EXISTS(SELECT 1 FROM " + relation_sql + " LIMIT 1)";
}

bool DeltaJoinProbeExists(Connection &con, const string &relation_sql, const char *label) {
	auto sql = DeltaJoinProbeSQL(relation_sql);
	OPENIVM_DEBUG_PRINT("[%s] Key probe SQL: %s\n", label, sql.c_str());
	auto result = con.Query(sql);
	if (result->HasError() || result->RowCount() == 0 || result->Collection().GetValue(0, 0).IsNull()) {
		OPENIVM_DEBUG_PRINT("[%s] Could not probe key-domain intersection: %s\n", label,
		                    result->HasError() ? result->GetError().c_str() : "no result");
		return true;
	}
	return result->Collection().GetValue(0, 0).GetValue<bool>();
}

// The pending delta keys of ref's source since its watermark, honouring the leaf's pushed-down filters.
static string DeltaKeysSQL(ClientContext &context, const JoinProbeSource &ref, const string &column,
                           const string &alias) {
	auto filter = BuildPushedFilterSQL(context, *ref.get, alias);
	return "(SELECT " + QualifyColumn(alias, column) + " AS openivm_key FROM " + ref.delta_table_sql + " " + alias +
	       " WHERE " + SqlUtils::DeltaSinceWatermarkSQL(ref.last_update, alias + ".") +
	       (filter.empty() ? "" : " AND " + filter) + ")";
}

// Whether delta_ref's pending keys meet other_ref's pending delta keys (other_is_delta) or its current base rows.
// Without a connection the probe runs in the transaction program that is compiling this join.
static bool DeltaKeyHasMatch(ClientContext &context, optional_ptr<Connection> con, const JoinProbeSource &delta_ref,
                             const string &delta_column, const JoinProbeSource &other_ref, const string &other_column,
                             bool other_is_delta) {
	string relation = DeltaKeysSQL(context, delta_ref, delta_column, "openivm_delta") + " openivm_delta_keys JOIN ";
	if (other_is_delta) {
		relation += DeltaKeysSQL(context, other_ref, other_column, "openivm_other") +
		            " openivm_other_keys ON openivm_delta_keys.openivm_key = openivm_other_keys.openivm_key";
	} else {
		auto table = other_ref.get->GetTable();
		auto filter = BuildPushedFilterSQL(context, *other_ref.get, "openivm_other");
		relation +=
		    SqlUtils::FullName(table->ParentCatalog().GetName(), table->schema.name, table->name) +
		    " openivm_other ON openivm_delta_keys.openivm_key = " + QualifyColumn("openivm_other", other_column) +
		    (filter.empty() ? "" : " WHERE " + filter);
	}
	if (con) {
		return DeltaJoinProbeExists(*con, relation, "DeltaJoin");
	}
	return BooleanValue::Get(QueryTransactionProgram(context, DeltaJoinProbeSQL(relation))->GetRows().GetValue(0, 0));
}

static column_binding_set_t RenumberBindings(const vector<ColumnBinding> &bindings,
                                             const unordered_map<old_idx, new_idx> &idx_map) {
	column_binding_set_t result;
	for (auto binding : bindings) {
		auto remapped = idx_map.find(binding.table_index);
		if (remapped != idx_map.end()) {
			binding.table_index = remapped->second;
		}
		result.insert(binding);
	}
	return result;
}

// An integer cast into a type covering the source range keeps every value; non-ANSI Spark wraps narrowing casts.
static bool IsExactIntegerCast(const LogicalType &from, const LogicalType &to) {
	if (!from.IsIntegral() || !to.IsIntegral() || from.HasAlias() || to.HasAlias()) {
		return false;
	}
	auto from_size = GetTypeIdSize(from.InternalType());
	auto to_size = GetTypeIdSize(to.InternalType());
	if (from.IsUnsigned() == to.IsUnsigned()) {
		return to_size >= from_size;
	}
	return from.IsUnsigned() && to_size > from_size; // unsigned fits only a strictly wider signed type
}

// The column a join key refers to, looking only through exact casts: FK pruning and the key-domain probe need equal
// keys to imply equal columns, which a lossy cast (INTEGER to FLOAT merges 16777216 and 16777217) breaks.
static bool TryGetDeltaJoinColumnRef(Expression &expr, ColumnBinding &binding) {
	if (BoundCastExpression::IsCast(expr)) {
		auto &child = *BoundCastExpression::ChildMutable(expr.Cast<BoundFunctionExpression>());
		return IsExactIntegerCast(child.GetReturnType(), expr.GetReturnType()) &&
		       TryGetDeltaJoinColumnRef(child, binding);
	}
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		return false;
	}
	binding = expr.Cast<BoundColumnRefExpression>().Binding();
	return true;
}

struct DeltaJoinColumn {
	size_t leaf_index;
	string column_name;
};

static void CollectDeltaJoinKeyProbes(LogicalOperator *node, const column_binding_map_t<DeltaJoinColumn> &columns,
                                      vector<vector<DeltaJoinKeyProbe>> &probes) {
	auto *join =
	    node->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ? &node->Cast<LogicalComparisonJoin>() : nullptr;
	if (join && join->join_type == JoinType::INNER) {
		for (auto &cond : join->conditions) {
			ColumnBinding left_binding, right_binding;
			if (!cond.IsComparison() || cond.GetComparisonType() != ExpressionType::COMPARE_EQUAL ||
			    !TryGetDeltaJoinColumnRef(*cond.LeftReference(), left_binding) ||
			    !TryGetDeltaJoinColumnRef(*cond.RightReference(), right_binding)) {
				continue;
			}
			OPENIVM_DEBUG_PRINT("[DeltaJoin] Join key bindings: %s = %s\n", left_binding.ToString().c_str(),
			                    right_binding.ToString().c_str());
			auto left = columns.find(left_binding);
			auto right = columns.find(right_binding);
			if (left == columns.end() || right == columns.end() ||
			    left->second.leaf_index == right->second.leaf_index) {
				continue;
			}
			probes[left->second.leaf_index].push_back(
			    {right->second.leaf_index, left->second.column_name, right->second.column_name});
			probes[right->second.leaf_index].push_back(
			    {left->second.leaf_index, right->second.column_name, left->second.column_name});
		}
	}
	for (auto &child : node->children) {
		CollectDeltaJoinKeyProbes(child.get(), columns, probes);
	}
}

LogicalGet *FindGetInSubtree(LogicalOperator *node, vector<LogicalOperator *> *chain) {
	while (node && node->type != LogicalOperatorType::LOGICAL_GET) {
		if (node->children.size() != 1) {
			return nullptr;
		}
		if (chain) {
			chain->push_back(node);
		}
		node = node->children[0].get();
	}
	return node ? dynamic_cast<LogicalGet *>(node) : nullptr;
}

// A top-k's delta is not a filtered copy of its scan's delta (an insert can evict a selected row), so reasoning
// that reads a leaf's delta off its scan (FK pruning, key probes, insert-only masks) must not look through one.
static bool ChainHasTopK(const vector<LogicalOperator *> &chain) {
	return std::any_of(chain.begin(), chain.end(), [](const LogicalOperator *op) {
		return op->type == LogicalOperatorType::LOGICAL_TOP_N || op->type == LogicalOperatorType::LOGICAL_LIMIT;
	});
}

LogicalGet *GetLeafScan(const JoinLeafInfo &leaf) {
	if (leaf.get) {
		return leaf.get;
	}
	vector<LogicalOperator *> chain;
	auto *get = FindGetInSubtree(leaf.node, &chain);
	return ChainHasTopK(chain) ? nullptr : get;
}

// Map every binding that re-exposes a column of `get` unchanged to that column's position in get's bindings.
// `chain` lists the operators above get, outermost first. Projections forward column references (looking through
// casts); every other operator forwards only the bindings it re-exposes verbatim.
static column_binding_map_t<idx_t> TraceScanColumns(LogicalGet &get, const vector<LogicalOperator *> &chain) {
	column_binding_map_t<idx_t> visible;
	auto get_bindings = get.GetColumnBindings();
	for (idx_t i = 0; i < get_bindings.size(); i++) {
		visible[get_bindings[i]] = i;
	}
	auto traced = visible;
	for (auto op = chain.rbegin(); op != chain.rend(); op++) {
		bool is_projection = (*op)->type == LogicalOperatorType::LOGICAL_PROJECTION;
		auto bindings = (*op)->GetColumnBindings();
		column_binding_map_t<idx_t> exposed;
		for (idx_t i = 0; i < bindings.size(); i++) {
			auto source = bindings[i];
			if (is_projection &&
			    (i >= (*op)->expressions.size() || !TryGetDeltaJoinColumnRef(*(*op)->expressions[i], source))) {
				continue;
			}
			auto entry = visible.find(source);
			if (entry != visible.end()) {
				exposed[bindings[i]] = entry->second;
			}
		}
		visible = std::move(exposed);
		traced.insert(visible.begin(), visible.end());
	}
	return traced;
}

// The catalog column behind position `pos` of get's bindings; false for virtual or unmapped columns.
static bool ScanColumnName(LogicalGet &get, idx_t pos, string &column_name) {
	auto &column_ids = get.GetColumnIds();
	idx_t column_id_idx = pos;
	if (!get.projection_ids.empty()) {
		column_id_idx = pos < get.projection_ids.size() ? get.projection_ids[pos] : DConstants::INVALID_INDEX;
	}
	if (column_id_idx >= column_ids.size() || column_ids[column_id_idx].IsVirtualColumn()) {
		return false;
	}
	column_name = get.GetColumnName(column_ids[column_id_idx]).GetIdentifierName();
	return true;
}

vector<vector<DeltaJoinKeyProbe>> BuildJoinKeyProbes(LogicalOperator *root, const vector<JoinLeafInfo> &leaves,
                                                     bool trace_wrapped_leaves) {
	column_binding_map_t<DeltaJoinColumn> columns;
	for (size_t i = 0; i < leaves.size(); i++) {
		if (!leaves[i].get && !trace_wrapped_leaves) {
			continue;
		}
		// One pass per leaf: collect the operators from the root down to the leaf's scan, then trace back up once.
		vector<LogicalOperator *> chain;
		auto *node = root;
		for (auto step : leaves[i].path) {
			chain.push_back(node);
			node = node->children[step].get();
		}
		auto *get = FindGetInSubtree(node, &chain);
		if (!get || !get->GetTable() || ChainHasTopK(chain)) {
			continue;
		}
		for (auto &entry : TraceScanColumns(*get, chain)) {
			string column_name;
			if (ScanColumnName(*get, entry.second, column_name)) {
				columns[entry.first] = {i, std::move(column_name)};
			}
		}
	}
	vector<vector<DeltaJoinKeyProbe>> probes(leaves.size());
	CollectDeltaJoinKeyProbes(root, columns, probes);
	return probes;
}

static bool IsConstantLeafSubtree(LogicalOperator *node) {
	if (!node) {
		return false;
	}
	if (node->type == LogicalOperatorType::LOGICAL_GET) {
		auto *get = dynamic_cast<LogicalGet *>(node);
		return get && get->GetTable().get() == nullptr;
	}
	if (node->type == LogicalOperatorType::LOGICAL_CHUNK_GET || node->type == LogicalOperatorType::LOGICAL_DUMMY_SCAN ||
	    node->type == LogicalOperatorType::LOGICAL_EXPRESSION_GET ||
	    node->type == LogicalOperatorType::LOGICAL_UNNEST) {
		return true;
	}
	return !node->children.empty() &&
	       std::all_of(node->children.begin(), node->children.end(),
	                   [](const unique_ptr<LogicalOperator> &child) { return IsConstantLeafSubtree(child.get()); });
}

unique_ptr<LogicalOperator> &GetNodeAtPath(unique_ptr<LogicalOperator> &root, const vector<size_t> &path) {
	unique_ptr<LogicalOperator> *current = &root;
	for (size_t step : path) {
		D_ASSERT(step < (*current)->children.size());
		current = &((*current)->children[step]);
	}
	return *current;
}

static bool IsDeltaJoinTreeNode(const LogicalOperator &op) {
	return op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
	       op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT || op.type == LogicalOperatorType::LOGICAL_ANY_JOIN;
}

static bool IsDuckLakeWrapper(const LogicalOperator &op) {
	return op.type == LogicalOperatorType::LOGICAL_PROJECTION || op.type == LogicalOperatorType::LOGICAL_FILTER;
}

static bool IsDuckLakeScan(const LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_GET) {
		return false;
	}
	auto &get = op.Cast<LogicalGet>();
	return get.function.GetName().GetIdentifierName() == "ducklake_scan" && get.function.function_info;
}

static bool ContainsDuckLakeScan(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		return op.Cast<LogicalGet>().function.GetName().GetIdentifierName() == "ducklake_scan";
	}
	return std::any_of(op.children.begin(), op.children.end(),
	                   [](const unique_ptr<LogicalOperator> &child) { return ContainsDuckLakeScan(*child); });
}

struct JoinPlanFacts {
	vector<JoinLeafInfo> leaves;
	vector<JoinLeafInfo> ducklake_leaves;
	vector<ColumnBinding> existing_multiplicity_bindings;
	column_binding_set_t existing_multiplicity_binding_keys;
	string ducklake_fallback_reason;
	bool has_outer_join = false;
	bool only_inner_joins = true;
	bool only_inner_or_one_sided_outer_joins = true;
};

// Collect join leaves and the properties needed to select a compilation strategy. Non-join wrappers remain leaves,
// but their descendants are still inspected for validation and existing multiplicity bindings.
static void CollectJoinPlanFacts(LogicalOperator *node, vector<size_t> &path, bool collect_leaf,
                                 bool collect_ducklake_leaf, JoinPlanFacts &facts) {
	if (node->type == LogicalOperatorType::LOGICAL_CTE_REF) {
		auto &ref = node->Cast<LogicalCTERef>();
		if (!ref.bound_columns.empty() && ref.bound_columns.back() == openivm::MULTIPLICITY_COL) {
			auto bindings = node->GetColumnBindings();
			if (!bindings.empty() && facts.existing_multiplicity_binding_keys.insert(bindings.back()).second) {
				facts.existing_multiplicity_bindings.push_back(bindings.back());
			}
		}
	}
	if (node->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		auto &join = node->Cast<LogicalComparisonJoin>();
		switch (join.join_type) {
		case JoinType::LEFT:
		case JoinType::RIGHT:
		case JoinType::OUTER:
			facts.has_outer_join = true;
			break;
		case JoinType::INNER:
		case JoinType::MARK:
		case JoinType::SEMI:
		case JoinType::ANTI:
		case JoinType::RIGHT_SEMI:
		case JoinType::RIGHT_ANTI:
			break;
		default:
			throw Exception(ExceptionType::OPTIMIZER,
			                JoinTypeToString(join.join_type) + " type not yet supported in OpenIVM");
		}
	}
	if (node->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
	    node->type == LogicalOperatorType::LOGICAL_ANY_JOIN) {
		auto *join = dynamic_cast<LogicalJoin *>(node);
		if (!join || join->join_type != JoinType::INNER) {
			facts.only_inner_joins = false;
		}
		if (!join || (join->join_type != JoinType::INNER && join->join_type != JoinType::LEFT &&
		              join->join_type != JoinType::RIGHT)) {
			facts.only_inner_or_one_sided_outer_joins = false;
		}
	}
	// A regular path ends at the first non-join. DuckLake can also cross
	// projection/filter wrappers, while validation continues through every subtree.
	if (!IsDeltaJoinTreeNode(*node)) {
		auto get = node->type == LogicalOperatorType::LOGICAL_GET ? &node->Cast<LogicalGet>() : nullptr;
		if (collect_leaf) {
			facts.leaves.push_back({path, get, node});
			collect_leaf = false;
		}
		if (collect_ducklake_leaf) {
			if (IsDuckLakeScan(*node)) {
				facts.ducklake_leaves.push_back({path, get, node});
				return;
			}
			collect_ducklake_leaf = IsDuckLakeWrapper(*node) && node->children.size() == 1;
			if (!collect_ducklake_leaf && facts.ducklake_fallback_reason.empty()) {
				facts.ducklake_fallback_reason =
				    IsDuckLakeWrapper(*node) ? node->GetName() + " does not have exactly one child"
				                             : (get ? "non-DuckLake scan " : "unsupported wrapper ") + node->GetName();
			}
		}
	}
	for (idx_t child_idx = 0; child_idx < node->children.size(); child_idx++) {
		path.push_back(child_idx);
		CollectJoinPlanFacts(node->children[child_idx].get(), path, collect_leaf, collect_ducklake_leaf, facts);
		path.pop_back();
	}
}

// A flattened count is usable only if every path ends at a DuckLake scan.
static idx_t CountJoinLeaves(const LogicalOperator &op, bool flatten) {
	if (!IsDeltaJoinTreeNode(op) && !(flatten && IsDuckLakeWrapper(op) && op.children.size() == 1)) {
		return !flatten || IsDuckLakeScan(op) ? 1 : 0;
	}
	idx_t count = 0;
	for (auto &child : op.children) {
		auto leaves = CountJoinLeaves(*child, flatten);
		if (!leaves && flatten) {
			return 0;
		}
		count += leaves;
	}
	return count;
}

JoinDeltaInputs CountJoinDeltaInputs(const LogicalOperator &op, bool flatten_ducklake) {
	auto flattened = flatten_ducklake ? CountJoinLeaves(op, true) : 0;
	if (flattened) {
		return {flattened, openivm::MAX_DUCKLAKE_JOIN_TABLES};
	}
	return {CountJoinLeaves(op, false), openivm::MAX_JOIN_TABLES};
}

// Remove NULL-padding from inputs that do not carry this term's delta. FULL
// projection refreshes also need unmatched delta rows to carry affected keys
// through later joins, so preserve the changed side as LEFT/RIGHT when only one
// side has delta. FULL aggregates keep matched-only terms: their unmatched
// contributions are maintained separately via openivm_match_count.
static bool SubtreeHasDeltaLeaf(const vector<JoinLeafInfo> &leaves, uint64_t mask, const vector<size_t> &prefix) {
	// The <= mutant indexes one past leaves; valid masks cannot make that iteration meaningful.
	// mull-ignore-next: cxx_lt_to_le
	for (size_t i = 0; i < leaves.size(); i++) {
		if (!(mask & (1ULL << i))) {
			continue;
		}
		const auto &lp = leaves[i].path;
		if (lp.size() >= prefix.size() && std::equal(prefix.begin(), prefix.end(), lp.begin())) {
			return true;
		}
	}
	return false;
}

static void DemoteOuterJoinsForMaskRec(LogicalOperator *node, const vector<JoinLeafInfo> &leaves, uint64_t mask,
                                       RefreshType refresh_type, vector<size_t> &path) {
	auto *join = dynamic_cast<LogicalJoin *>(node);
	if (join && (IsLeftOuterJoin(join->join_type) || IsRightOuterJoin(join->join_type))) {
		path.push_back(0);
		bool left_has_delta = SubtreeHasDeltaLeaf(leaves, mask, path);
		path.back() = 1;
		bool right_has_delta = SubtreeHasDeltaLeaf(leaves, mask, path);
		path.pop_back();
		bool demote = join->join_type == JoinType::LEFT    ? right_has_delta
		              : join->join_type == JoinType::RIGHT ? left_has_delta
		                                                   : left_has_delta || right_has_delta;
		if (join->join_type == JoinType::OUTER && refresh_type == RefreshType::SIMPLE_PROJECTION &&
		    left_has_delta != right_has_delta) {
			join->join_type = left_has_delta ? JoinType::LEFT : JoinType::RIGHT;
			OPENIVM_DEBUG_PRINT("[DeltaJoin] Retained unmatched FULL JOIN delta rows on %s input\n",
			                    left_has_delta ? "left" : "right");
		} else if (demote) {
			join->join_type = JoinType::INNER;
		}
	}
	// Recursing over every child is a tree-walk invariant; reversing the initial bound merely skips the walk.
	for (size_t ci = 0; ci < node->children.size(); ci++) { // mull-ignore: cxx_lt_to_ge
		path.push_back(ci);
		DemoteOuterJoinsForMaskRec(node->children[ci].get(), leaves, mask, refresh_type, path);
		path.pop_back();
	}
}

void DemoteOuterJoinsForMask(LogicalOperator *node, const vector<JoinLeafInfo> &leaves, uint64_t mask,
                             RefreshType refresh_type) {
	vector<size_t> path;
	DemoteOuterJoinsForMaskRec(node, leaves, mask, refresh_type, path);
}

struct TransitioningKeyCTEDefinition {
	string name;
	TableIndex cte_index;
	unique_ptr<LogicalOperator> node;
	vector<LogicalType> types;
	vector<string> names;
};

using TransitionKeyCTEIndexes = map<std::tuple<size_t, idx_t, bool>, idx_t>;

// Build the set of DISTINCT key values (from base_get's column at key_pos) whose match-count within
// base_get's own rows ACTUALLY transitions across zero between old (pre-delta) and new (current,
// post-delta) state -- i.e. old_count>0 && new_count==0, or old_count==0 && new_count>0. A key merely
// appearing in the delta is NOT sufficient: for a 1:many relationship (e.g. one customer with many
// orders) a single changed order must not suppress the customer's row when other, unchanged orders
// still match.
static unique_ptr<LogicalOperator> BuildTransitioningKeySet(ClientContext &context, Connection &con, Binder &binder,
                                                            LogicalGet *base_get, idx_t key_pos,
                                                            const string &view_name, bool old_state) {
	auto delta_result = CreateDeltaGetNode(context, con, binder, base_get, view_name, nullptr, true);
	auto delta_renumbered = renumber_and_rebind_subtree(std::move(delta_result.op), binder);
	auto delta_bindings = delta_renumbered.op->GetColumnBindings();
	auto delta_types = delta_renumbered.op->types;
	// These mutations admit the appended multiplicity as a data key; valid plans must reject it.
	if (delta_bindings.empty() || key_pos >= delta_bindings.size() - 1) { // mull-ignore: cxx_ge_to_gt,cxx_sub_to_add
		throw InternalException("DeltaJoin: delta key position %llu is outside %llu data bindings", key_pos,
		                        delta_bindings.empty() ? 0 : delta_bindings.size() - 1); // mull-ignore: cxx_sub_to_add
	}
	idx_t mul_pos = delta_bindings.size() - 1; // CreateDeltaGetNode/CompactDeltaNode appends multiplicity last.
	LogicalType key_type = delta_types[key_pos];
	vector<unique_ptr<Expression>> delta_groups;
	delta_groups.push_back(make_uniq<BoundColumnRefExpression>(key_type, delta_bindings[key_pos]));
	vector<unique_ptr<Expression>> delta_aggregates;
	delta_aggregates.push_back(MakeAggregate(
	    context, "sum", make_uniq<BoundColumnRefExpression>(delta_types[mul_pos], delta_bindings[mul_pos]),
	    "net_multiplicity"));
	// A payload UPDATE emits distinct old/new tuples with the same join key.
	// Only their net weight can establish a key's zero-support transition.
	delta_renumbered.op = MakeGroupedAggregate(binder, std::move(delta_groups), std::move(delta_aggregates),
	                                           std::move(delta_renumbered.op));
	delta_bindings = delta_renumbered.op->GetColumnBindings();
	ColumnBinding delta_key_binding = delta_bindings[0];
	ColumnBinding delta_mul_binding = delta_bindings[1];
	LogicalType mul_type = delta_renumbered.op->types[1];

	// Restrict the current-state count to keys present in the delta before
	// aggregating, rather than hashing every key in the nullable base table.
	auto affected_delta = renumber_and_rebind_subtree(delta_renumbered.op->Copy(context), binder);
	ColumnBinding affected_key_binding = affected_delta.op->GetColumnBindings()[0];

	// Fresh scan of the SAME base table (current/post-delta state), filtered to
	// affected keys and grouped by key with COUNT(*).
	auto base_renumbered = renumber_and_rebind_subtree(base_get->Copy(context), binder);
	auto base_scan_bindings = base_renumbered.op->GetColumnBindings();
	// Equality is the first impossible binding index and is handled by this exception.
	if (key_pos >= base_scan_bindings.size()) { // mull-ignore: cxx_ge_to_gt
		throw InternalException("DeltaJoin: base-key position %llu is outside %llu bindings", key_pos,
		                        base_scan_bindings.size());
	}
	ColumnBinding base_key_source_binding = base_scan_bindings[key_pos];
	auto affected_condition = BoundComparisonExpression::Create(
	    ExpressionType::COMPARE_EQUAL, make_uniq<BoundColumnRefExpression>(key_type, base_key_source_binding),
	    make_uniq<BoundColumnRefExpression>(key_type, affected_key_binding));
	auto affected_base =
	    LogicalComparisonJoin::CreateJoin(context, JoinType::INNER, JoinRefType::REGULAR, std::move(base_renumbered.op),
	                                      std::move(affected_delta.op), std::move(affected_condition));
	affected_base->ResolveOperatorTypes();

	vector<unique_ptr<Expression>> base_groups;
	base_groups.push_back(make_uniq<BoundColumnRefExpression>(key_type, base_key_source_binding));
	vector<unique_ptr<Expression>> aggregates;
	aggregates.push_back(MakeCountStar("current_count"));
	auto base_agg =
	    MakeGroupedAggregate(binder, std::move(base_groups), std::move(aggregates), std::move(affected_base));
	auto base_agg_bindings = base_agg->GetColumnBindings();
	ColumnBinding base_key_binding = base_agg_bindings[0];
	ColumnBinding base_count_binding = base_agg_bindings[1];
	LogicalType count_type = base_agg->types[1];

	// LEFT JOIN: delta (left) LEFT JOIN base_agg (right) ON key. LEFT so a key with new_count=0 (no
	// rows left in base_agg's GROUP BY at all, e.g. all matches deleted) still appears, with a NULL
	// current_count treated as 0 below.
	auto join_cond = BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL,
	                                                   make_uniq<BoundColumnRefExpression>(key_type, delta_key_binding),
	                                                   make_uniq<BoundColumnRefExpression>(key_type, base_key_binding));
	auto joined =
	    LogicalComparisonJoin::CreateJoin(context, JoinType::LEFT, JoinRefType::REGULAR, std::move(delta_renumbered.op),
	                                      std::move(base_agg), std::move(join_cond));
	joined->ResolveOperatorTypes();

	// new_count = COALESCE(current_count, 0); old_count = new_count - net_multiplicity;
	// keep only keys where (old_count>0) != (new_count>0) -- an actual 0<->>0 transition.
	// COALESCE is not a catalog scalar function -- it's a bound operator expression.
	auto build_new_count = [&]() -> unique_ptr<Expression> {
		auto coalesce_expr = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_COALESCE, count_type);
		coalesce_expr->GetChildrenMutable().push_back(
		    make_uniq<BoundColumnRefExpression>(count_type, base_count_binding));
		coalesce_expr->GetChildrenMutable().push_back(make_uniq<BoundConstantExpression>(Value::BIGINT(0)));
		return coalesce_expr;
	};
	auto old_count_expr =
	    BindBinaryOperator(binder, "-", build_new_count(),
	                       BoundCastExpression::AddCastToType(
	                           context, make_uniq<BoundColumnRefExpression>(mul_type, delta_mul_binding), count_type));
	// A kept outer join can invent a NULL pad only at its empty endpoint.
	// Native terms read current state, so suppress downward transitions. A
	// DuckLake term pinned to old state instead suppresses upward transitions.

	auto old_support_check = BoundComparisonExpression::Create(
	    old_state ? ExpressionType::COMPARE_EQUAL : ExpressionType::COMPARE_GREATERTHAN, std::move(old_count_expr),
	    make_uniq<BoundConstantExpression>(Value::BIGINT(0)));
	auto new_support_check = BoundComparisonExpression::Create(
	    old_state ? ExpressionType::COMPARE_GREATERTHAN : ExpressionType::COMPARE_EQUAL, build_new_count(),
	    make_uniq<BoundConstantExpression>(Value::BIGINT(0)));
	auto transition_expr = make_uniq<BoundConjunctionExpression>(
	    ExpressionType::CONJUNCTION_AND, std::move(old_support_check), std::move(new_support_check));
	auto filter = make_uniq<LogicalFilter>(std::move(transition_expr));
	filter->children.push_back(std::move(joined));
	filter->ResolveOperatorTypes();

	// Project just the key column.
	vector<unique_ptr<Expression>> proj_exprs;
	proj_exprs.push_back(make_uniq<BoundColumnRefExpression>(key_type, delta_key_binding));
	auto proj_index = binder.GenerateTableIndex();
	auto projection = make_uniq<LogicalProjection>(proj_index, std::move(proj_exprs));
	projection->children.push_back(std::move(filter));
	projection->ResolveOperatorTypes();
	return std::move(projection);
}

static unique_ptr<LogicalOperator> GetTransitioningKeySetRef(ClientContext &context, Connection &con, Binder &binder,
                                                             LogicalGet *base_get, idx_t key_pos, size_t leaf_index,
                                                             const string &view_name, bool old_state,
                                                             TransitionKeyCTEIndexes &transition_cte_indexes,
                                                             vector<TransitioningKeyCTEDefinition> &transition_ctes) {
	auto cached =
	    transition_cte_indexes.emplace(std::make_tuple(leaf_index, key_pos, old_state), transition_ctes.size());
	if (cached.second) {
		auto node = BuildTransitioningKeySet(context, con, binder, base_get, key_pos, view_name, old_state);
		D_ASSERT(node->types.size() == 1);
		auto cte_index = binder.GenerateTableIndex();
		auto types = node->types;
		transition_ctes.push_back({"openivm_transition_keys_" + to_string(cte_index.index),
		                           cte_index,
		                           std::move(node),
		                           std::move(types),
		                           {"openivm_transition_key"}});
		OPENIVM_DEBUG_PRINT("[DeltaJoin] Materialized transition-key CTE for leaf=%zu key=%zu\n", leaf_index, key_pos);
	}
	auto &definition = transition_ctes[cached.first->second];
	auto ref = make_uniq<LogicalCTERef>(binder.GenerateTableIndex(), definition.cte_index, definition.types,
	                                    StringsToIdentifiers(definition.names));
	ref->ResolveOperatorTypes();
	return std::move(ref);
}

static void RemapBindingsInExpression(Expression &expr, const column_binding_map_t<ColumnBinding> &binding_map) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		auto &bcr = expr.Cast<BoundColumnRefExpression>();
		auto it = binding_map.find(bcr.Binding());
		if (it != binding_map.end()) {
			bcr.BindingMutable() = it->second;
		}
		return;
	}
	ExpressionIterator::EnumerateChildren(expr,
	                                      [&](Expression &child) { RemapBindingsInExpression(child, binding_map); });
}

// Wrap the kept LEFT/RIGHT comparison join at `join_path` inside `term` with an ANTI JOIN against
// `neg_rhs` using the join's full ON conditions plus `matched_marker IS NULL` (and the optional
// multiplicity sign check), restoring the join's original output bindings via `left_projection_map`.
static void WrapKeptOuterJoinPhantomAntiGuard(Binder &binder, unique_ptr<LogicalOperator> &term,
                                              LogicalOperator *&term_root, const vector<size_t> &join_path,
                                              idx_t null_side, unique_ptr<LogicalOperator> neg_rhs,
                                              ExpressionType mul_comparison, ColumnBinding mul_binding) {
	auto &j_slot = GetNodeAtPath(term, join_path);
	D_ASSERT(j_slot->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN);
	auto &join = j_slot->Cast<LogicalComparisonJoin>();
	const idx_t preserved_side = 1 - null_side;
	const bool is_right = join.join_type == JoinType::RIGHT;

	j_slot->ResolveOperatorTypes();
	auto orig_j_bindings = j_slot->GetColumnBindings();
	LogicalType mul_type = LogicalType::INVALID;
	if (mul_comparison != ExpressionType::INVALID) {
		auto mul_pos_it = std::find(orig_j_bindings.begin(), orig_j_bindings.end(), mul_binding);
		if (mul_pos_it == orig_j_bindings.end()) {
			throw InternalException("DeltaJoin: phantom-guard multiplicity binding missing from outer join output");
		}
		mul_type = j_slot->types[mul_pos_it - orig_j_bindings.begin()];
	}

	// Append a constant 1 marker column to the null-supplying child so NULL-padding is detected
	// unambiguously even for IS NOT DISTINCT FROM or arbitrary join conditions.
	join.children[null_side]->ResolveOperatorTypes();
	auto current_null_bindings = join.children[null_side]->GetColumnBindings();
	auto null_proj =
	    LogicalProjection::CreateIdentity(binder.GenerateTableIndex(), std::move(join.children[null_side]));
	null_proj->expressions.push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(1)));
	null_proj->ResolveOperatorTypes();
	auto null_proj_bindings = null_proj->GetColumnBindings();
	const ColumnBinding matched_binding = null_proj_bindings.back();
	LogicalOperator *null_proj_ptr = null_proj.get();
	join.children[null_side] = std::move(null_proj);

	ColumnBindingReplacer replacer;
	column_binding_map_t<ColumnBinding> null_remap;
	for (idx_t k = 0; k < current_null_bindings.size(); k++) {
		replacer.replacement_bindings.emplace_back(current_null_bindings[k], null_proj_bindings[k]);
		null_remap[current_null_bindings[k]] = null_proj_bindings[k];
	}
	replacer.stop_operator = null_proj_ptr;
	replacer.VisitOperator(*term_root);
	for (auto &b : orig_j_bindings) {
		auto it = null_remap.find(b);
		if (it != null_remap.end()) {
			b = it->second;
		}
	}

	auto &null_map = null_side == 0 ? join.left_projection_map : join.right_projection_map;
	if (!null_map.empty()) {
		null_map.push_back(ProjectionIndex(current_null_bindings.size()));
	}
	auto &preserved_map = preserved_side == 0 ? join.left_projection_map : join.right_projection_map;
	if (!preserved_map.empty()) {
		column_binding_set_t cond_refs;
		auto collect_refs = [&](const Expression &expr) {
			ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
			    expr, [&](const BoundColumnRefExpression &bcr) { cond_refs.insert(bcr.Binding()); });
		};
		for (const auto &cond : join.conditions) {
			if (cond.IsComparison()) {
				collect_refs(cond.GetLHS());
				collect_refs(cond.GetRHS());
			} else {
				collect_refs(cond.GetJoinExpression());
			}
		}
		auto preserved_bindings = join.children[preserved_side]->GetColumnBindings();
		for (idx_t p = 0; p < preserved_bindings.size(); p++) {
			if (cond_refs.count(preserved_bindings[p]) &&
			    std::find(preserved_map.begin(), preserved_map.end(), ProjectionIndex(p)) == preserved_map.end()) {
				preserved_map.push_back(ProjectionIndex(p));
			}
		}
	}
	j_slot->ResolveOperatorTypes();

	vector<JoinCondition> saved_comp_conditions;
	saved_comp_conditions.reserve(join.conditions.size());
	for (const auto &cond : join.conditions) {
		saved_comp_conditions.push_back(cond.Copy());
	}

	neg_rhs->ResolveOperatorTypes();
	auto rhs_bindings = neg_rhs->GetColumnBindings();
	if (rhs_bindings.size() != current_null_bindings.size()) {
		throw InternalException("DeltaJoin: phantom-guard RHS width mismatch (%zu vs %zu)", rhs_bindings.size(),
		                        current_null_bindings.size());
	}
	column_binding_map_t<ColumnBinding> to_rhs;
	for (idx_t k = 0; k < current_null_bindings.size(); k++) {
		to_rhs[null_proj_bindings[k]] = rhs_bindings[k];
	}

	auto is_null_matched = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
	is_null_matched->GetChildrenMutable().push_back(
	    make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, matched_binding));
	unique_ptr<Expression> phantom_pred;
	if (mul_comparison != ExpressionType::INVALID) {
		auto mul_check = CompareWeightToZero(mul_comparison, mul_type, mul_binding);
		phantom_pred = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(mul_check),
		                                                     std::move(is_null_matched));
	} else {
		phantom_pred = std::move(is_null_matched);
	}

	auto lhs_bindings = j_slot->GetColumnBindings();
	auto anti_comp = make_uniq<LogicalComparisonJoin>(JoinType::ANTI);
	for (const auto &saved : saved_comp_conditions) {
		auto cond = saved.Copy();
		if (cond.IsComparison()) {
			if (is_right) {
				cond.Swap();
			}
			RemapBindingsInExpression(*cond.RightReference(), to_rhs);
		} else {
			RemapBindingsInExpression(*cond.JoinExpressionReference(), to_rhs);
		}
		anti_comp->conditions.push_back(std::move(cond));
	}
	anti_comp->conditions.emplace_back(std::move(phantom_pred));
	anti_comp->children.push_back(std::move(j_slot));
	anti_comp->children.push_back(std::move(neg_rhs));

	for (const auto &orig_b : orig_j_bindings) {
		auto it = std::find(lhs_bindings.begin(), lhs_bindings.end(), orig_b);
		if (it == lhs_bindings.end()) {
			throw InternalException("DeltaJoin: phantom-guard lost original outer-join binding");
		}
		anti_comp->left_projection_map.push_back(ProjectionIndex(it - lhs_bindings.begin()));
	}
	anti_comp->ResolveOperatorTypes();
	j_slot = std::move(anti_comp);
	if (join_path.empty()) {
		term_root = j_slot.get();
	}
}

struct KeptOuterJoinExactGuardContext {
	const DeltaOperatorInput &input;
	const LogicalOperator *original_plan;
	unique_ptr<LogicalOperator> &term;
	LogicalOperator *&term_root;
	const vector<ColumnBinding> &mul_bindings;
	DeltaSourceCache &source_cache;
	uint64_t known_insert_only_mask = 0;
};

static const LogicalOperator *FindNodeAtPathConst(const LogicalOperator *root, const vector<size_t> &path) {
	const LogicalOperator *cur = root;
	for (size_t step : path) {
		if (!cur || step >= cur->children.size()) {
			return nullptr;
		}
		cur = cur->children[step].get();
	}
	return cur;
}

// After DemoteOuterJoinsForMask, a LEFT/RIGHT join may remain un-demoted (kept as an outer join)
// because its null-supplying side has no delta leaf in THIS mask — so it reads that side as
// "current" state. If that null-supplying leaf independently has pending deltas in this refresh,
// "current" mixes old and new state for the dangling-tuple decision and double-counts with the
// higher-order term that covers both leaves. LEFT JOIN's NULL-padding is a non-linear threshold
// function, so (matching Larson & Zhou / DBSP's semijoin-count treatment) this term excludes the
// preserved-side rows whose key match-count transitions across zero; the terms including this
// leaf's delta bit own them. Applies only when the null-supplying side resolves to a base-table
// scan (bails silently otherwise).
//
// For SIMPLE_PROJECTION LEFT/RIGHT joins with extra ON conditions, a non-equality ON condition,
// or an unpushed filter on the null side, a key-only transition guard over conditions[0] can drop
// rows whose full ON condition fails in the higher-order term (leaving no term to emit the
// affected key). Guard those joins with an exact ANTI JOIN against the negative delta of the
// null-supplying subtree under the join's full ON conditions instead.
static void GuardKeptOuterJoinsForMask(ClientContext &context, Connection &con, Binder &binder, LogicalOperator *node,
                                       const vector<JoinLeafInfo> &leaves, uint64_t leaf_has_delta_mask,
                                       uint64_t old_state_mask, const string &view_name, bool portable_anti_guard,
                                       TransitionKeyCTEIndexes &transition_cte_indexes,
                                       vector<TransitioningKeyCTEDefinition> &transition_ctes, vector<size_t> &path,
                                       const KeptOuterJoinExactGuardContext *exact_guard = nullptr) {
	// Guard children before wrapping the preserved subtree in an anti-join.
	// The leaf paths describe the original tree and would be shifted by that wrapper.
	for (size_t ci = 0; ci < node->children.size(); ci++) { // mull-ignore: cxx_lt_to_ge
		path.push_back(ci);
		GuardKeptOuterJoinsForMask(context, con, binder, node->children[ci].get(), leaves, leaf_has_delta_mask,
		                           old_state_mask, view_name, portable_anti_guard, transition_cte_indexes,
		                           transition_ctes, path, exact_guard);
		path.pop_back();
	}
	if (node->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return;
	}
	auto *j = dynamic_cast<LogicalComparisonJoin *>(node);
	if (!j || (j->join_type != JoinType::LEFT && j->join_type != JoinType::RIGHT) || j->conditions.empty()) {
		return;
	}

	idx_t null_side_child = j->join_type == JoinType::LEFT ? 1 : 0;
	// leaves[]/path matching is ONLY used to find null_leaf_idx (a structural, path-based
	// lookup unaffected by renumbering) for the leaf_has_delta_mask check below. The actual
	// resolution below must use j->children[null_side_child] directly -- that subtree lives
	// in `term`'s OWN freshly-renumbered copy, whereas leaves[i].node/.get are stale pointers
	// into the ORIGINAL (pre-copy) plan and carry different table indices entirely.
	idx_t other_child = 1 - null_side_child;
	vector<LogicalOperator *> null_side_chain;
	LogicalGet *current_null_side_get = FindGetInSubtree(j->children[null_side_child].get(), &null_side_chain);
	if (ChainHasTopK(null_side_chain)) {
		current_null_side_get = nullptr;
	}
	auto null_path = path;
	null_path.push_back(null_side_child);
	size_t null_leaf_idx = SIZE_MAX;
	for (size_t i = 0; i < leaves.size(); i++) {
		// Legacy leaves stop at the wrapper; flattened leaves end at its GET.
		if (leaves[i].path == null_path ||
		    (leaves[i].path.size() == null_path.size() + null_side_chain.size() &&
		     std::equal(null_path.begin(), null_path.end(), leaves[i].path.begin()) &&
		     std::all_of(std::next(leaves[i].path.begin(), static_cast<int64_t>(null_path.size())),
		                 leaves[i].path.end(), [](size_t child) { return child == 0; }))) {
			null_leaf_idx = i;
			break;
		}
	}

	if (!current_null_side_get || null_leaf_idx == SIZE_MAX || !(leaf_has_delta_mask & (1ULL << null_leaf_idx))) {
		return;
	}

	bool originally_full_outer = false;
	if (exact_guard && exact_guard->original_plan) {
		if (auto *orig = FindNodeAtPathConst(exact_guard->original_plan, path)) {
			auto *orig_join = dynamic_cast<const LogicalJoin *>(orig);
			originally_full_outer = orig_join && orig_join->join_type == JoinType::OUTER;
		}
	}
	bool has_null_side_filter =
	    std::any_of(null_side_chain.begin(), null_side_chain.end(),
	                [](const LogicalOperator *op) { return op->type == LogicalOperatorType::LOGICAL_FILTER; });
	bool single_simple_eq = j->conditions.size() == 1 && j->conditions[0].IsComparison() &&
	                        j->conditions[0].GetComparisonType() == ExpressionType::COMPARE_EQUAL &&
	                        !has_null_side_filter;

	if (exact_guard && !originally_full_outer && !single_simple_eq) {
		if (portable_anti_guard || (exact_guard->known_insert_only_mask & (1ULL << null_leaf_idx))) {
			return;
		}
		j->children[null_side_child]->ResolveOperatorTypes();
		auto expected_width = j->children[null_side_child]->GetColumnBindings().size();
		auto delta_renum = renumber_and_rebind_subtree(j->children[null_side_child]->Copy(context), binder);
		auto delta_op = std::move(delta_renum.op);
		LogicalOperator *delta_root = delta_op.get();
		auto delta_frag = CompileRegularLeafDelta(exact_guard->input, context, binder, delta_op, delta_root,
		                                          exact_guard->source_cache);
		delta_frag.op->ResolveOperatorTypes();
		auto delta_bindings = delta_frag.op->GetColumnBindings();
		auto mul_it = std::find(delta_bindings.begin(), delta_bindings.end(), delta_frag.mul_binding);
		if (mul_it == delta_bindings.end() || delta_bindings.size() != expected_width + 1) {
			return;
		}
		idx_t mul_pos = mul_it - delta_bindings.begin();
		auto neg_pred = CompareWeightToZero(ExpressionType::COMPARE_LESSTHAN, delta_frag.op->types[mul_pos],
		                                    delta_frag.mul_binding);
		auto neg_filter = make_uniq<LogicalFilter>(std::move(neg_pred));
		for (idx_t col_i = 0; col_i < delta_bindings.size(); col_i++) {
			if (col_i != mul_pos) {
				neg_filter->projection_map.push_back(ProjectionIndex(col_i));
			}
		}
		neg_filter->children.push_back(std::move(delta_frag.op));
		neg_filter->ResolveOperatorTypes();

		j->ResolveOperatorTypes();
		auto j_bindings = j->GetColumnBindings();
		vector<ColumnBinding> preserved_muls;
		for (const auto &mb : exact_guard->mul_bindings) {
			if (std::find(j_bindings.begin(), j_bindings.end(), mb) != j_bindings.end()) {
				preserved_muls.push_back(mb);
			}
		}
		ExpressionType mul_comparison =
		    preserved_muls.size() == 1 ? ExpressionType::COMPARE_LESSTHAN : ExpressionType::INVALID;
		ColumnBinding mul_binding = preserved_muls.size() == 1 ? preserved_muls[0] : ColumnBinding();
		WrapKeptOuterJoinPhantomAntiGuard(binder, exact_guard->term, exact_guard->term_root, path, null_side_child,
		                                  std::move(neg_filter), mul_comparison, mul_binding);
		OPENIVM_DEBUG_PRINT("[DeltaJoin] Guarded kept outer join with exact negative-delta ANTI guard (leaf %zu)\n",
		                    null_leaf_idx);
		return;
	}

	auto &cond = j->conditions[0];
	// null_key_expr references the null-supplying side (used to size/position the Δ-scan probe
	// we build below). other_key_expr references the OTHER (mask-driven, preserved) side -- the
	// side that must actually be filtered. A RIGHT/LEFT join always outputs every row of its
	// preserved side (matched or NULL-padded); excluding rows from the null-supplying side's
	// scan cannot prevent a dangling row, since "no match found" is exactly what happens
	// regardless. What must be excluded is the OTHER side's row itself: if its key ALSO has a
	// pending delta on the null-supplying side, this term must neither match nor dangling-pad
	// it -- that key is handled entirely by the higher-order term that includes both leaves.
	auto &null_key_expr = j->join_type == JoinType::LEFT ? cond.RightReference() : cond.LeftReference();
	auto &other_key_expr = j->join_type == JoinType::LEFT ? cond.LeftReference() : cond.RightReference();
	BoundColumnRefExpression *key_expr = null_key_expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF
	                                         ? &null_key_expr->Cast<BoundColumnRefExpression>()
	                                         : nullptr;
	idx_t key_pos = DConstants::INVALID_INDEX;
	if (key_expr) {
		auto positions = TraceScanColumns(*current_null_side_get, null_side_chain);
		auto position = positions.find(key_expr->Binding());
		key_pos = position == positions.end() ? key_pos : position->second;
	}
	if (key_expr && key_pos != DConstants::INVALID_INDEX &&
	    other_key_expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		// Only a true 0<->>0 match-count transition (see BuildTransitioningKeySet) means
		// the key is fully owned by the higher-order term.
		auto transitioning_keys = GetTransitioningKeySetRef(
		    context, con, binder,
		    old_state_mask & (1ULL << null_leaf_idx) ? GetLeafScan(leaves[null_leaf_idx]) : current_null_side_get,
		    key_pos, null_leaf_idx, view_name, (old_state_mask & (1ULL << null_leaf_idx)) != 0, transition_cte_indexes,
		    transition_ctes);
		auto &other_bcr = other_key_expr->Cast<BoundColumnRefExpression>();
		auto left_expr = make_uniq<BoundColumnRefExpression>(other_bcr.GetReturnType(), other_bcr.Binding());
		auto right_expr =
		    make_uniq<BoundColumnRefExpression>(other_bcr.GetReturnType(), transitioning_keys->GetColumnBindings()[0]);
		auto anti_condition = BoundComparisonExpression::Create(ExpressionType::COMPARE_EQUAL, std::move(left_expr),
		                                                        std::move(right_expr));
		auto &other_subtree = j->children[other_child];
		if (portable_anti_guard) {
			auto output_count = other_subtree->GetColumnBindings().size();
			auto mark_join = LogicalComparisonJoin::CreateJoin(context, JoinType::MARK, JoinRefType::REGULAR,
			                                                   std::move(other_subtree), std::move(transitioning_keys),
			                                                   std::move(anti_condition));
			auto &mark = mark_join->Cast<LogicalComparisonJoin>();
			mark.mark_index = binder.GenerateTableIndex();
			mark.convert_mark_to_semi = false;
			mark_join->ResolveOperatorTypes();

			auto mark_ref = make_uniq<BoundColumnRefExpression>(
			    LogicalType::BOOLEAN, ColumnBinding(TableIndex(mark.mark_index), ProjectionIndex(0)));
			auto keep_unmatched =
			    BoundComparisonExpression::Create(ExpressionType::COMPARE_DISTINCT_FROM, std::move(mark_ref),
			                                      make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
			auto filter = make_uniq<LogicalFilter>(std::move(keep_unmatched));
			for (idx_t output_idx = 0; output_idx < output_count; output_idx++) {
				filter->projection_map.push_back(ProjectionIndex(output_idx));
			}
			filter->children.push_back(std::move(mark_join));
			filter->ResolveOperatorTypes();
			other_subtree = std::move(filter);
			OPENIVM_DEBUG_PRINT("[DeltaJoin] Rendered transition-key exclusion as portable MARK filter\n");
		} else {
			auto anti_join = LogicalComparisonJoin::CreateJoin(context, JoinType::ANTI, JoinRefType::REGULAR,
			                                                   std::move(other_subtree), std::move(transitioning_keys),
			                                                   std::move(anti_condition));
			anti_join->ResolveOperatorTypes();
			other_subtree = std::move(anti_join);
		}
		OPENIVM_DEBUG_PRINT("[DeltaJoin] Guarded kept outer join: excluded rows whose key "
		                    "match-count transitions across zero via leaf %zu's delta\n",
		                    null_leaf_idx);
	}
}

static vector<LogicalOperator *> LeafPathAncestors(LogicalOperator &root, const vector<size_t> &leaf_path,
                                                   const char *context_label) {
	vector<LogicalOperator *> ancestors;
	ancestors.reserve(leaf_path.size());
	LogicalOperator *node = &root;
	for (size_t depth = 0; depth < leaf_path.size(); depth++) {
		// Equality is the first invalid child index and is handled by this exception.
		// mull-ignore-next: cxx_ge_to_gt
		if (leaf_path[depth] >= node->children.size()) {
			throw InternalException("%s: leaf path child %llu out of bounds at depth %llu", context_label,
			                        (idx_t)leaf_path[depth], (idx_t)depth);
		}
		ancestors.push_back(node);
		node = node->children[leaf_path[depth]].get();
	}
	return ancestors;
}

static idx_t JoinChildOutputOffset(LogicalOperator &join, size_t child_side) {
	if (child_side == 0) {
		return 0;
	}
	auto *logical_join = dynamic_cast<LogicalJoin *>(&join);
	if (logical_join && !logical_join->left_projection_map.empty()) {
		return logical_join->left_projection_map.size();
	}
	return join.children[0]->GetColumnBindings().size();
}

static vector<ProjectionIndex> *ChildProjectionMap(LogicalOperator &op, size_t side) {
	if (auto *join = dynamic_cast<LogicalJoin *>(&op)) {
		return side == 0 ? &join->left_projection_map : &join->right_projection_map;
	}
	if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
		return &op.Cast<LogicalFilter>().projection_map;
	}
	return nullptr;
}

static void ShiftProjectionMap(vector<ProjectionIndex> *map, idx_t insertion, idx_t added) {
	if (!map || !added) {
		return;
	}
	for (auto &index : *map) {
		if (index >= insertion) {
			index = ProjectionIndex(index.GetIndex() + added);
		}
	}
}

// Walk from the rewritten leaf towards the root. An insertion on the left shifts
// the right child's positions in the next map, even if that map omits the new column.
ColumnBinding PropagateMultiplicity(LogicalOperator &term, const vector<size_t> &path, ColumnBinding binding,
                                    JoinLeafPath kind, idx_t original_width) {
	bool flattened = kind == JoinLeafPath::FLATTENED;
	auto label = flattened ? "DuckLakeJoin" : kind == JoinLeafPath::DELIM ? "DeltaDelimJoin" : "DeltaJoin";
	auto ancestors = LeafPathAncestors(term, path, label);
	for (size_t depth = path.size(); depth-- > 0;) {
		auto &op = *ancestors[depth];
		auto side = path[depth];
		auto join = dynamic_cast<LogicalJoin *>(&op);
		if (!flattened && !join) {
			continue;
		}
		auto &child = *op.children[side];
		auto bindings = child.GetColumnBindings();
		auto found = std::find(bindings.begin(), bindings.end(), binding);
		idx_t position = found - bindings.begin();
		if (flattened && found == bindings.end()) {
			throw InternalException("%s: multiplicity binding %s is not exposed by %s", label, binding.ToString(),
			                        child.GetName());
		}
		if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
			auto &projection = op.Cast<LogicalProjection>();
			projection.expressions.push_back(make_uniq<BoundColumnRefExpression>(LogicalType::INTEGER, binding));
			binding =
			    ColumnBinding(TableIndex(projection.table_index), ProjectionIndex(projection.expressions.size() - 1));
			continue;
		}
		auto map = ChildProjectionMap(op, side);
		if (!map && op.type != LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
			throw InternalException("DuckLakeJoin: unsupported ancestor %s in flattened path", op.GetName());
		}
		bool immediate = depth + 1 == path.size();
		if (map && !flattened) {
			// Aggregate deltas insert multiplicity between group keys and aggregate outputs.
			if (immediate && original_width != DConstants::INVALID_INDEX && bindings.size() == original_width + 1 &&
			    found != bindings.end()) {
				ShiftProjectionMap(map, position, 1);
			}
			for (auto index : *map) {
				if (index >= bindings.size()) { // mull-ignore: cxx_ge_to_gt
					throw InternalException(
					    "%s: projection map index %llu out of bounds for child %llu with %llu bindings", label,
					    (idx_t)index, (idx_t)side, (idx_t)bindings.size());
				}
			}
		}
		if (found == bindings.end()) {
			continue;
		}
		auto parent_map = depth ? ChildProjectionMap(*ancestors[depth - 1], path[depth - 1]) : nullptr;
		auto offset = JoinChildOutputOffset(op, side);
		if (!map || map->empty()) {
			// A pass-through map exposes the new binding at the child's insertion point.
			ShiftProjectionMap(parent_map, offset + position, 1);
		} else {
			auto width = map->size();
			if (kind == JoinLeafPath::DELIM && immediate && op.children.size() == 2 &&
			    IsConstantLeafSubtree(op.children[1 - side].get())) { // mull-ignore: cxx_sub_to_add
				for (idx_t i = 0; i <= position; i++) {
					if (std::find(map->begin(), map->end(), i) == map->end()) {
						map->push_back(ProjectionIndex(i));
					}
				}
			} else {
				// Compare binding identity. A numeric position may have changed meaning at a lower join.
				auto exposed = op.GetColumnBindings();
				if (std::find(exposed.begin(), exposed.end(), binding) == exposed.end()) {
					map->push_back(ProjectionIndex(position));
				}
			}
			if (join) {
				ShiftProjectionMap(parent_map, offset + width, map->size() - width);
			}
		}
		op.ResolveOperatorTypes();
	}
	return binding;
}

// Replaces `leaf` inside `term` with its delta and returns the delta's multiplicity binding.
ColumnBinding ReplaceLeafWithDelta(const DeltaOperatorInput &input, ClientContext &context, Binder &binder,
                                   unique_ptr<LogicalOperator> &term, LogicalOperator *&term_root,
                                   const JoinLeafInfo &leaf, DeltaSourceCache &source_cache, JoinLeafPath kind) {
	auto &leaf_node = GetNodeAtPath(term, leaf.path);
	D_ASSERT(kind != JoinLeafPath::FLATTENED || leaf_node->type == LogicalOperatorType::LOGICAL_GET);
	auto original_leaf_width = leaf_node->GetColumnBindings().size();
	auto delta = CompileRegularLeafDelta(input, context, binder, leaf_node, term_root, source_cache);
	leaf_node = std::move(delta.op);
	return PropagateMultiplicity(*term, leaf.path, delta.mul_binding, kind, original_leaf_width);
}

// ============================================================================
// FK-aware term pruning: detect which inclusion-exclusion terms are redundant
// ============================================================================

/// Delta status for join leaves: which have insert-only deltas, which are completely empty.
struct DeltaStatus {
	uint64_t insert_only_mask; // bit i=1: leaf i has no delete rows (insert-only or empty)
	uint64_t empty_mask;       // bit i=1: leaf i has zero pending delta rows
	uint64_t constant_mask;    // bit i=1: leaf has no mutable source table
	uint64_t tiny_mask;        // bit i=1: leaf has a tiny non-empty delta
};

static bool SourceFactMatches(const string &fact, TableCatalogEntry &table) {
	auto parts = SqlUtils::ParseQualifiedIdentifier(fact);
	return parts.size() <= 3 && StringUtil::CIEquals(parts.back(), table.name.GetIdentifierName()) &&
	       (parts.size() < 2 || StringUtil::CIEquals(parts[parts.size() - 2], table.schema.name.GetIdentifierName())) &&
	       (parts.size() < 3 || StringUtil::CIEquals(parts[0], table.ParentCatalog().GetName().GetIdentifierName()));
}

// The refresh's activity for a leaf's source table; keys are always fully qualified.
static optional_ptr<const openivm::SourceDeltaActivity> FactDeltaActivity(const openivm::CompileFacts &facts,
                                                                          TableCatalogEntry &table) {
	for (auto &activity : facts.delta_activity) {
		auto parts = SqlUtils::ParseQualifiedIdentifier(activity.first);
		if (parts.size() == 3 && SourceFactMatches(activity.first, table)) {
			return &activity.second;
		}
	}
	return nullptr;
}

static bool FactsPatchSource(const openivm::CompileFacts &facts, TableCatalogEntry &table) {
	return std::any_of(facts.left_join_patched_sources.begin(), facts.left_join_patched_sources.end(),
	                   [&](const string &source) { return SourceFactMatches(source, table); });
}

bool FactsProveSourceUnchanged(const openivm::CompileFacts &facts, TableCatalogEntry &table) {
	if (FactsPatchSource(facts, table)) {
		return true;
	}
	// Only a fully qualified key proves it: a bare name can belong to a same-named table in another schema.
	bool qualified_unchanged = false;
	for (auto &entry : facts.delta_shape) {
		if (SourceFactMatches(entry.first, table)) {
			if (!StringUtil::CIEquals(entry.second, "UNCHANGED")) {
				return false;
			}
			qualified_unchanged |= SqlUtils::ParseQualifiedIdentifier(entry.first).size() == 3;
		}
	}
	if (qualified_unchanged) {
		return true;
	}
	// Compile-only plans run later against deltas this compiler cannot see.
	auto activity = facts.compile_only ? nullptr : FactDeltaActivity(facts, table);
	return activity && activity->pending_rows == 0;
}

// Use the same value identities for both whole-feed and per-group cancellation checks.
bool NetDeltaProbeColumns(Connection &con, LogicalGet &get, vector<string> &columns) {
	auto collation = Settings::Get<DefaultCollationSetting>(*con.context);
	for (auto &id : get.GetColumnIds()) {
		if (id.IsVirtualColumn() || id.GetPrimaryIndex() >= get.names.size()) {
			return false;
		}
		auto column = SqlUtils::QuoteIdentifier(get.names[id.GetPrimaryIndex()].GetIdentifierName());
		// Values that compare equal but differ, such as case under a collation, are a change.
		auto exact = SqlUtils::ComparisonIdentitySQL(column, get.returned_types[id.GetPrimaryIndex()],
		                                             SqlDialect::DUCKDB, collation);
		columns.push_back(exact.empty() ? column : column + ", " + exact);
	}
	return true;
}

string NetDeltaProbeSQL(const vector<string> &columns, const string &pending_rows) {
	auto mul = string(openivm::MULTIPLICITY_COL);
	return "SELECT 1 FROM " + pending_rows + (columns.empty() ? "" : " GROUP BY " + StringUtil::Join(columns, ", ")) +
	       " HAVING SUM(" + mul + ") <> 0 LIMIT 1";
}

static bool DeltaNetsToNothing(ClientContext &context, Connection &con, LogicalGet &get, const string &pending_rows,
                               unordered_map<string, bool> &known) {
	vector<string> columns;
	if (!NetDeltaProbeColumns(con, get, columns)) {
		return false;
	}
	auto changes = NetDeltaProbeSQL(columns, pending_rows);
	auto entry = known.find(changes);
	if (entry == known.end()) {
		entry = known.emplace(changes, QueryFindsNoRow(context, con, changes)).first;
	}
	return entry->second;
}

/// For each leaf, detect delta status in a single query per table, or from the
/// refresh's delta activity (CompileFacts::delta_activity) when it already counted that source.
/// Returns both insert_only_mask (no deletes) and empty_mask (no rows at all).
/// Also records each catalog leaf's watermark and physical delta in probe_sources for key-domain probes.
static DeltaStatus DetectDeltaStatus(ClientContext &context, Connection &con, const string &view_name,
                                     const vector<JoinLeafInfo> &leaves, DeltaSourceCache &cache,
                                     unordered_map<string, bool> &empty_changes, vector<JoinProbeSource> &probe_sources,
                                     const openivm::CompileFacts &facts) {
	DeltaStatus status = {0, 0, 0, 0};
	// Compile-only plans run later against deltas this compiler cannot see.
	const bool compile_only = facts.compile_only;
	const bool in_program = RunsTransactionProgram(context);

	for (size_t i = 0; i < leaves.size(); i++) {
		LogicalGet *get = GetLeafScan(leaves[i]);
		// Constant leaves have no catalog backing and therefore an always-empty delta: constant relation subtrees
		// (VALUES/CHUNK/DUMMY, often wrapped in projections) and table functions (generate_series, range, ...).
		// Other scan-less leaves may contain real tables inside nested joins, so only whole constant subtrees qualify.
		// Marking the leaf empty makes the pruner drop every term where its bit is set, so only the terms that keep
		// its original scan contribute rows, matching the semantics of a non-changing input.
		if (get ? !get->GetTable() : IsConstantLeafSubtree(leaves[i].node)) {
			status.empty_mask |= (1ULL << i);
			status.insert_only_mask |= (1ULL << i);
			status.constant_mask |= (1ULL << i);
			OPENIVM_DEBUG_PRINT("[DeltaJoin] Leaf %zu (%s) has empty delta\n", i,
			                    get ? get->function.GetName().GetIdentifierName().c_str() : "constant values");
			continue;
		}
		// Compile-only programs run later against deltas this compiler cannot see.
		if (!get || compile_only) {
			continue;
		}
		auto table_ref = get->GetTable();
		if (FactsPatchSource(facts, *table_ref)) {
			status.empty_mask |= (1ULL << i);
			status.insert_only_mask |= (1ULL << i);
			OPENIVM_DEBUG_PRINT("[DeltaJoin] Leaf %zu (%s) changes are applied to the stored rows\n", i,
			                    table_ref->name.c_str());
			continue;
		}
		int64_t total_count, delete_count, base_count;
		auto activity = FactDeltaActivity(facts, *table_ref);
		auto storage_rows = SqlUtils::StorageRowCount(*table_ref);
		if (activity && storage_rows.IsValid()) {
			// The refresh already counted this delta at the same watermark; a native base table
			// reports its size without a statement.
			auto &watermark = cache[table_ref.get()];
			if (!watermark.watermark_loaded) {
				watermark.watermark_loaded = true;
				watermark.last_update = activity->last_update;
				watermark.delta_key = activity->delta_key;
			}
			probe_sources[i] = {get, activity->delta_table_sql, activity->last_update.ToString()};
			total_count = activity->pending_rows;
			delete_count = activity->delete_rows;
			base_count = NumericCast<int64_t>(storage_rows.GetIndex());
			OPENIVM_DEBUG_PRINT("[DeltaJoin] Leaf %zu (%s) reuses refresh delta activity: %lld rows, %lld deletes\n", i,
			                    table_ref->name.c_str(), static_cast<long long>(total_count),
			                    static_cast<long long>(delete_count));
		} else if (in_program) {
			// Only the transaction itself can count this delta, and the refresh did not: assume it changed.
			continue;
		} else {
			// Get last_update timestamp for this view+table pair
			auto &watermark = LoadDeltaWatermark(con, view_name, *table_ref, cache);
			if (!watermark.watermark_error.empty() || watermark.last_update.IsNull()) {
				continue;
			}
			string last_update = watermark.last_update.ToString();
			auto delta_table_sql = RefreshMetadata(con).ResolveDeltaQualifiedName(
			    view_name, watermark.delta_key, table_ref->ParentCatalog().GetName().GetIdentifierName(),
			    table_ref->schema.name.GetIdentifierName());
			probe_sources[i] = {get, delta_table_sql, last_update};

			// Single query: get pending delta count, delete count, and current base
			// cardinality. The base count lets us define "tiny" as <= max(8 rows,
			// 5% of the source table), avoiding both a hard-coded absolute-only
			// threshold and silly behavior on very small tables.
			auto pending = delta_table_sql + " WHERE " + SqlUtils::DeltaSinceWatermarkSQL(last_update);
			auto result = con.Query(
			    "SELECT (SELECT COUNT(*) FROM " + pending + "), (SELECT COUNT(*) FROM " + pending + " AND " +
			    string(openivm::MULTIPLICITY_COL) + " < 0), (SELECT COUNT(*) FROM " +
			    SqlUtils::FullName(table_ref->ParentCatalog().GetName(), table_ref->schema.name, table_ref->name) +
			    ")");
			if (result->HasError()) {
				continue;
			}
			total_count = result->Collection().GetValue(0, 0).GetValue<int64_t>();
			delete_count = result->Collection().GetValue(1, 0).GetValue<int64_t>();
			base_count = result->Collection().GetValue(2, 0).GetValue<int64_t>();
		}

		if (total_count == 0) {
			status.empty_mask |= (1ULL << i);
			status.insert_only_mask |= (1ULL << i); // empty is trivially insert-only
			OPENIVM_DEBUG_PRINT("[DeltaJoin] Leaf %zu (%s) has empty delta\n", i, table_ref.get()->name.c_str());
		} else {
			// This threshold only decides whether to attempt a semantics-preserving key-domain probe.
			// mull-ignore-next
			int64_t tiny_limit = std::max<int64_t>(8, (base_count + 19) / 20);
			// The inclusive boundary is a performance choice, not a correctness boundary.
			// mull-ignore-next: cxx_boundary
			if (total_count <= tiny_limit) {
				status.tiny_mask |= (1ULL << i);
			}
			if (delete_count == 0) {
				status.insert_only_mask |= (1ULL << i);
				OPENIVM_DEBUG_PRINT("[DeltaJoin] Leaf %zu (%s) has insert-only delta\n", i,
				                    table_ref.get()->name.c_str());
			} else if (facts.left_join_scope_keys_only &&
			           DeltaNetsToNothing(context, con, *get,
			                              probe_sources[i].delta_table_sql + " WHERE " +
			                                  SqlUtils::DeltaSinceWatermarkSQL(probe_sources[i].last_update),
			                              empty_changes)) {
				// Every pending change cancels on the columns this scan reads: the leaf did not change. A
				// scope-key delta would still match it against every current row.
				status.empty_mask |= (1ULL << i);
				status.insert_only_mask |= (1ULL << i);
				OPENIVM_DEBUG_PRINT("[DeltaJoin] Leaf %zu (%s) has a delta that nets to nothing\n", i,
				                    table_ref.get()->name.c_str());
			}
		}
	}
	return status;
}

/// Build a set of FK relationships between join leaves.
/// Returns pairs (fk_leaf_idx, pk_leaf_idx) where leaf fk_leaf_idx has a FK referencing leaf pk_leaf_idx,
/// AND the join condition between them uses the FK/PK columns.
struct FKRelation {
	size_t fk_leaf; // leaf index of the referencing (FK) table
	size_t pk_leaf; // leaf index of the referenced (PK) table
};

static void InsertLeafAlias(unordered_map<string, size_t> &table_to_leaf, const string &alias, size_t leaf) {
	auto key = StringUtil::Lower(alias);
	auto it = table_to_leaf.find(key);
	if (it != table_to_leaf.end() && it->second != leaf) {
		it->second = size_t(-1);
		return;
	}
	table_to_leaf[key] = leaf;
}

static unordered_map<string, size_t> BuildTableToLeafMap(const vector<JoinLeafInfo> &leaves) {
	unordered_map<string, size_t> table_to_leaf;
	// Skipping this scan can only disable FK pruning; the full inclusion-exclusion plan remains correct.
	// mull-ignore-next: cxx_lt_to_ge
	for (size_t i = 0; i < leaves.size(); i++) {
		LogicalGet *get = GetLeafScan(leaves[i]);
		if (!get || get->GetTable().get() == nullptr) {
			continue;
		}
		auto &table = *get->GetTable();
		InsertLeafAlias(table_to_leaf, SqlUtils::FullName(table.catalog.GetName(), table.schema.name, table.name), i);
		InsertLeafAlias(table_to_leaf,
		                SqlUtils::QuoteIdentifier(table.schema.name) + "." + SqlUtils::QuoteIdentifier(table.name), i);
		InsertLeafAlias(table_to_leaf, SqlUtils::QuoteIdentifier(table.name), i);
	}
	return table_to_leaf;
}

static bool TryFindLeaf(const unordered_map<string, size_t> &table_to_leaf, const string &table_name, size_t &leaf) {
	auto parts = SqlUtils::ParseQualifiedIdentifier(table_name);
	for (auto &part : parts) {
		part = SqlUtils::QuoteIdentifier(part);
	}
	auto it = table_to_leaf.find(StringUtil::Lower(StringUtil::Join(parts, ".")));
	// size_t(-1) marks an ambiguous alias.
	if (it == table_to_leaf.end() || it->second == size_t(-1)) {
		return false;
	}
	leaf = it->second;
	return true;
}

static bool HasJoinEquality(const vector<vector<DeltaJoinKeyProbe>> &key_probes, size_t child_leaf,
                            const string &child_column, size_t parent_leaf, const string &parent_column) {
	// Equality is out of range and deliberately returns the conservative no-pruning answer.
	if (child_leaf >= key_probes.size()) { // mull-ignore: cxx_ge_to_gt
		return false;
	}
	auto &probes = key_probes[child_leaf];
	return std::any_of(probes.begin(), probes.end(), [&](const DeltaJoinKeyProbe &probe) {
		return probe.other_leaf == parent_leaf && StringUtil::CIEquals(probe.delta_column, child_column) &&
		       StringUtil::CIEquals(probe.other_column, parent_column);
	});
}

// Whether every FK column equals its referenced column in an INNER-join key. A missing match only disables pruning;
// inclusion-exclusion remains complete.
static bool AllFKColumnsJoined(const vector<vector<DeltaJoinKeyProbe>> &key_probes, size_t fk_leaf,
                               const vector<string> &fk_columns, size_t pk_leaf, const vector<string> &pk_columns) {
	// mull-ignore-next: cxx_lt_to_ge
	for (idx_t col_idx = 0; col_idx < fk_columns.size(); col_idx++) {
		if (!HasJoinEquality(key_probes, fk_leaf, fk_columns[col_idx], pk_leaf, pk_columns[col_idx])) {
			return false;
		}
	}
	return true;
}

static vector<FKRelation> DetectFKRelations(const vector<JoinLeafInfo> &leaves,
                                            const vector<vector<DeltaJoinKeyProbe>> &key_probes) {
	vector<FKRelation> relations;

	// Build map: table_name -> leaf index (for matching FK targets to leaves)
	auto table_to_leaf = BuildTableToLeafMap(leaves);

	// For each leaf, check its constraints for FK references to other leaves
	for (size_t i = 0; i < leaves.size(); i++) {
		LogicalGet *get = GetLeafScan(leaves[i]);
		if (!get || !get->GetTable()) {
			continue;
		}
		auto table_ref = get->GetTable();
		for (auto &constraint : table_ref->GetConstraints()) {
			if (constraint->type != ConstraintType::FOREIGN_KEY) {
				continue;
			}
			auto &fk = constraint->Cast<ForeignKeyConstraint>();
			// FK_TYPE_FOREIGN_KEY_TABLE means this table is the referencing side
			if (fk.info.type != ForeignKeyType::FK_TYPE_FOREIGN_KEY_TABLE) {
				continue;
			}
			// Check if the referenced table is also a leaf in this join
			size_t pk_leaf;
			if (!TryFindLeaf(table_to_leaf,
			                 SqlUtils::FullName(table_ref->catalog.GetName(), fk.info.schema, fk.info.table),
			                 pk_leaf)) {
				continue;
			}
			// Malformed catalog metadata disables FK pruning; it must not affect correctness.
			if (fk.fk_columns.size() != fk.pk_columns.size()) { // mull-ignore: cxx_ne_to_eq
				continue;
			}
			if (!AllFKColumnsJoined(key_probes, i, IdentifiersToStrings(fk.fk_columns), pk_leaf,
			                        IdentifiersToStrings(fk.pk_columns))) {
				continue;
			}
			relations.push_back({i, pk_leaf});
			OPENIVM_DEBUG_PRINT("[DeltaJoin] FK relation: leaf %zu (%s) -> leaf %zu (%s)\n", i,
			                    table_ref.get()->name.c_str(), pk_leaf, fk.info.table.c_str());
		}
	}
	return relations;
}

static vector<FKRelation> DetectCompileFactsFKRelations(const openivm::CompileFacts &facts,
                                                        const vector<JoinLeafInfo> &leaves,
                                                        const vector<vector<DeltaJoinKeyProbe>> &key_probes) {
	vector<FKRelation> relations;
	auto table_to_leaf = BuildTableToLeafMap(leaves);
	for (auto &fact_fk : facts.fk_relations) {
		size_t child_leaf;
		size_t parent_leaf;
		if (!TryFindLeaf(table_to_leaf, fact_fk.child_table, child_leaf) ||
		    !TryFindLeaf(table_to_leaf, fact_fk.parent_table, parent_leaf) || child_leaf == parent_leaf) {
			continue;
		}
		if (!AllFKColumnsJoined(key_probes, child_leaf, fact_fk.child_columns, parent_leaf, fact_fk.parent_columns)) {
			OPENIVM_DEBUG_PRINT("[DeltaJoin] Ignoring compile FK %s -> %s; join keys do not match\n",
			                    fact_fk.child_table.c_str(), fact_fk.parent_table.c_str());
			continue;
		}
		relations.push_back({child_leaf, parent_leaf});
		OPENIVM_DEBUG_PRINT("[DeltaJoin] Compile FK relation: leaf %zu (%s) -> leaf %zu (%s)\n", child_leaf,
		                    fact_fk.child_table.c_str(), parent_leaf, fact_fk.parent_table.c_str());
	}
	return relations;
}

/// Compute a bitmask of PK leaves whose delta terms can be skipped entirely.
///
/// For FK relation (fk_leaf -> pk_leaf): when pk_leaf's delta is insert-only, ALL terms
/// that have pk_leaf's bit set produce zero net contribution. This is because the terms
/// with the PK bit cancel algebraically via XOR:
///
///   Term {PK}:        R_current ⋈ ΔS⁺ = (R_old + ΔR) ⋈ ΔS⁺ = R_old⋈ΔS⁺ + ΔR⋈ΔS⁺
///   Term {FK,PK}:     ΔR ⋈ ΔS⁺ with XOR sign (= -1)         = -ΔR⋈ΔS⁺
///   Net:              R_old ⋈ ΔS⁺ = ∅  (FK integrity: no old FK row references new PKs)
///
/// Works regardless of whether ΔR is empty or not — the ΔR⋈ΔS⁺ parts cancel exactly.
///
/// A skipped set K is exact only if every nonempty T ⊆ K has a parent with an FK child outside T (whose old rows
/// cannot match the parent's new keys). A closed T, e.g. reciprocal FKs a <-> b where Δa ⋈ Δb survives only in the
/// term with both, keeps one leaf's terms.
static uint64_t ComputeSkipBits(const vector<FKRelation> &fk_relations, uint64_t insert_only_mask) {
	uint64_t skip_bits = 0;
	for (auto &fk : fk_relations) {
		if (insert_only_mask & (1ULL << fk.pk_leaf)) {
			skip_bits |= (1ULL << fk.pk_leaf);
		}
	}
	while (skip_bits) {
		uint64_t closed = skip_bits; // largest subset whose parents keep all their FK children inside it
		bool shrunk = true;
		while (shrunk) {
			shrunk = false;
			for (auto &fk : fk_relations) {
				if ((closed & (1ULL << fk.pk_leaf)) && !(closed & (1ULL << fk.fk_leaf))) {
					closed &= ~(1ULL << fk.pk_leaf);
					shrunk = true;
				}
			}
		}
		if (!closed) {
			break;
		}
		uint64_t keep = closed; // the highest closed leaf keeps its terms
		while (keep & (keep - 1)) {
			keep &= keep - 1;
		}
		OPENIVM_DEBUG_PRINT("[DeltaJoin] FK cycle: keeping delta terms of leaf mask %llu\n",
		                    static_cast<unsigned long long>(keep));
		skip_bits &= ~keep;
	}
	return skip_bits;
}

string FactDeltaShape(const openivm::CompileFacts &facts, TableCatalogEntry &table) {
	// Several keys can name one table (bare, schema- or fully-qualified). Independent of map order, the least
	// optimistic shape wins: UNCHANGED < INSERT_ONLY < anything else (a change of unknown or mixed kind); equally
	// ranked shapes tie-break by name so the result never depends on hash order.
	auto rank = [](const string &shape) {
		return StringUtil::CIEquals(shape, "UNCHANGED") ? 1 : StringUtil::CIEquals(shape, "INSERT_ONLY") ? 2 : 3;
	};
	// An empty shape is unknown (rank 3) too, so a separate flag marks the first match.
	string result;
	bool found = false;
	for (auto &entry : facts.delta_shape) {
		if (SourceFactMatches(entry.first, table) && (!found || rank(entry.second) > rank(result) ||
		                                              (rank(entry.second) == rank(result) && entry.second > result))) {
			result = entry.second;
			found = true;
		}
	}
	return result;
}

// Whether an insert-only table makes the leaf insert-only: true through scans, projections and filters, not through a
// LIMIT/TOP_N, aggregate, DISTINCT or window, where an insert can evict rows (a new top-1 row).
static bool LeafPreservesInsertOnly(const JoinLeafInfo &leaf) {
	for (auto *node = leaf.node; node; node = node->children.empty() ? nullptr : node->children[0].get()) {
		if (node->type == LogicalOperatorType::LOGICAL_GET) {
			return true;
		}
		if ((node->type != LogicalOperatorType::LOGICAL_PROJECTION &&
		     node->type != LogicalOperatorType::LOGICAL_FILTER) ||
		    node->children.size() != 1) {
			return false;
		}
	}
	return false;
}

static uint64_t ComputeFactsInsertOnlyMask(const openivm::CompileFacts &facts, const vector<JoinLeafInfo> &leaves) {
	uint64_t mask = 0;
	for (size_t i = 0; i < leaves.size(); i++) {
		LogicalGet *get = GetLeafScan(leaves[i]);
		if (!get || get->GetTable().get() == nullptr) {
			continue;
		}
		auto shape = facts.assume_insert_only ? string() : FactDeltaShape(facts, *get->GetTable());
		if (StringUtil::CIEquals(shape, "UNCHANGED") ||
		    ((facts.assume_insert_only || StringUtil::CIEquals(shape, "INSERT_ONLY")) &&
		     LeafPreservesInsertOnly(leaves[i]))) {
			mask |= (1ULL << i);
		}
	}
	return mask;
}

// Catalog scans under `root` not declared UNCHANGED. Without any, the subtree (unchanged sources or constant relations
// such as VALUES) contributes no delta term.
static idx_t CountChangingScans(const openivm::CompileFacts &facts, LogicalOperator &root) {
	idx_t changing = 0;
	ForEachPlanOperator(root, [&](LogicalOperator &node) {
		if (node.type == LogicalOperatorType::LOGICAL_GET) {
			auto &get = node.Cast<LogicalGet>();
			if (get.GetTable() && !StringUtil::CIEquals(FactDeltaShape(facts, *get.GetTable()), "UNCHANGED")) {
				changing++;
			}
		}
	});
	return changing;
}

static bool SubtreeIsUnchanged(const openivm::CompileFacts &facts, LogicalOperator &root) {
	return CountChangingScans(facts, root) == 0;
}

static uint64_t ComputeFactsUnchangedMask(const openivm::CompileFacts &facts, const vector<JoinLeafInfo> &leaves) {
	uint64_t mask = 0;
	for (size_t i = 0; i < leaves.size(); i++) {
		if (SubtreeIsUnchanged(facts, *leaves[i].node)) {
			mask |= (1ULL << i);
		}
	}
	return mask;
}

static bool IsInnerJoin(const LogicalOperator &node, bool or_cross_product) {
	return (or_cross_product && node.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT) ||
	       (node.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
	        node.Cast<LogicalComparisonJoin>().join_type == JoinType::INNER);
}

static bool ReferencesAny(const Expression &expression, const column_binding_set_t &bindings) {
	if (expression.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
	    bindings.count(expression.Cast<BoundColumnRefExpression>().Binding())) {
		return true;
	}
	bool found = false;
	ExpressionIterator::EnumerateChildren(
	    expression, [&](const Expression &child) { found = found || ReferencesAny(child, bindings); });
	return found;
}

static column_binding_set_t BindingSet(const vector<ColumnBinding> &bindings) {
	return column_binding_set_t(bindings.begin(), bindings.end());
}

// Positions in `child` (output bindings) of the bindings in `wanted`, in `wanted` order.
static vector<ProjectionIndex> SelectBindings(const vector<ColumnBinding> &child, const vector<ColumnBinding> &wanted) {
	vector<ProjectionIndex> map;
	for (auto &binding : wanted) {
		for (idx_t i = 0; i < child.size(); i++) {
			if (child[i] == binding) {
				map.emplace_back(i);
				break;
			}
		}
	}
	return map;
}

// A positional projection map over a child whose outputs were reordered: select the same bindings by identity.
static void RemapProjectionMap(vector<ProjectionIndex> &map, const vector<ColumnBinding> &old_child,
                               const vector<ColumnBinding> &new_child) {
	vector<ColumnBinding> selected;
	if (map.empty()) {
		selected = old_child;
	} else {
		for (auto &index : map) {
			selected.push_back(old_child[index.GetIndex()]);
		}
	}
	map = SelectBindings(new_child, selected);
}

// Rotate outer(inner(A, U), B) into outer(inner(A, B), U) when only U is UNCHANGED, so
// WrapChangingInputsBesideUnchanged can share U. Inner joins are associative and A's and B's leaves keep their order,
// so every term keeps its scans. Changes nothing when a condition is not a comparison, mixes A and U on one side, or A
// and B share no condition.
static bool RotateUnchangedInputUp(const openivm::CompileFacts &facts, LogicalOperator &outer) {
	if (!IsInnerJoin(outer, false)) {
		return false;
	}
	auto &outer_join = outer.Cast<LogicalComparisonJoin>();
	for (idx_t inner_side = 0; inner_side < 2; inner_side++) {
		auto &inner = *outer.children[inner_side];
		if (!IsInnerJoin(inner, false) || SubtreeIsUnchanged(facts, *outer.children[1 - inner_side])) {
			continue;
		}
		auto &inner_join = inner.Cast<LogicalComparisonJoin>();
		for (idx_t unchanged_side = 0; unchanged_side < 2; unchanged_side++) {
			auto &unchanged = *inner.children[unchanged_side];
			auto &changing = *inner.children[1 - unchanged_side];
			if (!SubtreeIsUnchanged(facts, unchanged) || SubtreeIsUnchanged(facts, changing)) {
				continue;
			}
			auto all_comparisons = [](const vector<JoinCondition> &conditions) {
				return std::all_of(conditions.begin(), conditions.end(),
				                   [](const JoinCondition &condition) { return condition.IsComparison(); });
			};
			if (!all_comparisons(outer_join.conditions) || !all_comparisons(inner_join.conditions)) {
				return false;
			}
			auto unchanged_bindings = BindingSet(unchanged.GetColumnBindings());
			auto changing_bindings = BindingSet(changing.GetColumnBindings());
			bool joins_changing = false;
			for (auto &condition : outer_join.conditions) {
				auto &inner_expression = inner_side == 0 ? *condition.LeftReference() : *condition.RightReference();
				bool on_unchanged = ReferencesAny(inner_expression, unchanged_bindings);
				if (on_unchanged && ReferencesAny(inner_expression, changing_bindings)) {
					return false;
				}
				joins_changing = joins_changing || !on_unchanged;
			}
			if (!joins_changing) {
				return false;
			}
			auto outputs = outer.GetColumnBindings();
			// New outer join: (A JOIN B) on the left, U on the right.
			vector<JoinCondition> outer_conditions;
			for (auto &condition : inner_join.conditions) {
				if (unchanged_side == 0) {
					condition.Swap();
				}
				outer_conditions.push_back(std::move(condition));
			}
			vector<JoinCondition> inner_conditions;
			for (auto &condition : outer_join.conditions) {
				auto &inner_expression = inner_side == 0 ? *condition.LeftReference() : *condition.RightReference();
				if (!ReferencesAny(inner_expression, unchanged_bindings)) {
					inner_conditions.push_back(std::move(condition));
					continue;
				}
				if (inner_side == 0) {
					condition.Swap();
				}
				outer_conditions.push_back(std::move(condition));
			}
			auto inner_owned = std::move(outer.children[inner_side]);
			auto b_owned = std::move(outer.children[1 - inner_side]);
			auto a_owned = std::move(inner_owned->children[1 - unchanged_side]);
			auto u_owned = std::move(inner_owned->children[unchanged_side]);
			// A keeps the side the inner join had under the outer join, so the changing leaves keep their order.
			auto &new_left = inner_side == 0 ? a_owned : b_owned;
			auto &new_right = inner_side == 0 ? b_owned : a_owned;
			inner_owned->children.clear();
			inner_owned->children.push_back(std::move(new_left));
			inner_owned->children.push_back(std::move(new_right));
			inner_join.conditions = std::move(inner_conditions);
			inner_join.left_projection_map.clear();
			inner_join.right_projection_map.clear();
			inner_join.filter_pushdown.reset();
			inner_owned->ResolveOperatorTypes();
			outer.children[0] = std::move(inner_owned);
			outer.children[1] = std::move(u_owned);
			outer_join.conditions = std::move(outer_conditions);
			outer_join.filter_pushdown.reset();
			// Keep the previous outputs. An empty selection ("all columns") outputs a superset, which is safe: parents
			// rebind by identity or remap their positional maps (RotateUnchangedInputsUp, CompileJoinDelta).
			outer_join.left_projection_map = SelectBindings(outer.children[0]->GetColumnBindings(), outputs);
			outer_join.right_projection_map = SelectBindings(outer.children[1]->GetColumnBindings(), outputs);
			outer.ResolveOperatorTypes();
			OPENIVM_DEBUG_PRINT("[DeltaJoin] Rotated an unchanged join input above its changing sibling\n");
			return true;
		}
	}
	return false;
}

// Rotate unchanged inputs up the inner join tree, children first, remapping projection maps over rotated children.
// `rotate_self` false keeps this node's output order.
static bool RotateUnchangedInputsUp(const openivm::CompileFacts &facts, LogicalOperator &node, bool rotate_self) {
	if (!IsInnerJoin(node, false)) {
		return false;
	}
	auto &join = node.Cast<LogicalComparisonJoin>();
	// Rotates within one child and remaps this join's projection map onto the child's new bindings.
	auto rotate_child = [&](idx_t side) {
		auto old_child = node.children[side]->GetColumnBindings();
		if (!RotateUnchangedInputsUp(facts, *node.children[side], true)) {
			return false;
		}
		RemapProjectionMap(side == 0 ? join.left_projection_map : join.right_projection_map, old_child,
		                   node.children[side]->GetColumnBindings());
		node.ResolveOperatorTypes();
		return true;
	};
	bool rotated = false;
	for (idx_t side = 0; side < 2; side++) {
		rotated = rotate_child(side) || rotated;
	}
	while (rotate_self && RotateUnchangedInputUp(facts, node)) {
		rotated = true;
		rotate_child(0);
	}
	return rotated;
}

// The operator whose child is `target`, or nullptr.
static LogicalOperator *FindParent(LogicalOperator &root, const LogicalOperator &target) {
	for (auto &child : root.children) {
		if (child.get() == &target) {
			return &root;
		}
		if (auto *parent = FindParent(*child, target)) {
			return parent;
		}
	}
	return nullptr;
}

// d(X JOIN U) = dX JOIN U for an UNCHANGED U: wrap such a changing join X in an identity projection so the join rule
// compiles it as one leaf and joins U once instead of once per delta term of X. X gets the flat tree's terms, except
// in N-term order after a changing leaf (`nterm`, `changing_before`), whose term would need X's old state.
static bool WrapChangingInputsBesideUnchanged(const openivm::CompileFacts &facts, Binder &binder,
                                              unique_ptr<LogicalOperator> &node, LogicalOperator &region, bool nterm,
                                              idx_t changing_before) {
	if (!IsInnerJoin(*node, true)) {
		return false;
	}
	idx_t left_changing = CountChangingScans(facts, *node->children[0]);
	for (idx_t side = 0; side < 2; side++) {
		auto &changing = node->children[side];
		bool preceded = changing_before + (side == 1 ? left_changing : 0) > 0;
		// One changing scan yields one delta term either way.
		if (IsInnerJoin(*changing, true) && SubtreeIsUnchanged(facts, *node->children[1 - side]) &&
		    CountChangingScans(facts, *changing) >= 2 && !(nterm && preceded)) {
			auto original_bindings = changing->GetColumnBindings();
			changing->ResolveOperatorTypes();
			auto wrapper = LogicalProjection::CreateIdentity(binder.GenerateTableIndex(), std::move(changing));
			wrapper->ResolveOperatorTypes();
			ColumnBindingReplacer replacer;
			auto wrapper_bindings = wrapper->GetColumnBindings();
			for (idx_t i = 0; i < original_bindings.size(); i++) {
				replacer.replacement_bindings.emplace_back(original_bindings[i], wrapper_bindings[i]);
			}
			replacer.stop_operator = wrapper.get();
			changing = std::move(wrapper);
			replacer.VisitOperator(region);
			OPENIVM_DEBUG_PRINT("[DeltaJoin] Sharing an unchanged join input across the delta of its sibling\n");
			return true;
		}
	}
	bool wrapped = WrapChangingInputsBesideUnchanged(facts, binder, node->children[0], region, nterm, changing_before);
	return WrapChangingInputsBesideUnchanged(facts, binder, node->children[1], region, nterm,
	                                         changing_before + left_changing) ||
	       wrapped;
}

static bool RegularNtermPreservesFKPruning(ClientContext &context, const openivm::CompileFacts &facts,
                                           const vector<JoinLeafInfo> &leaves,
                                           const vector<vector<DeltaJoinKeyProbe>> &key_probes) {
	if (!SqlUtils::GetBoolSetting(context, "openivm_fk_pruning", true)) {
		return true;
	}
	auto fk_relations = DetectCompileFactsFKRelations(facts, leaves, key_probes);
	if (fk_relations.empty()) {
		return true;
	}
	auto insert_only_mask = ComputeFactsInsertOnlyMask(facts, leaves);
	auto skip_bits = ComputeSkipBits(fk_relations, insert_only_mask);
	if (skip_bits) {
		OPENIVM_DEBUG_PRINT("[DeltaJoin] Keeping inclusion-exclusion because FK pruning removes masks %lu\n",
		                    (unsigned long)skip_bits);
	}
	// Both strategies are algebraically equivalent; this condition only avoids the more expensive expansion.
	return skip_bits == 0; // mull-ignore: cxx_eq_to_ne
}

// ============================================================================
// BuildInclusionExclusionTerms: create 2^N - 1 delta terms
// ============================================================================
static vector<unique_ptr<LogicalOperator>> BuildInclusionExclusionTerms(
    DeltaOperatorInput input, ClientContext &context, Binder &binder, const vector<JoinLeafInfo> &leaves,
    bool has_left_join, const vector<ColumnBinding> &existing_multiplicity_bindings,
    vector<TransitioningKeyCTEDefinition> &transition_ctes, const vector<vector<DeltaJoinKeyProbe>> &key_probes,
    DeltaSourceCache &source_cache, const DeltaStatus &delta_status, const vector<JoinProbeSource> &leaf_refs,
    bool &has_negative_term) {
	size_t N = leaves.size();
	vector<unique_ptr<LogicalOperator>> terms;

	// delta_status and leaf_refs come from the caller's DetectDeltaStatus, for FK pruning and empty-delta skipping.
	auto compile_facts = openivm::CompileFactsContextSlot::Get(context);
	uint64_t total_terms = (1ULL << N) - 1;
	bool compile_only = compile_facts.compile_only;
	// Compile-only output depends only on the view and the caller's facts (#242): constant leaves and declared
	// UNCHANGED sources are known empty.
	uint64_t known_empty_mask = compile_only
	                                ? delta_status.constant_mask | ComputeFactsUnchangedMask(compile_facts, leaves)
	                                : delta_status.empty_mask;
	uint64_t non_empty_mask = total_terms & ~known_empty_mask; // known_empty_mask covers constant leaves
	idx_t non_empty_leaf_count = std::bitset<64>(non_empty_mask).count();

	// FK-aware pruning: detect insert-only PK leaves whose delta terms cancel algebraically.
	bool fk_pruning_enabled = SqlUtils::GetBoolSetting(context, "openivm_fk_pruning", true);
	uint64_t skip_bits = 0;
	// FK pruning pays for catalog constraint inspection. When every leaf changed
	// in a small 2/3-way join, the remaining inclusion-exclusion space is tiny and
	// the flag benchmark shows the inspection cost can dominate. Keep it for the
	// main win case: one-sided PK/dimension changes, OR when an explicit FK is
	// supplied by the compiler caller.
	bool has_compile_fk_facts = compile_only && !compile_facts.fk_relations.empty();
	// The one-leaf cutoff avoids catalog work; FK pruning remains semantically valid on either side of it.
	bool fk_pruning_worthwhile = has_compile_fk_facts || non_empty_leaf_count == 1; // mull-ignore: cxx_eq_to_ne
	if (fk_pruning_enabled && fk_pruning_worthwhile) {
		auto fk_relations = has_compile_fk_facts ? DetectCompileFactsFKRelations(compile_facts, leaves, key_probes)
		                                         : DetectFKRelations(leaves, key_probes);
		if (!fk_relations.empty()) {
			uint64_t insert_only_mask = compile_only ? ComputeFactsInsertOnlyMask(compile_facts, leaves)
			                                         : delta_status.insert_only_mask & delta_status.empty_mask;
			if (!compile_only) {
				// A nonempty insert-only delta keeps a leaf insert-only only through row-preserving operators.
				for (size_t i = 0; i < N; i++) {
					if ((delta_status.insert_only_mask & (1ULL << i)) && LeafPreservesInsertOnly(leaves[i])) {
						insert_only_mask |= (1ULL << i);
					}
				}
			}
			skip_bits = ComputeSkipBits(fk_relations, insert_only_mask);
		}
	}

	// Empty-delta skipping: skip terms where any table in the mask has zero delta rows.
	// A join with an empty input always produces zero rows.
	bool skip_empty_enabled = SqlUtils::GetBoolSetting(context, "openivm_skip_empty_deltas", true);
	// The same known-empty inventory drives term pruning and the kept-outer-join guards below.
	uint64_t empty_mask = skip_empty_enabled ? known_empty_mask : 0;

	// Key-domain pruning can erase the last remaining term when exactly one input
	// changed and its delta keys cannot match the unchanged side. That is the
	// important performance case covered by mv_inner_join. When multiple leaves
	// changed in a small join with many pending delta rows, these probes are extra
	// EXISTS joins on top of work we will still have to do, and the flag benchmark
	// shows that overhead can dominate. Keep probing for single-source changes and
	// for tiny multi-source changes where the probe is cheap.
	bool all_non_empty_deltas_are_tiny = non_empty_mask && ((non_empty_mask & ~delta_status.tiny_mask) == 0);
	// The probe reads the pending deltas, so compile-only programs skip it (#242, #252).
	bool key_domain_probe_enabled =
	    !compile_only && skip_empty_enabled && !has_left_join &&
	    (non_empty_leaf_count == 1 || all_non_empty_deltas_are_tiny); // mull-ignore: cxx_eq_to_ne
	const bool probe_in_program = RunsTransactionProgram(context);
	unique_ptr<Connection> key_probe_con;
	unique_ptr<ScopedDefaultCollation> probe_collation;
	uint64_t raw_delta_key_mask = 0;
	if (key_domain_probe_enabled) {
		// Non-linear inputs can emit keys outside their source delta, as when a LIMIT refills.
		for (size_t i = 0; i < N; i++) {
			if (!key_probes[i].empty() && LeafPreservesInsertOnly(leaves[i])) {
				raw_delta_key_mask |= 1ULL << i;
			}
		}
		if (raw_delta_key_mask && !probe_in_program) {
			key_probe_con = make_uniq<Connection>(HelperConnection(context));
			// Probe committed watermarks in the metadata schema the compiler selected.
			RefreshMetadata::UseSameLocation(*input.context.metadata_con.context, *key_probe_con);
			probe_collation = make_uniq<ScopedDefaultCollation>(*key_probe_con->context,
			                                                    Value(Settings::Get<DefaultCollationSetting>(context)));
			// Key expressions can cast through TIMESTAMPTZ; probe them in the TimeZone the program plans under.
			SqlUtils::CopyTimeZone(context, *key_probe_con->context);
		}
	}

	TransitionKeyCTEIndexes transition_cte_indexes;
	OPENIVM_DEBUG_PRINT("[DeltaJoin] Building inclusion-exclusion terms (%lu total, skip_bits=%lu, empty_mask=%lu, "
	                    "known_empty_mask=%lu)\n",
	                    (unsigned long)total_terms, (unsigned long)skip_bits, (unsigned long)empty_mask,
	                    (unsigned long)known_empty_mask);
	for (uint64_t mask = 1; mask < (1ULL << N); mask++) {
		// FK pruning: skip any term whose mask overlaps with insert-only PK leaves.
		// All such terms cancel algebraically via XOR (see ComputeSkipBits).
		if (skip_bits && (mask & skip_bits)) {
			OPENIVM_DEBUG_PRINT("[DeltaJoin] Pruned term mask=%lu (FK insert-only PK)\n", (unsigned long)mask);
			continue;
		}
		// Empty-delta skipping: if any table in the mask has zero delta rows,
		// the join term produces zero rows (join with empty input = empty).
		if (empty_mask && (mask & empty_mask)) {
			OPENIVM_DEBUG_PRINT("[DeltaJoin] Skipped term mask=%lu (empty delta)\n", (unsigned long)mask);
			continue;
		}
		bool key_domain_empty = false;
		if (raw_delta_key_mask) {
			// The <= mutant indexes one past key_probes and leaf_refs.
			// mull-ignore-next: cxx_lt_to_le
			for (size_t i = 0; i < N && !key_domain_empty; i++) {
				if (!(mask & raw_delta_key_mask & (1ULL << i)) || leaf_refs[i].last_update.empty()) {
					continue;
				}
				for (auto &probe : key_probes[i]) {
					if (leaf_refs[probe.other_leaf].last_update.empty()) {
						continue;
					}
					bool other_is_delta = mask & (1ULL << probe.other_leaf);
					// A probe always references a different leaf, so > and >= are equivalent here.
					// Reversing the orientation only repeats or omits the same symmetric emptiness probe.
					if (other_is_delta && (!(raw_delta_key_mask & (1ULL << probe.other_leaf)) ||
					                       i > probe.other_leaf)) { // mull-ignore: cxx_gt_to_ge,cxx_gt_to_le
						continue;
					}
					if (!DeltaKeyHasMatch(context, key_probe_con.get(), leaf_refs[i], probe.delta_column,
					                      leaf_refs[probe.other_leaf], probe.other_column, other_is_delta)) {
						key_domain_empty = true;
						break;
					}
				}
			}
		}
		if (key_domain_empty) {
			OPENIVM_DEBUG_PRINT("[DeltaJoin] Skipped term mask=%lu (delta key-domain empty)\n", (unsigned long)mask);
			continue;
		}
		auto renumbered = renumber_and_rebind_subtree(input.plan->Copy(context), binder);
		auto term = std::move(renumbered.op);
		LogicalOperator *term_root = term.get();
		vector<ColumnBinding> mul_bindings;

		// LEFT JOIN delta rule (per-LJ): demote each LJ to INNER iff its right
		// subtree contains a delta-marked leaf in this mask.
		//
		// Why per-LJ rather than whole-term: in a chain like (base LJ d1) LJ d2
		// with mask {Δd2}, demoting *all* LJs collapses (base LJ d1) into
		// (base IJ d1), which drops base rows unmatched in d1 — the very rows
		// whose existing NULL-padded MV entries need to be replaced when Δd2
		// brings in a match. Per-LJ demote keeps the inner LJ intact so those
		// keys still flow through and reach delta_mv (and the partial-recompute
		// DELETE+re-INSERT in the upsert layer fixes them up correctly).
		//
		// This subsumes both original cases (right-only delta, both-sides delta)
		// without over-demoting in chained-LJ shapes.
		if (has_left_join) {
			DemoteOuterJoinsForMask(term.get(), leaves, mask, input.context.model.type);
		}

		// Replace delta leaves
		// The <= mutant indexes one past leaves and the copied join tree.
		// mull-ignore-next: cxx_lt_to_le
		for (size_t i = 0; i < N; i++) {
			if (mask & (1ULL << i)) {
				mul_bindings.push_back(
				    ReplaceLeafWithDelta(input, context, binder, term, term_root, leaves[i], source_cache));
			}
		}

		// Guard kept (un-demoted) outer joins AFTER delta leaves are replaced: the mask-driven side
		// (e.g. Δ(P1) via CompileCopiedSubtree) must already be its final compiled form before we wrap
		// it in an anti-join -- doing this earlier corrupts the leaf-replacement step above, which would
		// otherwise try to compute a delta of our anti-join wrapper instead of the original subtree.
		if (has_left_join) {
			uint64_t leaf_has_delta_mask = (~known_empty_mask) & total_terms;
			if (leaf_has_delta_mask) {
				bool portable_anti_guard = compile_facts.target_dialect != SqlDialect::DUCKDB;
				uint64_t known_insert_only_mask = 0;
				if (!compile_only) {
					for (size_t i = 0; i < N; i++) {
						if ((delta_status.insert_only_mask & (1ULL << i)) && LeafPreservesInsertOnly(leaves[i])) {
							known_insert_only_mask |= (1ULL << i);
						}
					}
				}
				KeptOuterJoinExactGuardContext exact_guard {
				    input, input.plan.get(), term, term_root, mul_bindings, source_cache, known_insert_only_mask};
				const KeptOuterJoinExactGuardContext *exact_guard_ptr =
				    input.context.model.type == RefreshType::SIMPLE_PROJECTION ? &exact_guard : nullptr;
				vector<size_t> path;
				GuardKeptOuterJoinsForMask(context, input.context.metadata_con, binder, term.get(), leaves,
				                           leaf_has_delta_mask, 0, input.context.view, portable_anti_guard,
				                           transition_cte_indexes, transition_ctes, path, exact_guard_ptr);
			}
		}

		has_negative_term |= mul_bindings.size() % 2 == 0;
		terms.push_back(FinalizeJoinTerm(binder, std::move(term),
		                                 RenumberBindings(existing_multiplicity_bindings, renumbered.idx_map),
		                                 mul_bindings, input.mul_type, true));
	}
	// Every mask not pruned above builds exactly one term.
	// This condition only suppresses an empty debug message; it cannot affect generated terms.
	// mull-ignore-next
	if (terms.size() < total_terms) {
		OPENIVM_DEBUG_PRINT("[DeltaJoin] FK pruning: %lu/%lu terms pruned, %lu remaining\n",
		                    (unsigned long)(total_terms - terms.size()), (unsigned long)total_terms,
		                    (unsigned long)terms.size());
	}
	return terms;
}

static bool SupportsRegularNtermLeaf(const JoinLeafInfo &leaf) {
	if (leaf.get) {
		// Join leaves created from catalog scans always own a table function; a null pointer is invalid planner state.
		return leaf.get->GetTable().get() != nullptr; // mull-ignore: cxx_ne_to_eq
	}
	// A projection exposes one table index for all of its outputs.
	return leaf.node->type == LogicalOperatorType::LOGICAL_PROJECTION && !leaf.node->expressions.empty();
}

DeltaPlanFragment CreateRegularOldNode(Binder &binder, unique_ptr<LogicalOperator> current_node,
                                       DeltaPlanFragment delta, const LogicalType &mul_type) {
	// Supported leaves (scans and projections) expose a single table index.
	auto current_bindings = current_node->GetColumnBindings();
	if (current_bindings.empty()) {
		throw InternalException("DeltaJoin: regular old-state subtree has no output bindings");
	}
	auto output_table_index = current_bindings[0].table_index;
	auto current_projection = LogicalProjection::CreateIdentity(binder.GenerateTableIndex(), std::move(current_node));
	current_projection->expressions.push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(1)));
	current_projection->ResolveOperatorTypes();

	// The delta's last output is its multiplicity; negate it.
	auto delta_projection = LogicalProjection::CreateIdentity(binder.GenerateTableIndex(), std::move(delta.op));
	D_ASSERT(delta_projection->expressions.size() == current_bindings.size() + 1);
	delta_projection->expressions.back() =
	    BindBinaryOperator(binder, "*", make_uniq<BoundConstantExpression>(Value::INTEGER(-1)),
	                       make_uniq<BoundColumnRefExpression>(mul_type, delta.mul_binding));
	delta_projection->ResolveOperatorTypes();

	auto old_types = current_projection->types;
	auto old_node = make_uniq<LogicalSetOperation>(output_table_index, old_types.size(), std::move(current_projection),
	                                               std::move(delta_projection), LogicalOperatorType::LOGICAL_UNION,
	                                               true /* setop_all */);
	old_node->types = std::move(old_types);
	old_node->ResolveOperatorTypes();
	return {std::move(old_node),
	        ColumnBinding(TableIndex(output_table_index), ProjectionIndex(current_bindings.size()))};
}

DeltaPlanFragment CompileRegularLeafDelta(const DeltaOperatorInput &input, ClientContext &context, Binder &binder,
                                          unique_ptr<LogicalOperator> &leaf_node, LogicalOperator *&term_root,
                                          DeltaSourceCache &source_cache) {
	// leaf_node must be the term's own renumbered copy, never JoinLeafInfo::get/node from the original plan: those
	// carry pre-renumbering table indexes, and the delta scan reuses the GET's table_index verbatim.
	if (leaf_node->type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = leaf_node->Cast<LogicalGet>();
		auto original_bindings = leaf_node->GetColumnBindings();
		auto delta = CreateDeltaGetNode(context, input.context.metadata_con, binder, &get, input.context.view,
		                                &source_cache, true);
		auto delta_bindings = delta.op->GetColumnBindings();
		// DuckDB 2.0 can expose projected GET bindings using their sparse physical
		// positions (for example 1,2,3 when position 0 is filter-only). Delta
		// compaction emits contiguous bindings. Rebind conditions and expressions
		// above the leaf before replacing it; join projection maps are positional and
		// are adjusted by PropagateMultiplicity.
		ReplaceJoinOutputBindings(*term_root, *leaf_node, original_bindings, delta_bindings);
		return delta;
	}
	return input.CompileCopiedSubtree(leaf_node, term_root);
}

static void AddReferencedBindings(LogicalOperator &op, column_binding_set_t &bindings) {
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *expression) {
		ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
		    **expression, [&](const BoundColumnRefExpression &ref) { bindings.insert(ref.Binding()); });
	});
}

static bool SubtreeContains(const LogicalOperator &node, const LogicalOperator &target) {
	return &node == &target ||
	       std::any_of(node.children.begin(), node.children.end(),
	                   [&](const unique_ptr<LogicalOperator> &child) { return SubtreeContains(*child, target); });
}

static bool ExposesNeeded(LogicalOperator &node, const column_binding_set_t &needed) {
	auto bindings = node.GetColumnBindings();
	return std::any_of(bindings.begin(), bindings.end(),
	                   [&](const ColumnBinding &binding) { return needed.count(binding) > 0; });
}

static void EmptyLeaves(unique_ptr<LogicalOperator> &term, const vector<JoinLeafInfo> &leaves, uint64_t mask) {
	for (size_t leaf = 0; leaf < leaves.size(); leaf++) {
		if (mask & (1ULL << leaf)) {
			auto &leaf_node = GetNodeAtPath(term, leaves[leaf].path);
			auto empty = make_uniq<LogicalFilter>(make_uniq<BoundConstantExpression>(Value::BOOLEAN(false)));
			empty->children.push_back(std::move(leaf_node));
			empty->ResolveOperatorTypes();
			leaf_node = std::move(empty);
		}
	}
}

static bool IsEmptiedLeaf(const LogicalOperator &node) {
	return node.type == LogicalOperatorType::LOGICAL_FILTER && node.expressions.size() == 1 &&
	       node.expressions[0]->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
	       node.expressions[0]->Cast<BoundConstantExpression>().GetValue() == Value::BOOLEAN(false);
}

static void TraceScopeProjection(LogicalProjection &projection, column_binding_set_t &needed, bool trim = false) {
	for (idx_t i = 0; i < projection.expressions.size(); i++) {
		if (needed.count(ColumnBinding(projection.table_index, ProjectionIndex(i)))) {
			ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
			    *projection.expressions[i], [&](const BoundColumnRefExpression &ref) { needed.insert(ref.Binding()); });
		} else if (trim) {
			// Finalized DuckLake terms expose only their keys to the consumer. Preserve
			// the union schema without binding payload columns of a removed lookup.
			projection.expressions[i] =
			    make_uniq<BoundConstantExpression>(Value(projection.expressions[i]->GetReturnType()));
		}
	}
}

// A scope-key delta only has to name the preserved rows whose output changed. With E the plan without the LEFT JOIN
// lookups that feed neither the scope key nor a kept join's condition, those rows are the changed rows of E plus the
// current rows of E that match a changed row of a dropped lookup. So an unchanged dropped lookup can be empty in
// every term (`pruned`: each preserved row still appears, with the same key), and a changed one is only probed
// with its delta (`probe`). `needed` holds the bindings read above `node`. The walk classifies the leaves of a join
// group, or with `stop` set follows a term down to the nested group to compile. False when a shape is not handled.
struct ScopeKeyWalk {
	const LogicalOperator *stop = nullptr;
	const vector<JoinLeafInfo> *leaves = nullptr;
	//! Leaves a dropped lookup must keep: every changed leaf when classifying, else the leaves one term reads a
	//! delta from.
	uint64_t changed = 0;
	bool classify = true;
	column_binding_set_t needed;
	uint64_t pruned = 0;
	uint64_t probe = 0;
	//! Leaves under the kept lookups.
	uint64_t lookups = 0;
	vector<size_t> path;

	uint64_t LeavesUnder(idx_t child) {
		path.push_back(child);
		uint64_t mask = 0;
		for (size_t leaf = 0; leaves && leaf < leaves->size(); leaf++) {
			auto &leaf_path = (*leaves)[leaf].path;
			if (leaf_path.size() >= path.size() && std::equal(path.begin(), path.end(), leaf_path.begin())) {
				mask |= 1ULL << leaf;
			}
		}
		path.pop_back();
		return mask;
	}

	bool Child(LogicalOperator &node, idx_t child) {
		path.push_back(child);
		bool handled = Walk(*node.children[child]);
		path.pop_back();
		return handled;
	}

	bool Walk(LogicalOperator &node) {
		if (&node == stop) {
			return true;
		}
		for (size_t leaf = 0; leaves && leaf < leaves->size(); leaf++) {
			if ((*leaves)[leaf].path == path) {
				return true;
			}
		}
		switch (node.type) {
		case LogicalOperatorType::LOGICAL_PROJECTION: {
			TraceScopeProjection(node.Cast<LogicalProjection>(), needed);
			return Child(node, 0);
		}
		case LogicalOperatorType::LOGICAL_FILTER:
			AddReferencedBindings(node, needed);
			return Child(node, 0);
		case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
			auto join_type = node.Cast<LogicalComparisonJoin>().join_type;
			if (join_type != JoinType::LEFT && join_type != JoinType::RIGHT && join_type != JoinType::INNER) {
				return false;
			}
			// The optimizer may have swapped a LEFT JOIN's sides.
			idx_t lookup = join_type == JoinType::RIGHT ? 0 : 1;
			if (join_type != JoinType::INNER && !ExposesNeeded(*node.children[lookup], needed)) {
				uint64_t lookup_leaves = LeavesUnder(lookup);
				if (stop ? IsEmptiedLeaf(*node.children[lookup]) : !(lookup_leaves & changed)) {
					pruned |= lookup_leaves;
					return Child(node, 1 - lookup);
				}
				if (!stop && classify && std::bitset<64>(lookup_leaves).count() == 1) {
					probe |= lookup_leaves;
					AddReferencedBindings(node, needed);
					return Child(node, 1 - lookup);
				}
			}
			if (join_type != JoinType::INNER) {
				lookups |= LeavesUnder(lookup);
			}
			AddReferencedBindings(node, needed);
			if (stop) {
				return Child(node, SubtreeContains(*node.children[0], *stop) ? 0 : 1);
			}
			return Child(node, 0) && Child(node, 1);
		}
		default:
			return false;
		}
	}
};

static bool IsKeyEquality(const LogicalComparisonJoin &join) {
	if (join.conditions.size() != 1 || !join.conditions.front().IsComparison()) {
		return false;
	}
	auto &condition = join.conditions.front();
	return condition.GetComparisonType() == ExpressionType::COMPARE_EQUAL &&
	       condition.GetLHS().GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
	       condition.GetRHS().GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF;
}

static LogicalOperator *TraceKeyInput(LogicalOperator *input, ColumnBinding &binding,
                                      optional_ptr<unique_ptr<Expression>> computed = nullptr) {
	while (input->type == LogicalOperatorType::LOGICAL_PROJECTION) {
		auto &projection = input->Cast<LogicalProjection>();
		if (binding.table_index != projection.table_index ||
		    binding.column_index.GetIndex() >= projection.expressions.size()) {
			return nullptr;
		}
		auto &column = projection.expressions[binding.column_index.GetIndex()];
		if (column->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			binding = column->Cast<BoundColumnRefExpression>().Binding();
		} else {
			// A normalized lookup key may be computed above the fact join.
			// It must depend on just one column and be safe on unmatched inputs.
			if (!computed || *computed || column->HasSubquery() || !column->IsConsistent() || column->IsVolatile() ||
			    column->CanThrow()) {
				return nullptr;
			}
			idx_t refs = 0;
			ExpressionIterator::VisitExpression<BoundColumnRefExpression>(*column,
			                                                              [&](const BoundColumnRefExpression &ref) {
				                                                              binding = ref.Binding();
				                                                              refs++;
			                                                              });
			if (refs != 1) {
				return nullptr;
			}
			*computed = column->Copy();
		}
		input = input->children[0].get();
	}
	return input;
}

// Test membership before the fact join, e.g. A JOIN (B SEMI JOIN delta_C ON B.k = C.k).
// A direct key can also cross an outer join on its preserved side.
static bool PushKeyExistenceProbe(unique_ptr<LogicalOperator> &node, idx_t kept,
                                  optional_ptr<BoundColumnRefExpression> key = nullptr) {
	auto &join = node->Cast<LogicalComparisonJoin>();
	auto &condition = join.conditions.front();
	auto &expr = kept == 0 ? condition.LeftReference() : condition.RightReference();
	if (!key) {
		key = &expr->Cast<BoundColumnRefExpression>();
	}
	auto binding = key->Binding();
	unique_ptr<Expression> computed;
	auto *input = TraceKeyInput(node->children[kept].get(), binding,
	                            expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF ? &computed : nullptr);
	if (!input || input->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return false;
	}
	auto type = input->Cast<LogicalComparisonJoin>().join_type;
	for (idx_t i = 0; i < 2; ++i) {
		if (type != JoinType::INNER && type != (i == 0 ? JoinType::LEFT : JoinType::RIGHT)) {
			continue;
		}
		auto &side = input->children[i];
		auto bindings = side->GetColumnBindings();
		if (std::find(bindings.begin(), bindings.end(), binding) == bindings.end()) {
			continue;
		}
		if (computed) {
			expr = std::move(computed);
			ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
			    expr, [&](BoundColumnRefExpression &column, unique_ptr<Expression> &) { key = &column; });
		}
		key->BindingMutable() = binding;
		join.left_projection_map.clear();
		join.right_projection_map.clear();
		auto result = std::move(node->children[kept]);
		node->children[kept] = std::move(side);
		side = std::move(node);
		PushKeyExistenceProbe(side, kept, key);
		node = std::move(result);
		return true;
	}
	return false;
}

// A key-only term need only cover the changed keys. If all it does is test the driver
// insertions against a lookup, emit their keys directly. The scoped re-insert still
// applies the original joins. An unmatched insertion cannot add an output row, and
// even a colliding key is repaired as a whole. Never do this for a changed lookup:
// dropping its probe would select the entire preserved input.
static void KeepInsertedScopeKeys(unique_ptr<LogicalOperator> &term) {
	auto *slot = &term;
	while ((*slot)->type == LogicalOperatorType::LOGICAL_PROJECTION) {
		slot = &(*slot)->children[0];
	}
	if ((*slot)->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return;
	}
	auto &join = (*slot)->Cast<LogicalComparisonJoin>();
	if ((join.join_type != JoinType::SEMI && join.join_type != JoinType::RIGHT_SEMI) || !IsKeyEquality(join)) {
		return;
	}
	auto &kept = join.children[join.join_type == JoinType::SEMI ? 0 : 1];
	auto *source = kept.get();
	while (source->type == LogicalOperatorType::LOGICAL_PROJECTION) {
		source = source->children[0].get();
	}
	if (!IsDuckLakeScan(*source)) {
		return;
	}
	auto &info = source->Cast<LogicalGet>().function.function_info->Cast<DuckLakeFunctionInfo>();
	if (info.scan_type == DuckLakeScanType::SCAN_INSERTIONS) {
		auto inserted = std::move(kept);
		*slot = std::move(inserted);
	}
}

// Empties, inside the term's `current` leaves (nested subtrees read in their current state), every LEFT JOIN lookup
// that feeds no binding read above it. `needed` holds the bindings read above `node`.
static void EmptyUnreadLookups(unique_ptr<LogicalOperator> &node, column_binding_set_t &needed, vector<size_t> &path,
                               const vector<JoinLeafInfo> &leaves, uint64_t current, bool inside) {
	for (size_t leaf = 0; !inside && leaf < leaves.size(); leaf++) {
		if (leaves[leaf].path == path) {
			if (!(current & (1ULL << leaf))) {
				return;
			}
			inside = true;
		}
	}
	auto child = [&](idx_t index) {
		// In a finalized term the top projection selects by binding. A positional map
		// below it may be invalid after dropping a lookup, so expose the child's bindings.
		if (leaves.empty()) {
			if (auto map = ChildProjectionMap(*node, index)) {
				map->clear();
			}
		}
		path.push_back(index);
		EmptyUnreadLookups(node->children[index], needed, path, leaves, current, inside);
		path.pop_back();
	};
	switch (node->type) {
	case LogicalOperatorType::LOGICAL_PROJECTION: {
		TraceScopeProjection(node->Cast<LogicalProjection>(), needed, leaves.empty());
		child(0);
		return;
	}
	case LogicalOperatorType::LOGICAL_FILTER:
		if (!IsEmptiedLeaf(*node)) {
			AddReferencedBindings(*node, needed);
			child(0);
		}
		return;
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
		auto &join = node->Cast<LogicalComparisonJoin>();
		auto join_type = join.join_type;
		const bool outer = join_type == JoinType::LEFT || join_type == JoinType::RIGHT;
		const bool probe = leaves.empty() && (join_type == JoinType::SEMI || join_type == JoinType::RIGHT_SEMI);
		if (!outer && join_type != JoinType::INNER && !probe) {
			return;
		}
		idx_t lookup = join_type == JoinType::RIGHT ? 0 : 1;
		if (leaves.empty() && join_type == JoinType::INNER && IsKeyEquality(join)) {
			// A term feeds distinct keys. When only one side contributes to a
			// key, repeated matches on the other side cannot affect the set.
			for (idx_t kept : {0, 1}) {
				if (!ExposesNeeded(*node->children[1 - kept], needed)) {
					join.join_type = kept == 0 ? JoinType::SEMI : JoinType::RIGHT_SEMI;
					if (PushKeyExistenceProbe(node, kept)) {
						EmptyUnreadLookups(node, needed, path, leaves, current, inside);
						return;
					}
					break;
				}
			}
		}
		if (outer && !ExposesNeeded(*node->children[lookup], needed)) {
			if (leaves.empty()) {
				child(1 - lookup);
				auto preserved = std::move(node->children[1 - lookup]);
				node = std::move(preserved);
				return;
			}
			auto &lookup_node = node->children[lookup];
			if (inside && !IsEmptiedLeaf(*lookup_node)) {
				auto empty = make_uniq<LogicalFilter>(make_uniq<BoundConstantExpression>(Value::BOOLEAN(false)));
				empty->children.push_back(std::move(lookup_node));
				empty->ResolveOperatorTypes();
				lookup_node = std::move(empty);
			}
			if (IsEmptiedLeaf(*lookup_node)) {
				child(1 - lookup);
				return;
			}
		}
		AddReferencedBindings(*node, needed);
		child(0);
		child(1);
		return;
	}
	default:
		return;
	}
}

static void EmptyUnreadLookups(unique_ptr<LogicalOperator> &term, const vector<idx_t> &positions,
                               const vector<JoinLeafInfo> &leaves = {}, uint64_t current = 0) {
	column_binding_set_t needed;
	auto bindings = term->GetColumnBindings();
	for (auto position : positions) {
		needed.insert(bindings[position]);
	}
	if (leaves.empty()) {
		D_ASSERT(term->type == LogicalOperatorType::LOGICAL_PROJECTION);
		// The distinct scope keys have unit weight. The term's signed
		// multiplicity must not force its lookup columns to survive.
		term->expressions.back() = make_uniq<BoundConstantExpression>(Value::INTEGER(1));
		needed.insert(bindings.back());
	}
	vector<size_t> path;
	// With no leaf restriction the whole term is eligible, starting at its root.
	EmptyUnreadLookups(term, needed, path, leaves, current, leaves.empty());
	if (leaves.empty()) {
		KeepInsertedScopeKeys(term);
		term->ResolveOperatorTypes();
	}
}

// A lookup-only change contributes a set of driver keys. In a star of
// LEFT joins several such terms can probe the same fact column. For that
// one driver scan A, (A SEMI B) UNION (A SEMI C) = A SEMI (B UNION ALL C)
// as sets. This does not hold for a signed or multiplicity-bearing delta.
static void CombineScopeProbes(vector<unique_ptr<LogicalOperator>> &terms, const vector<JoinLeafInfo> &leaves,
                               Binder &binder, bool nested = false) {
	struct Probe {
		idx_t index;
		LogicalComparisonJoin *join;
		idx_t side;
		BoundColumnRefExpression *column;
	};
	if (terms.size() < 2) {
		return;
	}
	using Signature = std::tuple<idx_t, idx_t, idx_t>;
	std::map<Signature, vector<Probe>> groups;
	for (idx_t i = 0; i < terms.size(); i++) {
		auto *node = terms[i].get();
		while (node->type == LogicalOperatorType::LOGICAL_PROJECTION) {
			node = node->children[0].get();
		}
		if (node->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
			continue;
		}
		auto &join = node->Cast<LogicalComparisonJoin>();
		if ((join.join_type != JoinType::SEMI && join.join_type != JoinType::RIGHT_SEMI) || !IsKeyEquality(join)) {
			continue;
		}
		idx_t side = join.join_type == JoinType::SEMI ? 1 : 0;
		auto &condition = join.conditions.front();
		auto &kept = side ? condition.GetLHS() : condition.GetRHS();
		auto &lookup = side ? condition.GetRHS() : condition.GetLHS();
		auto binding = kept.Cast<BoundColumnRefExpression>().Binding();
		auto *input = TraceKeyInput(join.children[1 - side].get(), binding);
		if (!input || !IsDuckLakeScan(*input)) {
			continue;
		}
		auto &get = input->Cast<LogicalGet>();
		auto &info = get.function.function_info->Cast<DuckLakeFunctionInfo>();
		auto table = get.GetTable();
		// LogicalGet bindings already index column_ids, even if a filter
		// pruned the scan. Applying projection_ids again changes the key.
		auto scan_column = [&](ColumnBinding ref) {
			auto &ids = get.GetColumnIds();
			if (ref.table_index != get.table_index || ref.column_index >= ids.size() ||
			    ids[ref.column_index].IsVirtualColumn() || ids[ref.column_index].HasChildren()) {
				return DConstants::INVALID_INDEX;
			}
			return ids[ref.column_index].GetPrimaryIndex();
		};
		auto key = scan_column(binding);
		// All terms are copies of one join. Only its unique occurrence of
		// a current scan has identical row filters and driver expressions.
		if (!table || info.scan_type != DuckLakeScanType::SCAN_TABLE || !info.include_local_changes ||
		    key == DConstants::INVALID_INDEX || kept.GetReturnType() != lookup.GetReturnType()) {
			continue;
		}
		auto reads_driver = [&](const JoinLeafInfo &leaf) {
			auto scan = GetLeafScan(leaf);
			return scan && scan->GetTable().get() == table.get();
		};
		auto driver = std::find_if(leaves.begin(), leaves.end(), reads_driver);
		if (driver == leaves.end() || std::any_of(driver + 1, leaves.end(), reads_driver)) {
			continue;
		}
		auto output = DConstants::INVALID_INDEX;
		if (nested) {
			// A second hop in a chain also needs identical output keys. Follow
			// the projected key to the same scan, without casts or expressions.
			auto result = terms[i]->GetColumnBindings().front();
			if (TraceKeyInput(terms[i].get(), result) != node ||
			    TraceKeyInput(join.children[1 - side].get(), result) != input) {
				continue;
			}
			output = scan_column(result);
			if (output == DConstants::INVALID_INDEX) {
				continue;
			}
		}
		groups[{idx_t(driver - leaves.begin()), key, output}].push_back(
		    {i, &join, side, &lookup.Cast<BoundColumnRefExpression>()});
	}
	for (auto &entry : groups) {
		auto &group = entry.second;
		if (group.size() < 2) {
			continue;
		}
		auto &first = group.front();
		vector<unique_ptr<LogicalOperator>> keys;
		for (auto &probe : group) {
			vector<unique_ptr<Expression>> columns;
			columns.push_back(probe.column->Copy());
			auto projection = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(columns));
			projection->children.push_back(std::move(probe.join->children[probe.side]));
			projection->ResolveOperatorTypes();
			keys.push_back(std::move(projection));
			if (probe.index != first.index) {
				terms[probe.index].reset();
			}
		}
		if (!nested) {
			CombineScopeProbes(keys, leaves, binder, true);
		}
		auto &input = first.join->children[first.side];
		input = AssembleJoinUnionAll(keys, {first.column->GetReturnType()}, binder);
		first.column->BindingMutable() = input->GetColumnBindings().front();
		terms[first.index]->ResolveOperatorTypes();
	}
	terms.erase(std::remove(terms.begin(), terms.end(), nullptr), terms.end());
}

// The positions of the group's output that a scope-key delta's consumer reads, when the refresh reads only scope keys
// and nothing but projections, filters and inner or LEFT joins lies between the scope root and the group.
static bool ScopeKeyGroupPositions(const DeltaOperatorInput &input, vector<idx_t> &positions) {
	auto &scope = input.context;
	if (scope.scope_key_positions.empty()) {
		return false;
	}
	if (!scope.scope_key_root && !input.copied_subtree) {
		scope.scope_key_root = input.root;
	}
	if (scope.scope_key_root != input.root) {
		return false;
	}
	ScopeKeyWalk walk;
	walk.stop = input.plan.get();
	auto root_bindings = input.root->GetColumnBindings();
	for (auto position : scope.scope_key_positions) {
		if (position >= root_bindings.size()) {
			return false;
		}
		walk.needed.insert(root_bindings[position]);
	}
	if (!SubtreeContains(*input.root, *input.plan) || !walk.Walk(*input.root)) {
		return false;
	}
	auto group_bindings = input.plan->GetColumnBindings();
	for (idx_t i = 0; i < group_bindings.size(); i++) {
		if (walk.needed.count(group_bindings[i])) {
			positions.push_back(i);
		}
	}
	return true;
}

// Changes to a single-key lookup need only name keys on the preserved side.
// A predicate, another join or the repair key itself could also read the old
// payload. In those cases the negative half of the feed is indispensable.
string DuckLakeScopeLookupColumn(const DeltaOperatorInput &input, const vector<JoinLeafInfo> &leaves, size_t i) {
	auto &leaf = leaves[i];
	auto *scan = leaf.get;
	if (!scan || scan->table_filters.HasFilters()) {
		return "";
	}
	const LogicalOperator *parent = nullptr;
	idx_t side = 0;
	auto node = input.plan.get();
	for (auto step : leaf.path) {
		if (node->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
			parent = node;
			side = step;
		}
		node = node->children[step].get();
	}
	if (!parent) {
		return "";
	}
	auto &join = parent->Cast<LogicalComparisonJoin>();
	if (join.join_type != (side == 1 ? JoinType::LEFT : JoinType::RIGHT) || !IsKeyEquality(join)) {
		return "";
	}
	auto &lookup = *join.children[side];
	auto &condition = join.conditions.front();
	auto binding = (side ? condition.GetRHS() : condition.GetLHS()).Cast<BoundColumnRefExpression>().Binding();
	vector<idx_t> positions;
	if (TraceKeyInput(&lookup, binding) != scan || !ScopeKeyGroupPositions(input, positions)) {
		return "";
	}
	ScopeKeyWalk walk;
	walk.leaves = &leaves;
	walk.changed = 1ULL << i;
	auto bindings = input.plan->GetColumnBindings();
	for (auto pos : positions) {
		walk.needed.insert(bindings.at(pos));
	}
	if (!walk.Walk(*input.plan) || !(walk.probe & walk.changed)) {
		return "";
	}
	auto columns = scan->GetColumnBindings();
	auto it = std::find(columns.begin(), columns.end(), binding);
	string name;
	return it != columns.end() && ScanColumnName(*scan, it - columns.begin(), name) ? name : "";
}

static vector<unique_ptr<LogicalOperator>>
BuildRegularJoinTerms(DeltaOperatorInput input, ClientContext &context, Binder &binder,
                      const vector<JoinLeafInfo> &leaves, uint64_t unchanged_mask, bool has_left_join,
                      const vector<ColumnBinding> &existing_multiplicity_bindings, DeltaSourceCache &source_cache,
                      const vector<idx_t> *scope_key_positions) {
	vector<unique_ptr<LogicalOperator>> terms;
	// Base scans see post-DML state. Term i uses current state before i, delta i, and reconstructs old state after i as
	// current - delta. These disjoint telescoping terms cover every non-empty delta combination exactly once.
	OPENIVM_DEBUG_PRINT("[DeltaJoin] Building regular N-term telescoping delta (%zu leaves)\n", leaves.size());
	bool all_unchanged = unchanged_mask == ((1ULL << leaves.size()) - 1);
	size_t empty_delta_leaf = 0;
	if (all_unchanged) {
		// The <= mutant indexes one past leaves.
		// Choosing another unchanged catalog leaf as the sole empty arm is algebraically equivalent.
		// mull-ignore-next: cxx_lt_to_le,cxx_lt_to_ge
		for (size_t leaf = 0; leaf < leaves.size(); leaf++) {
			auto *get = GetLeafScan(leaves[leaf]);
			if (get && get->GetTable().get() != nullptr) { // mull-ignore: cxx_ne_to_eq
				empty_delta_leaf = leaf;
				break;
			}
		}
	}

	// Scope-key delta. `dropped` lookups feed nothing and did not change: no term reads them. `probe` lookups feed
	// nothing but changed: a term matches their delta against the current rows, and no other term reads them.
	uint64_t dropped = 0;
	uint64_t probe = 0;
	vector<idx_t> group_positions;
	// The leaves a term reading deltas from `keep` drops, and the lookups it keeps.
	auto term_leaves = [&](uint64_t keep, uint64_t &lookups) {
		ScopeKeyWalk walk;
		walk.leaves = &leaves;
		walk.changed = keep;
		walk.classify = false;
		auto group_bindings = input.plan->GetColumnBindings();
		for (auto position : group_positions) {
			walk.needed.insert(group_bindings[position]);
		}
		walk.Walk(*input.plan);
		lookups = walk.lookups;
		return walk.pruned;
	};
	bool scoped = false;
	if (scope_key_positions) {
		RelaxNullPaddedFilters(*input.plan);
		group_positions = *scope_key_positions;
		ScopeKeyWalk walk;
		walk.leaves = &leaves;
		walk.changed = ~unchanged_mask;
		auto group_bindings = input.plan->GetColumnBindings();
		for (auto position : group_positions) {
			walk.needed.insert(group_bindings[position]);
		}
		scoped = walk.Walk(*input.plan);
		if (scoped) {
			probe = walk.probe;
			dropped = walk.pruned;
		}
	}
	// A probe whose key reads no other lookup is an inner join with its delta, which the optimizer starts from. The
	// others share one pass over the current rows and the lookups their keys read.
	uint64_t shared_probe = 0;
	for (size_t leaf = 0; leaf < leaves.size(); leaf++) {
		uint64_t lookups = 0;
		if (probe & (1ULL << leaf)) {
			term_leaves(1ULL << leaf, lookups);
			shared_probe |= lookups == (1ULL << leaf) ? 0 : 1ULL << leaf;
		}
	}
	if (shared_probe) {
		uint64_t lookups = 0;
		auto unread = term_leaves(shared_probe, lookups);
		auto renumbered = renumber_and_rebind_subtree(input.plan->Copy(context), binder);
		auto term = std::move(renumbered.op);
		LogicalOperator *term_root = term.get();
		EmptyLeaves(term, leaves, unread);
		EmptyUnreadLookups(term, group_positions, leaves, ~unread & ~shared_probe);
		auto &scope = input.context;
		auto outer_scope_root = scope.scope_key_root;
		scope.scope_key_root = term_root;
		std::swap(scope.scope_key_positions, group_positions);
		auto hidden = RenumberBindings(existing_multiplicity_bindings, renumbered.idx_map);
		unique_ptr<Expression> any_hit;
		for (size_t leaf = 0; leaf < leaves.size(); leaf++) {
			if (!(shared_probe & (1ULL << leaf))) {
				continue;
			}
			auto hit = ReplaceLeafWithDelta(input, context, binder, term, term_root, leaves[leaf], source_cache);
			hidden.insert(hit);
			auto matched =
			    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN);
			matched->GetChildrenMutable().push_back(make_uniq<BoundColumnRefExpression>(input.mul_type, hit));
			any_hit = any_hit ? make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_OR,
			                                                          std::move(any_hit), std::move(matched))
			                  : unique_ptr<Expression>(std::move(matched));
		}
		scope.scope_key_root = outer_scope_root;
		std::swap(scope.scope_key_positions, group_positions);
		auto filter = make_uniq<LogicalFilter>(std::move(any_hit));
		filter->children.push_back(std::move(term));
		filter->ResolveOperatorTypes();
		auto filter_bindings = filter->GetColumnBindings();
		vector<unique_ptr<Expression>> columns;
		for (idx_t i = 0; i < filter_bindings.size(); i++) {
			if (!hidden.count(filter_bindings[i])) {
				columns.push_back(make_uniq<BoundColumnRefExpression>(filter->types[i], filter_bindings[i]));
			}
		}
		columns.push_back(make_uniq<BoundConstantExpression>(Value::INTEGER(1)));
		auto projection = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(columns));
		projection->children.push_back(std::move(filter));
		projection->ResolveOperatorTypes();
		terms.push_back(std::move(projection));
	}

	for (size_t delta_leaf = 0; delta_leaf < leaves.size(); delta_leaf++) {
		if ((dropped | shared_probe) & (1ULL << delta_leaf)) {
			continue;
		}
		const bool probe_term = (probe & (1ULL << delta_leaf)) != 0;
		uint64_t lookups = 0;
		uint64_t prunable = scoped ? term_leaves(1ULL << delta_leaf, lookups) : 0;
		if ((unchanged_mask & (1ULL << delta_leaf)) && (!all_unchanged || delta_leaf != empty_delta_leaf)) {
			OPENIVM_DEBUG_PRINT("[DeltaJoin] Skipping regular N-term leaf %zu: unchanged or source-independent\n",
			                    delta_leaf);
			continue;
		}
		auto renumbered = renumber_and_rebind_subtree(input.plan->Copy(context), binder);
		auto term = std::move(renumbered.op);
		LogicalOperator *term_root = term.get();
		// LEFT-JOIN telescoping: demote only the outer join(s) whose NULL-supplying
		// subtree contains this term's single delta leaf, mirroring the DuckLake
		// N-term path (DemoteOuterJoinsForMask). Preserved outer joins elsewhere keep
		// their NULL-padded rows; the upsert layer's key-based partial recompute
		// (BuildLeftJoinProjectionRefresh) fixes NULL<->match transition rows.
		if (has_left_join) {
			DemoteOuterJoinsForMask(term.get(), leaves, (1ULL << delta_leaf), input.context.model.type);
		}

		EmptyLeaves(term, leaves, prunable);
		if (scoped) {
			// A probe reads every other leaf in its current state; another term the leaves before its delta and
			// the unchanged ones.
			auto current = probe_term ? ~0ULL : ((1ULL << delta_leaf) - 1) | unchanged_mask;
			EmptyUnreadLookups(term, group_positions, leaves, current & ~prunable & ~(1ULL << delta_leaf));
		}
		// A join group under the delta leaf prunes against this term.
		auto &scope = input.context;
		auto outer_scope_root = scope.scope_key_root;
		if (scope_key_positions) {
			scope.scope_key_root = term_root;
			std::swap(scope.scope_key_positions, group_positions);
		}
		vector<ColumnBinding> mul_bindings {
		    ReplaceLeafWithDelta(input, context, binder, term, term_root, leaves[delta_leaf], source_cache)};
		if (scope_key_positions) {
			scope.scope_key_root = outer_scope_root;
			std::swap(scope.scope_key_positions, group_positions);
		}
		for (size_t leaf = delta_leaf + 1; !probe_term && leaf < leaves.size(); leaf++) {
			if ((unchanged_mask | prunable) & (1ULL << leaf)) {
				continue;
			}
			auto &leaf_node = GetNodeAtPath(term, leaves[leaf].path);
			const auto original_leaf_bindings = leaf_node->GetColumnBindings();
			auto original_leaf_width = original_leaf_bindings.size();
			auto delta_renumbered = renumber_and_rebind_subtree(leaf_node->Copy(context), binder);
			auto delta_source = std::move(delta_renumbered.op);
			LogicalOperator *delta_root = delta_source.get();
			auto delta = CompileRegularLeafDelta(input, context, binder, delta_source, delta_root, source_cache);
			auto old = CreateRegularOldNode(binder, std::move(leaf_node), std::move(delta), input.mul_type);
			mul_bindings.push_back(old.mul_binding);
			leaf_node = std::move(old.op);
			// The old-state UNION compacts sparse scan bindings, including scans with
			// filter-only columns. Rebind parent conditions to the new positions.
			ReplaceJoinOutputBindings(*term_root, *leaf_node, original_leaf_bindings, leaf_node->GetColumnBindings());
			PropagateMultiplicity(*term, leaves[leaf].path, old.mul_binding, JoinLeafPath::REGULAR,
			                      original_leaf_width);
		}

		terms.push_back(FinalizeJoinTerm(binder, std::move(term),
		                                 RenumberBindings(existing_multiplicity_bindings, renumbered.idx_map),
		                                 mul_bindings, input.mul_type, false));
	}
	OPENIVM_DEBUG_PRINT("[DeltaJoin] Regular N-term count: %zu\n", terms.size());
	return terms;
}

DeltaPlanFragment CompileJoinDelta(DeltaOperatorInput input) {
	ClientContext &context = input.context.input.context;
	Binder &binder = input.context.input.optimizer.binder;
	input.plan->ResolveOperatorTypes();
	auto affected_lookup = TryCompileAffectedLookupDelta(input);
	if (affected_lookup) {
		return std::move(*affected_lookup);
	}
	vector<ColumnBinding> all_original_bindings = input.plan->GetColumnBindings();
	bool ducklake_nterm_enabled = SqlUtils::GetBoolSetting(context, "openivm_ducklake_nterm", true);
	bool collect_ducklake_leaves = ducklake_nterm_enabled && input.context.model.type == RefreshType::SIMPLE_PROJECTION;
	JoinPlanFacts join_facts;
	vector<size_t> join_path;
	CollectJoinPlanFacts(input.plan.get(), join_path, true, collect_ducklake_leaves, join_facts);
	auto compile_facts = openivm::CompileFactsContextSlot::Get(context);
	// Spark cannot reuse a subplan across delta arms, so its programs share declared-UNCHANGED inputs. Only for inner
	// joins over native scans without FK relations, which could prune terms across the shared input.
	if (compile_facts.compile_only && compile_facts.target_dialect == SqlDialect::SPARK &&
	    std::any_of(compile_facts.delta_shape.begin(), compile_facts.delta_shape.end(),
	                [](const auto &source) { return StringUtil::CIEquals(source.second, "UNCHANGED"); }) &&
	    join_facts.only_inner_joins && join_facts.existing_multiplicity_bindings.empty() &&
	    compile_facts.fk_relations.empty() &&
	    std::none_of(join_facts.leaves.begin(), join_facts.leaves.end(), [](const JoinLeafInfo &leaf) {
		    auto *get = GetLeafScan(leaf);
		    return get && get->function.GetName().GetIdentifierName() == "ducklake_scan";
	    })) {
		// Rotating the root may reorder its outputs: only under parents binding by identity (a filter's
		// positional map is remapped to the old order, and CompileFilterDelta appends the multiplicity).
		auto *parent = FindParent(*input.root, *input.plan);
		bool parent_binds_by_identity = parent && (parent->type == LogicalOperatorType::LOGICAL_PROJECTION ||
		                                           parent->type == LogicalOperatorType::LOGICAL_FILTER ||
		                                           parent->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY);
		if (RotateUnchangedInputsUp(compile_facts, *input.plan, parent_binds_by_identity)) {
			auto rotated_bindings = input.plan->GetColumnBindings();
			if (parent_binds_by_identity && parent->type == LogicalOperatorType::LOGICAL_FILTER) {
				auto &filter = parent->Cast<LogicalFilter>();
				RemapProjectionMap(filter.projection_map, all_original_bindings, rotated_bindings);
			}
			all_original_bindings = std::move(rotated_bindings);
		}
		bool nterm = input.context.model.type == RefreshType::SIMPLE_PROJECTION &&
		             SqlUtils::GetBoolSetting(context, "openivm_regular_nterm", true);
		if (WrapChangingInputsBesideUnchanged(compile_facts, binder, input.plan, *input.plan, nterm, 0)) {
			input.plan->ResolveOperatorTypes();
		}
		join_facts = JoinPlanFacts();
		CollectJoinPlanFacts(input.plan.get(), join_path, true, collect_ducklake_leaves, join_facts);
	}
	// Output bindings and types, without the multiplicity columns of wrapped deltas.
	vector<ColumnBinding> original_bindings;
	vector<LogicalType> types;
	for (idx_t i = 0; i < all_original_bindings.size(); i++) {
		if (!join_facts.existing_multiplicity_binding_keys.count(all_original_bindings[i])) {
			original_bindings.push_back(all_original_bindings[i]);
			types.push_back(input.plan->types[i]);
		}
	}

	// 1. Verify + collect
	bool has_left_join = join_facts.has_outer_join;
	vector<JoinLeafInfo> leaves = std::move(join_facts.leaves);
	size_t N = leaves.size();
	OPENIVM_DEBUG_PRINT("[DeltaJoin] Rewriting JOIN node, %zu leaves found\n", N);

	if (N == 0) {
		throw InternalException("DeltaJoin: no leaves found in join tree");
	}
	// 2. Output types
	types.emplace_back(input.mul_type);

	// 3. Build terms — use DuckLake N-term path when all leaves are DuckLake scans.
	// The DuckLake collector looks through transparent wrappers so each physical
	// source contributes one term even when a projection wraps a preserved join.
	// collect_ducklake_leaves implies ducklake_nterm_enabled. A false positive for a wrapped leaf only replaces the
	// leaf list with an equivalent flattened list.
	bool flattened_ducklake =
	    collect_ducklake_leaves && join_facts.ducklake_fallback_reason.empty() && !join_facts.ducklake_leaves.empty() &&
	    (join_facts.ducklake_leaves.size() != leaves.size() || // mull-ignore: cxx_ne_to_eq
	     std::any_of(leaves.begin(), leaves.end(), [](const JoinLeafInfo &leaf) { return !leaf.get; }));
	if (flattened_ducklake) {
		leaves = std::move(join_facts.ducklake_leaves);
		N = leaves.size();
	} else if (!collect_ducklake_leaves || !join_facts.ducklake_fallback_reason.empty()) {
		// The reason is diagnostic only; it does not select the fallback path.
		OPENIVM_DEBUG_PRINT("[DuckLakeJoin] Flattening fallback: %s\n",
		                    !ducklake_nterm_enabled    ? "openivm_ducklake_nterm is disabled"
		                    : !collect_ducklake_leaves ? "refresh type is outside SIMPLE_PROJECTION scope"
		                                               : join_facts.ducklake_fallback_reason.c_str());
	}
	// Disabled N-term forces inclusion-exclusion.
	bool all_ducklake = ducklake_nterm_enabled && std::all_of(leaves.begin(), leaves.end(), [](const JoinLeafInfo &l) {
		                    auto *get = GetLeafScan(l);
		                    return get && get->function.GetName().GetIdentifierName() == "ducklake_scan";
	                    });
	// The limit is inclusive; >= would reject the documented boundary.
	const idx_t max_inputs = all_ducklake ? openivm::MAX_DUCKLAKE_JOIN_TABLES : openivm::MAX_JOIN_TABLES;
	if (N > max_inputs) { // mull-ignore: cxx_gt_to_ge
		throw NotImplementedException("IVM not supported for joins with more than %llu tables", max_inputs);
	}
	vector<idx_t> scope_key_positions;
	bool scope_keys_only = ScopeKeyGroupPositions(input, scope_key_positions);
	// Put the preserved input before its lookups in the telescoping expansion.
	// Lookup changes then see the current driver. A driver change needs no old
	// copies of unread lookups because the term contributes only repair keys.
	if (all_ducklake && has_left_join && scope_keys_only && join_facts.only_inner_or_one_sided_outer_joins) {
		auto lookups = std::stable_partition(leaves.begin(), leaves.end(), [&](const JoinLeafInfo &leaf) {
			auto node = input.plan.get();
			for (auto side : leaf.path) {
				if (node->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
					auto type = node->Cast<LogicalComparisonJoin>().join_type;
					if ((type == JoinType::LEFT && side == 1) || (type == JoinType::RIGHT && side == 0)) {
						return false;
					}
				}
				node = node->children[side].get();
			}
			return true;
		});
		// In the preserved inner joins put the scope-key owner first. Changes
		// on every lookup can then use the same current driver snapshot.
		std::stable_partition(leaves.begin(), lookups, [&](const JoinLeafInfo &leaf) {
			column_binding_set_t drivers;
			for (auto pos : scope_key_positions) {
				drivers.insert(all_original_bindings.at(pos));
			}
			auto node = input.plan.get();
			for (auto side : leaf.path) {
				if (node->type == LogicalOperatorType::LOGICAL_PROJECTION) {
					TraceScopeProjection(node->Cast<LogicalProjection>(), drivers);
				}
				node = node->children[side].get();
			}
			return ExposesNeeded(*node, drivers);
		});
	}
	auto unchanged_mask = ComputeFactsUnchangedMask(compile_facts, leaves);
	// Equality probes between leaf columns, shared by FK detection and key-domain pruning. The DuckLake path only
	// traces bare scan leaves.
	auto key_probes = BuildJoinKeyProbes(input.plan.get(), leaves, !all_ducklake);
	bool regular_nterm_allowed = !all_ducklake && input.context.model.type == RefreshType::SIMPLE_PROJECTION &&
	                             SqlUtils::GetBoolSetting(context, "openivm_regular_nterm", true);
	// A program in the caller's transaction is compile_only when it cannot count a DuckLake input. That is no template,
	// so the rule for native refreshes below applies.
	bool regular_nterm_base = regular_nterm_allowed && compile_facts.compile_only && !RunsTransactionProgram(context);
	DeltaSourceCache &source_cache = input.context.sources;
	// Each leaf's pending-delta status too, shared by the native cutoff and inclusion-exclusion.
	DeltaStatus delta_status = {0, 0, 0, 0};
	vector<JoinProbeSource> probe_sources(N);
	if (!all_ducklake) {
		delta_status = DetectDeltaStatus(context, input.context.metadata_con, input.context.view, leaves, source_cache,
		                                 input.context.empty_changes, probe_sources, compile_facts);
	}
	// A native refresh knows which deltas are pending: inclusion-exclusion builds 2^k - 1 terms for k changed leaves,
	// telescoping k. Below the cutoff inclusion-exclusion keeps its FK and key-domain pruning. A DuckLake leaf, even
	// under a projected join, always looks changed; openivm_ducklake_nterm=false keeps it on inclusion-exclusion.
	bool native_nterm = false;
	// A scope-key delta always telescopes: each of its terms keeps only the joins that reach its own delta.
	idx_t native_min_changed = scope_keys_only ? 1 : openivm::REGULAR_NTERM_NATIVE_MIN_CHANGED;
	if (regular_nterm_allowed && !compile_facts.compile_only && N >= native_min_changed &&
	    SqlUtils::GetBoolSetting(context, "openivm_skip_empty_deltas", true) &&
	    std::none_of(leaves.begin(), leaves.end(),
	                 [](const JoinLeafInfo &l) { return ContainsDuckLakeScan(*l.node); })) {
		auto changed_mask = ((1ULL << N) - 1) & ~delta_status.empty_mask;
		if (std::bitset<64>(changed_mask).count() >= native_min_changed) {
			native_nterm = true;
			unchanged_mask = delta_status.empty_mask;
		}
	}
	bool regular_nterm;
	if (has_left_join) {
		// One-sided outer-join telescoping demotes only the join whose NULL-supplying
		// side carries that term's delta (see BuildRegularJoinTerms). FULL OUTER shapes and
		// the inclusion-exclusion FK-pruning path are out of scope; NULL-padded row
		// correctness is completed by BuildLeftJoinProjectionRefresh in the upsert layer.
		regular_nterm = (regular_nterm_base || native_nterm) && join_facts.only_inner_or_one_sided_outer_joins &&
		                SqlUtils::GetBoolSetting(context, "openivm_regular_nterm_left", true);
	} else {
		// Native inclusion-exclusion applies FK pruning only when one leaf changed, so nothing is lost above the
		// cutoff.
		regular_nterm = join_facts.only_inner_joins &&
		                (native_nterm || (regular_nterm_base &&
		                                  RegularNtermPreservesFKPruning(context, compile_facts, leaves, key_probes)));
	}
	regular_nterm = regular_nterm && std::all_of(leaves.begin(), leaves.end(), SupportsRegularNtermLeaf);
	LogDeltaOperatorStrategy(input, all_ducklake    ? DeltaOperatorStrategy::JOIN_DUCKLAKE_N_TERM
	                                : regular_nterm ? DeltaOperatorStrategy::JOIN_REGULAR_N_TERM
	                                                : DeltaOperatorStrategy::JOIN_INCLUSION_EXCLUSION);

	vector<TransitioningKeyCTEDefinition> transition_ctes;
	vector<unique_ptr<LogicalOperator>> terms;
	bool has_negative_term = false;
	if (all_ducklake) {
		TransitionKeyCTEIndexes transition_cte_indexes;
		DuckLakeNullPaddingGuard guard;
		if (!input.context.model.group_columns.empty() && !input.context.model.aggregate_types.empty()) {
			RefreshMetadata metadata(input.context.metadata_con);
			RefreshMetadata::LeftJoinSecondaryMeta secondary;
			// Old stored correction programs use the previous primary-delta convention.
			if (metadata.GetLeftJoinSecondaryMeta(input.context.view, secondary) &&
			    (secondary.sql.find(openivm::LJSEC_OLD_SOURCE_PREFIX) != string::npos ||
			     secondary.sql.find(openivm::LJSEC_OLD_NATIVE_DELTA_PREFIX) != string::npos)) {
				guard = [&](unique_ptr<LogicalOperator> &term, uint64_t active_mask, uint64_t old_mask) {
					vector<size_t> path;
					GuardKeptOuterJoinsForMask(context, input.context.metadata_con, binder, term.get(), leaves,
					                           active_mask, old_mask, input.context.view,
					                           compile_facts.target_dialect != SqlDialect::DUCKDB,
					                           transition_cte_indexes, transition_ctes, path);
				};
			}
		}
		terms = BuildDuckLakeJoinTerms(input, context, binder, leaves, has_left_join, flattened_ducklake, key_probes,
		                               source_cache, guard);
		if (scope_keys_only && join_facts.only_inner_or_one_sided_outer_joins) {
			// The join leading to this term's changed lookup is now inner. Other outer
			// lookups cannot change the set of keys unless a kept expression reads them.
			for (auto &term : terms) {
				EmptyUnreadLookups(term, scope_key_positions);
			}
			CombineScopeProbes(terms, leaves, binder);
		}
	} else if (regular_nterm) {
		terms = BuildRegularJoinTerms(input, context, binder, leaves, unchanged_mask, has_left_join,
		                              join_facts.existing_multiplicity_bindings, source_cache,
		                              scope_keys_only ? &scope_key_positions : nullptr);
		has_negative_term = terms.size() > 1; // Reconstructed old inputs carry negative delta rows.
	} else {
		terms = BuildInclusionExclusionTerms(input, context, binder, leaves, has_left_join,
		                                     join_facts.existing_multiplicity_bindings, transition_ctes, key_probes,
		                                     source_cache, delta_status, probe_sources, has_negative_term);
	}

	// 4. UNION ALL
	auto result = AssembleJoinUnionAll(terms, types, binder);
	// An append-only upsert consumes positive rows directly. A single physical source can contribute
	// multiple delta leaves (a self-join), so cancel algebraic retractions before they reach that upsert.
	if (compile_facts.append_projection_delta && has_negative_term) {
		OPENIVM_DEBUG_PRINT("[DeltaJoin] Consolidating signed terms for projection append\n");
		auto mul = result->GetColumnBindings().back();
		result = CompactDeltaNode(context, binder, std::move(result), binder.GenerateTableIndex(), mul).op;
	}
	for (auto definition = transition_ctes.rbegin(); definition != transition_ctes.rend(); definition++) {
		result = make_uniq<LogicalMaterializedCTE>(Identifier(definition->name), definition->cte_index,
		                                           definition->types.size(), std::move(definition->node),
		                                           std::move(result), CTEMaterialize::CTE_MATERIALIZE_ALWAYS);
		result->ResolveOperatorTypes();
	}
	if (!transition_ctes.empty()) {
		OPENIVM_DEBUG_PRINT("[DeltaJoin] Shared %zu transition-key CTEs across inclusion-exclusion terms\n",
		                    transition_ctes.size());
	}

	// 5. Rebind parent references
	ColumnBinding new_mul_binding =
	    ReplaceJoinOutputBindings(*input.root, *result, original_bindings, result->GetColumnBindings());

	input.plan = std::move(result);
	OPENIVM_DEBUG_PRINT("[DeltaJoin] Done, %zu terms unioned, mul_binding: table=%lu col=%lu\n", terms.size(),
	                    (unsigned long)new_mul_binding.table_index.index,
	                    (unsigned long)new_mul_binding.column_index.GetIndex());
	return {std::move(input.plan), new_mul_binding};
}

} // namespace duckdb
