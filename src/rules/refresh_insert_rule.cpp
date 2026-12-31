#include "rules/refresh_insert_rule.hpp"
#include "core/scoped_optimizer_settings.hpp"
#include "core/openivm_constants.hpp"
#include "core/openivm_debug.hpp"
#include "core/parser_plan_helpers.hpp"
#include "core/transaction_program.hpp"
#include "core/refresh_locks.hpp"
#include "core/sql_utils.hpp"
#include "rules/column_hider.hpp"
#include "rules/transactional_delta_capture.hpp"

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parser/parsed_data/alter_table_info.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_delete.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_create_table.hpp"
#include "duckdb/planner/operator/logical_execute.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/planner/operator/logical_merge_into.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_alter.hpp"
#include "duckdb/planner/operator/logical_update.hpp"

namespace duckdb {

// The target table of a source DML operator, or null for any other operator.
static optional_ptr<TableCatalogEntry> GetDMLTarget(LogicalOperator &dml) {
	switch (dml.type) {
	case LogicalOperatorType::LOGICAL_INSERT:
		return &dml.Cast<LogicalInsert>().table;
	case LogicalOperatorType::LOGICAL_DELETE:
		return &dml.Cast<LogicalDelete>().table;
	case LogicalOperatorType::LOGICAL_UPDATE:
		return &dml.Cast<LogicalUpdate>().table;
	case LogicalOperatorType::LOGICAL_MERGE_INTO:
		return &dml.Cast<LogicalMergeInto>().table;
	default:
		return nullptr;
	}
}

// Wrap the operator in slot with wrapper, returning the wrapper.
template <class T>
static T &WrapOperator(unique_ptr<LogicalOperator> &slot, unique_ptr<T> wrapper) {
	auto &result = *wrapper;
	wrapper->children.push_back(std::move(slot));
	slot = std::move(wrapper);
	return result;
}

static void PreserveGroupRepresentatives(LogicalUpdate &update) {
	// In-place updates drop SQL-equal -0.0/+0.0 assignments. The zero-sign fix-up
	// assigns the complete row, so it can be replaced even without a key index.
	if (update.update_is_del_and_insert || !update.table.catalog.IsDuckCatalog() ||
	    !StringUtil::StartsWith(update.table.name.GetIdentifierName(), openivm::DATA_TABLE_PREFIX) ||
	    update.columns.size() != update.table.GetColumns().PhysicalColumnCount()) {
		return;
	}
	// Sign-count aliases encode the stored grouping column's position.
	for (auto column : update.columns) {
		auto sign_count = string(openivm::GROUP_SIGN_COUNT_COL_PREFIX) + to_string(column.index);
		auto nested_sign_count = string(openivm::GROUP_NEGATIVE_ZERO_COUNT_COL_PREFIX) + to_string(column.index);
		if (!update.table.ColumnExists(Identifier(sign_count)) &&
		    !update.table.ColumnExists(Identifier(nested_sign_count))) {
			continue;
		}
		update.update_is_del_and_insert = true;
		OPENIVM_DEBUG_PRINT("[INSERT RULE] replacing floating group representative in '%s'\n",
		                    update.table.name.GetIdentifierName().c_str());
		return;
	}
}

static void ResolveInsertDefaults(Binder &binder, LogicalInsert &insert) {
	if (insert.column_index_map.empty()) {
		return;
	}
	auto child_bindings = insert.children[0]->GetColumnBindings();
	vector<unique_ptr<Expression>> expressions;
	for (auto &column : insert.table.GetColumns().Physical()) {
		auto mapped_index = insert.column_index_map[column.Physical()];
		if (mapped_index == DConstants::INVALID_INDEX) {
			expressions.push_back(insert.bound_defaults[column.StorageOid()]->Copy());
		} else {
			if (mapped_index >= child_bindings.size()) {
				throw InternalException("OpenIVM insert column mapping is out of range");
			}
			expressions.push_back(make_uniq<BoundColumnRefExpression>(column.Type(), child_bindings[mapped_index]));
		}
	}
	auto projection = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(expressions));
	projection->children.push_back(std::move(insert.children[0]));
	insert.children[0] = std::move(projection);
	insert.column_index_map = physical_index_vector_t<idx_t>();
	insert.expected_types = insert.table.GetTypes();
}

static idx_t FindBindingIndex(const vector<ColumnBinding> &bindings, const ColumnBinding &binding) {
	auto entry = std::find(bindings.begin(), bindings.end(), binding);
	if (entry == bindings.end()) {
		throw InternalException("OpenIVM could not resolve a DML input binding");
	}
	return NumericCast<idx_t>(entry - bindings.begin());
}

static idx_t FindExpressionBindingIndex(LogicalOperator &child, const Expression &expression) {
	if (expression.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
		throw InternalException("OpenIVM expected a bound row-id column reference");
	}
	return FindBindingIndex(child.GetColumnBindings(), expression.Cast<BoundColumnRefExpression>().Binding());
}

struct TargetScan {
	optional_ptr<LogicalGet> get;
	optional_ptr<LogicalComparisonJoin> join;
	bool residual_filter = false;
};

// Projections and filters preserve the target scan's one-row-per-row-id property.
static TargetScan FindTargetScan(LogicalOperator &op, TableCatalogEntry &table) {
	TargetScan scan;
	reference<LogicalOperator> current(op);
	while (current.get().children.size() == 1 && (current.get().type == LogicalOperatorType::LOGICAL_PROJECTION ||
	                                              current.get().type == LogicalOperatorType::LOGICAL_FILTER)) {
		scan.residual_filter |= current.get().type == LogicalOperatorType::LOGICAL_FILTER;
		current = *current.get().children[0];
	}
	if (current.get().type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		scan.join = &current.get().Cast<LogicalComparisonJoin>();
	}
	if (current.get().type != LogicalOperatorType::LOGICAL_GET) {
		return scan;
	}
	auto &get = current.get().Cast<LogicalGet>();
	if (get.GetTable().get() == &table && get.children.empty() && get.projected_input.empty()) {
		scan.get = &get;
	}
	return scan;
}

static bool UpdateJoinHasUniqueMatches(LogicalComparisonJoin &join, TableCatalogEntry &table) {
	if (join.join_type != JoinType::INNER) {
		return false;
	}
	const auto target_on_left = bool(FindTargetScan(*join.children[0], table).get);
	const auto target_on_right = bool(FindTargetScan(*join.children[1], table).get);
	if (target_on_left == target_on_right) {
		return false;
	}
	auto *lookup = join.children[target_on_left ? 1 : 0].get();
	while (lookup->type == LogicalOperatorType::LOGICAL_FILTER) {
		lookup = lookup->children[0].get();
	}
	if (lookup->type != LogicalOperatorType::LOGICAL_GET) {
		return false;
	}
	auto &get = lookup->Cast<LogicalGet>();
	auto &ids = get.GetColumnIds();
	column_binding_set_t keys;
	// A bare integral equality key keeps the scan's primary-key identity.
	for (auto &condition : join.conditions) {
		if (!condition.IsComparison() || condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL) {
			continue;
		}
		auto &key = target_on_left ? condition.GetRHS() : condition.GetLHS();
		if (!key.GetReturnType().IsIntegral() || key.GetReturnType().HasAlias() ||
		    key.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			continue;
		}
		auto &ref = key.Cast<BoundColumnRefExpression>();
		auto binding = ref.Binding();
		if (ref.Depth() == 0 && binding.table_index == get.table_index && binding.column_index < ids.size() &&
		    !ids[binding.column_index].HasType() && !ids[binding.column_index].IsPushdownExtract()) {
			keys.insert(binding);
		}
	}
	return !keys.empty() && ScanHasPrimaryKey(get, keys);
}

static optional_idx FindScannedColumn(LogicalGet &get, idx_t logical_index) {
	auto &column_ids = get.GetColumnIds();
	for (idx_t index = 0; index < column_ids.size(); index++) {
		if (!column_ids[index].IsVirtualColumn() && column_ids[index].GetPrimaryIndex() == logical_index) {
			return index;
		}
	}
	return optional_idx();
}

// Scanning the missing columns beats one row-id fetch per target row only when
// every scanned row is a target (no pushed-down filter). A filtered scan decodes
// each added column for every vector holding a single target, which loses to
// the fetch for sparse targets, and estimates cannot bound how sparse they are.
static bool ScannedPreimageIsCheap(LogicalGet &get, TableCatalogEntry &table) {
	for (auto &column_id : get.GetColumnIds()) {
		// A struct-pushdown or retyped scan column is not the stored value.
		if (!column_id.IsVirtualColumn() &&
		    (column_id.HasChildren() || column_id.HasType() || column_id.IsPushdownExtract())) {
			return false;
		}
	}
	if (!get.table_filters.HasFilters()) {
		return true;
	}
	for (auto &column : table.GetColumns().Physical()) {
		if (!FindScannedColumn(get, column.Logical().index).IsValid()) {
			return false;
		}
	}
	return true;
}

// Make every physical column of the scanned table an output of `op` by appending
// to the scan and to projections. Scan column positions (and so all bindings)
// stay fixed. Returns the bindings in physical column order.
static vector<ColumnBinding> ExposeTargetColumns(LogicalOperator &op, LogicalGet &get, TableCatalogEntry &table) {
	if (&op == &get) {
		vector<ColumnBinding> bindings;
		for (auto &column : table.GetColumns().Physical()) {
			auto position = FindScannedColumn(get, column.Logical().index);
			if (!position.IsValid()) {
				position = get.AddColumnId(column.Logical().index).GetIndex();
			}
			ProjectionIndex projection(position.GetIndex());
			if (!get.projection_ids.empty() && std::find(get.projection_ids.begin(), get.projection_ids.end(),
			                                             projection) == get.projection_ids.end()) {
				get.projection_ids.push_back(projection);
			}
			bindings.emplace_back(get.table_index, projection);
		}
		if (get.projection_ids.size() == get.GetColumnIds().size()) {
			// Table scans treat a full-size projection list as the identity order.
			// Bindings name scan columns, so outputting all of them in order is equivalent.
			get.projection_ids.clear();
		}
		return bindings;
	}
	D_ASSERT(op.type == LogicalOperatorType::LOGICAL_PROJECTION);
	auto child_bindings = ExposeTargetColumns(*op.children[0], get, table);
	auto &projection = op.Cast<LogicalProjection>();
	auto types = table.GetTypes();
	vector<ColumnBinding> bindings;
	for (idx_t column = 0; column < child_bindings.size(); column++) {
		optional_idx position;
		for (idx_t index = 0; index < projection.expressions.size(); index++) {
			auto &expression = *projection.expressions[index];
			if (expression.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
			    expression.Cast<BoundColumnRefExpression>().Binding() == child_bindings[column]) {
				position = index;
				break;
			}
		}
		if (!position.IsValid()) {
			position = projection.expressions.size();
			projection.expressions.push_back(
			    make_uniq<BoundColumnRefExpression>(types[column], child_bindings[column]));
		}
		bindings.emplace_back(projection.table_index, ProjectionIndex(position.GetIndex()));
	}
	return bindings;
}

static bool IsIdentityPrefix(const vector<ProjectionIndex> &projection_ids) {
	for (idx_t index = 0; index < projection_ids.size(); index++) {
		if (projection_ids[index].GetIndex() != index) {
			return false;
		}
	}
	return true;
}

// Capture fetches each UPDATE/DELETE preimage by row id unless its input is a
// plain target scan that can carry the whole row cheaply.
static void CaptureScannedPreimages(LogicalTransactionalDeltaCapture &capture, const TargetScan &scan) {
	auto &child = *capture.children[0];
	auto get = scan.get;
	// Capture consumes its input by position (row id, output count). Completing a
	// scan's projection list resets it to scan order, so a scan feeding capture
	// directly must already output a prefix of that order.
	if (!get || scan.residual_filter || !ScannedPreimageIsCheap(*get, capture.base_table) ||
	    (&child == get.get() && !IsIdentityPrefix(get->projection_ids))) {
		OPENIVM_DEBUG_PRINT("[INSERT RULE] '%s' capture fetches preimages by row id\n",
		                    capture.base_table.name.GetIdentifierName().c_str());
		return;
	}
	auto original_bindings = child.GetColumnBindings();
#ifdef DEBUG
	auto original_scan_bindings = get->GetColumnBindings();
	auto original_scan_columns = get->GetColumnIds();
#endif
	auto exposed = ExposeTargetColumns(child, *get, capture.base_table);
	auto bindings = child.GetColumnBindings();
#ifdef DEBUG
	// Widening only appends: existing outputs keep their positions and the scan
	// keeps every column position its bindings name.
	D_ASSERT(bindings.size() >= original_bindings.size());
	D_ASSERT(std::equal(original_bindings.begin(), original_bindings.end(), bindings.begin()));
	auto scan_bindings = get->GetColumnBindings();
	for (auto &binding : original_scan_bindings) {
		D_ASSERT(std::find(scan_bindings.begin(), scan_bindings.end(), binding) != scan_bindings.end());
	}
	for (idx_t index = 0; index < original_scan_columns.size(); index++) {
		D_ASSERT(get->GetColumnIds()[index] == original_scan_columns[index]);
	}
#endif
	for (auto &binding : exposed) {
		capture.old_row_columns.push_back(FindBindingIndex(bindings, binding));
	}
	capture.output_column_count = original_bindings.size();
	OPENIVM_DEBUG_PRINT("[INSERT RULE] '%s' capture reads %zu preimage columns from its scan\n",
	                    capture.base_table.name.GetIdentifierName().c_str(), exposed.size());
}

static void ResolveUpdateDefaults(Binder &binder, LogicalUpdate &update) {
	if (std::none_of(update.expressions.begin(), update.expressions.end(), [](const unique_ptr<Expression> &expr) {
		    return expr->GetExpressionType() == ExpressionType::VALUE_DEFAULT;
	    })) {
		return;
	}

	auto child_bindings = update.children[0]->GetColumnBindings();
	auto child_types = update.children[0]->types;
	if (child_bindings.empty() || child_bindings.size() != child_types.size()) {
		throw InternalException("OpenIVM cannot normalize UPDATE defaults without a row-id input");
	}

	auto projection_index = binder.GenerateTableIndex();
	vector<unique_ptr<Expression>> projection_expressions;
	projection_expressions.reserve(child_bindings.size() + update.expressions.size());
	for (idx_t index = 0; index + 1 < child_bindings.size(); index++) {
		projection_expressions.push_back(
		    make_uniq<BoundColumnRefExpression>(child_types[index], child_bindings[index]));
	}

	vector<idx_t> default_indexes(update.expressions.size(), DConstants::INVALID_INDEX);
	for (idx_t index = 0; index < update.expressions.size(); index++) {
		if (update.expressions[index]->GetExpressionType() != ExpressionType::VALUE_DEFAULT) {
			continue;
		}
		default_indexes[index] = projection_expressions.size();
		projection_expressions.push_back(update.bound_defaults[update.columns[index].index]->Copy());
	}

	const auto row_id_output_index = projection_expressions.size();
	projection_expressions.push_back(make_uniq<BoundColumnRefExpression>(child_types.back(), child_bindings.back()));
	for (idx_t index = 0; index < update.expressions.size(); index++) {
		auto return_type = update.expressions[index]->GetReturnType();
		idx_t output_index;
		if (default_indexes[index] != DConstants::INVALID_INDEX) {
			output_index = default_indexes[index];
		} else {
			output_index = FindExpressionBindingIndex(*update.children[0], *update.expressions[index]);
			D_ASSERT(output_index + 1 < child_bindings.size());
		}
		update.expressions[index] = make_uniq<BoundColumnRefExpression>(
		    return_type, ColumnBinding(TableIndex(projection_index), ProjectionIndex(output_index)));
	}

	auto projection = make_uniq<LogicalProjection>(projection_index, std::move(projection_expressions));
	projection->children.push_back(std::move(update.children[0]));
	update.children[0] = std::move(projection);
	D_ASSERT(update.children[0]->GetColumnBindings().size() == row_id_output_index + 1);
}

static void CaptureMutations(Binder &binder, unique_ptr<LogicalOperator> &plan);

// PostBind sees the trigger before DuckDB rewrites its correlated body into a join.
// Keep custom operators outside that body until decorrelation has finished. Column
// binding still has logical column references and runs before any sink is built.
class LogicalTriggerCapture : public LogicalOpenIVMPassThrough {
public:
	explicit LogicalTriggerCapture(Binder &binder_p)
	    : LogicalOpenIVMPassThrough("OPENIVM_TRIGGER_CAPTURE", "openivm_trigger_capture"),
	      binder(binder_p.shared_from_this()) {
	}

	void ResolveColumnBindings(ColumnBindingResolver &resolver, vector<ColumnBinding> &bindings) override {
		if (binder) {
			CaptureMutations(*binder, children[0]);
			// Resolve the new capture operators and any projections for DEFAULT values.
			children[0]->ResolveOperatorTypes();
			binder.reset();
		}
		LogicalExtensionOperator::ResolveColumnBindings(resolver, bindings);
	}

	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		D_ASSERT(!binder);
		return planner.CreatePlan(*children[0]);
	}

private:
	// A prepared statement's nested planner can be gone by column binding.
	shared_ptr<Binder> binder;
};

// A modifying CTE can run in any producer or consumer. Visit each original operator once,
// before adding capture and admission operators of our own.
static void CaptureMutations(Binder &binder, unique_ptr<LogicalOperator> &plan) {
	// An optimized EXPLAIN ANALYZE EXECUTE can revisit a rebound statement
	// already covered by PostBind. Respect both deferred and installed capture.
	if (plan->type == LogicalOperatorType::LOGICAL_EXTENSION_OPERATOR &&
	    dynamic_cast<LogicalTriggerCapture *>(plan.get())) {
		return;
	}
	if (plan->type == LogicalOperatorType::LOGICAL_TRIGGER) {
		WrapOperator(plan, make_uniq<LogicalTriggerCapture>(binder));
		return;
	}
	auto dml = plan.get();
	for (auto &child : dml->children) {
		CaptureMutations(binder, child);
	}
	auto table = GetDMLTarget(*dml);
	if (!table) {
		return;
	}
	if (!dml->children.empty() && dml->children[0]->type == LogicalOperatorType::LOGICAL_EXTENSION_OPERATOR &&
	    dynamic_cast<LogicalSourceWriteExecution *>(dml->children[0].get())) {
		return;
	}
	auto &name = table->name.GetIdentifierName();
	if (TransactionalMVLockState::IsOwnershipRegistry(name)) {
		TransactionalMVLockState::Get(binder.context).MarkOwnershipMetadataWrite();
	}
	if (dml->type == LogicalOperatorType::LOGICAL_UPDATE) {
		PreserveGroupRepresentatives(dml->Cast<LogicalUpdate>());
	}
	// The delta registry shares the delta prefix, but like the other registries
	// its writers must participate in admission when the registry moves.
	if (name.empty() || !table->catalog.IsDuckCatalog() ||
	    (IncrementalTableNames::IsMaintenanceTable(name) && !StringUtil::CIEquals(name, openivm::DELTA_TABLES_TABLE))) {
		return;
	}
	auto delta_table =
	    TransactionalMVLockState::Get(binder.context)
	        .FindSourceDeltaForWrite(table->catalog.GetName().GetIdentifierName(),
	                                 table->schema.name.GetIdentifierName(), table->name.GetIdentifierName());
	if (delta_table) {
		switch (dml->type) {
		case LogicalOperatorType::LOGICAL_INSERT: {
			auto &insert = dml->Cast<LogicalInsert>();
			ResolveInsertDefaults(binder, insert);
			WrapOperator(insert.children[0], make_uniq<LogicalTransactionalDeltaCapture>(insert.table, *delta_table,
			                                                                             DeltaCaptureMode::INSERT));
			OPENIVM_DEBUG_PRINT("[INSERT RULE] transactional INSERT delta capture for '%s'\n", table->name.c_str());
			break;
		}
		case LogicalOperatorType::LOGICAL_DELETE: {
			auto &delete_op = dml->Cast<LogicalDelete>();
			// DuckDB binds the row id first for native tables; unique-index and
			// RETURNING columns follow it.
			D_ASSERT(!delete_op.expressions.empty());
			auto row_id_index = FindExpressionBindingIndex(*delete_op.children[0], *delete_op.expressions[0]);
			auto scan = FindTargetScan(*delete_op.children[0], delete_op.table);
			CaptureScannedPreimages(
			    WrapOperator(delete_op.children[0], make_uniq<LogicalTransactionalDeltaCapture>(
			                                            delete_op.table, *delta_table, DeltaCaptureMode::DELETE,
			                                            vector<unique_ptr<Expression>> {}, vector<PhysicalIndex> {},
			                                            optional_idx(row_id_index))),
			    scan);
			OPENIVM_DEBUG_PRINT("[INSERT RULE] transactional DELETE delta capture for '%s'\n", table->name.c_str());
			break;
		}
		case LogicalOperatorType::LOGICAL_UPDATE: {
			auto &update = dml->Cast<LogicalUpdate>();
			ResolveUpdateDefaults(binder, update);
			auto scan = FindTargetScan(*update.children[0], update.table);
			if (!update.update_is_del_and_insert &&
			    ((!scan.get && (!scan.join || !UpdateJoinHasUniqueMatches(*scan.join, update.table))) ||
			     std::any_of(update.columns.begin(), update.columns.end(), [&](PhysicalIndex column) {
				     return SqlUtils::EqualityCanHideValueIdentity(update.table.GetColumns().GetColumn(column).Type());
			     }))) {
				// Joins can update a row more than once, and DuckDB can skip SQL-equal
				// writes. In both cases capture the postimage actually stored by the sink.
				WrapOperator(plan, make_uniq<LogicalTransactionalActionDeltaCapture>(update.table, *delta_table));
				OPENIVM_DEBUG_PRINT("[INSERT RULE] native UPDATE postimage capture for '%s'\n", table->name.c_str());
				break;
			}
			vector<unique_ptr<Expression>> update_expressions;
			update_expressions.reserve(update.expressions.size());
			for (idx_t index = 0; index < update.expressions.size(); index++) {
				update_expressions.push_back(update.expressions[index]->Copy());
			}
			auto row_id_index = update.children[0]->GetColumnBindings().size() - 1;
			CaptureScannedPreimages(
			    WrapOperator(update.children[0],
			                 make_uniq<LogicalTransactionalDeltaCapture>(
			                     update.table, *delta_table, DeltaCaptureMode::UPDATE, std::move(update_expressions),
			                     update.columns, optional_idx(row_id_index))),
			    scan);
			OPENIVM_DEBUG_PRINT("[INSERT RULE] transactional UPDATE delta capture for '%s'\n", table->name.c_str());
			break;
		}
		case LogicalOperatorType::LOGICAL_MERGE_INTO: {
			auto &merge = dml->Cast<LogicalMergeInto>();
			WrapOperator(plan, make_uniq<LogicalTransactionalActionDeltaCapture>(merge.table, *delta_table));
			OPENIVM_DEBUG_PRINT("[INSERT RULE] transactional MERGE action delta capture for '%s'\n",
			                    table->name.c_str());
			break;
		}
		default:
			return;
		}
	}
	// Put the execution marker in the DML input pipeline, before its native sink.
	// Plain EXPLAIN builds this operator but never initializes its runtime state.
	WrapOperator(dml->children[0], make_uniq<LogicalSourceWriteExecution>(*table, delta_table));
}

static void CaptureStatement(Binder &binder, unique_ptr<LogicalOperator> &statement) {
	CaptureMutations(binder, statement);
	auto root = ExecutedPlan(statement).get();
	// A cached EXECUTE has no logical child. Recheck admission for its physical plan.
	if (root->type == LogicalOperatorType::LOGICAL_EXECUTE && root->children.empty()) {
		auto &prepared = root->Cast<LogicalExecute>().prepared;
		if (prepared && prepared->physical_plan) {
			AdmitPlanMutations(binder.context, prepared->physical_plan->Root());
		}
	}
}

void RefreshInsertRule::RefreshInsertRuleFunction(OptimizerExtensionInput &input,
                                                  duckdb::unique_ptr<LogicalOperator> &statement) {
	CaptureStatement(input.optimizer.binder, statement);
}

// The API binds the inner statement before wrapping it in PREPARE or EXECUTE.
// Attach lifecycle execution here once. An optimizer pass may see only the wrapper.
static void BindSourceLifecycle(ClientContext &context, unique_ptr<LogicalOperator> &plan) {
	auto root = plan.get();
	if (root->type == LogicalOperatorType::LOGICAL_CREATE_TABLE) {
		auto &create = root->Cast<LogicalCreateTable>();
		auto &catalog = create.schema.catalog;
		if (!catalog.IsDuckCatalog() || create.info->Base().temporary) {
			return;
		}
		auto &info = create.info->Base();
		// MV lifecycle programs publish their own signed output changes. Their
		// backing/publication rebuilds are not replacements of user sources.
		auto table_name = info.GetQualifiedName().Name().GetIdentifierName();
		if (IncrementalTableNames::IsMaintenanceTable(table_name)) {
			return;
		}
		auto catalog_name = catalog.GetName().GetIdentifierName();
		auto schema_name = create.schema.name.GetIdentifierName();
		auto old_table = SqlUtils::TryGetTable(context, catalog_name, schema_name, table_name);
		if (old_table && info.on_conflict != OnCreateConflict::REPLACE_ON_CONFLICT) {
			return;
		}
		auto delta =
		    TransactionalMVLockState::Get(context).FindSourceDeltaForWrite(catalog_name, schema_name, table_name);
		if (delta) {
			idx_t count = 0;
			bool compatible = true;
			for (auto &column : delta->GetColumns().Physical()) {
				if (column.Name() == openivm::MULTIPLICITY_COL || column.Name() == openivm::TIMESTAMP_COL) {
					continue;
				}
				count++;
				compatible = compatible && info.columns.ColumnExists(column.Name()) &&
				             info.columns.GetColumn(column.Name()).Type() == column.Type();
			}
			if (!compatible || count != info.columns.LogicalColumnCount()) {
				throw BinderException("OpenIVM replacement schema is incompatible with retained deltas for source "
				                      "'%s'; drop dependent materialized views before changing its schema",
				                      table_name);
			}
		}
		if (delta || !create.children.empty() || info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
			WrapOperator(plan, make_uniq<LogicalSourceLifecycle>(old_table, delta));
		}
		return;
	}

	// Planning may be discarded, even for EXPLAIN ANALYZE. Reserve the source here,
	// but leave all schema and metadata changes to the executing lifecycle operator.
	if (root->type == LogicalOperatorType::LOGICAL_ALTER) {
		auto alter = dynamic_cast<AlterTableInfo *>(root->Cast<LogicalAlter>().info.get());
		if (!alter) {
			return;
		}
		auto source =
		    Catalog::GetEntry<TableCatalogEntry>(context, alter->GetQualifiedName(), OnEntryNotFound::RETURN_NULL);
		if (source && source->catalog.IsDuckCatalog()) {
			auto delta = TransactionalMVLockState::Get(context).FindSourceDeltaForWrite(
			    source->catalog.GetName().GetIdentifierName(), source->schema.name.GetIdentifierName(),
			    source->name.GetIdentifierName());
			WrapOperator(plan, make_uniq<LogicalSourceLifecycle>(source, delta));
		}
	}
}

void RefreshInsertRule::PostBind(PlannerExtensionInput &input, BoundStatement &statement) {
	if (!statement.plan || ScopedViewCompilation::IsActive(input.context)) {
		return;
	}
	auto &plan = ExecutedPlan(statement.plan);
	auto root = plan.get();
	BindSourceLifecycle(input.context, plan);
	if (root != plan.get()) {
		// Prepared DDL retains catalog entries. Its source may have acquired
		// a consumer or been replaced by a previous execution of this handle.
		input.binder.GetStatementProperties().always_require_rebind = true;
	}
	// Planner::Optimize checks the debug switch separately and exempts EXPLAIN,
	// including EXPLAIN ANALYZE, which must capture through exactly one path.
	const bool skip_optimizer = statement.plan->type != LogicalOperatorType::LOGICAL_EXPLAIN &&
	                            Settings::Get<DebugDisableOptimizerSetting>(input.context);
	if (!skip_optimizer && !Optimizer::OptimizerDisabled(input.context, OptimizerType::EXTENSION)) {
		return;
	}
	// The statement inside a PREPARE or EXECUTE was planned, and got here, before them.
	for (auto op = statement.plan.get();; op = op->children[0].get()) {
		if (!op->children.empty() &&
		    (op->type == LogicalOperatorType::LOGICAL_PREPARE || op->type == LogicalOperatorType::LOGICAL_EXECUTE)) {
			return;
		}
		if (op->type != LogicalOperatorType::LOGICAL_EXPLAIN) {
			break;
		}
	}
	CaptureStatement(input.binder, statement.plan);
}
} // namespace duckdb
