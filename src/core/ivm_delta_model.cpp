#include "core/vector_utils.hpp"
#include "core/ivm_delta_model.hpp"

#include "core/parser_plan_helpers.hpp"
#include "rules/column_hider.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_join.hpp"

#include <unordered_set>

namespace duckdb {

namespace {

static vector<string> ProjectedWindowPartitionColumns(const vector<string> &partition_columns,
                                                      const vector<string> &output_names, bool has_top_projection) {
	vector<string> projected;
	for (auto &partition_column : partition_columns) {
		// With a top projection, a key that never resolved to a raw output column is not visible under its own
		// name: a same-named output is a transformed or re-aliased expression, not the key.
		if (has_top_projection && partition_column.find('=') == string::npos &&
		    !RefreshMetadata::IsTaggedWindowColumn(partition_column)) {
			continue;
		}
		auto output_column = RefreshMetadata::ParseWindowColumn(partition_column).first;
		if (!IncrementalTableNames::IsInternalColumn(output_column) && ContainsCI(output_names, output_column)) {
			AddUniqueCI(projected, partition_column);
		}
	}
	return projected;
}

// Profile counts for a node that has an incremental rule. Linear nodes only need their input delta; stateful nodes
// also read current state (base relation, MV data or an aux table); the rest recompute an affected domain.
// `node_semantics` counts the update semantics each node is safe/sensitive for (append-only, delete-skip, ...).
static void CountProfileNode(DeltaModelProfileCounts &counts, DeltaModelNodeKind kind, const DeltaViewModel &model,
                             const PlanAnalysis &analysis) {
	switch (kind) {
	case DeltaModelNodeKind::SCAN:
	case DeltaModelNodeKind::FILTER:
	case DeltaModelNodeKind::UNION:
	case DeltaModelNodeKind::UNNEST:
	case DeltaModelNodeKind::CTE:
	case DeltaModelNodeKind::CONSTANT:
		counts.delta_only_nodes++;
		break;
	case DeltaModelNodeKind::PROJECT:
		counts.delta_only_nodes++;
		counts.node_semantics += 2; // APPEND_ONLY_SAFE, PROJECTION_DELETE_SKIP_SAFE
		break;
	case DeltaModelNodeKind::JOIN:
		counts.delta_state_nodes++;
		counts.node_semantics += 2; // DELETE_SENSITIVE, UPDATE_SENSITIVE
		break;
	case DeltaModelNodeKind::AGGREGATE: {
		bool non_linear = analysis.found_minmax || analysis.found_count_distinct || analysis.found_list ||
		                  analysis.found_retained_aggregate_filter;
		if (analysis.found_aggregation && (!non_linear || analysis.found_count_distinct)) {
			counts.node_semantics += 2; // linear: APPEND_ONLY/DELETE_SKIP safe; COUNT DISTINCT: DELETE/UPDATE sensitive
		}
		if (ContainsCI(model.aggregate_types, "min") || ContainsCI(model.aggregate_types, "max")) {
			counts.node_semantics++; // MINMAX_INSERT_ONLY_SAFE
		}
		if (model.type != RefreshType::GROUP_RECOMPUTE) {
			counts.delta_state_nodes++;
		}
		break;
	}
	case DeltaModelNodeKind::DISTINCT:
	case DeltaModelNodeKind::SEMI_ANTI:
		counts.node_semantics += 2;
		if (kind == DeltaModelNodeKind::DISTINCT ? model.HasDistinctAux() : model.HasSemiAntiAux()) {
			counts.delta_state_nodes++;
		}
		break;
	case DeltaModelNodeKind::ASOF_JOIN:
	case DeltaModelNodeKind::POSITIONAL_JOIN:
	case DeltaModelNodeKind::SAMPLE:
	case DeltaModelNodeKind::WINDOW:
		counts.node_semantics += 2;
		break;
	default:
		break;
	}
}

static bool WindowLineageCoversAllSources(const vector<RefreshMetadata::WindowPartitionLineageOp> &lineage_ops,
                                          const CreateMVPlanFacts &facts) {
	unordered_set<string> covered_sources;
	for (auto &op : lineage_ops) {
		covered_sources.insert(StringUtil::Lower(op.source));
	}
	for (auto &occurrence : facts.source_occurrences) {
		if (!covered_sources.count(StringUtil::Lower(occurrence.table))) {
			return false;
		}
	}
	return !covered_sources.empty();
}

static bool
AsofWindowPartitionReadsRightSideDirectly(const vector<RefreshMetadata::WindowPartitionLineageOp> &lineage_ops,
                                          const CreateMVPlanFacts &facts) {
	vector<string> rhs_sources;
	for (auto *node : facts.plan_nodes_post_order) {
		if (node->type == LogicalOperatorType::LOGICAL_ASOF_JOIN && node->children.size() >= 2) {
			facts.VisitSources(*node->children[1], [&](const ProjectionSourceOccurrence &source) {
				AddUniqueCI(rhs_sources, source.table);
			});
		}
	}
	for (auto &op : lineage_ops) {
		if (op.kind == WindowLineageKind::DIRECT && ContainsCI(rhs_sources, op.source)) {
			return true;
		}
	}
	return false;
}

} // namespace

DeltaModelNodeKind NodeKindForOperator(LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET:
		return DeltaModelNodeKind::SCAN;
	case LogicalOperatorType::LOGICAL_FILTER:
		return DeltaModelNodeKind::FILTER;
	case LogicalOperatorType::LOGICAL_PROJECTION:
		return DeltaModelNodeKind::PROJECT;
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		return DeltaModelNodeKind::AGGREGATE;
	case LogicalOperatorType::LOGICAL_WINDOW:
		return DeltaModelNodeKind::WINDOW;
	case LogicalOperatorType::LOGICAL_DISTINCT:
		return DeltaModelNodeKind::DISTINCT;
	case LogicalOperatorType::LOGICAL_UNION:
		return DeltaModelNodeKind::UNION;
	case LogicalOperatorType::LOGICAL_TOP_N:
	case LogicalOperatorType::LOGICAL_LIMIT:
	case LogicalOperatorType::LOGICAL_ORDER_BY:
		return DeltaModelNodeKind::TOP_K;
	case LogicalOperatorType::LOGICAL_UNNEST:
		return DeltaModelNodeKind::UNNEST;
	case LogicalOperatorType::LOGICAL_ASOF_JOIN:
		return DeltaModelNodeKind::ASOF_JOIN;
	case LogicalOperatorType::LOGICAL_POSITIONAL_JOIN:
		return DeltaModelNodeKind::POSITIONAL_JOIN;
	case LogicalOperatorType::LOGICAL_SAMPLE:
		return DeltaModelNodeKind::SAMPLE;
	case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
	case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
	case LogicalOperatorType::LOGICAL_CHUNK_GET:
		return DeltaModelNodeKind::CONSTANT;
	case LogicalOperatorType::LOGICAL_CTE_REF:
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
		return DeltaModelNodeKind::CTE;
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_ANY_JOIN:
	case LogicalOperatorType::LOGICAL_DEPENDENT_JOIN:
	case LogicalOperatorType::LOGICAL_DELIM_JOIN:
	case LogicalOperatorType::LOGICAL_JOIN:
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT: {
		auto *join = dynamic_cast<LogicalJoin *>(&op);
		if (join && (join->join_type == JoinType::SEMI || join->join_type == JoinType::ANTI ||
		             join->join_type == JoinType::MARK)) {
			return DeltaModelNodeKind::SEMI_ANTI;
		}
		return DeltaModelNodeKind::JOIN;
	}
	default:
		return DeltaModelNodeKind::OTHER;
	}
}

void BuildDeltaModelNodes(DeltaViewModel &model, const CreateMVPlanFacts &facts, bool full_only) {
	model.nodes.clear();
	model.profile_counts = DeltaModelProfileCounts();
	model.max_table_index = facts.max_table_index;
	for (auto *plan_node : facts.plan_nodes_post_order) {
		auto &op = *plan_node;
		DeltaModelNode node;
		node.kind = NodeKindForOperator(op);
		node.plan_node = &op;
		if (node.kind == DeltaModelNodeKind::SCAN &&
		    facts.occurrence_by_index.count(op.Cast<LogicalGet>().table_index)) {
			model.profile_counts.scan_occurrences++;
		}
		if (!full_only) {
			CountProfileNode(model.profile_counts, node.kind, model, facts.analysis);
		}
		model.nodes.push_back(node);
	}
	D_ASSERT(facts.plan_nodes_post_order.empty() || facts.plan_nodes_post_order.back() == facts.root);
}

void PopulateDeltaViewModelLineage(ClientContext &context, DeltaViewModel &model, const CreateMVPlanFacts &facts,
                                   const vector<string> &output_names, bool has_ducklake_source,
                                   bool window_reads_top_k, const vector<string> &topk_window_partitions) {
	const auto &analysis = facts.analysis;
	if (model.type == RefreshType::WINDOW_PARTITION) {
		if (window_reads_top_k && !topk_window_partitions.empty()) {
			// The window input delta names partitions of rows the top-k admitted or evicted.
			model.window_partition_columns.clear();
			model.window_lineage.proven_columns = topk_window_partitions;
			model.window_lineage.input_delta_proven = true;
			model.window_lineage.ops.clear();
			for (auto &column : topk_window_partitions) {
				model.window_partition_columns.push_back(RefreshMetadata::SerializeWindowColumn(column, column));
				model.window_lineage.ops.emplace_back();
				model.window_lineage.ops.back().kind = WindowLineageKind::DELTA;
				model.window_lineage.ops.back().output_col = column;
			}
			return;
		}
		const auto lineage_partition_columns = model.window_partition_columns;
		vector<RefreshMetadata::WindowPartitionLineageOp> direct_lineage_ops;
		bool has_lineage = BuildWindowPartitionLineageOps(facts, lineage_partition_columns, output_names,
		                                                  model.window_lineage, &direct_lineage_ops);
		bool has_linear_lineage = false;
		if (!model.window_lineage.proven_columns || model.window_lineage.proven_columns->empty()) {
			// A binding-proven linear scope replaces lineage that proves no key.
			has_linear_lineage = BuildLinearWindowPartitionLineageOps(facts, lineage_partition_columns, output_names,
			                                                          model.window_lineage);
			has_lineage = has_lineage || has_linear_lineage;
		}
		if (!has_lineage && lineage_partition_columns.empty()) {
			// No key partitions every window, so the view keeps no partition columns and every existing refresh
			// path treats it as unscoped. Only the recorded global rank lets refresh scope it.
			has_lineage = BuildLinearWindowPartitionLineageOps(facts, lineage_partition_columns, output_names,
			                                                   model.window_lineage, /*global_rank=*/true);
		}
		vector<string> lookup_scope;
		if (!has_lineage && lineage_partition_columns.empty()) {
			has_lineage = BuildLinearWindowPartitionLineageOps(facts, lineage_partition_columns, output_names,
			                                                   model.window_lineage, false, &lookup_scope);
		} else if (has_ducklake_source && model.window_lineage.proven_columns &&
		           model.window_lineage.proven_columns->empty()) {
			// A single preserved key suffices if every window partitions by it.
			for (auto &partition : lineage_partition_columns) {
				if (BuildLinearWindowPartitionLineageOps(facts, {partition}, output_names, model.window_lineage, false,
				                                         &lookup_scope)) {
					has_lineage = true;
					break;
				}
			}
		}
		// Linear lineage proves the visible binding even when the key is computed above a UNION ALL.
		model.window_partition_columns =
		    !lookup_scope.empty()
		        ? std::move(lookup_scope)
		        : ProjectedWindowPartitionColumns(lineage_partition_columns, output_names,
		                                          facts.first_projection != nullptr && !has_linear_lineage);
		if (!analysis.found_asof_join) {
			// A visible output merely named like the partition key is not proof that it carries
			// that key once the aggregate regroups by another column, so this builder wins.
			vector<string> group_scope_columns;
			RefreshMetadata::WindowPartitionLineage group_scope_lineage;
			if (BuildWindowGroupScopeLineage(facts, output_names, group_scope_columns, group_scope_lineage)) {
				model.window_partition_columns = std::move(group_scope_columns);
				model.window_lineage = std::move(group_scope_lineage);
			}
		}
		auto ducklake_scope = has_ducklake_source && model.window_partition_columns.size() > 1
		                          ? DuckLakeWindowScope(model.window_partition_columns, output_names)
		                          : vector<string>();
		auto &refresh_scope = ducklake_scope.empty() ? model.window_partition_columns : ducklake_scope;
		model.window_requires_result_diff =
		    window_reads_top_k ||
		    WindowPlanRequiresResultDiff(facts, refresh_scope, output_names, model.window_lineage);
		if (window_reads_top_k) {
			// Discover changes across the current result. Keep visible keys for scoped writes.
			model.window_lineage.ops.clear();
			model.window_lineage.ops.emplace_back();
			model.window_lineage.ops.back().kind = WindowLineageKind::ALL_PARTITIONS;
		} else if (analysis.found_asof_join &&
		           (!has_lineage || AsofWindowPartitionReadsRightSideDirectly(direct_lineage_ops, facts) ||
		            !WindowLineageCoversAllSources(model.window_lineage.ops, facts))) {
			model.type = RefreshType::FULL_REFRESH;
			model.full_refresh_reason = "a window over an ASOF join whose partitions do not trace to every source";
			model.window_lineage = RefreshMetadata::WindowPartitionLineage();
		} else {
			BuildDerivedWindowKeys(context, facts, output_names, model.window_lineage.derived_keys);
		}
		return;
	}
	if (model.type == RefreshType::AGGREGATE_HAVING && analysis.found_left_join) {
		model.has_left_join_nullable = BuildLeftJoinNullableSources(facts, model.left_join_nullable_sources);
	}
	if (model.type != RefreshType::SIMPLE_PROJECTION || analysis.found_full_outer) {
		return;
	}
	if (!analysis.found_left_join) {
		model.has_projection_lineage = BuildProjectionKeyLineage(facts, output_names, model.projection_lineage);
	}
	model.has_left_join_key_source =
	    analysis.found_left_join && BuildLeftJoinKeySource(facts, model.left_join_key_source);
	model.has_left_join_nullable = BuildLeftJoinNullableSources(facts, model.left_join_nullable_sources);
}

string BuildDeltaViewModelLineageJson(const DeltaViewModel &model, idx_t &entry_count) {
	vector<string> entries;
	if (!model.window_lineage.ops.empty() || model.window_lineage.proven_columns) {
		entries.push_back(RefreshMetadata::WindowPartitionLineageToJson(model.window_lineage));
	}
	if (model.has_projection_lineage) {
		entries.push_back(RefreshMetadata::ProjectionKeyLineageToJson(model.projection_lineage));
	}
	if (model.has_left_join_key_source) {
		entries.push_back(RefreshMetadata::ToJson(model.left_join_key_source));
	}
	if (!model.full_outer_scopes.empty()) {
		entries.push_back(RefreshMetadata::FullOuterScopesToJson(model.full_outer_scopes));
	}
	if (model.has_left_join_nullable) {
		entries.push_back(RefreshMetadata::ToJson(model.left_join_nullable_sources));
	}
	entry_count = entries.size();
	return BuildRefreshLineageJson(entries);
}

string BuildDeltaViewModelProfileDetail(const DeltaViewModel &model, idx_t lineage_entry_count) {
	auto &counts = model.profile_counts;
	return "refresh_type=" + string(RefreshTypeName(model.type)) +
	       "; group_cols=" + to_string(model.group_columns.size()) + "; model_nodes=" + to_string(model.nodes.size()) +
	       "; group_recompute_mode=" + string(GroupRecomputeAffectedModeName(model.group_recompute_affected_mode)) +
	       "; scan_occurrences=" + to_string(counts.scan_occurrences) +
	       "; lineage_entries=" + to_string(lineage_entry_count) +
	       "; node_semantics=" + to_string(counts.node_semantics) +
	       "; delta_only_nodes=" + to_string(counts.delta_only_nodes) +
	       "; delta_state_nodes=" + to_string(counts.delta_state_nodes);
}

} // namespace duckdb
