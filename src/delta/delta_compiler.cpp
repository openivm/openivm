#include "delta/delta_compiler.hpp"

#include "core/ivm_delta_model.hpp"
#include "core/openivm_debug.hpp"
#include "core/parser_plan_helpers.hpp"
#include "delta/delta_operator.hpp"
#include "duckdb/main/client_data.hpp"

namespace duckdb {

DeltaCompiler::DeltaCompiler(OptimizerExtensionInput &input, const MetadataLocation &location, const string &view,
                             const DeltaViewModel &model, RefreshType storage_type, vector<idx_t> scope_key_positions)
    : context {input,
               RefreshMetadata(input.context, location),
               view,
               model,
               storage_type,
               false,
               std::move(scope_key_positions)} {
	for (idx_t node_id = 0; node_id < model.nodes.size(); node_id++) {
		node_by_plan[model.nodes[node_id].plan_node] = node_id;
	}
}

DeltaPlanFragment DeltaCompiler::Compile(unique_ptr<LogicalOperator> &plan, LogicalOperator *&root,
                                         bool copied_subtree) {
	DeltaOperatorInput op_input(context, plan, root, this, copied_subtree);
	if (copied_subtree) {
		OPENIVM_DEBUG_PRINT("[Delta Compiler] copied subtree %s; using copied-subtree compile\n",
		                    LogicalOperatorToString(plan->type).c_str());
		OPENIVM_DEBUG_PRINT("[Copied Delta Subtree] Node detail: %s\n", plan->ToString().c_str());
		return CompileDeltaOperatorByKind(op_input, NodeKindForOperator(*plan));
	}

	auto entry = node_by_plan.find(plan.get());
	if (entry == node_by_plan.end()) {
		// Only constant leaves (dummy scans, expression/chunk gets) may lack an IR node; they carry a zero delta.
		if (NodeKindForOperator(*plan) != DeltaModelNodeKind::CONSTANT) {
			throw InternalException("Delta compiler missing IR node for operator %s",
			                        LogicalOperatorToString(plan->type).c_str());
		}
		OPENIVM_DEBUG_PRINT("[Delta Compiler] non-model constant leaf %s\n",
		                    LogicalOperatorToString(plan->type).c_str());
		return CompileDeltaOperatorByKind(op_input, DeltaModelNodeKind::CONSTANT);
	}

	// Model node ids are vector indexes. Use checked access so malformed internal model metadata fails immediately.
	auto &node = context.model.nodes.at(entry->second);
	OPENIVM_DEBUG_PRINT("[Delta Compiler] Visiting %s node for operator %s\n", DeltaModelNodeKindName(node.kind),
	                    LogicalOperatorToString(plan->type).c_str());
	op_input.node = &node;
	return CompileDeltaOperatorByKind(op_input, node.kind);
}

DeltaViewModel BuildRefreshDeltaViewModel(OptimizerExtensionInput &input, LogicalOperator *optimized_plan,
                                          const vector<string> &output_names, bool pinned_timezone) {
	// TODO: Store/cache the create-time DeltaViewModel and reuse it here. For now refresh planning rebuilds the IR
	// from the optimized view plan so the recursive rewriter can consume one coherent node model.
	auto facts = BuildCreateMVPlanFacts(
	    optimized_plan,
	    ClientData::Get(input.context).catalog_search_path->GetDefault().GetCatalog().GetIdentifierName(),
	    pinned_timezone);
	DeltaViewModelInput model_input;
	model_input.facts = &facts;
	model_input.output_names = &output_names;
	model_input.has_unsupported_incremental_construct = facts.has_unsupported_set_operation || facts.has_pivot;
	return BuildDeltaViewModel(model_input);
}

void LogDeltaModelSummary(const DeltaViewModel &model) {
	OPENIVM_DEBUG_PRINT("[IR Rewrite] model type=%s nodes=%zu strategies=%zu group_cols=%zu window_cols=%zu "
	                    "aggregate_types=%zu full_outer_cols=%s\n",
	                    RefreshTypeName(model.type), model.nodes.size(), model.strategy_reasons.size(),
	                    model.group_columns.size(), model.window_partition_columns.size(), model.aggregate_types.size(),
	                    model.full_outer_join_cols.c_str());
}

DeltaPlanFragment DeltaOperatorInput::CompileChild(unique_ptr<LogicalOperator> &child,
                                                   LogicalOperator *&child_root) const {
	return compiler->Compile(child, child_root, copied_subtree);
}

DeltaPlanFragment DeltaOperatorInput::CompileCopiedSubtree(unique_ptr<LogicalOperator> &subtree,
                                                           LogicalOperator *&subtree_root) const {
	return compiler->Compile(subtree, subtree_root, true);
}

} // namespace duckdb
