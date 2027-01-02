#ifndef OPENIVM_DELTA_COMPILER_HPP
#define OPENIVM_DELTA_COMPILER_HPP

#include "core/ivm_view_classifier.hpp"
#include "delta/delta_helpers.hpp"
#include "delta/delta_plan_fragment.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"

#include <unordered_map>

namespace duckdb {

struct DeltaCompileContext {
	OptimizerExtensionInput &input;
	//! Reads the registry of the view in the transaction that plans, without a cached record.
	RefreshMetadata metadata;
	const string &view;
	const DeltaViewModel &model;
	// The persisted type decides if DISTINCT and aggregates emit result rows or aggregate state.
	RefreshType storage_type;
	//! Set once a filter keeps rejected outer-join keys as weight-0 rows (#334). Every operator compiled after it
	//! (its ancestors among them) evaluates expressions only on weighted rows: the original query never sees a marker.
	//! Delta rows otherwise always weigh +-1 or a product of those, so the guard changes nothing for them.
	bool zero_weight_markers = false;
	//! Scope-key delta (CompileFacts::left_join_scope_keys_only): the consumer reads only these output positions of
	//! scope_key_root, the plan root or the join term a nested join group is compiled in.
	vector<idx_t> scope_key_positions;
	const LogicalOperator *scope_key_root = nullptr;
	//! Source watermarks and delta tables, read once per compile: a nested join group is compiled once per term.
	DeltaSourceCache sources;
	//! Whether a pending-changes query found nothing, by query.
	unordered_map<string, bool> empty_changes;
};

class DeltaCompiler {
public:
	DeltaCompiler(OptimizerExtensionInput &input, const MetadataLocation &location, const string &view,
	              const DeltaViewModel &model, RefreshType storage_type, vector<idx_t> scope_key_positions = {});

	// A copied subtree has no model nodes: it is compiled by operator kind.
	DeltaPlanFragment Compile(unique_ptr<LogicalOperator> &plan, LogicalOperator *&root, bool copied_subtree = false);

private:
	DeltaCompileContext context;
	unordered_map<const LogicalOperator *, idx_t> node_by_plan;
};

// Refresh-time model for dispatch and join planning. The persisted storage type lives in DeltaCompileContext.
DeltaViewModel BuildRefreshDeltaViewModel(OptimizerExtensionInput &input, LogicalOperator *optimized_plan,
                                          const vector<string> &output_names, bool pinned_timezone);

void LogDeltaModelSummary(const DeltaViewModel &model);

} // namespace duckdb

#endif // OPENIVM_DELTA_COMPILER_HPP
