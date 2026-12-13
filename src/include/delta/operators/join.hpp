#ifndef OPENIVM_DELTA_JOIN_HPP
#define OPENIVM_DELTA_JOIN_HPP

#include "compile_facts.hpp"
#include "delta/delta_helpers.hpp"
#include "delta/delta_operator.hpp"
#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "duckdb/planner/column_binding_map.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"

#include <optional>

namespace duckdb {

std::optional<DeltaPlanFragment> TryCompileAffectedLookupDelta(DeltaOperatorInput input);

struct JoinLeafInfo {
	vector<size_t> path;
	LogicalGet *get;       // non-null for simple table scans
	LogicalOperator *node; // always set; for non-GET leaves, rewrite the subtree
};

struct DeltaJoinKeyProbe {
	size_t other_leaf;
	string delta_column;
	string other_column;
};

// The scan at the bottom of node's unary chain, or nullptr when the chain branches first. When chain is given, the
// operators above the scan are appended to it, outermost first.
LogicalGet *FindGetInSubtree(LogicalOperator *node, vector<LogicalOperator *> *chain = nullptr);
// The leaf's own scan, or the scan at the bottom of its unary chain; nullptr when that chain passes a top-k.
LogicalGet *GetLeafScan(const JoinLeafInfo &leaf);
// The compile-fact delta shape recorded for table (empty when none is), matching partially qualified names.
// When several keys match, the least optimistic shape wins.
string FactDeltaShape(const openivm::CompileFacts &facts, TableCatalogEntry &table);
// Whether the compile facts prove table has no pending delta: an UNCHANGED shape, or (outside compile-only) a refresh
// activity count of zero.
bool FactsProveSourceUnchanged(const openivm::CompileFacts &facts, TableCatalogEntry &table);

// The delta of one join leaf inside a term: a delta scan for a bare GET, otherwise the compiled copied subtree.
DeltaPlanFragment CompileRegularLeafDelta(const DeltaOperatorInput &input, ClientContext &context, Binder &binder,
                                          unique_ptr<LogicalOperator> &leaf_node, LogicalOperator *&term_root,
                                          DeltaSourceCache &source_cache);

// The pre-delta state of a single-table-index subtree as a signed relation: current rows with weight 1 UNION ALL the
// subtree's delta with negated weight. The result reuses the subtree's table index; its multiplicity is last.
DeltaPlanFragment CreateRegularOldNode(Binder &binder, unique_ptr<LogicalOperator> current_node,
                                       DeltaPlanFragment delta, const LogicalType &mul_type);
// For each leaf, the INNER-join equalities between one of its scan columns and another leaf's scan column. Leaves
// wrapped above their scan are traced only when trace_wrapped_leaves is set.
vector<vector<DeltaJoinKeyProbe>> BuildJoinKeyProbes(LogicalOperator *root, const vector<JoinLeafInfo> &leaves,
                                                     bool trace_wrapped_leaves);

// SELECT EXISTS over relation_sql. A failed or NULL probe answers true, so callers keep the term (fail open).
bool DeltaJoinProbeExists(Connection &con, const string &relation_sql, const char *label);

unique_ptr<LogicalOperator> &GetNodeAtPath(unique_ptr<LogicalOperator> &root, const vector<size_t> &path);

void DemoteOuterJoinsForMask(LogicalOperator *node, const vector<JoinLeafInfo> &leaves, uint64_t mask,
                             RefreshType refresh_type);

void UpdateParentProjectionMap(unique_ptr<LogicalOperator> &term, const JoinLeafInfo &leaf,
                               const ColumnBinding &mul_binding, idx_t original_leaf_width);

// The operators along leaf_path from root (exclusive of the leaf), outermost first.
vector<LogicalOperator *> LeafPathAncestors(LogicalOperator &root, const vector<size_t> &leaf_path,
                                            const char *context_label);
// Where child_side's first column lands in a binary operator's output, honoring the left projection map.
idx_t JoinChildOutputOffset(LogicalOperator &join, size_t child_side);

void ShiftAncestorProjectionMap(const vector<LogicalOperator *> &ancestors, const vector<size_t> &leaf_path,
                                size_t depth, idx_t insertion_idx, idx_t added);

void AppendMultiplicityToAncestorProjectionMaps(unique_ptr<LogicalOperator> &term, const vector<size_t> &leaf_path,
                                                const ColumnBinding &mul_binding, const char *context_label,
                                                bool preserve_constant_sibling_child_outputs = false,
                                                idx_t original_leaf_width = DConstants::INVALID_INDEX);

// lhs * rhs, bound as DuckDB's multiplication operator.
unique_ptr<Expression> BindBinaryOperator(Binder &binder, const string &op, unique_ptr<Expression> lhs,
                                          unique_ptr<Expression> rhs);

// The product of a term's leaf multiplicities, optionally times the Möbius sign (-1)^(k-1).
unique_ptr<Expression> BuildJoinMultiplicityProduct(Binder &binder, const LogicalType &mul_type,
                                                    const vector<ColumnBinding> &mul_bindings, bool mobius_sign);

// Project a join term to its outputs, minus `hidden` and the leaf multiplicities, plus the combined multiplicity.
unique_ptr<LogicalOperator> FinalizeJoinTerm(Binder &binder, unique_ptr<LogicalOperator> term,
                                             column_binding_set_t hidden, const vector<ColumnBinding> &mul_bindings,
                                             const LogicalType &mul_type, bool mobius_sign);

// The inputs CompileJoinDelta rewrites the join tree rooted at op into: its leaves, or, when flatten_ducklake holds
// (SIMPLE_PROJECTION with openivm_ducklake_nterm), the DuckLake scans below projection and filter wrappers.
idx_t CountJoinDeltaInputs(const LogicalOperator &op, bool flatten_ducklake);

unique_ptr<LogicalOperator> AssembleJoinUnionAll(vector<unique_ptr<LogicalOperator>> &terms,
                                                 const vector<LogicalType> &types, Binder &binder);

// Rebind references above `replaced` (not inside it) from original_bindings to replacement_bindings,
// whose extra last binding is the multiplicity, which is returned.
ColumnBinding ReplaceJoinOutputBindings(LogicalOperator &root, LogicalOperator &replaced,
                                        const vector<ColumnBinding> &original_bindings,
                                        const vector<ColumnBinding> &replacement_bindings);

// Position of `binding` among op's output bindings; throws when op does not expose it.
idx_t FindBindingPosition(LogicalOperator &op, const ColumnBinding &binding, const char *context_label);

// Keep `bindings` (multiplicity columns) visible through every non-empty join projection map below op.
void AppendBindingsToJoinProjectionMaps(LogicalOperator &op, const column_binding_set_t &bindings);

} // namespace duckdb

#endif // OPENIVM_DELTA_JOIN_HPP
