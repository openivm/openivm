#ifndef OPENIVM_PARSER_PLAN_HELPERS_HPP
#define OPENIVM_PARSER_PLAN_HELPERS_HPP

#include "core/incremental_checker.hpp"
#include "core/refresh_metadata.hpp"
#include "duckdb.hpp"
#include "duckdb/planner/bound_result_modifier.hpp"
#include "duckdb/planner/column_binding_map.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"
#include "duckdb/planner/operator/logical_window.hpp"

namespace duckdb {

struct PlanRewriteNeeds;
struct OutputSpine;
class BoundAggregateExpression;
bool IsDerivedAggregate(const BoundAggregateExpression &aggregate);
class Planner;

// Compiler-only source boundary; generated columns retain their logical identity.
void PlanWithSourceColumns(Planner &planner, unique_ptr<SQLStatement> statement);
struct WindowRankedLookup {
	vector<string> keys;
	vector<string> composite;
	string value;
};
// A single deterministic ROW_NUMBER. Return the leading order column for a
// rank-one filter, or the bare rank column if the projection keeps all rows.
string WindowAppendColumn(ClientContext &context, const string &query, const vector<string> &outputs,
                          const string &partition, bool first_only);
// Identity of the raw input columns read by the view. When lookups are requested,
// every scan must also feed a rank-one lookup exposing one value per partition.
vector<string> WindowInputColumns(ClientContext &context, string &query, const string &source, bool &distinct,
                                  WindowRankedLookup *lookups, vector<string> &sum_inputs);
// Throws when a bound, unoptimized plan reads a source's virtual rowid (issue #136).
void RejectRowIdReferences(LogicalOperator &op);
TableFunction SourceColumnsFunction();
ScalarFunction CandidateValueKeyFunction();
// openivm_neg_sign(DOUBLE) -> BOOLEAN, the sign bit (see openivm::NEGATIVE_SIGN_FUNCTION).
ScalarFunction NegativeSignFunction();
// The stored view query as the Spark bridge loads it into a new view: DuckDB text it translates and runs on Spark, so
// its zero-sign state takes Spark's forms (as in a Spark refresh program; see LowerNegativeSignWitness). With
// `selected_input_columns`, the query reads its DISTINCT aggregate input from a maintained selection, as
// BuildDistinctSelectedViewSQL builds it. Empty when the query has no zero-sign state.
string SparkBridgeInitialLoadSQL(ClientContext &context, const string &view_query,
                                 const vector<string> &selected_input_columns = {},
                                 const vector<string> &output_columns = {});

BoundColumnRefExpression *GetColumnRefThroughCasts(Expression *expr, string *cast_type = nullptr);
bool ScanHasPrimaryKey(LogicalGet &get, const column_binding_set_t &keys);

struct DuckLakeSourceTableInfo {
	string table_name;
	string catalog_name;
	string schema_name;
	int64_t table_id = -1;
};

struct SourceTableInfo {
	string table_name;
	string catalog_name;
	string schema_name;
};

struct OccurrenceColumnRef {
	string table;
	idx_t occurrence = 0;
	string column;
};

struct ProjectionSourceOccurrence {
	string table;
	idx_t occurrence = 0;
	TableIndex table_index {0};
};

// All descendants occupy [first, index) in post-order. Keeping the bounds here
// avoids copying lists of scans and candidate projections into each ancestor.
struct PlanPosition {
	idx_t first;
	idx_t index;
	LogicalOperator *parent;
	bool contains_table_function = false;

	bool Contains(idx_t node_id) const {
		return node_id >= first && node_id < index;
	}
};

struct CreateMVPlanFacts {
	LogicalOperator *root = nullptr;
	vector<LogicalOperator *> plan_nodes_post_order;
	unordered_map<const LogicalOperator *, PlanPosition> positions;
	idx_t max_table_index = 0;
	// The view refreshes under its recorded TimeZone, so casts that only read TimeZone are stable.
	bool pinned_timezone = false;
	// The refresh scope of a LEFT JOIN projection when FindSelectiveProjectionScopeKey replaced the join's key.
	PlanAnalysis analysis;
	unordered_map<string, SourceTableInfo> source_table_info;
	case_insensitive_map_t<idx_t> source_name_counts;
	unordered_map<string, DuckLakeSourceTableInfo> ducklake_table_info;
	LogicalProjection *first_projection = nullptr;
	// The output can be in a CTE consumer even when its producer was visited first.
	LogicalProjection *output_projection = nullptr;
	vector<LogicalProjection *> projections;
	vector<LogicalAggregate *> aggregates;
	vector<LogicalComparisonJoin *> comparison_joins;
	vector<LogicalJoin *> outer_joins;
	vector<LogicalWindow *> windows;
	unordered_map<TableIndex, LogicalProjection *> projections_by_index;
	unordered_map<TableIndex, LogicalGet *> gets_by_index;
	unordered_map<TableIndex, LogicalSetOperation *> setops_by_index;
	unordered_map<TableIndex, LogicalCTERef *> cte_refs_by_table_index;
	unordered_map<TableIndex, LogicalOperator *> cte_defs_by_index;
	column_binding_map_t<ColumnBinding> join_parents;
	vector<BoundColumnRefExpression *> join_refs;
	column_binding_set_t single_delim_key_bindings;
	unordered_map<TableIndex, ProjectionSourceOccurrence> occurrence_by_index;
	vector<ProjectionSourceOccurrence> source_occurrences;
	bool has_union_before_aggregate = false;
	bool has_unsupported_set_operation = false;
	bool has_pivot = false;
	bool has_filter_above_aggregate = false;
	bool has_group_key_from_aggregate = false;
	bool has_cardinality_changing_filter = false;
	bool has_hidden_minmax_having_column = false;
	bool has_computed_minmax_aggregate_projection = false;
	bool has_computed_sum_aggregate_projection = false;
	bool has_top_level_redundant_distinct = false;
	bool has_descendant_distinct = false;

	template <class FUNC>
	void VisitSubtree(const LogicalOperator &op, FUNC visit) const {
		auto &pos = positions.at(&op);
		for (idx_t i = pos.first; i <= pos.index; i++) {
			visit(*plan_nodes_post_order[i]);
		}
	}

	template <class FUNC>
	void VisitSources(const LogicalOperator &op, FUNC visit) const {
		VisitSubtree(op, [&](LogicalOperator &node) {
			if (node.type == LogicalOperatorType::LOGICAL_GET) {
				auto source = occurrence_by_index.find(node.Cast<LogicalGet>().table_index);
				if (source != occurrence_by_index.end()) {
					visit(source->second);
				}
			}
		});
	}
};

void PreserveBinaryCollationsForSerialization(LogicalOperator &plan);
// ` REPLACE (...)` for a star projection over a DuckLake table that re-applies the collations
// DuckLake storage drops, at any nesting depth; empty when no output is collated.
string DuckLakeCollatedOutputsSQL(const vector<string> &column_names, const vector<LogicalType> &column_types);
string DuckLakeInitialLoadQuery(string query, const vector<string> &column_names,
                                const vector<LogicalType> &column_types);
void StripPublicationModifiers(ClientContext &context, unique_ptr<LogicalOperator> &plan, vector<string> &output_names,
                               string &suffix, string &ordering);
// Append every input column of a TOP_N, or of the ORDER BY under a LIMIT, as an ascending tie-breaker. Returns
// whether keys were added. A nested top-k is maintained by diffing its selection over current and pre-delta input,
// which is only sound when both pick the same tuples among ties.
bool TotalizeTopKOrder(LogicalOperator &selection, ClientContext *context = nullptr, Binder *binder = nullptr);
// Totalize every top-k left in the stored plan. Call after StripPublicationModifiers: the view's outermost ORDER
// BY/LIMIT is published by the user view, so every TOP_N/LIMIT still present is maintained by diffing its selection.
// Returns whether any remains.
bool TotalizeTopKOrders(ClientContext &context, Binder &binder, LogicalOperator &plan);
// An older stored selection may lack tie-breakers for SQL-equal, observably distinct values.
bool HasObservableTopKOrder(ClientContext &context, Binder &binder, LogicalOperator &plan);
/// Collect rewrite requirements while preparing CTEs, then inline eligible CTEs.
PlanRewriteNeeds InlineCtesIfPresent(ClientContext &context, Binder &binder, unique_ptr<LogicalOperator> &plan);
// Qualify an auxiliary-state source by the catalog and schema the view bound it to.
string QualifyCreateSourceTable(ClientContext &context, const string &table_name, const CreateMVPlanFacts &facts,
                                const string &current_catalog, const string &current_schema, const string &default_db,
                                const string &default_schema);
CreateMVPlanFacts BuildCreateMVPlanFacts(LogicalOperator *plan, const string &current_catalog,
                                         bool pinned_timezone = false);
bool ResolvesToOutputBinding(TableIndex table_index, ProjectionIndex column_index, TableIndex group_index,
                             size_t group_count, const CreateMVPlanFacts &facts, bool through_casts, int depth = 0);
bool ProducesAtMostOneRow(LogicalOperator &node);
bool IsRedundantDistinctOverGroupKeys(LogicalOperator &node);
bool OuterJoinAggregateNeedsRecompute(const CreateMVPlanFacts &facts, TableIndex group_index);
// delta_view_catalog_prefix must be the same prefix the view's delta table was created with
// (internal_catalog_prefix). Without it the generated INSERT targets an unqualified delta table,
// which fails for MVs whose state lives in another catalog -- e.g. DuckLake-backed views, where the
// delta table is dl.main.openivm_delta_<view>.
// The returned SQL carries one LJSEC_INNER_DELTA_ placeholder per level where the inner side's pending
// changes belong; refresh substitutes it (see openivm_constants.hpp) using the recorded inner identity.
// The Larson & Zhou secondary-delta correction for every LEFT JOIN level; empty sql when unsupported.
RefreshMetadata::LeftJoinSecondaryMeta BuildLeftJoinSecondaryDeltaSQL(Binder &binder, const CreateMVPlanFacts &facts,
                                                                      const vector<string> &output_names,
                                                                      const string &view_name,
                                                                      const string &delta_view_catalog_prefix);
bool OuterJoinPreservedSideHasTableFunction(const CreateMVPlanFacts &facts);
vector<string> DeriveGroupColumnNames(const CreateMVPlanFacts &facts, TableIndex group_index, size_t group_count,
                                      const vector<string> &output_names);
LogicalAggregate *FindViewOutputAggregate(LogicalOperator *root);
class AstNode;
string BuildDistinctSelectedViewSQL(AstNode &node, const vector<string> &input_columns,
                                    const vector<string> &output_columns);
void PopulateDistinctAggregateInputs(ClientContext &context, Binder &binder, const CreateMVPlanFacts &facts,
                                     const vector<string> &output_names, RefreshMetadata::DistinctAuxMeta &meta);
vector<string> DeriveScalarDelimKeyColumnNames(const CreateMVPlanFacts &facts, const vector<string> &output_names);
vector<string> DeriveAggregateGroupColumnNames(const CreateMVPlanFacts &facts, const vector<string> &output_names,
                                               bool include_first_aggregate);
void ResolveWindowOutputNames(const CreateMVPlanFacts &facts, vector<string> &partition_columns,
                              const vector<string> &output_names, bool order);
string BuildRefreshLineageJson(const vector<string> &entries);
bool BuildWindowPartitionLineageOps(const CreateMVPlanFacts &facts, const vector<string> &partition_columns,
                                    const vector<string> &output_names, RefreshMetadata::WindowPartitionLineage &out,
                                    vector<RefreshMetadata::WindowPartitionLineageOp> *direct_out = nullptr);
vector<string> DuckLakeWindowScope(const vector<string> &partition_cols, const vector<string> &column_names,
                                   string *proof_spec = nullptr);
// Retain only keys common to all DISTINCT ON operators when a changed-key scope is proven.
bool WindowPlanRequiresResultDiff(const CreateMVPlanFacts &facts, vector<string> &partition_columns,
                                  const vector<string> &output_names,
                                  const RefreshMetadata::WindowPartitionLineage &lineage);
/// Scope a window-then-aggregate view whose ranking key is hidden to the visible
/// GROUP BY key. Declines unless ties among ranked rows are provably immaterial.
bool BuildWindowGroupScopeLineage(const CreateMVPlanFacts &facts, const vector<string> &output_names,
                                  vector<string> &partition_columns, RefreshMetadata::WindowPartitionLineage &lineage);
/// Scope a single ROW_NUMBER partition whose input is only projections, filters and UNION ALL over
/// table scans, and whose visible key is the partition value itself. Emits one LINEAR op per source;
/// refresh recomputes the view query over every source's delta rows to find the changed keys.
/// With `global_rank`, the window on the output path must instead be an unpartitioned ROW_NUMBER ordered by
/// the unique key of such a partition, exposed in one output column that nothing else reads. The key is then
/// found by binding, `partition_columns` is unused, and the lineage records the rank.
/// With `lookup_scope`, the windows share no partition key: the key is the partition key of the top window,
/// each joined input either joins on it or is a lookup that is linear in another column of the keyed
/// input, and `lookup_scope` receives the partition column to store.
bool BuildLinearWindowPartitionLineageOps(const CreateMVPlanFacts &facts, const vector<string> &partition_columns,
                                          const vector<string> &output_names,
                                          RefreshMetadata::WindowPartitionLineage &lineage, bool global_rank = false,
                                          vector<string> *lookup_scope = nullptr);
/// A view of row-local projections and filters around windows over a single native scan. `keys` receives the
/// visible outputs that are each a deterministic function of one scanned column that every window partitions
/// by: `source_cast` holds the function, empty for the column itself. Rows with one value of such an output
/// read only source rows whose column maps to that value. False unless some output is a computed function.
bool BuildDerivedWindowKeys(ClientContext &context, const CreateMVPlanFacts &facts, const vector<string> &output_names,
                            vector<RefreshMetadata::WindowPartitionLineageOp> &keys);
/// Whether a stored TOP_N/LIMIT reads a window or supplies its input.
bool WindowNeedsTopKScope(const LogicalOperator &root);
/// The window at the bottom of the view's output spine (projections, filters, orders), or nullptr.
LogicalWindow *OutputPathWindow(LogicalOperator &root, OutputSpine *spine = nullptr);
/// Output `output_index` of root as an expression over that window's input; nullptr when it reads a window result.
unique_ptr<Expression> ExpressOutputOverWindowInput(LogicalOperator &root, idx_t output_index);
/// For a window over a nested top-k whose outputs identify no partition, expose the partition keys every window
/// expression shares as hidden WINDOW_KEY_PREFIX outputs.
void InjectHiddenWindowPartitionKeys(LogicalOperator &root);
/// The (visible or hidden key) outputs identifying the partition of a window over a nested top-k whose input
/// propagates exact row deltas; empty when no partition can be scoped.
vector<string> TopKWindowPartitionColumns(LogicalOperator &root, const vector<string> &output_names);
bool BuildProjectionKeyLineage(const CreateMVPlanFacts &facts, const vector<string> &output_names,
                               RefreshMetadata::ProjectionKeyLineage &out);
/// The output key and, when it is renamed, the source column it reads, for a single-source,
/// key-local plan; empty if unproven. The source column is empty when both names match.
pair<string, string> DeriveDirectSourceGroupKey(const CreateMVPlanFacts &facts, const vector<string> &output_names);
void SetJoinedGroupScope(const CreateMVPlanFacts &facts, const vector<string> &names,
                         const vector<string> &group_columns, RefreshMetadata::GroupRecomputeSourceOccurrence &source);
vector<string> DirectUnionGroupKeys(ClientContext &context, const string &query, const vector<string> &keys);
pair<string, string> DeriveGroupedDistinctPartition(const CreateMVPlanFacts &facts, const vector<string> &output_names);
bool BuildLeftJoinKeySource(const CreateMVPlanFacts &facts, RefreshMetadata::LeftJoinKeySource &out);
/// Records in `out` the lookups of an identity-scoped LEFT JOIN projection `plan` whose changes can rewrite the
/// stored rows.
void BuildLeftJoinLookupPatches(ClientContext &context, LogicalOperator &plan, const CreateMVPlanFacts &facts,
                                const vector<string> &output_names, RefreshMetadata::LeftJoinKeySource &out);
bool BuildLeftJoinNullableSources(const CreateMVPlanFacts &facts, RefreshMetadata::LeftJoinNullableSources &out);
bool PlanNeedsOriginalSqlForLpts(const CreateMVPlanFacts &facts);
void ResolveAggregateGroupColumnsThroughJoinKeys(const CreateMVPlanFacts &facts, vector<string> &aggregate_columns,
                                                 const vector<string> &output_names);
string ExtractFullOuterJoinMetadata(const CreateMVPlanFacts &facts);
vector<RefreshMetadata::FullOuterScope> BuildFullOuterScopes(const CreateMVPlanFacts &facts);
void ValidateMaterializedViewOutputNames(const vector<string> &original_names, const vector<string> &output_names,
                                         idx_t visible_count);
void DeduplicateOutputNames(vector<string> &names, bool case_sensitive = false);
vector<string> PrepareOutputNames(LogicalOperator *select_plan, const vector<string> &planner_names,
                                  bool preserve_spark_names = false);
/// The user-facing view's column names: the query's own names, except that an expression written without an
/// alias keeps its derived output name (`SUM(v)` -> `sum_v`). Internal tables keep the derived names throughout.
vector<string> PreparePublicOutputNames(ClientContext &context, const QueryNode &query,
                                        const vector<string> &planner_names, idx_t visible_count,
                                        bool preserve_spark_names);
bool IsPacLoaded(ClientContext &context);
void ForwardPacSettingsIfLoaded(ClientContext &context, Connection &con);

} // namespace duckdb

#endif // OPENIVM_PARSER_PLAN_HELPERS_HPP
