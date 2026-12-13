#ifndef OPENIVM_PARSER_SQL_EXTRACTORS_HPP
#define OPENIVM_PARSER_SQL_EXTRACTORS_HPP

#include "duckdb.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "core/refresh_metadata.hpp"

namespace duckdb {

class BaseTableRef;

struct SemiAntiExtract {
	// The caller adds the aux table and its columns.
	RefreshMetadata::SemiAntiAuxMeta meta;
	// The left side is a FROM tree of inner joins and plain subqueries rather than one relation.
	// Its expressions keep the query's own qualifiers; the caller wraps the FROM tree into
	// meta.left_table once it knows every left column.
	bool left_is_subquery = false;
	string left_from;
	string left_filter;
	// SELECT * over a derived left input, expanded per relation; the caller names its columns.
	bool star_output = false;
	// The query is SELECT DISTINCT: each visible output row appears once.
	bool distinct_output = false;
	// The right side is a derived input: meta.right_table is "(SELECT <right refs> FROM ...)" over the
	// right subquery's relations, filtered by its uncorrelated conditions (right_filter).
	bool right_is_subquery = false;
	vector<pair<string, string>> right_refs;
	vector<string> right_filter;
	// Left-side columns the right subquery references, as (column, expression); the extracted
	// predicate and right filter name them as openivm_left.<column>.
	vector<pair<string, string>> left_refs;
	string left_key_col;
	string left_key_expr;
	string right_key_expr;
	string null_aware_left_expr;
	// Parallel to meta.output_cols; a column reference's name parts, otherwise empty.
	vector<string> output_exprs;
	vector<vector<string>> output_refs;
};

struct FilteredGroupCountExtract {
	string source;
	string group_col;
	string sum_col;
	string sum_alias;
	string output_col;
	string comparison_op;
	string threshold_sql;
	string filter;
};

struct CountDistinctExtract {
	string source;
	vector<string> group_exprs;
	string distinct_expr;
	string distinct_col;
	string output_col;
	string filter;
};

// Output column names of the single inner DISTINCT over a base-table source.
bool ExtractInnerDistinct(const string &original_sql, vector<string> &out_cols);
string UseDistinctRepresentatives(const string &sql, const RefreshMetadata::DistinctAuxMeta &meta,
                                  const string &aux_table);
vector<string> ReadDistinctRepresentativeCollations(const string &sql, idx_t columns);
bool ExtractCountDistinctAggregate(const string &original_sql, const vector<string> &group_columns,
                                   const vector<string> &output_names, CountDistinctExtract &out);
bool ExtractFilteredGroupCount(const string &original_sql, const vector<string> &output_names,
                               FilteredGroupCountExtract &out);
class SelectNode;
using DescribeLookupSource =
    std::function<case_insensitive_map_t<LogicalType>(SelectNode &, TableRef &, optional_ptr<idx_t>)>;
bool RewriteProjectedExistsLookups(SelectStatement &statement, bool &exceeds_join_limit,
                                   const DescribeLookupSource &describe);
// Rewrites `NOT EXISTS (SELECT 1 FROM r WHERE r.k = s.k ...)` conjuncts of UNION ALL branches to
// `LEFT JOIN (SELECT r.k ...) ON ... WHERE <key> IS NULL`, which is maintained as an outer-join projection
// (#335); a standalone semi/anti join keeps its own maintenance (SEMI_ANTI_RECOMPUTE).
bool RewriteUnionAntiExistsLookups(SelectStatement &statement, const DescribeLookupSource &describe);

// table_columns returns a source table's column names; it resolves bare IN-subquery columns (#206).
// Rewrites each relation a query reads, also in subqueries, to qualify(relation) when that is a
// catalog.schema.table name; references to the query's CTEs stay. Keeps references' names as aliases.
string QualifyRelations(const string &select_sql, const std::function<string(const BaseTableRef &relation)> &qualify);
// Replaces each CTE reference of a query with the CTE's query; returns the query unchanged when a
// CTE cannot be inlined (recursive, USING KEY).
string InlineCommonTableExpressions(const string &select_sql);
// plain_view_sql returns the query of a plain (not materialized) view, which is inlined, and sets
// view_name to its qualified name; it returns empty for any other relation.
bool ExtractSemiAntiQuery(
    const string &original_sql, SemiAntiExtract &out,
    const std::function<vector<string>(const string &table)> &table_columns = nullptr,
    const std::function<string(const string &relation, string &view_name)> &plain_view_sql = nullptr);

} // namespace duckdb

#endif // OPENIVM_PARSER_SQL_EXTRACTORS_HPP
