#ifndef SQL_UTILS_HPP
#define SQL_UTILS_HPP

#include "duckdb.hpp"
#include "duckdb/parser/keyword_helper.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "lpts_pipeline.hpp"

#include <functional>
#include <string>
#include <unordered_set>

namespace duckdb {

// Utility functions for SQL string manipulation.
// Originally from the compiler extension; inlined here to remove the external dependency.

class BaseTableRef;
class CatalogSearchPath;
class SelectNode;
class SelectStatement;
class TableCatalogEntry;
struct MatcherToken;

struct SessionLocation {
	string catalog;
	string schema;
};

class SqlUtils {
public:
	// SQL equality can merge observably different values, including nested ones.
	static bool EqualityCanHideValueIdentity(const LogicalType &type);
	static string NegativeZeroSQL(const string &value);
	// DuckDB tests the sign bit directly; other dialects keep the portable string form.
	static string NegativeZeroSQL(const string &value, SqlDialect dialect);
	static string FloatingRepresentativeSQL(const string &value, const string &negative_count,
	                                        const string &total_count);
	// DuckDB SQL testing whether a nested value holds a zero of the given sign at any floating leaf; only DuckDB
	// programs maintain nested zero-sign state. It walks LIST, ARRAY, STRUCT, TUPLE, MAP (keys and values) and UNION
	// members recursively. Empty when the type is not nested or has no floating leaf (VARIANT has no typed leaves);
	// throws NotImplementedException for a floating leaf under any other nested kind.
	static string NestedSignedZeroSQL(const string &value, const LogicalType &type, bool negative);
	// The nested value with every floating zero leaf given the sign (DuckDB SQL); pairs with NestedSignedZeroSQL.
	static string NestedZeroSignSQL(const string &value, const LogicalType &type, bool negative);
	// The representative of a nested key once its zero signs are refreshed (DuckDB SQL): every zero leaf turns
	// +0.0 when no row holds a -0.0 leaf (negative_count = 0), -0.0 when none holds a +0.0 leaf.
	static string NestedZeroRepresentativeSQL(const string &value, const LogicalType &type,
	                                          const string &negative_count, const string &positive_count);
	// Encode floating values for Spark set operations, or restore their original types.
	static string SparkFloatingValueSQL(const string &value, const LogicalType &type, bool decode = false);
	static string ValueIdentitySQL(const string &value, const LogicalType &type, const string &default_collation = "");
	// Whether `type` holds strings, at any nesting depth, that a collation compares (explicit or the default).
	static bool ContainsCollatedString(const LogicalType &type, const string &default_collation);
	// Like ValueIdentitySQL, for values that are only compared or grouped, never stored.
	static string ComparisonIdentitySQL(const string &value, const LogicalType &type, SqlDialect dialect,
	                                    const string &default_collation);
	// Whether CAST(value AS VARCHAR) tells apart SQL-equal values of this type.
	static bool IsTextIdentityType(const LogicalType &type);
	static bool IsCollatedString(const LogicalType &type, const string &default_collation);
	static EntryLookupInfo QualifyLookup(const EntryLookupInfo &lookup, const Identifier &catalog,
	                                     const Identifier &schema) {
		return EntryLookupInfo(lookup, QualifiedName(catalog, schema, lookup.GetEntryIdentifier()));
	}
	// The catalog entry of a type at catalog.schema.name, or nullptr.
	static optional_ptr<CatalogEntry> TryGetEntry(ClientContext &context, CatalogType type, const string &catalog,
	                                              const string &schema, const string &name);
	// The table at catalog.schema.name, or nullptr when there is none (a non-table entry there throws).
	static optional_ptr<TableCatalogEntry> TryGetTable(ClientContext &context, const string &catalog,
	                                                   const string &schema, const string &name);
	// The table at catalog.schema.name; throws DuckDB's catalog error when it does not exist.
	static TableCatalogEntry &GetTable(ClientContext &context, const string &catalog, const string &schema,
	                                   const string &name);
	// Visit real relation references, excluding CTE names in their lexical scope.
	static void VisitSourceReferences(SQLStatement &statement, const std::function<void(BaseTableRef &)> &callback,
	                                  bool *has_table_function = nullptr);
	static void RewriteSourceReferences(SQLStatement &statement,
	                                    const std::function<void(unique_ptr<TableRef> &)> &callback);
	// Add a proven predicate at the base scan of a linear SELECT/CTE chain.
	// Return no SQL when the scoped source or query shape is ambiguous.
	static optional<string> TryAddSingleSourceFilter(const string &sql, const QualifiedName &source,
	                                                 const optional<QualifiedName> &public_source,
	                                                 const std::function<string(const string &)> &predicate);
	struct SourceFilter {
		QualifiedName source;
		optional<QualifiedName> public_source;
		// The predicate over the alias the source is read under.
		std::function<string(const string &)> predicate;
	};
	// Add each source's predicate to every SELECT that reads only that base table; a source read in any
	// other position stays unfiltered. Sound only where rows the predicates drop cannot reach the result.
	static string AddSourceFilters(const string &sql, const vector<SourceFilter> &filters);
	// Whether any query node of the SELECT has a LIMIT, OFFSET or LIMIT PERCENT; true when it does not parse.
	static bool HasRowLimit(const string &query_sql, bool *has_set_operation = nullptr);
	static bool HasRowLimit(SQLStatement &statement);
	// Projection programs can carry row retractions from windows or DISTINCT ON as well as row limits.
	static bool CanRetractOnInsert(const string &query_sql, bool projection);
	static void WriteFile(const string &filename, bool append, const string &compiled_query);
	static string EscapeSingleQuotes(const string &input);
	// DuckDB's builtin grammar without parser extensions, with the session's max_expression_depth. Internal
	// parses of a view's SQL use it, so a view the session's settings can create can also be parsed again.
	static ParserOptions BuiltinParserOptions(ClientContext &context);
	// Null for a parse error, multiple statements, or a statement other than SELECT.
	static unique_ptr<SelectStatement> TryParseSelect(const string &sql);
	static void ForEachSelectExpression(SelectNode &node,
	                                    const std::function<void(unique_ptr<ParsedExpression> &)> &visit);
	static void VisitSubqueries(ParsedExpression &expr, const std::function<void(QueryNode &)> &visit);
	static bool HasRowSelectionModifier(QueryNode &node, bool include_distinct_on = true);
	static bool HasHaving(QueryNode &root);
	static vector<TableRef *> JoinInputs(TableRef &ref);
	static string RelationAlias(TableRef &ref);
	// Every expression of a query node that can hold a subquery: the SELECT list, GROUP BY, WHERE, HAVING
	// and QUALIFY of a SELECT, then the node's modifiers.
	static void ForEachNodeExpression(QueryNode &node, const std::function<void(ParsedExpression &)> &callback);
	// Visit a FROM tree in its current scope, handing off nested queries to their own scope.
	static void VisitFrom(unique_ptr<TableRef> &ref, const std::function<void(unique_ptr<TableRef> &)> &table,
	                      const std::function<void(ParsedExpression &)> &expression,
	                      const std::function<void(QueryNode &)> &query);
	static vector<MatcherToken> TokenizeSQL(const string &sql, SqlDialect dialect);
	static vector<string> SplitSQLStatements(const string &sql, SqlDialect dialect = SqlDialect::DUCKDB);
	static string SQLStatementPreview(const string &statement);
	static string DeltaName(const string &name);
	static string LastIdentifierPart(string name);
	static vector<string> ParseQualifiedIdentifier(const string &name);
	// Read one identifier at start without scanning the statement body.
	static vector<string> ReadQualifiedIdentifier(const string &sql, idx_t start, idx_t &end);
	// Empty replacement keeps a reference unchanged; visit all references in one scan.
	static string RewriteTableReferences(const string &sql,
	                                     const std::function<string(const vector<string> &)> &rewrite);
	template <class CATALOG, class SCHEMA, class TABLE>
	static string FullName(const CATALOG &catalog, const SCHEMA &schema, const TABLE &table) {
		return QuoteIdentifier(catalog) + "." + QuoteIdentifier(schema) + "." + QuoteIdentifier(table);
	}
	/// Compare SQL expressions holding catalog identifiers using DuckDB's ASCII-only case folding.
	static string IdentifierEqualsSQL(const string &left, const string &right);
	static string QualifiedPrefix(const string &catalog, const string &schema);
	static string JsonQuote(const string &value);
	static string TrimSQLFragment(const string &input);
	static vector<string> ParseColumnList(const string &raw);
	static string JsonArray(const vector<string> &values);
	static string DuckLakeTableFunction(const string &function_name, const string &catalog, const string &schema,
	                                    const string &table, int64_t last_snapshot_id, int64_t current_snapshot_id);
	/// Rows inserted into or deleted from a DuckLake table between two snapshots, projected to select_list.
	static string DuckLakeChangesSQL(const string &select_list, const string &catalog, const string &schema,
	                                 const string &table, int64_t last_snapshot_id, int64_t current_snapshot_id);
	/// Run sql and throw EXCEPTION(format, args..., error) when it fails; format's last %s receives the error.
	template <class EXCEPTION = CatalogException, class... ARGS>
	static unique_ptr<QueryResult> QueryOrThrow(Connection &con, const string &sql, const string &format,
	                                            const ARGS &...args) {
		auto result = con.Query(sql);
		if (result->HasError()) {
			throw EXCEPTION(format, args..., result->GetError());
		}
		return result;
	}
	static bool GetBoolSetting(ClientContext &context, const string &setting_name, bool default_value) {
		Value setting_value;
		if (context.TryGetCurrentSetting(Identifier(setting_name), setting_value) && !setting_value.IsNull()) {
			return setting_value.GetValue<bool>();
		}
		return default_value;
	}
	/// The setting's text, or default_value when it is unset or NULL.
	static string GetStringSetting(ClientContext &context, const string &setting_name,
	                               const string &default_value = "") {
		Value setting_value;
		if (context.TryGetCurrentSetting(Identifier(setting_name), setting_value) && !setting_value.IsNull()) {
			return setting_value.ToString();
		}
		return default_value;
	}
	// Runs `function` in the open transaction of `context`, or in one of its own.
	static void RunInTransaction(ClientContext &context, const std::function<void(ClientContext &context)> &function);
	// Copy a registered extension setting to a helper connection without changing the database default.
	static void CopySessionSetting(ClientContext &from, ClientContext &to, const string &name);
	// Copies TimeZone and Calendar, the two settings ICU binds timestamp casts with.
	static void CopyTimeZone(ClientContext &from, ClientContext &to);
	// Copies max_expression_depth, a built-in setting that CopySessionSetting (extension options only) skips.
	static void CopyExpressionDepth(ClientContext &from, ClientContext &to);
	static void CopyDefaultCollation(ClientContext &from, ClientContext &to);
	/// The connection's current_database(), or empty when it cannot be read.
	static string CurrentDatabase(Connection &con);
	/// The connection's current_database(), read without a statement; throws CatalogException(format, error)
	/// when there is none (for example, the default database was detached).
	static string RequireCurrentDatabase(Connection &con, const string &format);
	/// The caller's default catalog and schema; an unset session catalog is the default database.
	static SessionLocation SessionDefaultLocation(ClientContext &context);
	/// Rows in a native table's storage, without a COUNT(*) statement. An estimate: it includes deleted
	/// rows not yet vacuumed. Invalid for tables of other catalogs (DuckLake, attached SQL databases).
	static optional_idx StorageRowCount(TableCatalogEntry &table);
	/// `DELETE FROM <table> WHERE <column> = '<view_name>'` for per-view metadata rows.
	static bool IsDelta(const string &name);
	/// The columns other than the multiplicity column, in their original order.
	static vector<string> WithoutMultiplicity(const vector<string> &columns);
	static string JoinQuotedColumns(const vector<string> &columns, SqlDialect dialect = SqlDialect::DUCKDB);
	static string JoinQualifiedQuotedColumns(const vector<string> &columns, const string &alias,
	                                         SqlDialect dialect = SqlDialect::DUCKDB);
	/// `alias.col AS col, ...`: qualified columns that keep their unqualified output names.
	static string JoinQualifiedAliasedColumns(const vector<string> &columns, const string &alias,
	                                          SqlDialect dialect = SqlDialect::DUCKDB);
	static string BuildAllNullPredicate(const vector<string> &columns);
	static string BuildAnyNullPredicate(const vector<string> &columns, const string &prefix = "",
	                                    SqlDialect dialect = SqlDialect::DUCKDB);
	static string BuildNullSafeMatch(const vector<string> &columns, const string &lhs_alias, const string &rhs_alias);
	// `outer_key IS NOT DISTINCT FROM` some `inner_key` of `keys_from`, without correlation: refreshes
	// run without the deliminator, which makes a correlated EXISTS several times slower.
	static string BuildNullSafeKeyMembership(const string &outer_key, const string &keys_from, const string &inner_key);
	// Repeat each input row count times, preserving an empty result for nonpositive counts.
	static string BuildRowRepetitionSQL(const string &count, const string &alias, SqlDialect dialect);
	// A Spark array with max(count, 0) elements, for explode(); Spark has no scalar range().
	static string SparkRepetitionArraySQL(const string &count);
	// Reconstruct a previous native bag, optionally projecting and restricting all inputs before subtraction.
	static string BuildPreviousSourceRowsSQL(const string &current, const string &delta, const string &delta_ts_filter,
	                                         const vector<string> &columns = {}, const string &candidate_join = "");
	static string BuildNullSafeKeyPredicate(const vector<string> &columns, const string &left_prefix,
	                                        const string &right_prefix, SqlDialect dialect = SqlDialect::DUCKDB);
	/// Cast specs retain the legacy single-target-type representation while encoding nested/TRY_CAST expressions.
	static string BuildCastSpec(const string &target_type, bool try_cast);
	/// A cast spec for any expression over one column, written with ColumnPlaceholder() wherever it reads the column.
	static string ColumnPlaceholder();
	static string BuildColumnExpressionSpec(const string &expression);
	static string ComposeCastSpecs(const string &outer_cast_spec, const string &inner_cast_spec);
	static string ApplyCastSpec(const string &column_expression, const string &cast_spec);
	// Pass unique_keys + temp_table + the data table's columns and types when it carries a UNIQUE
	// index, to get a form that never deletes and re-inserts the same key in one transaction.
	static string BuildFullRecomputeSQL(const string &data_table, const string &view_query_sql,
	                                    const vector<string> &unique_keys = {}, const string &temp_table = "",
	                                    const vector<string> &columns = {},
	                                    const vector<LogicalType> &column_types = {}, bool use_insert_columns = false);
	// Upserts `source` rows into a data table keyed by a UNIQUE index. Callers delete NULL-containing
	// keys first. Matched rows are updated in the target's storage order (see the definition).
	static string BuildKeyedUpsertSQL(const string &data_table, const string &source, const vector<string> &keys,
	                                  const vector<string> &columns, SqlDialect dialect = SqlDialect::DUCKDB);
	static string BuildRecomputedKeySignFixupSQL(const string &data_table, const string &source,
	                                             const vector<string> &keys, const vector<string> &columns,
	                                             const vector<LogicalType> &column_types);
	static string ReplaceAllOccurrences(string haystack, const string &needle, const string &replacement);
	// Trim whitespace and one trailing ';' so the statement can be embedded as a subquery.
	static string StripTrailingSemicolon(string sql);
	static vector<string> ReplaceEachPlainOccurrence(const string &haystack, const string &needle,
	                                                 const string &replacement);
	// Table-reference helpers accept SQL identifier spellings. Use QuoteIdentifier for
	// raw table names from the catalog so embedded dots and quotes retain their meaning.
	static string ReplaceTableReferences(const string &sql, const string &table_name, const string &replacement);
	//! Point the statements that write `table_name` at `replacement`, leaving the statements that read it.
	//! An INSERT without a column list names `insert_columns`.
	static string RetargetDataModifications(const string &sql, const string &table_name, const string &replacement,
	                                        const string &insert_columns);
	static string ReplaceTableReferenceOccurrence(const string &sql, const string &table_name, idx_t occurrence,
	                                              const string &replacement, bool &replaced);
	static vector<string> ReplaceEachTableReference(const string &sql, const string &table_name,
	                                                const string &replacement);
	static bool RewriteColumnReferences(string &sql, const string &old_name, const string &new_name,
	                                    const unordered_set<string> &qualifiers, bool allow_unqualified);
	static string FindTableReference(const string &sql, const string &table_name);
	static string FindTableReferenceOccurrence(const string &sql, const string &table_name, idx_t occurrence);

	/// Parse a REFRESH EVERY interval string (e.g. "5 minutes", "2 hours") into seconds.
	/// Returns -1 if no interval clause found. Throws on invalid format or < 60 seconds.
	//! Rejects NULL positional arguments of an OpenIVM pragma with an invalid-input error.
	static void RequireNonNullArguments(const vector<Value> &values, const string &pragma_name);
	//! Longest accepted REFRESH EVERY interval: 100 years.
	static constexpr int64_t MAX_REFRESH_INTERVAL_SECONDS = 36500LL * 86400;
	//! Parses a REFRESH EVERY interval into seconds; rejects non-positive and too-large intervals.
	static int64_t ParseRefreshInterval(const string &interval_str);

	static string SanitizeColumnName(const string &raw, const string &fallback, const string &extra);

	/// Quote an identifier for safe use in generated SQL (handles reserved words and special chars).
	static string QuoteIdentifier(const string &name, SqlDialect dialect);

	template <class T>
	static string QuoteIdentifier(const T &name) {
		return SQLIdentifier::ToString(name);
	}

	/// Escape a string value for use inside single-quoted SQL literals.
	/// Use for WHERE view_name = '<escaped>' clauses.
	static string EscapeValue(const string &val) {
		return EscapeSingleQuotes(val);
	}

	/// Returns `<column_prefix>openivm_timestamp >= '<last_update>'::TIMESTAMP`, the predicate selecting the delta rows
	/// recorded since a refresh watermark.
	static string DeltaSinceWatermarkSQL(const string &last_update, const string &column_prefix = string());
};

// Statements that consolidate or match whole rows compare collated strings ('a' and 'A' under NOCASE), also inside
// STRUCT/LIST/MAP values, by their bytes: byte equality implies equality under any collation. Group, partition, join
// and DISTINCT keys keep the view's collation.
struct RowIdentity {
	using Quote = std::function<string(const string &)>; // null quotes for DuckDB
	// The collation the program executes under, the target dialect, and the view's stored columns.
	string collation;
	SqlDialect dialect = SqlDialect::DUCKDB;
	vector<string> columns;
	vector<LogicalType> types;
	// The byte-wise key of `value`; empty when equality already compares bytes, as in every other dialect.
	string KeySQL(const string &value, const LogicalType &type) const;
	// Use the bound key's collation even when a staging table stores a bare VARCHAR.
	string CollatedKeySQL(const string &value, const LogicalType &type) const;
	vector<LogicalType> TypesOf(const vector<string> &names) const;
	// The GROUP BY / PARTITION BY / row-tuple list of `names`, a collated column replaced by its key.
	string KeyList(const vector<string> &names, const vector<LogicalType> &name_types, const string &prefix = "",
	               const Quote &quote = nullptr) const;
	// The SELECT list grouped by KeyList: a replaced column is any_value(column).
	string GroupedSelect(const vector<string> &names, const vector<LogicalType> &name_types, const string &prefix = "",
	                     const Quote &quote = nullptr) const;
	// The null-safe equality of `names` between `left` and `right`, a collated column compared by its key.
	string Match(const vector<string> &names, const vector<LogicalType> &name_types, const string &left,
	             const string &right) const;
	// ", key AS openivm_identity_<i>" per stored column that needs one, for whole-row EXCEPT ALL diffs.
	string SelectKeys() const;
	// "SELECT *" for a diff finding changed `keys`: other collated columns become keys; key columns get one appended.
	string DiffSelect(const vector<string> &keys) const;

private:
	// The non-empty `term(index, quoted name, key)` of each column but the multiplicity, joined by `separator`.
	string Join(const vector<string> &names, const vector<LogicalType> &name_types, const string &separator,
	            const std::function<string(idx_t, const string &, const string &)> &term,
	            const Quote &quote = nullptr) const;
};

// Bind stored original SQL under its creation search path and restore the caller's exact path.
class ScopedViewSearchPath {
public:
	ScopedViewSearchPath(ClientContext &context, const Value &search_path);
	~ScopedViewSearchPath();

private:
	ClientContext &context;
	unique_ptr<CatalogSearchPath> previous;
};

// A context's own default_collation: a session value, or none (it then follows the database default).
struct SessionCollation {
	bool is_set = false;
	string value;
	static SessionCollation Capture(ClientContext &context);
	void Restore(ClientContext &context) const;
};

// Pins a view's `collation` at session scope, even when already effective, so neither a SET nor a concurrent SET
// GLOBAL changes its maintenance. NULL pins nothing. The context's own value returns unless changed meanwhile.
class ScopedDefaultCollation {
public:
	ScopedDefaultCollation(ClientContext &context, const Value &collation);
	~ScopedDefaultCollation();
	ScopedDefaultCollation(const ScopedDefaultCollation &) = delete;
	ScopedDefaultCollation &operator=(const ScopedDefaultCollation &) = delete;

private:
	ClientContext &context;
	bool applied = false;
	string collation;
	SessionCollation previous;
};

// A context's own TimeZone and Calendar: session values, or NULL (each then follows the database default). Without
// ICU there are no settings to capture or restore.
struct SessionTimeZone {
	optional_idx setting_index;
	Value value;
	optional_idx calendar_index;
	Value calendar;
	static SessionTimeZone Capture(ClientContext &context);
	// The TimeZone a view created now records: the current one, or empty without ICU or under a calendar other than
	// the Gregorian one its refreshes pin with it. A cast of a calendar's local time reads both settings.
	static string CreationTimeZone(ClientContext &context);
	void Restore(ClientContext &context) const;
	// Whether these session values already are the ones Pin(time_zone) sets, whatever the database defaults become.
	bool Pins(const Value &time_zone) const;
	// Sets `time_zone` and the Gregorian calendar at session scope, the settings a view that recorded `time_zone`
	// is maintained under.
	void Pin(ClientContext &context, const Value &time_zone) const;
};

// Pins a view's creation `time_zone`, with the Gregorian calendar, at session scope like ScopedDefaultCollation.
// NULL (a view that recorded no TimeZone) pins nothing, so the context keeps its own settings. Throws when a recorded
// TimeZone cannot be applied because ICU, which owns the setting, is not loaded.
class ScopedTimeZone {
public:
	ScopedTimeZone(ClientContext &context, const Value &time_zone);
	~ScopedTimeZone();
	ScopedTimeZone(const ScopedTimeZone &) = delete;
	ScopedTimeZone &operator=(const ScopedTimeZone &) = delete;

private:
	ClientContext &context;
	bool applied = false;
	Value time_zone;
	SessionTimeZone previous;
};

} // namespace duckdb

#endif // SQL_UTILS_HPP
