#ifndef STORED_QUERY_HPP
#define STORED_QUERY_HPP

#include "core/sql_utils.hpp"
#include "duckdb.hpp"
#include "duckdb/parser/parser_options.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include "duckdb/parser/statement/select_statement.hpp"

namespace duckdb {

// The query of a view as a parse tree. A refresh runs it over other rows than the view holds: the changes of a
// source, its rows of some keys, or an earlier state of it. It gets there by replacing a source and printing the
// result. A source is found as the binder finds it: a CTE hides a table of its name, and a name in a string, a
// comment or an expression is no source.
class StoredQuery {
public:
	// Parses `sql` with the builtin grammar and the session's expression depth. Not Valid() when it is not one
	// SELECT statement.
	StoredQuery(ClientContext &context, const string &sql);
	// Parses `sql` as the session does: its settings decide what `/` and `~` mean. A refresh reads its view this
	// way, because it prints the tree as the view's query and the session then runs that text.
	static StoredQuery ParseAsSession(ClientContext &context, const string &sql);

	bool Valid() const {
		return statement != nullptr;
	}
	StoredQuery Copy() const;
	// The tree, for a caller that inspects or changes more than a source.
	SelectStatement &Statement() {
		return *statement;
	}

	// Whether a table that a query reads as `read` is `source`: the parts of `source` are the last parts of `read`.
	// So `t` names `s.t` and `c.s.t`, and `s.t` does not name `t`.
	static bool NamesSource(const QualifiedName &read, const QualifiedName &source);
	// The name the query reads `source` by in its read numbered `occurrence`, in the order the reads are found, or an
	// empty name when it has no such read.
	QualifiedName FindSource(const QualifiedName &source, idx_t occurrence = 0) const;
	// The number of reads of `source`: none in a query that is not Valid().
	idx_t CountSource(const QualifiedName &source) const;
	// Replaces every read of `source` with `relation`, a table name or a query in parentheses, and returns their
	// number. The replacement keeps the alias of the read, or gets the table's name as its alias, so a column that
	// is qualified with either still binds. A time travel clause goes: `relation` says which rows to read.
	idx_t ReplaceSource(const QualifiedName &source, const string &relation);
	// Replaces the read numbered `occurrence` alone, as ReplaceSource does. False when the query has no such read,
	// or is not Valid().
	bool ReplaceSourceOccurrence(const QualifiedName &source, idx_t occurrence, const string &relation);
	// One copy of the query for each read of `source`, in the order the reads are found, with `relation` in the
	// place of that read alone. A self-join gets two copies, each with the other arm as it was.
	vector<StoredQuery> ReplaceEachSource(const QualifiedName &source, const string &relation) const;
	// Adds a filter to the reads of a source: SqlUtils::TryAddSingleSourceFilter and SqlUtils::AddSourceFilters say
	// to which. False when they add none, or the query is not Valid().
	bool TryAddSingleSourceFilter(const QualifiedName &source, const optional<QualifiedName> &public_source,
	                              const std::function<string(const string &)> &predicate);
	bool AddSourceFilters(const vector<SqlUtils::SourceFilter> &filters);
	// Whether a query node has a LIMIT, OFFSET or LIMIT PERCENT. True for a query that is not Valid(): a caller
	// asks before it narrows a source, and must not narrow one of a query it cannot read.
	bool HasRowLimit(bool *has_set_operation = nullptr) const;

	string ToSQL() const;

private:
	StoredQuery(unique_ptr<SelectStatement> statement, const ParserOptions &options);
	unique_ptr<TableRef> ParseRelation(const string &relation) const;
	// Replaces the reads of `source` with copies of `relation`, or only the read numbered `only`.
	idx_t ReplaceReads(const QualifiedName &source, TableRef &relation, optional_idx only);

	unique_ptr<SelectStatement> statement;
	// A replacement is parsed as the query was.
	ParserOptions options;
};

} // namespace duckdb

#endif
