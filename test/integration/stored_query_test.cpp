// What StoredQuery takes for a source of a view's query, and what it puts in its place.
#include "duckdb.hpp"
#include "core/stored_query.hpp"
#include <iostream>

using namespace duckdb;

static void Check(bool condition, const string &message) {
	if (!condition) {
		throw InvalidInputException(message);
	}
}

// Replaces `source` in `sql` and compares the result with `expected`, both as DuckDB prints them.
static void CheckReplace(ClientContext &context, const string &sql, const string &source, const string &relation,
                         idx_t reads, const string &expected) {
	StoredQuery query(context, sql);
	Check(query.Valid(), "cannot parse: " + sql);
	auto name = QualifiedName::Parse(source);
	Check(query.CountSource(name) == reads, "expected " + to_string(reads) + " reads of " + source + " in: " + sql +
	                                            ", found " + to_string(query.CountSource(name)));
	auto replaced = query.ReplaceSource(name, relation);
	Check(replaced == reads, "expected " + to_string(reads) + " replaced reads of " + source + " in: " + sql +
	                             ", replaced " + to_string(replaced));
	StoredQuery wanted(context, expected);
	Check(wanted.Valid(), "cannot parse: " + expected);
	Check(query.ToSQL() == wanted.ToSQL(),
	      "replacing " + source + " in: " + sql + "\n   gave: " + query.ToSQL() + "\n wanted: " + wanted.ToSQL());
	Check(query.CountSource(name) == 0, "a read of " + source + " remains in: " + query.ToSQL());
}

// Replaces each read of `source` in a copy of its own and compares the copies, in order, with `expected`.
static void CheckReplaceEach(ClientContext &context, const string &sql, const string &source, const string &relation,
                             const vector<string> &expected) {
	StoredQuery query(context, sql);
	Check(query.Valid(), "cannot parse: " + sql);
	auto before = query.ToSQL();
	auto variants = query.ReplaceEachSource(QualifiedName::Parse(source), relation);
	Check(variants.size() == expected.size(),
	      "expected " + to_string(expected.size()) + " variants of: " + sql + ", found " + to_string(variants.size()));
	for (idx_t i = 0; i < expected.size(); i++) {
		StoredQuery wanted(context, expected[i]);
		Check(wanted.Valid(), "cannot parse: " + expected[i]);
		Check(variants[i].ToSQL() == wanted.ToSQL(), "variant " + to_string(i) + " of: " + sql + "\n   gave: " +
		                                                 variants[i].ToSQL() + "\n wanted: " + wanted.ToSQL());
	}
	Check(query.ToSQL() == before, "replacing in copies changed the query itself: " + sql);
}

int main() {
	try {
		DuckDB db(nullptr);
		Connection con(db);
		auto &context = *con.context;

		// A read keeps its alias, or gets the name of its table as one.
		CheckReplace(context, "SELECT t.k FROM t", "t", "(SELECT * FROM d)", 1,
		             "SELECT t.k FROM (SELECT * FROM d) AS t");
		CheckReplace(context, "SELECT x.k FROM t AS x", "t", "(SELECT * FROM d)", 1,
		             "SELECT x.k FROM (SELECT * FROM d) AS x");
		CheckReplace(context, "SELECT t.k FROM t", "t", "c.s.d", 1, "SELECT t.k FROM c.s.d AS t");
		CheckReplace(context, "SELECT a FROM t AS x(a, b)", "t", "(SELECT * FROM d)", 1,
		             "SELECT a FROM (SELECT * FROM d) AS x(a, b)");
		// The relation says which rows to read, so a time travel clause goes.
		CheckReplace(context, "SELECT k FROM t AT (VERSION => 3)", "t", "(SELECT * FROM d)", 1,
		             "SELECT k FROM (SELECT * FROM d) AS t");
		CheckReplace(context, "SELECT k FROM t TABLESAMPLE RESERVOIR(5 ROWS)", "t", "d", 1,
		             "SELECT k FROM d AS t TABLESAMPLE RESERVOIR(5 ROWS)");

		// Every read is replaced: in a join, a set operation, a CTE, a subquery of FROM and of an expression.
		CheckReplace(context, "SELECT * FROM t a JOIN t b ON a.k = b.k", "t", "d", 2,
		             "SELECT * FROM d AS a JOIN d AS b ON a.k = b.k");
		CheckReplace(context, "SELECT k FROM t UNION ALL SELECT k FROM u", "t", "d", 1,
		             "SELECT k FROM d AS t UNION ALL SELECT k FROM u");
		CheckReplace(context, "WITH c AS (SELECT k FROM t) SELECT k FROM c, (SELECT k FROM t) AS s", "t", "d", 2,
		             "WITH c AS (SELECT k FROM d AS t) SELECT k FROM c, (SELECT k FROM d AS t) AS s");
		CheckReplace(context, "SELECT k, EXISTS (SELECT 1 FROM t WHERE t.k = u.k) FROM u", "t", "d", 1,
		             "SELECT k, EXISTS (SELECT 1 FROM d AS t WHERE t.k = u.k) FROM u");

		// A CTE hides a table of its name from the queries after it, but not from its own body.
		CheckReplace(context, "WITH t AS (SELECT k FROM t WHERE k > 0) SELECT k FROM t", "t", "d", 1,
		             "WITH t AS (SELECT k FROM d AS t WHERE k > 0) SELECT k FROM t");
		// A qualified name is never a CTE.
		CheckReplace(context, "WITH t AS (SELECT 1 AS k) SELECT t.k FROM t JOIN s.t AS o ON t.k = o.k", "t", "d", 1,
		             "WITH t AS (SELECT 1 AS k) SELECT t.k FROM t JOIN d AS o ON t.k = o.k");

		// A name in a string, in a comment or after FROM in an expression is no read.
		CheckReplace(context,
		             "SELECT k, 'from t' AS s, EXTRACT(year FROM t) AS y /* from t */ FROM u -- join t\n"
		             "WHERE t IS DISTINCT FROM t",
		             "t", "d", 0,
		             "SELECT k, 'from t' AS s, EXTRACT(year FROM t) AS y FROM u WHERE t IS DISTINCT FROM t");

		// The parts of the source are the last parts of the read, whatever their case.
		CheckReplace(context, "SELECT * FROM t, s.t, c.s.t, c.other.t, s.T", "s.t", "d", 3,
		             "SELECT * FROM t, d AS t, d AS t, c.other.t, d AS \"T\"");
		CheckReplace(context, "SELECT * FROM \"My Table\" JOIN s.\"My Table\" AS o USING (k)", "\"My Table\"", "d", 2,
		             "SELECT * FROM d AS \"My Table\" JOIN d AS o USING (k)");

		StoredQuery query(context, "WITH t AS (SELECT k FROM c.s.t) SELECT k FROM t JOIN s.u ON true");
		Check(query.FindSource(QualifiedName::Parse("t")).ToString() == "c.s.t", "the first read of t is c.s.t");
		Check(query.FindSource(QualifiedName::Parse("u")).ToString() == "s.u", "the first read of u is s.u");
		Check(query.FindSource(QualifiedName::Parse("c.s.u")).Path().empty(), "no read is named c.s.u");

		// A copy is a tree of its own.
		auto copy = query.Copy();
		Check(copy.ReplaceSource(QualifiedName::Parse("t"), "d") == 1, "the copy reads t once");
		Check(query.CountSource(QualifiedName::Parse("t")) == 1, "the original still reads t");

		// One copy for each read, with the other reads as they were: each arm of a self-join, a CTE and the
		// query that follows it, a subquery of an expression.
		CheckReplaceEach(context, "SELECT * FROM t a JOIN t b ON a.k = b.k", "t", "(SELECT * FROM d)",
		                 {"SELECT * FROM (SELECT * FROM d) AS a JOIN t b ON a.k = b.k",
		                  "SELECT * FROM t a JOIN (SELECT * FROM d) AS b ON a.k = b.k"});
		CheckReplaceEach(context, "WITH c AS (SELECT k FROM t) SELECT k FROM c JOIN s.t AS o USING (k)", "t", "d",
		                 {"WITH c AS (SELECT k FROM d AS t) SELECT k FROM c JOIN s.t AS o USING (k)",
		                  "WITH c AS (SELECT k FROM t) SELECT k FROM c JOIN d AS o USING (k)"});
		CheckReplaceEach(context, "SELECT k FROM t WHERE k IN (SELECT k FROM t AS i)", "t", "d",
		                 {"SELECT k FROM d AS t WHERE k IN (SELECT k FROM t AS i)",
		                  "SELECT k FROM t WHERE k IN (SELECT k FROM d AS i)"});
		// Only the replaced read loses its time travel clause.
		CheckReplaceEach(context, "SELECT * FROM t AT (VERSION => 3) JOIN t AS o AT (VERSION => 4) USING (k)", "t", "d",
		                 {"SELECT * FROM d AS t JOIN t AS o AT (VERSION => 4) USING (k)",
		                  "SELECT * FROM t AT (VERSION => 3) JOIN d AS o USING (k)"});
		// A CTE that hides the table is read once, and a query that does not read the table has no variant.
		CheckReplaceEach(context, "WITH t AS (SELECT k FROM t) SELECT k FROM t", "t", "d",
		                 {"WITH t AS (SELECT k FROM d AS t) SELECT k FROM t"});
		CheckReplaceEach(context, "SELECT k FROM u", "t", "d", {});

		Check(!StoredQuery(context, "SELECT (").Valid(), "a syntax error is no query");
		Check(!StoredQuery(context, "SELECT 1; SELECT 2").Valid(), "two statements are no query");
		Check(!StoredQuery(context, "DELETE FROM t").Valid(), "a DELETE is no query");
		Check(!StoredQuery(context, "SELECT (").Copy().Valid(), "a copy of no query is no query");

		// Read as the session does, `/` and `~` mean what its settings say. The builtin grammar ignores them.
		for (auto setting : {"SET integer_division = true", "SET regex_match_operator_semantics = 'full'"}) {
			auto set = con.Query(setting);
			Check(!set->HasError(), set->GetError());
		}
		string operators = "SELECT a / 2, b ~ 'x' FROM t";
		auto as_session = StoredQuery::ParseAsSession(context, operators).ToSQL();
		Check(StringUtil::Contains(as_session, "//") && StringUtil::Contains(as_session, "regexp_full_match"),
		      "the session divides integers and matches the whole string: " + as_session);
		auto builtin = StoredQuery(context, operators).ToSQL();
		Check(!StringUtil::Contains(builtin, "//") && !StringUtil::Contains(builtin, "regexp_full_match"),
		      "the builtin grammar ignores the session's settings: " + builtin);
		Check(!StoredQuery::ParseAsSession(context, "SELECT (").Valid(), "a syntax error is no query for a session");
	} catch (std::exception &ex) {
		std::cerr << ErrorData(ex).Message() << "\n";
		return 1;
	}
	std::cout << "PASS\n";
	return 0;
}
