#ifndef METADATA_WRITES_HPP
#define METADATA_WRITES_HPP

#include "core/sql_utils.hpp"
#include "duckdb.hpp"

namespace duckdb {

struct MetadataLocation;

// What a metadata write stores in a column: a constant, or an expression that the writing statement evaluates, such as
// the watermark of the rows its transaction sees.
struct MetadataValue {
	MetadataValue(Value constant) : constant(std::move(constant)) { // NOLINT: assignments read as column and value
	}
	MetadataValue(string text) : constant(std::move(text)) { // NOLINT: as above
	}
	static MetadataValue Expression(string sql);
	// NULL when `text` is empty.
	static MetadataValue OptionalText(const string &text);

	bool IsConstant() const {
		return expression.empty();
	}
	string ToSQL(SqlDialect dialect) const;

	Value constant;
	string expression;
};

// Columns that must equal the given strings byte for byte, whatever collation the session uses.
using MetadataKeys = vector<pair<string, string>>;

struct MetadataUpdate {
	MetadataUpdate(string table, MetadataKeys keys) : table(std::move(table)), keys(std::move(keys)) {
	}
	static MetadataUpdate View(const string &view_name);
	// The row that connects a view to one of its sources.
	static MetadataUpdate Source(const string &view_name, const string &source_name);

	MetadataUpdate &Set(string column, MetadataValue value);
	// The statement that updates `target`, the reference of the table in some metadata location.
	string ToSQL(const string &target, SqlDialect dialect = SqlDialect::DUCKDB) const;
	string ToSQL(const MetadataLocation &location) const;
	// Updates the row in the transaction of `context`, which sees rows and tables created earlier in it. Native
	// locations, constants and columns without an index only.
	void Apply(ClientContext &context, const MetadataLocation &location) const;

	string table;
	MetadataKeys keys;
	vector<pair<string, MetadataValue>> assignments;
};

// Registry deletions must participate in the caller's snapshot, rollback and
// local uniqueness bookkeeping, including DROP -> CREATE in one transaction.
void DeleteRegistryRows(ClientContext &context, TableCatalogEntry &entry,
                        const std::function<bool(DataChunk &, idx_t)> &matches);

struct MetadataDelete {
	// The rows of `table` that belong to a view.
	static MetadataDelete View(string table, const string &view_name) {
		return {std::move(table), {{"view_name", view_name}}};
	}

	string ToSQL(const string &target, SqlDialect dialect = SqlDialect::DUCKDB) const;
	string ToSQL(const MetadataLocation &location) const;
	// Deletes from the table of the selected metadata location.
	string ToSQL() const {
		return ToSQL(table);
	}

	string table;
	MetadataKeys keys;
};

struct MetadataInsert {
	explicit MetadataInsert(string table) : table(std::move(table)) {
	}

	using Row = vector<pair<string, MetadataValue>>;
	// Every row names the same columns in the same order.
	void Add(Row row);
	string ToSQL(const string &target) const;
	// Statements that replace the rows with the same primary key. `replaced` selects those rows for a remote SQL
	// catalog, which has no INSERT OR REPLACE: CREATE publishes metadata last, so an interruption between its two
	// statements leaves no row for a half-created view.
	vector<string> ReplaceSQL(const MetadataLocation &location, const MetadataKeys &replaced) const;

	string table;
	vector<Row> rows;
};

} // namespace duckdb

#endif
