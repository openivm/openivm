#include "core/stored_query.hpp"

#include "core/sql_utils.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"

namespace duckdb {

StoredQuery::StoredQuery(ClientContext &context, const string &sql) : options(SqlUtils::BuiltinParserOptions(context)) {
	statement = SqlUtils::TryParseSelect(sql, options);
}

StoredQuery::StoredQuery(unique_ptr<SelectStatement> statement_p, const ParserOptions &options)
    : statement(std::move(statement_p)), options(options) {
}

StoredQuery StoredQuery::Copy() const {
	return StoredQuery(unique_ptr_cast<SQLStatement, SelectStatement>(statement->Copy()), options);
}

bool StoredQuery::NamesSource(const QualifiedName &read, const QualifiedName &source) {
	auto &path = read.Path();
	auto &parts = source.Path();
	return !parts.empty() && path.size() >= parts.size() && std::equal(parts.rbegin(), parts.rend(), path.rbegin());
}

QualifiedName StoredQuery::FindSource(const QualifiedName &source) {
	QualifiedName found;
	SqlUtils::VisitSourceReferences(*statement, [&](BaseTableRef &table) {
		if (found.Path().empty() && NamesSource(table.GetQualifiedName(), source)) {
			found = table.GetQualifiedName();
		}
	});
	return found;
}

idx_t StoredQuery::CountSource(const QualifiedName &source) {
	idx_t reads = 0;
	SqlUtils::VisitSourceReferences(
	    *statement, [&](BaseTableRef &table) { reads += NamesSource(table.GetQualifiedName(), source); });
	return reads;
}

idx_t StoredQuery::ReplaceSource(const QualifiedName &source, const string &relation) {
	auto parsed = SqlUtils::TryParseSelect("SELECT * FROM " + relation, options);
	if (!parsed || parsed->node->type != QueryNodeType::SELECT_NODE) {
		throw InternalException("OpenIVM cannot read a source from \"%s\"", relation);
	}
	auto &replacement = *parsed->node->Cast<SelectNode>().from_table;
	idx_t replaced = 0;
	SqlUtils::RewriteSourceReferences(*statement, [&](unique_ptr<TableRef> &ref) {
		auto &table = ref->Cast<BaseTableRef>();
		if (!NamesSource(table.GetQualifiedName(), source)) {
			return;
		}
		auto read = replacement.Copy();
		read->alias = table.alias.empty() ? table.Table() : table.alias;
		read->column_name_alias = std::move(table.column_name_alias);
		read->sample = std::move(table.sample);
		ref = std::move(read);
		replaced++;
	});
	return replaced;
}

string StoredQuery::ToSQL() const {
	return statement->ToString();
}

} // namespace duckdb
