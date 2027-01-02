#include "core/stored_query.hpp"

#include "core/sql_utils.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"

namespace duckdb {

StoredQuery::StoredQuery(ClientContext &context, const string &sql) : options(SqlUtils::BuiltinParserOptions(context)) {
	statement = SqlUtils::TryParseSelect(sql, options);
}

StoredQuery StoredQuery::ParseAsSession(ClientContext &context, const string &sql) {
	Parser parser(context);
	return StoredQuery(SqlUtils::TryParseSelect(sql, parser), SqlUtils::BuiltinParserOptions(context));
}

StoredQuery::StoredQuery(unique_ptr<SelectStatement> statement_p, const ParserOptions &options)
    : statement(std::move(statement_p)), options(options) {
}

StoredQuery StoredQuery::Copy() const {
	return StoredQuery(statement ? unique_ptr_cast<SQLStatement, SelectStatement>(statement->Copy()) : nullptr,
	                   options);
}

bool StoredQuery::NamesSource(const QualifiedName &read, const QualifiedName &source) {
	auto &path = read.Path();
	auto &parts = source.Path();
	return !parts.empty() && path.size() >= parts.size() && std::equal(parts.rbegin(), parts.rend(), path.rbegin());
}

QualifiedName StoredQuery::FindSource(const QualifiedName &source, idx_t occurrence) const {
	QualifiedName found;
	idx_t reads = 0;
	SqlUtils::VisitSourceReferences(*statement, [&](BaseTableRef &table) {
		if (NamesSource(table.GetQualifiedName(), source) && reads++ == occurrence) {
			found = table.GetQualifiedName();
		}
	});
	return found;
}

idx_t StoredQuery::CountSource(const QualifiedName &source) const {
	idx_t reads = 0;
	if (statement) {
		SqlUtils::VisitSourceReferences(
		    *statement, [&](BaseTableRef &table) { reads += NamesSource(table.GetQualifiedName(), source); });
	}
	return reads;
}

unique_ptr<TableRef> StoredQuery::ParseRelation(const string &relation) const {
	auto parsed = SqlUtils::TryParseSelect("SELECT * FROM " + relation, options);
	if (!parsed || parsed->node->type != QueryNodeType::SELECT_NODE) {
		throw InternalException("OpenIVM cannot read a source from \"%s\"", relation);
	}
	return std::move(parsed->node->Cast<SelectNode>().from_table);
}

idx_t StoredQuery::ReplaceReads(const QualifiedName &source, TableRef &relation, optional_idx only) {
	idx_t reads = 0;
	idx_t replaced = 0;
	SqlUtils::RewriteSourceReferences(*statement, [&](unique_ptr<TableRef> &ref) {
		auto &table = ref->Cast<BaseTableRef>();
		if (!NamesSource(table.GetQualifiedName(), source)) {
			return;
		}
		if (only.IsValid() && reads++ != only.GetIndex()) {
			return;
		}
		auto read = relation.Copy();
		read->alias = table.alias.empty() ? table.Table() : table.alias;
		read->column_name_alias = std::move(table.column_name_alias);
		read->sample = std::move(table.sample);
		ref = std::move(read);
		replaced++;
	});
	return replaced;
}

idx_t StoredQuery::ReplaceSource(const QualifiedName &source, const string &relation) {
	return ReplaceReads(source, *ParseRelation(relation), optional_idx());
}

bool StoredQuery::ReplaceSourceOccurrence(const QualifiedName &source, idx_t occurrence, const string &relation) {
	return statement && ReplaceReads(source, *ParseRelation(relation), occurrence) == 1;
}

vector<StoredQuery> StoredQuery::ReplaceEachSource(const QualifiedName &source, const string &relation) const {
	auto replacement = ParseRelation(relation);
	vector<StoredQuery> variants;
	auto reads = CountSource(source);
	variants.reserve(reads);
	for (idx_t read = 0; read < reads; read++) {
		variants.push_back(Copy());
		variants.back().ReplaceReads(source, *replacement, read);
	}
	return variants;
}

bool StoredQuery::TryAddSingleSourceFilter(const QualifiedName &source, const optional<QualifiedName> &public_source,
                                           const std::function<string(const string &)> &predicate) {
	return statement && SqlUtils::TryAddSingleSourceFilter(*statement, source, public_source, predicate);
}

bool StoredQuery::AddSourceFilters(const vector<SqlUtils::SourceFilter> &filters) {
	return statement && SqlUtils::AddSourceFilters(*statement, filters);
}

bool StoredQuery::HasRowLimit(bool *has_set_operation) const {
	if (statement) {
		return SqlUtils::HasRowLimit(*statement, has_set_operation);
	}
	if (has_set_operation) {
		*has_set_operation = false;
	}
	return true;
}

string StoredQuery::ToSQL() const {
	return statement->ToString();
}

} // namespace duckdb
