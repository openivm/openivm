#include "core/sql_utils.hpp"

#include "core/openivm_constants.hpp"
#include "duckdb.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/keyword_helper.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/query_node/cte_node.hpp"
#include "duckdb/parser/query_node/recursive_cte_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/pivotref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/storage/data_table.hpp"
#include "lpts_sql_scanner.hpp"

#include <cctype>
#include <cstring>
#include <regex>

namespace duckdb {

string SqlUtils::NegativeZeroSQL(const string &value) {
	return "CASE WHEN (" + value + ") = 0 THEN concat(" + value + ", '') LIKE '-%' ELSE FALSE END";
}

string SqlUtils::NegativeZeroSQL(const string &value, SqlDialect dialect) {
	if (dialect != SqlDialect::DUCKDB) {
		return NegativeZeroSQL(value);
	}
	return "CASE WHEN (" + value + ") = 0 THEN signbit(" + value + ") ELSE FALSE END";
}

string SqlUtils::FloatingRepresentativeSQL(const string &value, const string &negative_count,
                                           const string &total_count) {
	return "CASE WHEN (" + value + ") = 0 THEN CASE WHEN " + negative_count + " = 0 THEN abs(" + value + ") WHEN " +
	       negative_count + " = " + total_count + " THEN -abs(" + value + ") ELSE " + value + " END ELSE " + value +
	       " END";
}

string SqlUtils::ValueIdentitySQL(const string &value, const LogicalType &type, const string &default_collation) {
	if (type.IsFloating()) {
		return NegativeZeroSQL(value);
	}
	if (type.id() == LogicalTypeId::VARCHAR &&
	    (!StringType::GetCollation(type).empty() || !default_collation.empty())) {
		return "unhex(hex(" + value + "))";
	}
	return EqualityCanHideValueIdentity(type) ? "openivm_internal_value_key(" + value + ")" : "";
}

bool SqlUtils::EqualityCanHideValueIdentity(const LogicalType &type) {
	return TypeVisitor::Contains(type, [](const LogicalType &child) {
		return child.id() == LogicalTypeId::VARIANT || child.id() == LogicalTypeId::INTERVAL || child.IsFloating();
	});
}

void SqlUtils::CopySessionSetting(ClientContext &from, ClientContext &to, const string &name) {
	auto &db_config = DBConfig::GetConfig(to);
	ExtensionOption option;
	if (!db_config.TryGetExtensionOption(Identifier(name), option) || !option.setting_index.IsValid()) {
		return;
	}
	Value value;
	if (from.TryGetCurrentSetting(Identifier(name), value) && !value.IsNull()) {
		to.config.user_settings.SetUserSetting(option.setting_index.GetIndex(), value);
	} else {
		to.config.user_settings.ClearSetting(option.setting_index.GetIndex());
	}
}

// A `BaseTableRef` whose unqualified name matches a CTE visible at that point is a reference to
// the CTE, not a scan of a same-named relation, so it must never be treated as an unpinned scan.
struct SourceRefVisitor {
	const std::function<void(unique_ptr<TableRef> &)> &callback;
	case_insensitive_set_t cte_names;
	// Optionally called for every query node, including CTE bodies, set-operation arms and subqueries.
	const std::function<void(QueryNode &)> *node_callback = nullptr;
};

static void SourceVisitQueryNode(QueryNode &node, const SourceRefVisitor &visitor);

static void SourceVisitExpression(ParsedExpression &expression, const SourceRefVisitor &visitor) {
	if (expression.GetExpressionClass() == ExpressionClass::SUBQUERY) {
		auto &subquery = expression.Cast<SubqueryExpression>();
		if (subquery.Subquery() && subquery.Subquery()->node) {
			SourceVisitQueryNode(*subquery.Subquery()->node, visitor);
		}
	}
	ParsedExpressionIterator::EnumerateChildren(
	    expression, [&](ParsedExpression &child) { SourceVisitExpression(child, visitor); });
}

static void SourceVisitTableRef(unique_ptr<TableRef> &ref, const SourceRefVisitor &visitor) {
	switch (ref->type) {
	case TableReferenceType::BASE_TABLE: {
		auto &base_table = ref->Cast<BaseTableRef>();
		bool unqualified = base_table.GetQualifiedName().Catalog().GetIdentifierName().empty() &&
		                   base_table.GetQualifiedName().Schema().GetIdentifierName().empty();
		if (unqualified && visitor.cte_names.find(base_table.Table().GetIdentifierName()) != visitor.cte_names.end()) {
			break;
		}
		visitor.callback(ref);
		break;
	}
	case TableReferenceType::JOIN: {
		auto &join = ref->Cast<JoinRef>();
		if (join.left) {
			SourceVisitTableRef(join.left, visitor);
		}
		if (join.right) {
			SourceVisitTableRef(join.right, visitor);
		}
		if (join.condition) {
			SourceVisitExpression(*join.condition, visitor);
		}
		break;
	}
	case TableReferenceType::SUBQUERY: {
		auto &subquery = ref->Cast<SubqueryRef>();
		if (subquery.subquery && subquery.subquery->node) {
			SourceVisitQueryNode(*subquery.subquery->node, visitor);
		}
		break;
	}
	case TableReferenceType::PIVOT: {
		auto &pivot = ref->Cast<PivotRef>();
		if (pivot.source) {
			SourceVisitTableRef(pivot.source, visitor);
		}
		for (auto &aggregate : pivot.aggregates) {
			SourceVisitExpression(*aggregate, visitor);
		}
		break;
	}
	case TableReferenceType::EXPRESSION_LIST:
	case TableReferenceType::TABLE_FUNCTION: {
		ParsedExpressionIterator::EnumerateTableRefChildren(*ref, [&](unique_ptr<ParsedExpression> &expression) {
			if (expression) {
				SourceVisitExpression(*expression, visitor);
			}
		});
		if (ref->type == TableReferenceType::TABLE_FUNCTION) {
			auto &function = ref->Cast<TableFunctionRef>();
			if (function.subquery && function.subquery->node) {
				SourceVisitQueryNode(*function.subquery->node, visitor);
			}
		}
		break;
	}
	default:
		break;
	}
}

static void SourceVisitQueryNode(QueryNode &node, const SourceRefVisitor &visitor) {
	if (visitor.node_callback) {
		(*visitor.node_callback)(node);
	}
	// Each CTE body sees preceding siblings, but not its own name.
	SourceRefVisitor scoped {visitor.callback, visitor.cte_names, visitor.node_callback};
	for (auto &cte : node.cte_map.map) {
		if (cte.second->query_node && cte.second->query_node) {
			SourceVisitQueryNode(*cte.second->query_node, scoped);
		}
		scoped.cte_names.insert(cte.first.GetIdentifierName());
	}
	switch (node.type) {
	case QueryNodeType::SELECT_NODE: {
		auto &select = node.Cast<SelectNode>();
		if (select.from_table) {
			SourceVisitTableRef(select.from_table, scoped);
		}
		auto visit = [&](unique_ptr<ParsedExpression> &expression) {
			if (expression) {
				SourceVisitExpression(*expression, scoped);
			}
		};
		for (auto &expression : select.select_list) {
			visit(expression);
		}
		for (auto &expression : select.groups.group_expressions) {
			visit(expression);
		}
		visit(select.where_clause);
		visit(select.having);
		visit(select.qualify);
		break;
	}
	case QueryNodeType::SET_OPERATION_NODE: {
		auto &set_operation = node.Cast<SetOperationNode>();
		for (auto &child : set_operation.children) {
			if (child) {
				SourceVisitQueryNode(*child, scoped);
			}
		}
		break;
	}
	case QueryNodeType::RECURSIVE_CTE_NODE: {
		auto &recursive_cte = node.Cast<RecursiveCTENode>();
		SourceRefVisitor recursive_scope {visitor.callback, scoped.cte_names, visitor.node_callback};
		recursive_scope.cte_names.insert(recursive_cte.ctename.GetIdentifierName());
		if (recursive_cte.left) {
			SourceVisitQueryNode(*recursive_cte.left, recursive_scope);
		}
		if (recursive_cte.right) {
			SourceVisitQueryNode(*recursive_cte.right, recursive_scope);
		}
		break;
	}
	case QueryNodeType::CTE_NODE: {
		auto &cte = node.Cast<CTENode>();
		if (cte.query) {
			SourceVisitQueryNode(*cte.query, scoped);
		}
		if (cte.child) {
			SourceRefVisitor child_scope {visitor.callback, scoped.cte_names, visitor.node_callback};
			child_scope.cte_names.insert(cte.ctename.GetIdentifierName());
			SourceVisitQueryNode(*cte.child, child_scope);
		}
		break;
	}
	default:
		break;
	}
	ParsedExpressionIterator::EnumerateQueryNodeModifiers(node, [&](unique_ptr<ParsedExpression> &expression) {
		if (expression) {
			SourceVisitExpression(*expression, scoped);
		}
	});
}

static void SourceVisitStatement(SQLStatement &statement, const SourceRefVisitor &visitor) {
	switch (statement.type) {
	case StatementType::SELECT_STATEMENT: {
		auto &select = statement.Cast<SelectStatement>();
		if (select.node) {
			SourceVisitQueryNode(*select.node, visitor);
		}
		break;
	}
	case StatementType::CREATE_STATEMENT: {
		auto &create = statement.Cast<CreateStatement>();
		if (create.info && create.info->type == CatalogType::TABLE_ENTRY) {
			auto &table_info = create.info->Cast<CreateTableInfo>();
			if (table_info.query && table_info.query->node) {
				SourceVisitQueryNode(*table_info.query->node, visitor);
			}
		}
		break;
	}
	case StatementType::INSERT_STATEMENT: {
		auto &insert = statement.Cast<InsertStatement>();
		if (insert.node->select_statement && insert.node->select_statement->node) {
			SourceVisitQueryNode(*insert.node->select_statement->node, visitor);
		}
		break;
	}
	default:
		break;
	}
}

void SqlUtils::RewriteSourceReferences(SQLStatement &statement,
                                       const std::function<void(unique_ptr<TableRef> &)> &callback) {
	SourceVisitStatement(statement, SourceRefVisitor {callback, {}});
}

void SqlUtils::VisitSourceReferences(SQLStatement &statement, const std::function<void(BaseTableRef &)> &callback) {
	RewriteSourceReferences(statement, [&](unique_ptr<TableRef> &ref) { callback(ref->Cast<BaseTableRef>()); });
}

bool SqlUtils::ReplaceWindowRankForKeyDiscovery(SelectStatement &statement) {
	unique_ptr<ParsedExpression> *rank = nullptr;
	idx_t windows = 0;
	bool preserves_rank_name = false;
	unordered_map<const QueryNode *, idx_t> cte_alias_counts;
	const std::function<void(unique_ptr<TableRef> &)> ignore_refs = [](unique_ptr<TableRef> &) {
	};
	const std::function<void(QueryNode &)> find_rank = [&](QueryNode &node) {
		for (auto &cte : node.cte_map.map) {
			cte_alias_counts.emplace(cte.second->query_node.get(), cte.second->aliases.size());
		}
		if (node.type != QueryNodeType::SELECT_NODE) {
			return;
		}
		auto &select_list = node.Cast<SelectNode>().select_list;
		for (idx_t i = 0; i < select_list.size(); i++) {
			auto &expr = select_list[i];
			ParsedExpressionIterator::VisitExpressionClass(*expr, ExpressionClass::WINDOW,
			                                               [&](const ParsedExpression &) { windows++; });
			if (expr->GetExpressionType() == ExpressionType::WINDOW_ROW_NUMBER) {
				auto cte = cte_alias_counts.find(&node);
				preserves_rank_name = !expr->GetAlias().empty() || (cte != cte_alias_counts.end() && i < cte->second);
				rank = &expr;
			}
		}
	};
	SourceVisitStatement(statement, SourceRefVisitor {ignore_refs, {}, &find_rank});
	if (!rank || windows != 1 || !preserves_rank_name) {
		return false;
	}
	auto first_rank = ConstantExpression::FromValue(Value::BIGINT(1));
	first_rank->SetAlias((*rank)->GetAlias());
	*rank = std::move(first_rank);
	return true;
}

bool SqlUtils::HasRowLimit(const string &query_sql) {
	auto statement = TryParseSelect(query_sql);
	if (!statement) {
		// Unknown shape: report a limit, which only disables optimizations.
		return true;
	}
	bool found = false;
	const std::function<void(unique_ptr<TableRef> &)> ignore_refs = [](unique_ptr<TableRef> &) {
	};
	const std::function<void(QueryNode &)> find_limit = [&](QueryNode &node) {
		for (auto &modifier : node.modifiers) {
			found = found || modifier->type == ResultModifierType::LIMIT_MODIFIER ||
			        modifier->type == ResultModifierType::LEGACY_LIMIT_PERCENT_MODIFIER;
		}
	};
	SourceRefVisitor visitor {ignore_refs, {}, &find_limit};
	SourceVisitStatement(*statement, visitor);
	return found;
}

static constexpr const char *CAST_EXPRESSION_PREFIX = "openivm_expr:";
static constexpr const char *CAST_COLUMN_PLACEHOLDER = "{openivm_column}";

static bool IsIdentifierChar(char c) {
	return static_cast<unsigned char>(c) >= 128 || std::isalnum(static_cast<unsigned char>(c)) || c == '_' || c == '$';
}

// Trim whitespace without stripping non-ASCII identifier bytes on signed-char builds.
string SqlUtils::TrimSQLFragment(const string &input) {
	idx_t start = 0;
	while (start < input.size() && std::isspace(static_cast<unsigned char>(input[start]))) {
		start++;
	}
	idx_t end = input.size();
	while (end > start && std::isspace(static_cast<unsigned char>(input[end - 1]))) {
		end--;
	}
	return input.substr(start, end - start);
}

string SqlUtils::IdentifierEqualsSQL(const string &left, const string &right) {
	// SQL lower() folds Unicode, whereas StringUtil::CIEquals and catalog lookup
	// fold only A-Z. Preserve every other code point, including quoted identifiers.
	auto fold = [](const string &expression) {
		// A string literal (Value::ToSQLString) folds here instead of in every evaluation; quotes
		// inside it are doubled, so folding the SQL text folds exactly the literal's value.
		bool literal = expression.size() >= 2 && expression.front() == '\'' && expression.back() == '\'';
		for (idx_t i = 1; literal && i + 1 < expression.size(); i++) {
			if (expression[i] == '\'') {
				literal = i + 2 < expression.size() && expression[i + 1] == '\'';
				i++;
			}
		}
		if (literal) {
			string folded = expression;
			for (auto &c : folded) {
				if (c >= 'A' && c <= 'Z') {
					c = static_cast<char>(c - 'A' + 'a');
				}
			}
			return folded;
		}
		return "translate(" + expression + ", 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz')";
	};
	// An application collation must not widen physical identifier equality either.
	return "(" + fold(left) + " COLLATE \"binary\" = " + fold(right) + " COLLATE \"binary\")";
}

string SqlUtils::BuildCastSpec(const string &target_type, bool try_cast) {
	if (!try_cast) {
		return target_type;
	}
	return string(CAST_EXPRESSION_PREFIX) + "TRY_CAST(" + CAST_COLUMN_PLACEHOLDER + " AS " + target_type + ")";
}

string SqlUtils::ApplyCastSpec(const string &column_expression, const string &cast_spec) {
	if (cast_spec.empty()) {
		return column_expression;
	}
	if (!StringUtil::StartsWith(cast_spec, CAST_EXPRESSION_PREFIX)) {
		return "CAST(" + column_expression + " AS " + cast_spec + ")";
	}
	string expression = cast_spec.substr(strlen(CAST_EXPRESSION_PREFIX));
	auto placeholder = expression.find(CAST_COLUMN_PLACEHOLDER);
	if (placeholder == string::npos) {
		throw InternalException("OpenIVM cast expression is missing its column placeholder");
	}
	expression.replace(placeholder, strlen(CAST_COLUMN_PLACEHOLDER), column_expression);
	return expression;
}

string SqlUtils::ComposeCastSpecs(const string &outer_cast_spec, const string &inner_cast_spec) {
	if (outer_cast_spec.empty()) {
		return inner_cast_spec;
	}
	if (inner_cast_spec.empty()) {
		return outer_cast_spec;
	}
	string inner_expression = ApplyCastSpec(CAST_COLUMN_PLACEHOLDER, inner_cast_spec);
	return string(CAST_EXPRESSION_PREFIX) + ApplyCastSpec(inner_expression, outer_cast_spec);
}

struct IdentifierSegmentSpan {
	idx_t start;
	idx_t end;
	string value;
};

static bool ReadIdentifierSegmentSpan(const string &sql, idx_t &pos, IdentifierSegmentSpan &segment) {
	if (pos >= sql.size()) {
		return false;
	}
	segment.start = pos;
	segment.value.clear();
	if (sql[pos] == '"' || sql[pos] == '`') {
		auto quote = sql[pos++];
		while (pos < sql.size()) {
			if (sql[pos] == quote) {
				if (pos + 1 < sql.size() && sql[pos + 1] == quote) {
					segment.value += quote;
					pos += 2;
					continue;
				}
				pos++;
				segment.end = pos;
				return true;
			}
			segment.value += sql[pos++];
		}
		return false;
	}
	if (!(static_cast<unsigned char>(sql[pos]) >= 128 || std::isalpha(static_cast<unsigned char>(sql[pos])) ||
	      sql[pos] == '_')) {
		return false;
	}
	while (pos < sql.size() && IsIdentifierChar(sql[pos])) {
		segment.value += sql[pos++];
	}
	segment.end = pos;
	return true;
}

static bool ReadIdentifierSegment(const string &sql, idx_t &pos, string &segment) {
	IdentifierSegmentSpan span;
	if (!ReadIdentifierSegmentSpan(sql, pos, span)) {
		return false;
	}
	segment = std::move(span.value);
	return true;
}

vector<string> SqlUtils::ParseQualifiedIdentifier(const string &name) {
	vector<string> parts;
	idx_t pos = 0;
	while (true) {
		pos = SkipWhitespace(name, pos);
		string part;
		if (!ReadIdentifierSegment(name, pos, part)) {
			throw ParserException("Invalid qualified identifier '%s'", name);
		}
		parts.push_back(std::move(part));
		pos = SkipWhitespace(name, pos);
		if (pos == name.size()) {
			return parts;
		}
		if (name[pos++] != '.') {
			throw ParserException("Invalid qualified identifier '%s'", name);
		}
	}
}

static bool ReadQualifiedIdentifierSpans(const string &sql, idx_t start, idx_t &end,
                                         vector<IdentifierSegmentSpan> &segments) {
	idx_t pos = start;
	IdentifierSegmentSpan segment;
	if (!ReadIdentifierSegmentSpan(sql, pos, segment)) {
		return false;
	}
	segments.push_back(std::move(segment));
	while (pos < sql.size() && sql[pos] == '.') {
		idx_t next = pos + 1;
		IdentifierSegmentSpan next_segment;
		if (!ReadIdentifierSegmentSpan(sql, next, next_segment)) {
			break;
		}
		pos = next;
		segments.push_back(std::move(next_segment));
	}
	end = pos;
	return true;
}

vector<string> SqlUtils::ReadQualifiedIdentifier(const string &sql, idx_t start, idx_t &end) {
	vector<IdentifierSegmentSpan> spans;
	vector<string> parts;
	if (ReadQualifiedIdentifierSpans(sql, start, end, spans)) {
		for (auto &span : spans) {
			parts.push_back(std::move(span.value));
		}
	}
	return parts;
}

static bool QualifierMatches(const vector<IdentifierSegmentSpan> &segments, const unordered_set<string> &qualifiers) {
	if (segments.size() <= 1) {
		return false;
	}
	for (idx_t i = 0; i + 1 < segments.size(); i++) {
		if (qualifiers.count(StringUtil::Lower(segments[i].value))) {
			return true;
		}
	}
	return false;
}

void SqlUtils::WriteFile(const string &filename, bool append, const string &compiled_query) {
	LocalFileSystem fs;
	auto flags =
	    FileFlags::FILE_FLAGS_WRITE | (append ? FileFlags::FILE_FLAGS_FILE_CREATE | FileFlags::FILE_FLAGS_APPEND
	                                          : FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
	try {
		auto file = fs.OpenFile(filename, flags);
		auto output = compiled_query + "\n";
		auto output_bytes = NumericCast<int64_t>(output.size());
		if (fs.Write(*file, output.data(), output_bytes) != output_bytes) {
			throw IOException("short write");
		}
	} catch (const IOException &error) {
		throw IOException("OpenIVM could not write compiled SQL file '%s': %s. Create the directory set by "
		                  "openivm_files_path and check free space and permissions; relative paths use the process "
		                  "working directory.",
		                  filename, error.what());
	}
}

string SqlUtils::EscapeSingleQuotes(const string &input) {
	return StringUtil::Replace(input, "'", "''");
}

unique_ptr<SelectStatement> SqlUtils::TryParseSelect(const string &sql) {
	auto parser = Parser::GetBuiltinParser();
	try {
		parser.ParseQuery(sql);
	} catch (const ParserException &) {
		return nullptr;
	}
	if (parser.statements.size() != 1 || parser.statements[0]->type != StatementType::SELECT_STATEMENT) {
		return nullptr;
	}
	return unique_ptr_cast<SQLStatement, SelectStatement>(std::move(parser.statements[0]));
}

vector<string> SqlUtils::SplitSQLStatements(const string &sql) {
	vector<string> statements;
	idx_t start = 0;
	// Match DuckDB's own statement splitting, including dollar-quoted strings
	// and nested comments, rather than maintaining a second SQL lexer.
	for (auto &token : Parser::Tokenize(sql)) {
		if (token.type != SimplifiedTokenType::SIMPLIFIED_TOKEN_OPERATOR || sql[token.start] != ';') {
			continue;
		}
		auto statement = TrimSQLFragment(sql.substr(start, token.start - start));
		if (!statement.empty()) {
			statements.push_back(std::move(statement));
		}
		start = token.start + 1;
	}
	auto statement = TrimSQLFragment(sql.substr(start));
	if (!statement.empty()) {
		statements.push_back(std::move(statement));
	}
	return statements;
}

string SqlUtils::SQLStatementPreview(const string &statement) {
	auto trimmed = TrimSQLFragment(statement);
	string preview;
	bool in_space = false;
	for (auto c : trimmed) {
		if (std::isspace(static_cast<unsigned char>(c))) {
			if (!in_space && !preview.empty()) {
				preview += ' ';
				in_space = true;
			}
			continue;
		}
		preview += c;
		in_space = false;
		if (preview.size() >= 120) {
			preview += "...";
			break;
		}
	}
	return preview;
}

string SqlUtils::DeltaName(const string &name) {
	// Delta tables use the user-facing view name, not the internal data table name.
	// Strip openivm_data_ prefix if present (handles LPTS-generated SQL that references
	// the data table directly via VIEW expansion).
	static const string data_prefix(openivm::DATA_TABLE_PREFIX);
	if (name.size() > data_prefix.size() && name.rfind(data_prefix, 0) == 0) {
		return string(openivm::DELTA_PREFIX) + name.substr(data_prefix.size());
	}
	return string(openivm::DELTA_PREFIX) + name;
}

string SqlUtils::LastIdentifierPart(string name) {
	StringUtil::Trim(name);
	idx_t dot_pos = DConstants::INVALID_INDEX;
	bool in_quote = false;
	for (idx_t i = 0; i < name.size(); i++) {
		if (name[i] == '"') {
			in_quote = !in_quote;
			continue;
		}
		if (!in_quote && name[i] == '.') {
			dot_pos = i;
		}
	}
	if (dot_pos != DConstants::INVALID_INDEX) {
		name = name.substr(dot_pos + 1);
	}
	if (name.size() >= 2 && name.front() == '"' && name.back() == '"') {
		name = StringUtil::Replace(name.substr(1, name.size() - 2), "\"\"", "\"");
	}
	return name;
}

string SqlUtils::QualifiedPrefix(const string &catalog, const string &schema) {
	return QuoteIdentifier(catalog) + "." + QuoteIdentifier(schema) + ".";
}

vector<string> SqlUtils::ParseColumnList(const string &raw) {
	vector<string> columns;
	string input = raw;
	StringUtil::Trim(input);
	if (input.empty()) {
		return columns;
	}
	if (input.front() == '[') {
		size_t pos = 1;
		while (pos < input.size()) {
			while (pos < input.size() && (std::isspace(static_cast<unsigned char>(input[pos])) || input[pos] == ',')) {
				pos++;
			}
			if (pos >= input.size() || input[pos] == ']') {
				break;
			}
			if (input[pos] != '"') {
				return {};
			}
			pos++;
			string value;
			while (pos < input.size()) {
				char c = input[pos++];
				if (c == '\\' && pos < input.size()) {
					char esc = input[pos++];
					value += (esc == 'n') ? '\n' : esc;
					continue;
				}
				if (c == '"') {
					columns.push_back(value);
					break;
				}
				value += c;
			}
		}
		return columns;
	}

	size_t start = 0;
	while (start <= input.size()) {
		size_t end = input.find(',', start);
		string value = input.substr(start, end == string::npos ? string::npos : end - start);
		StringUtil::Trim(value);
		if ((value.size() >= 2 && value.front() == '"' && value.back() == '"') ||
		    (value.size() >= 2 && value.front() == '\'' && value.back() == '\'')) {
			value = value.substr(1, value.size() - 2);
		}
		if (!value.empty()) {
			columns.push_back(value);
		}
		if (end == string::npos) {
			break;
		}
		start = end + 1;
	}
	return columns;
}

string SqlUtils::JsonQuote(const string &value) {
	string result = "\"";
	for (char c : value) {
		if (c == '"' || c == '\\') {
			result += '\\';
			result += c;
		} else if (c == '\n') {
			result += "\\n";
		} else {
			result += c;
		}
	}
	result += '"';
	return result;
}

// Map each column through fn and join the results with sep.
template <class FUNC>
static string JoinEach(const vector<string> &columns, const string &sep, FUNC fn) {
	return StringUtil::Join(columns, columns.size(), sep, fn);
}

string SqlUtils::JsonArray(const vector<string> &values) {
	return "[" + JoinEach(values, ",", JsonQuote) + "]";
}

string SqlUtils::DuckLakeTableFunction(const string &function_name, const string &catalog, const string &schema,
                                       const string &table, int64_t last_snapshot_id, int64_t current_snapshot_id) {
	return function_name + "('" + EscapeValue(catalog) + "', '" + EscapeValue(schema) + "', '" + EscapeValue(table) +
	       "', " + to_string(last_snapshot_id) + ", " + to_string(current_snapshot_id) + ")";
}

string SqlUtils::DuckLakeChangesSQL(const string &select_list, const string &catalog, const string &schema,
                                    const string &table, int64_t last_snapshot_id, int64_t current_snapshot_id) {
	auto rows = [&](const char *function_name) {
		return "SELECT " + select_list + " FROM " +
		       DuckLakeTableFunction(function_name, catalog, schema, table, last_snapshot_id, current_snapshot_id);
	};
	return rows("ducklake_table_insertions") + " UNION ALL " + rows("ducklake_table_deletions");
}

string SqlUtils::CurrentDatabase(Connection &con) {
	// current_database() without planning a statement; empty when no database is attached.
	return DatabaseManager::TryGetDefaultDatabase(*con.context).GetIdentifierName();
}

string SqlUtils::RequireCurrentDatabase(Connection &con, const string &format) {
	try {
		return DatabaseManager::GetDefaultDatabase(*con.context).GetIdentifierName();
	} catch (std::exception &ex) {
		ErrorData error(ex);
		throw CatalogException(format, error.RawMessage());
	}
}

SessionLocation SqlUtils::SessionDefaultLocation(ClientContext &context) {
	auto &entry = ClientData::Get(context).catalog_search_path->GetDefault();
	return {entry.GetCatalog().empty() ? DatabaseManager::GetDefaultDatabase(context).GetIdentifierName()
	                                   : entry.GetCatalog().GetIdentifierName(),
	        entry.GetSchema().empty() ? string(DEFAULT_SCHEMA) : entry.GetSchema().GetIdentifierName()};
}

optional_idx SqlUtils::StorageRowCount(TableCatalogEntry &table) {
	if (!table.IsDuckTable()) {
		return optional_idx();
	}
	return table.Cast<DuckTableEntry>().GetStorage().GetTotalRows();
}

string SqlUtils::DeleteViewRowsSQL(const string &table, const string &view_name, const string &column) {
	return "DELETE FROM " + table + " WHERE " + column + " = '" + EscapeValue(view_name) + "'";
}

bool SqlUtils::IsDelta(const string &name) {
	static const string prefix(openivm::DELTA_PREFIX);
	return name.size() >= prefix.size() && name.rfind(prefix, 0) == 0;
}

vector<string> SqlUtils::WithoutMultiplicity(const vector<string> &columns) {
	vector<string> result;
	for (auto &column : columns) {
		if (column != openivm::MULTIPLICITY_COL) {
			result.push_back(column);
		}
	}
	return result;
}

string SqlUtils::JoinQuotedColumns(const vector<string> &columns) {
	return JoinEach(columns, ", ", [](const string &column) { return QuoteIdentifier(column); });
}

string SqlUtils::JoinQualifiedQuotedColumns(const vector<string> &columns, const string &alias) {
	return JoinEach(columns, ", ", [&](const string &c) { return alias + "." + QuoteIdentifier(c); });
}

string SqlUtils::JoinQualifiedAliasedColumns(const vector<string> &columns, const string &alias) {
	return JoinEach(columns, ", ", [&](const string &c) {
		auto column = QuoteIdentifier(c);
		return alias + "." + column + " AS " + column;
	});
}

string SqlUtils::BuildAllNullPredicate(const vector<string> &columns) {
	return JoinEach(columns, " AND ", [](const string &c) { return QuoteIdentifier(c) + " IS NULL"; });
}

string SqlUtils::BuildAnyNullPredicate(const vector<string> &columns, const string &prefix) {
	return JoinEach(columns, " OR ", [&](const string &c) { return prefix + QuoteIdentifier(c) + " IS NULL"; });
}

string SqlUtils::BuildRowRepetitionSQL(const string &count, const string &alias, SqlDialect dialect) {
	auto quoted_alias = DialectQuoteIdent(alias, dialect);
	auto bound = "CAST(" + count + " AS BIGINT)";
	if (dialect == SqlDialect::SPARK) {
		return " LATERAL VIEW explode(" + SparkRepetitionArraySQL(count) + ") " + quoted_alias + " AS `range`";
	}
	return " CROSS JOIN range(" + bound + ") " + quoted_alias;
}

string SqlUtils::SparkRepetitionArraySQL(const string &count) {
	auto bound = "CAST(" + count + " AS BIGINT)";
	// sequence(1, 0) descends instead of returning an empty array.
	return "CASE WHEN " + bound + " > 0 THEN sequence(CAST(1 AS BIGINT), " + bound + ") ELSE array() END";
}

string SqlUtils::BuildPreviousSourceRowsSQL(const string &current, const string &delta, const string &delta_ts_filter,
                                            const vector<string> &columns, const string &candidate_join) {
	const string alias = "openivm_scope_source";
	const string weight = alias + "." + openivm::MULTIPLICITY_COL;
	const string projection = columns.empty() ? alias + ".*" : JoinQualifiedQuotedColumns(columns, alias);
	auto delta_projection = projection;
	if (columns.empty()) {
		delta_projection += " EXCLUDE (" + string(openivm::MULTIPLICITY_COL) + ", " + openivm::TIMESTAMP_COL + ")";
	}
	auto weighted_delta = [&](const string &comparison) {
		return "SELECT " + delta_projection + " FROM " + delta + " " + alias + candidate_join +
		       BuildRowRepetitionSQL("abs(" + weight + ")", "openivm_scope_weights", SqlDialect::DUCKDB) + " WHERE " +
		       (delta_ts_filter.empty() ? "" : "(" + delta_ts_filter + ") AND ") + weight + comparison;
	};
	// Add deletions before subtracting insertions, including rows inserted and deleted in the same batch.
	return "((SELECT " + projection + " FROM " + current + " " + alias + candidate_join + " UNION ALL " +
	       weighted_delta(" < 0") + ") EXCEPT ALL " + weighted_delta(" > 0") + ")";
}

string SqlUtils::BuildNullSafeMatch(const vector<string> &columns, const string &lhs_alias, const string &rhs_alias) {
	return BuildNullSafeKeyPredicate(columns, lhs_alias + ".", rhs_alias + ".");
}

string SqlUtils::BuildNullSafeKeyPredicate(const vector<string> &columns, const string &left_prefix,
                                           const string &right_prefix) {
	return JoinEach(columns, " AND ", [&](const string &c) {
		auto column = QuoteIdentifier(c);
		return left_prefix + column + " IS NOT DISTINCT FROM " + right_prefix + column;
	});
}

string SqlUtils::BuildKeyedUpsertSQL(const string &data_table, const string &source, const vector<string> &keys,
                                     const vector<string> &columns, SqlDialect dialect) {
	if (keys.empty() || columns.empty()) {
		throw InternalException("Keyed upsert into %s needs its key and column names", data_table);
	}
	// Only non-key columns are assigned: an indexed key assignment turns every update into
	// delete+insert.
	const string rowid_column = "openivm_target_rowid";
	vector<string> updates;
	// Only DuckDB tables expose `rowid`, and an output column named like it or the helper alias
	// would shadow it in the row-id form.
	bool key_match_only = dialect != SqlDialect::DUCKDB;
	for (auto &column : columns) {
		key_match_only |= StringUtil::CIEquals(column, "rowid") || StringUtil::CIEquals(column, rowid_column);
		if (std::find(keys.begin(), keys.end(), column) == keys.end()) {
			auto quoted = QuoteIdentifier(column);
			updates.push_back(quoted + " = d." + quoted);
		}
	}
	auto not_matched = "\nWHEN NOT MATCHED THEN INSERT (" + JoinQuotedColumns(columns) + ") VALUES (" +
	                   JoinQualifiedQuotedColumns(columns, "d") + ");\n";
	if (updates.empty() || key_match_only) {
		// Nothing is updated, or the row-id form is unavailable: match on the key directly.
		auto matched = updates.empty() ? "" : "\nWHEN MATCHED THEN UPDATE SET " + StringUtil::Join(updates, ", ");
		return "MERGE INTO " + data_table + " v USING " + source + " d ON " +
		       BuildNullSafeKeyPredicate(keys, "v.", "d.") + matched + not_matched;
	}
	// DuckDB applies matched updates in the order the join emits them. INSERT OR REPLACE and a key
	// MERGE each pick the probe side by cardinality estimate, and when the source probes, an order
	// uncorrelated with the target's storage makes every update chunk touch many row groups (~100x
	// slower). Resolve each source row's target row id and sort by it first: matching on the row id
	// then follows storage order whichever side probes. Unmatched rows get a NULL row id and insert.
	auto ordered_source = "(SELECT openivm_src.*, openivm_old.rowid AS " + rowid_column + " FROM " + source +
	                      " openivm_src LEFT JOIN " + data_table + " openivm_old ON " +
	                      BuildNullSafeKeyPredicate(keys, "openivm_old.", "openivm_src.") + " ORDER BY " +
	                      rowid_column + ")";
	return "MERGE INTO " + data_table + " v USING " + ordered_source + " d ON v.rowid = d." + rowid_column +
	       "\nWHEN MATCHED THEN UPDATE SET " + StringUtil::Join(updates, ", ") + not_matched;
}

string SqlUtils::BuildFullRecomputeSQL(const string &data_table, const string &view_query_sql,
                                       const vector<string> &unique_keys, const string &temp_table,
                                       const vector<string> &columns, const vector<LogicalType> &column_types) {
	if (unique_keys.empty() || temp_table.empty()) {
		return "DELETE FROM " + data_table + ";\n" + "INSERT INTO " + data_table + " " + view_query_sql + ";\n";
	}
	// Safe form for data tables carrying a UNIQUE index. `DELETE FROM t; INSERT INTO t ...` re-inserts
	// keys deleted earlier in the same transaction, and DuckDB's on-disk unique index still reports
	// those keys as present -- raising a spurious "Duplicate key ... violates unique constraint".
	// Materialize the new contents once, delete only the keys that are gone, then upsert the rest, so
	// no non-NULL key is deleted and re-inserted in the same transaction. NULL-containing keys do not
	// conflict in a UNIQUE index, so remove them explicitly before the upsert to avoid duplicates.
	string keep_match = BuildNullSafeKeyPredicate(unique_keys, "openivm_new.", "openivm_old.");
	string nullable_key = BuildAnyNullPredicate(unique_keys, "openivm_old.");
	string sql = "CREATE OR REPLACE TEMP TABLE " + temp_table + " AS " + view_query_sql + ";\n";
	sql += "DELETE FROM " + data_table + " AS openivm_old\nWHERE (" + nullable_key +
	       ")\n   OR NOT EXISTS (\n  SELECT 1 FROM " + temp_table + " AS openivm_new WHERE " + keep_match + "\n);\n";
	sql += BuildKeyedUpsertSQL(data_table, temp_table, unique_keys, columns);
	// The upsert never rewrites a matched key, so a floating zero key would keep a sign that
	// the recomputed group no longer has. Adopt the recomputed representative, as the plain
	// DELETE+INSERT form does. The indexed key makes this update a delete+insert.
	vector<string> zero_keys;
	vector<string> sign_changes;
	vector<string> assignments;
	for (idx_t index = 0; index < columns.size() && index < column_types.size(); index++) {
		auto id = column_types[index].id();
		if ((id != LogicalTypeId::FLOAT && id != LogicalTypeId::DOUBLE) ||
		    std::find(unique_keys.begin(), unique_keys.end(), columns[index]) == unique_keys.end()) {
			continue;
		}
		auto key = QuoteIdentifier(columns[index]);
		zero_keys.push_back("v." + key + " = 0");
		sign_changes.push_back(NegativeZeroSQL("v." + key, SqlDialect::DUCKDB) + " <> " +
		                       NegativeZeroSQL("openivm_new." + key, SqlDialect::DUCKDB));
		assignments.push_back(key + " = openivm_new." + key);
	}
	if (!assignments.empty()) {
		sql += "UPDATE " + data_table + " AS v SET " + StringUtil::Join(assignments, ", ") + " FROM " + temp_table +
		       " AS openivm_new WHERE " + BuildNullSafeKeyPredicate(unique_keys, "v.", "openivm_new.") + " AND (" +
		       StringUtil::Join(zero_keys, " OR ") + ") AND (" + StringUtil::Join(sign_changes, " OR ") + ");\n";
	}
	sql += "DROP TABLE IF EXISTS " + temp_table + ";\n";
	return sql;
}

string SqlUtils::StripTrailingSemicolon(string sql) {
	StringUtil::Trim(sql);
	if (!sql.empty() && sql.back() == ';') {
		sql.pop_back();
		StringUtil::Trim(sql);
	}
	return sql;
}

string SqlUtils::ReplaceAllOccurrences(string haystack, const string &needle, const string &replacement) {
	return needle.empty() ? haystack : StringUtil::Replace(std::move(haystack), needle, replacement);
}

vector<string> SqlUtils::ReplaceEachPlainOccurrence(const string &haystack, const string &needle,
                                                    const string &replacement) {
	vector<string> variants;
	if (needle.empty()) {
		return variants;
	}
	size_t pos = 0;
	while ((pos = haystack.find(needle, pos)) != string::npos) {
		string variant = haystack;
		variant.replace(pos, needle.size(), replacement);
		variants.push_back(std::move(variant));
		pos += needle.size();
	}
	return variants;
}

bool SqlUtils::RewriteColumnReferences(string &sql, const string &old_name, const string &new_name,
                                       const unordered_set<string> &qualifiers, bool allow_unqualified) {
	string rewritten;
	rewritten.reserve(sql.size());
	bool changed = false;
	for (idx_t i = 0; i < sql.size();) {
		// Literals and comments are copied; quoted identifiers are column references.
		idx_t skipped_end;
		if (sql[i] != '"' && TryReadSkippableSqlSpan(sql, i, skipped_end)) {
			rewritten.append(sql, i, skipped_end - i);
			i = skipped_end;
			continue;
		}
		if (sql[i] != '"' && !(std::isalpha(static_cast<unsigned char>(sql[i])) || sql[i] == '_')) {
			rewritten += sql[i++];
			continue;
		}

		idx_t end = i;
		vector<IdentifierSegmentSpan> segments;
		if (!ReadQualifiedIdentifierSpans(sql, i, end, segments)) {
			rewritten += sql[i++];
			continue;
		}
		auto &last = segments.back();
		bool replace = StringUtil::CIEquals(last.value, old_name) &&
		               ((segments.size() == 1 && allow_unqualified) || QualifierMatches(segments, qualifiers));
		if (!replace) {
			rewritten += sql.substr(i, end - i);
			i = end;
			continue;
		}
		rewritten += sql.substr(i, last.start - i);
		rewritten += QuoteIdentifier(new_name);
		rewritten += sql.substr(last.end, end - last.end);
		i = end;
		changed = true;
	}
	if (changed) {
		sql = std::move(rewritten);
	}
	return changed;
}

struct TableReferenceMatch {
	idx_t start;
	idx_t end;
	//! Last name part: the implicit alias of an unaliased reference.
	string name;
};

static bool IsIdentifierTokenStart(char c) {
	return std::isalpha(static_cast<unsigned char>(c)) || c == '_' || c == '"';
}

static bool IsTableReferenceKeyword(const string &identifier) {
	return StringUtil::CIEquals(identifier, "from") || StringUtil::CIEquals(identifier, "join") ||
	       StringUtil::CIEquals(identifier, "update") || StringUtil::CIEquals(identifier, "into");
}

static idx_t ExtendPastTimeTravelClause(const string &sql, idx_t end) {
	idx_t at_pos = end;
	while (at_pos < sql.size() && std::isspace(static_cast<unsigned char>(sql[at_pos]))) {
		at_pos++;
	}
	if (!StringUtil::CIStartsWith(sql.substr(at_pos), "AT (")) {
		return end;
	}
	idx_t depth = 0;
	while (at_pos < sql.size()) {
		if (sql[at_pos] == '(') {
			depth++;
		} else if (sql[at_pos] == ')') {
			depth--;
			if (depth == 0) {
				return at_pos + 1;
			}
		}
		at_pos++;
	}
	return end;
}

static vector<TableReferenceMatch> CollectTableReferenceMatches(const string &sql, const string &table_name,
                                                                bool include_time_travel_clause,
                                                                bool match_all = false) {
	vector<TableReferenceMatch> matches;
	if (table_name.empty() && !match_all) {
		return matches;
	}
	// Keep component boundaries: a quoted dot is part of a name, not qualification.
	auto target_parts = match_all ? vector<string>() : SqlUtils::ParseQualifiedIdentifier(table_name);
	auto matches_table = [&](const vector<IdentifierSegmentSpan> &parts) {
		if (parts.size() < target_parts.size()) {
			return false;
		}
		for (idx_t part = 0; part < target_parts.size(); part++) {
			if (!StringUtil::CIEquals(parts[parts.size() - target_parts.size() + part].value, target_parts[part])) {
				return false;
			}
		}
		return true;
	};
	bool in_single_quote = false;
	bool expect_table = false;
	for (idx_t i = 0; i < sql.size();) {
		char c = sql[i];
		if (c == '\'') {
			i++;
			if (in_single_quote && i < sql.size() && sql[i] == '\'') {
				i++;
				continue;
			}
			in_single_quote = !in_single_quote;
			continue;
		}
		if (!in_single_quote && IsIdentifierTokenStart(c)) {
			idx_t start = i;
			idx_t end = i;
			vector<IdentifierSegmentSpan> parts;
			if (ReadQualifiedIdentifierSpans(sql, start, end, parts)) {
				// `FROM (SELECT ...` / `FROM (WITH ...`: an unquoted reserved word is never a table name.
				bool reserved_word =
				    parts.size() == 1 && sql[start] != '"' &&
				    KeywordHelper::KeywordCategoryType(parts[0].value) == KeywordCategory::KEYWORD_RESERVED;
				if (expect_table && !reserved_word && matches_table(parts)) {
					matches.push_back({start, include_time_travel_clause ? ExtendPastTimeTravelClause(sql, end) : end,
					                   parts.back().value});
					i = matches.back().end;
					expect_table = false;
					continue;
				}
				i = end;
				expect_table = parts.size() == 1 && sql[start] != '"' && IsTableReferenceKeyword(parts[0].value);
				continue;
			}
		}
		// A parenthesized join tree (`FROM (t AS a LEFT JOIN ...`) still starts with a table reference.
		if (!std::isspace(static_cast<unsigned char>(c)) && c != '(') {
			expect_table = false;
		}
		i++;
	}
	return matches;
}

string SqlUtils::RewriteTableReferences(const string &sql,
                                        const std::function<string(const vector<string> &)> &rewrite) {
	string result;
	idx_t previous = 0;
	for (auto &match : CollectTableReferenceMatches(sql, "", false, true)) {
		auto replacement = rewrite(ParseQualifiedIdentifier(sql.substr(match.start, match.end - match.start)));
		if (!replacement.empty()) {
			result.append(sql, previous, match.start - previous);
			result += replacement;
			previous = match.end;
		}
	}
	if (previous == 0) {
		return sql;
	}
	result.append(sql, previous, sql.size() - previous);
	return result;
}

string SqlUtils::FindTableReference(const string &sql, const string &table_name) {
	return FindTableReferenceOccurrence(sql, table_name, 0);
}

string SqlUtils::FindTableReferenceOccurrence(const string &sql, const string &table_name, idx_t occurrence) {
	auto matches = CollectTableReferenceMatches(sql, table_name, false);
	if (occurrence >= matches.size()) {
		return "";
	}
	auto &match = matches[occurrence];
	return sql.substr(match.start, match.end - match.start);
}

// `t AS a`, `t a` and `t "a"` carry an alias; `t ON`, `t LEFT JOIN` and `t WHERE` do not.
static bool HasTableAlias(const string &sql, idx_t pos) {
	while (pos < sql.size() && std::isspace(static_cast<unsigned char>(sql[pos]))) {
		pos++;
	}
	if (pos >= sql.size()) {
		return false;
	}
	if (sql[pos] == '"') {
		return true;
	}
	if (!std::isalpha(static_cast<unsigned char>(sql[pos])) && sql[pos] != '_') {
		return false;
	}
	idx_t end = pos;
	while (end < sql.size() && (std::isalnum(static_cast<unsigned char>(sql[end])) || sql[end] == '_')) {
		end++;
	}
	auto word = sql.substr(pos, end - pos);
	if (StringUtil::CIEquals(word, "as")) {
		return true;
	}
	auto category = KeywordHelper::KeywordCategoryType(word);
	return category != KeywordCategory::KEYWORD_RESERVED && category != KeywordCategory::KEYWORD_TYPE_FUNC;
}

// A subquery in place of an unaliased table must keep the table's implicit alias,
// or qualified references such as `t.col` no longer bind.
static string ReplacementFor(const string &sql, const TableReferenceMatch &match, const string &replacement) {
	if (replacement.empty() || replacement.front() != '(' || replacement.back() != ')' ||
	    ExtendPastTimeTravelClause(sql, match.end) != match.end || HasTableAlias(sql, match.end)) {
		return replacement;
	}
	return replacement + " AS " + SqlUtils::QuoteIdentifier(match.name);
}

static string ReplaceMatches(const string &sql, const vector<TableReferenceMatch> &matches, const string &replacement) {
	string result;
	idx_t last = 0;
	for (auto &match : matches) {
		result.append(sql, last, match.start - last);
		result += ReplacementFor(sql, match, replacement);
		last = match.end;
	}
	return result.append(sql, last, string::npos);
}

string SqlUtils::ReplaceTableReferences(const string &sql, const string &table_name, const string &replacement) {
	return ReplaceMatches(sql, CollectTableReferenceMatches(sql, table_name, true), replacement);
}

string SqlUtils::ReplaceTableReferenceOccurrence(const string &sql, const string &table_name, idx_t occurrence,
                                                 const string &replacement, bool &replaced) {
	auto matches = CollectTableReferenceMatches(sql, table_name, true);
	replaced = occurrence < matches.size();
	return replaced ? ReplaceMatches(sql, {matches[occurrence]}, replacement) : sql;
}

vector<string> SqlUtils::ReplaceEachTableReference(const string &sql, const string &table_name,
                                                   const string &replacement) {
	vector<string> variants;
	for (auto &match : CollectTableReferenceMatches(sql, table_name, false)) {
		string variant = sql;
		variant.replace(match.start, match.end - match.start, ReplacementFor(sql, match, replacement));
		variants.push_back(std::move(variant));
	}
	return variants;
}

int64_t SqlUtils::ParseRefreshInterval(const string &interval_str) {
	std::regex interval_re(R"((\d+)\s*(minute|minutes|min|hour|hours|day|days))", std::regex::icase);
	std::smatch match;
	if (!std::regex_match(interval_str, match, interval_re)) {
		throw ParserException("Invalid REFRESH EVERY interval: '" + interval_str +
		                      "'. Expected format: '<N> <minutes|hours|days>'");
	}
	int64_t value = std::stoll(match[1].str());
	if (value <= 0) {
		throw ParserException("REFRESH EVERY interval must be a positive number (got " + to_string(value) + ")");
	}
	string unit = StringUtil::Lower(match[2].str());
	int64_t seconds;
	if (unit == "minute" || unit == "minutes" || unit == "min") {
		seconds = value * 60;
	} else if (unit == "hour" || unit == "hours") {
		seconds = value * 3600;
	} else if (unit == "day" || unit == "days") {
		seconds = value * 86400;
	} else {
		throw ParserException("Unknown time unit: '" + unit + "'");
	}
	return seconds;
}

} // namespace duckdb
