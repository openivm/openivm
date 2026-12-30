#include "core/published_view.hpp"
#include "core/vector_utils.hpp"
#include "core/parser_plan_helpers.hpp"
#include "core/parser_sql_extractors.hpp"
#include "upsert/refresh_internal.hpp"

#include "compile_facts.hpp"
#include "core/openivm_constants.hpp"
#include "core/incremental_checker.hpp"
#include "core/openivm_debug.hpp"
#include "core/plan_rewrite.hpp"
#include "core/scoped_optimizer_settings.hpp"
#include "core/sql_utils.hpp"
#include "core/spark_expression_marker.hpp"
#include "core/time_travel_pins.hpp"
#include "rules/column_hider.hpp"
#include "upsert/refresh_compiler.hpp"
#include "upsert/refresh_cost_model.hpp"
#include "lpts_pipeline.hpp"
#include "lpts_expression_renderer.hpp"
#include "sql_dialect.hpp"
#include "duckdb/catalog/catalog_entry/index_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/enums/catalog_type.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/peg/matcher_token.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

#include <cctype>
#include <map>

namespace duckdb {

// DuckLake stores uncollated columns. CREATE restores collations using
// * REPLACE in the public view. A plain star over the internal publication
// needs no type recovery, so don't load its historical catalog just to bind it.
static bool PlainSnapshotProjection(ViewCatalogEntry &view, const string &published) {
	auto &node = *view.GetQuery().node;
	if (node.type != QueryNodeType::SELECT_NODE || !node.cte_map.map.empty()) {
		return false;
	}
	auto &select = node.Cast<SelectNode>();
	if (!select.from_table || select.from_table->type != TableReferenceType::BASE_TABLE ||
	    select.from_table->Cast<BaseTableRef>().Table().GetIdentifierName() != published ||
	    select.select_list.size() != 1 || select.select_list.front()->GetExpressionClass() != ExpressionClass::STAR) {
		return false;
	}
	auto &star = select.select_list.front()->Cast<StarExpression>();
	return star.ReplaceList().empty() && !star.IsColumns() && !star.Expression();
}

static bool RequiresNativeValueIdentity(const vector<string> &expressions) {
	for (auto &sql : expressions) {
		for (auto &expression : Parser::GetBuiltinParser().ParseExpressionList(sql)) {
			bool native = false;
			ParsedExpressionIterator::VisitExpression<FunctionExpression>(
			    *expression, [&](const FunctionExpression &fn) {
				    native |= StringUtil::CIEquals(fn.FunctionName().GetIdentifierName(), "openivm_internal_value_key");
			    });
			if (native) {
				return true;
			}
		}
	}
	return false;
}

static string RenderNativeStringLiteralsForSpark(string sql) {
	auto tokens = SqlUtils::TokenizeSQL(sql, SqlDialect::DUCKDB);
	for (auto token = tokens.rbegin(); token != tokens.rend(); ++token) {
		if (token->type != TokenType::STRING_LITERAL || token->text.front() != '\'') {
			continue;
		}
		auto value = StringUtil::Replace(token->text.substr(1, token->length - 2), "''", "'");
		sql.replace(token->offset, token->length, DialectQuoteString(value, SqlDialect::SPARK));
	}
	return sql;
}

// The private Spark bridge also reads native SQL fragments. Mark escape rules
// while the literals are still in a fragment rendered entirely for Spark.
static string MarkSparkBridgeLiterals(ClientContext &context, SqlDialect dialect, string sql) {
	if (dialect != SqlDialect::SPARK || sql.find('\\') == string::npos ||
	    !SqlUtils::GetBoolSetting(context, OPENIVM_SPARK_SCHEMA_ONLY_SETTING, false)) {
		return sql;
	}
	string marked;
	idx_t start = 0;
	for (const auto &token : SqlUtils::TokenizeSQL(sql, dialect)) {
		if (token.type == TokenType::STRING_LITERAL && token.text.find('\\') != string::npos) {
			marked.append(sql, start, token.offset - start);
			marked += "/*openivm:spark-literal*/";
			start = token.offset;
		}
	}
	if (marked.empty()) {
		return sql;
	}
	marked.append(sql, start, sql.size() - start);
	return marked;
}

string SparkPortableRefreshSQL(string sql) {
	// Use lexer tokens so helper syntax is translated without changing
	// identifiers, literals or comments.
	auto tokens = SqlUtils::TokenizeSQL(sql, SqlDialect::SPARK);
	// The token closing a call whose argument list opens before `close`, and whether it has one argument.
	auto find_close = [&](idx_t close, bool &single_bound) {
		idx_t depth = 1;
		single_bound = true;
		for (; close < tokens.size(); close++) {
			if (tokens[close].type != TokenType::OPERATOR) {
				continue;
			}
			auto op = sql[tokens[close].offset];
			single_bound = single_bound && !(op == ',' && depth == 1);
			if (op == '(') {
				depth++;
			} else if (op == ')' && --depth == 0) {
				break;
			}
		}
		return close;
	};
	for (idx_t i = tokens.size(); i > 1; i--) {
		auto &token = tokens[i - 1];
		// Plan-level row repetition (top-k pre-delta bags) renders as UNNEST(range(n)), i.e. explode(range(n)).
		if (i + 2 < tokens.size() &&
		    StringUtil::CIEquals(SqlUtils::TrimSQLFragment(sql.substr(token.offset, tokens[i].offset - token.offset)),
		                         "explode") &&
		    sql[tokens[i].offset] == '(' && sql[tokens[i + 2].offset] == '(') {
			auto function = SqlUtils::TrimSQLFragment(
			    sql.substr(tokens[i + 1].offset, tokens[i + 2].offset - tokens[i + 1].offset));
			if (StringUtil::CIEquals(function, "range") || StringUtil::CIEquals(function, "\"range\"") ||
			    StringUtil::CIEquals(function, "`range`")) {
				bool single_bound;
				auto close = find_close(i + 3, single_bound);
				if (single_bound && close < tokens.size()) {
					auto argument_start = tokens[i + 2].offset + 1;
					auto argument = sql.substr(argument_start, tokens[close].offset - argument_start);
					sql.replace(tokens[i + 1].offset, tokens[close].offset + 1 - tokens[i + 1].offset,
					            SqlUtils::SparkRepetitionArraySQL(argument));
				}
				continue;
			}
		}
		// Native old-state reconstruction expands signed weights with a
		// correlated range. Scope construction still needs DuckDB-parseable
		// SQL; render the shared per-row generator at this final dialect boundary.
		if (token.type == TokenType::KEYWORD && StringUtil::CIEquals(sql.substr(token.offset, 5), "CROSS") &&
		    i + 2 < tokens.size() && StringUtil::CIEquals(sql.substr(tokens[i].offset, 4), "JOIN") &&
		    sql[tokens[i + 2].offset] == '(') {
			auto function = SqlUtils::TrimSQLFragment(
			    sql.substr(tokens[i + 1].offset, tokens[i + 2].offset - tokens[i + 1].offset));
			if (!StringUtil::CIEquals(function, "range") && !StringUtil::CIEquals(function, "\"range\"")) {
				continue;
			}
			bool single_bound;
			auto close = find_close(i + 3, single_bound);
			auto alias = close + 1;
			if (alias < tokens.size() && StringUtil::CIEquals(sql.substr(tokens[alias].offset, 2), "AS")) {
				alias++;
			}
			if (!single_bound || alias >= tokens.size() || tokens[alias].type != TokenType::IDENTIFIER) {
				continue;
			}
			idx_t alias_end;
			auto names = SqlUtils::ReadQualifiedIdentifier(sql, tokens[alias].offset, alias_end);
			// An explicit output-column alias list is not this helper's shape.
			if (names.size() != 1 || (alias + 1 < tokens.size() && sql[tokens[alias + 1].offset] == '(')) {
				continue;
			}
			auto argument_start = tokens[i + 2].offset + 1;
			auto argument = sql.substr(argument_start, tokens[close].offset - argument_start);
			auto replacement = SqlUtils::BuildRowRepetitionSQL(argument, names[0], SqlDialect::SPARK);
			sql.replace(token.offset, alias_end - token.offset, SqlUtils::TrimSQLFragment(replacement));
			continue;
		}
		if (token.type != TokenType::KEYWORD || !StringUtil::CIEquals(sql.substr(token.offset, 7), "EXCLUDE")) {
			continue;
		}
		auto previous = i - 2;
		while (previous > 0 && tokens[previous].type == TokenType::COMMENT) {
			previous--;
		}
		if (tokens[previous].type == TokenType::OPERATOR && sql[tokens[previous].offset] == '*') {
			sql.replace(token.offset, 7, "EXCEPT");
		}
	}
	// std::regex_replace over an entire refresh program can exhaust the MinGW stack.
	// The lexer already identifies literals and operators; apply the remaining edits in one pass.
	tokens = SqlUtils::TokenizeSQL(sql, SqlDialect::SPARK);
	struct Edit {
		idx_t start;
		idx_t end;
		string replacement;
	};
	vector<Edit> edits;
	const string utc_now_sql = openivm::UTC_NOW_SQL;
	auto token_text = [&](idx_t index) {
		auto end = index + 1 < tokens.size() ? tokens[index + 1].offset : sql.size();
		return SqlUtils::TrimSQLFragment(sql.substr(tokens[index].offset, end - tokens[index].offset));
	};
	for (idx_t i = 0; i < tokens.size(); i++) {
		auto word = token_text(i);
		if (StringUtil::CIEquals(word, "COLLATE") && i + 1 < tokens.size() &&
		    StringUtil::CIEquals(token_text(i + 1), "\"binary\"")) {
			// Spark 3.5 compares strings byte-wise and has no COLLATE clause.
			edits.push_back({tokens[i].offset, tokens[i + 1].offset + token_text(i + 1).size(), ""});
			i++;
			continue;
		}
		if (!word.empty() && (word.front() == '"' || word.front() == '`')) {
			idx_t end;
			const auto parts = SqlUtils::ReadQualifiedIdentifier(sql, tokens[i].offset, end);
			if (!parts.empty()) {
				auto following = end;
				while (following < sql.size() && std::isspace(static_cast<unsigned char>(sql[following]))) {
					following++;
				}
				// The DuckDB binder qualifies builtins and compiler markers with its private catalog.
				const bool native_function =
				    parts.size() == 3 && StringUtil::CIEquals(parts[0], "system") &&
				    StringUtil::CIEquals(parts[1], "main") && following < sql.size() && sql[following] == '(' &&
				    std::all_of(parts.back().begin(), parts.back().end(),
				                [](unsigned char ch) { return std::isalnum(ch) || ch == '_'; });
				const auto portable =
				    native_function ? parts.back() : StringUtil::Join(parts, parts.size(), ".", [](const string &part) {
					    return DialectQuoteIdent(part, SqlDialect::SPARK);
				    });
				edits.push_back({tokens[i].offset, end, portable});
				while (i + 1 < tokens.size() && tokens[i + 1].offset < end) {
					i++;
				}
				continue;
			}
		}
		if (word == "make_timestamp" && sql.compare(tokens[i].offset, utc_now_sql.size(), utc_now_sql) == 0) {
			auto end = tokens[i].offset + utc_now_sql.size();
			edits.push_back({tokens[i].offset, end, "current_timestamp()"});
			while (i + 1 < tokens.size() && tokens[i + 1].offset < end) {
				i++;
			}
			continue;
		}
		if (tokens[i].type == TokenType::STRING_LITERAL && i + 2 < tokens.size() && token_text(i + 1) == "::") {
			auto target = token_text(i + 2);
			if (!word.empty() && word.front() == '\'' && word.back() == '\'' &&
			    (StringUtil::CIEquals(target, "DATE") || StringUtil::CIEquals(target, "TIMESTAMP"))) {
				edits.push_back(
				    {tokens[i].offset, tokens[i + 2].offset + target.size(), "CAST(" + word + " AS " + target + ")"});
				i += 2;
				continue;
			}
		}
		if (word == "::" && i > 0 && i + 1 < tokens.size() && StringUtil::CIEquals(token_text(i + 1), "BIGINT")) {
			auto start = tokens[i].offset;
			while (start > 0) {
				unsigned char c = sql[start - 1];
				if (!std::isalnum(c) && c != '_' && c != '.') {
					break;
				}
				start--;
			}
			if (start < tokens[i].offset &&
			    (std::isalpha(static_cast<unsigned char>(sql[start])) || sql[start] == '_')) {
				// A chained cast can start inside the previous edit's type name.
				if (!edits.empty() && start < edits.back().end) {
					continue;
				}
				auto target = token_text(i + 1);
				edits.push_back({start, tokens[i + 1].offset + target.size(),
				                 "CAST(" + sql.substr(start, tokens[i].offset - start) + " AS BIGINT)"});
				i++;
				continue;
			}
		}
		if (StringUtil::CIEquals(word, "now") && i + 2 < tokens.size() && token_text(i + 1) == "(" &&
		    token_text(i + 2) == ")") {
			edits.push_back({tokens[i].offset, tokens[i + 2].offset + 1, "current_timestamp()"});
			i += 2;
			continue;
		}
		if (StringUtil::CIEquals(word, "IS") && i + 3 < tokens.size() &&
		    StringUtil::CIEquals(token_text(i + 1), "NOT") && StringUtil::CIEquals(token_text(i + 2), "DISTINCT") &&
		    StringUtil::CIEquals(token_text(i + 3), "FROM")) {
			edits.push_back({tokens[i].offset, tokens[i + 3].offset + 4, " <=> "});
			i += 3;
		}
	}
	string result;
	result.reserve(sql.size());
	idx_t cursor = 0;
	for (auto &edit : edits) {
		result.append(sql, cursor, edit.start - cursor);
		result += edit.replacement;
		cursor = edit.end;
	}
	result.append(sql, cursor, sql.size() - cursor);
	return result;
}

void PropagateRefreshPlanningSettings(ClientContext &from, ClientContext &to) {
	if (&from == &to) {
		// Planning in the caller's context: copying would turn its inherited database defaults into session values.
		return;
	}
	// Per-call compile context (target dialect, compile_only, cascade hints) is
	// carried by CompileFacts — see compile_facts.hpp. Only the remaining
	// session-scoped planning settings, TimeZone and Calendar (which can be folded
	// into the plan) still need to be mirrored onto the fresh planning connection.
	static const char *PLANNING_SETTINGS[] = {
	    "openivm_adaptive_refresh",        "openivm_cost_decay",
	    "openivm_skip_empty_deltas",       "openivm_fk_pruning",
	    "openivm_ducklake_nterm",          "openivm_regular_nterm",
	    "openivm_regular_nterm_left",      "TimeZone",
	    "openivm_late_append_window_trim", "openivm_spark_expression_markers",
	    OPENIVM_SPARK_SCHEMA_ONLY_SETTING, "Calendar",
	};
	for (auto setting_name : PLANNING_SETTINGS) {
		SqlUtils::CopySessionSetting(from, to, setting_name);
	}
	// Stored view SQL is parsed again on this connection, so it needs the caller's depth limit.
	SqlUtils::CopyExpressionDepth(from, to);
}

namespace {

static string RenderStoredExpressionForDialect(Connection &con, const string &expression_sql,
                                               const string &source_table, const vector<string> &source_columns,
                                               SqlDialect dialect, const unordered_map<string, string> &replacements,
                                               const Value &creation_search_path) {
	string rendered;
	con.context->RunFunctionInTransaction([&]() {
		ScopedViewSearchPath binding_path(*con.context, creation_search_path);
		Parser parser(*con.context);
		// The explicit subquery preserves column order and types for the binding resolver.
		parser.ParseQuery("SELECT " + expression_sql + " FROM (SELECT " + SqlUtils::JoinQuotedColumns(source_columns) +
		                  " FROM " + source_table + ") openivm_state");
		Planner planner(*con.context);
		planner.CreatePlan(std::move(parser.statements[0]));
		auto &projection = planner.plan->Cast<LogicalProjection>();
		auto bindings = projection.children[0]->GetColumnBindings();
		D_ASSERT(bindings.size() == source_columns.size());
		LptsExpressionRenderer renderer(*con.context, dialect, [&](const ColumnBinding &binding, const char *) {
			auto match = std::find(bindings.begin(), bindings.end(), binding);
			D_ASSERT(match != bindings.end());
			auto &column = source_columns[match - bindings.begin()];
			auto replacement = replacements.find(column);
			return replacement == replacements.end() ? DialectQuoteIdent(column, dialect)
			                                         : "(" + replacement->second + ")";
		});
		rendered = renderer.ExpressionToAliasedString(*projection.expressions[0]);
	});
	return MarkSparkBridgeLiterals(*con.context, dialect, std::move(rendered));
}

class InferSparkCaseNullType : public LogicalOperatorVisitor {
protected:
	unique_ptr<Expression> VisitReplace(BoundCaseExpression &expression, unique_ptr<Expression> *) override {
		const auto type = expression.GetReturnType().id();
		if ((type != LogicalTypeId::STRUCT && type != LogicalTypeId::LIST && type != LogicalTypeId::ARRAY) ||
		    expression.CaseChecks().empty() || !BoundCastExpression::IsCast(expression.Else())) {
			return nullptr;
		}
		const auto &cast = expression.Else().Cast<BoundFunctionExpression>();
		const auto &child = BoundCastExpression::Child(cast);
		if (child.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
		    child.Cast<BoundConstantExpression>().GetValue().IsNull()) {
			// Spark infers the type from the THEN arms. LPTS cannot emit the nested cast DuckDB adds to ELSE NULL.
			expression.ElseMutable() = make_uniq<BoundConstantExpression>(Value());
		}
		return nullptr;
	}
};

static void AddRepairScanGuard(AstNode &node, const string &guard) {
	if (auto scan = dynamic_cast<AstGetNode *>(&node)) {
		scan->table_filters.push_back(guard);
	}
	for (auto &child : node.children) {
		AddRepairScanGuard(*child, guard);
	}
}

// Adds each source's guard to every scan of that source (its path a suffix of the scan's catalog.schema.table).
static void AddSourceScanGuards(AstNode &node, const vector<GroupRecomputeScanGuard> &guards, SqlDialect dialect) {
	if (auto scan = dynamic_cast<AstGetNode *>(&node)) {
		vector<string> path;
		if (!scan->catalog.empty()) {
			path.push_back(scan->catalog);
		}
		path.insert(path.end(), scan->schema_path.begin(), scan->schema_path.end());
		path.push_back(scan->table_name);
		for (auto &guard : guards) {
			auto &source = guard.source_path;
			if (source.empty() || source.size() > path.size() ||
			    !std::equal(source.rbegin(), source.rend(), path.rbegin(),
			                [](const string &a, const string &b) { return StringUtil::CIEquals(a, b); })) {
				continue;
			}
			scan->table_filters.push_back(guard.predicate(DialectQuoteIdent(scan->table_name, dialect)));
		}
	}
	for (auto &child : node.children) {
		AddSourceScanGuards(*child, guards, dialect);
	}
}

// Whether a non-DuckDB program still holds DuckDB-only syntax: a call of the reserved openivm_neg_sign (lowered for
// every other target before rendering), a lambda over a NestedSignedZeroSQL element (openivm_zero_<depth>), in either
// lambda syntax, or, in a Spark program whose every query text is the target's own rendering, a LIKE operator in
// DuckDB's ~~ spelling, which shows that DuckDB-dialect text reached it. For the private Spark bridge, a program that
// embeds the stored query (`embeds_stored_query`) holds that text by design, with the lowered sign check spelled ~~,
// and the bridge translates it. Only unquoted tokens count, so user literals and quoted names never match.
static bool ContainsDuckDBOnlySyntax(const string &sql, SqlDialect dialect, bool embeds_stored_query) {
	static const string ELEMENT = "openivm_zero_";
	const string sign_function = openivm::NEGATIVE_SIGN_FUNCTION;
	const bool check_like_operators = dialect == SqlDialect::SPARK && !embeds_stored_query;
	if (!StringUtil::Contains(StringUtil::Lower(sql), "openivm_") &&
	    !(check_like_operators && StringUtil::Contains(sql, "~~"))) {
		return false;
	}
	auto tokens = SqlUtils::TokenizeSQL(sql, dialect);
	for (idx_t i = 0; i < tokens.size(); i++) {
		auto &text = tokens[i].text;
		if (tokens[i].type == TokenType::STRING_LITERAL) {
			continue;
		}
		if (check_like_operators && tokens[i].type == TokenType::OPERATOR && StringUtil::Contains(text, "~~")) {
			return true;
		}
		if (i + 1 == tokens.size()) {
			continue;
		}
		auto &next = tokens[i + 1].text;
		if (StringUtil::CIEquals(text, sign_function) && next == "(") {
			return true;
		}
		if (!StringUtil::StartsWith(text, ELEMENT) || text.size() == ELEMENT.size() ||
		    !std::all_of(text.begin() + NumericCast<int64_t>(ELEMENT.size()), text.end(),
		                 [](char c) { return StringUtil::CharacterIsDigit(c); })) {
			continue;
		}
		if (next == ":" || next == "->" || (next == "-" && i + 2 < tokens.size() && tokens[i + 2].text == ">")) {
			return true;
		}
	}
	return false;
}

static string RenderStoredViewQueryForDialect(Connection &con, const string &view_query_sql,
                                              const vector<string> &output_names, SqlDialect dialect,
                                              const openivm::TimeTravelPins &time_travel_pins,
                                              const Value &creation_search_path,
                                              bool infer_spark_case_null_type = false, const string &scan_guard = "",
                                              SqlDialect program_dialect = SqlDialect::DUCKDB,
                                              const vector<GroupRecomputeScanGuard> &scan_guards = {}) {
	string rendered;
	con.context->RunFunctionInTransaction([&]() {
		ScopedViewSearchPath binding_path(*con.context, creation_search_path);
		auto &context = *con.context;
		Parser parser(context);
		parser.ParseQuery(view_query_sql);
		if (parser.statements.size() != 1) {
			throw ParserException("Expected one stored view query, found %llu",
			                      static_cast<idx_t>(parser.statements.size()));
		}
		Planner planner(context);
		// Source qualification already stripped foreign pins; native catalog snapshots remain bindable.
		planner.CreatePlan(std::move(parser.statements[0]));
		auto plan = std::move(planner.plan);
		if (infer_spark_case_null_type) {
			InferSparkCaseNullType rewriter;
			rewriter.VisitOperator(plan);
		}
		// DuckDB text embedded in another dialect's program takes that program's zero-sign forms.
		auto sign_dialect = dialect == SqlDialect::DUCKDB ? program_dialect : dialect;
		if (sign_dialect != SqlDialect::DUCKDB) {
			NeutralizeNestedZeroCounts(*plan, IdentifiersToStrings(planner.names));
		}
		LowerNegativeSignWitness(context, *plan, sign_dialect);
		auto ast = LogicalPlanToAst(context, plan, dialect,
		                            dialect == SqlDialect::DUCKDB ? SnapshotResolver() : time_travel_pins.Resolver(),
		                            CommonSubplanReusePolicy::PRESERVE_SOURCE_OCCURRENCES);
		if (!scan_guard.empty()) {
			AddRepairScanGuard(*ast, scan_guard);
		}
		AddSourceScanGuards(*ast, scan_guards, dialect);
		auto cte_list = AstToCteList(*ast, dialect);
		rendered = cte_list->ToQuery(true, output_names);
	});
	return MarkSparkBridgeLiterals(*con.context, dialect, SqlUtils::StripTrailingSemicolon(rendered));
}

static DerivedAggregateOutputInfo BindStoredScalarOutputs(Connection &con, const string &view_query_sql,
                                                          const vector<string> &output_names,
                                                          const string &current_catalog) {
	DerivedAggregateOutputInfo outputs;
	con.context->RunFunctionInTransaction([&]() {
		auto statement = SqlUtils::TryParseSelect(view_query_sql);
		if (!statement) {
			return;
		}
		auto &context = *con.context;
		Planner planner(context);
		planner.CreatePlan(std::move(statement));
		InlineCtesIfPresent(context, *planner.binder, planner.plan);
		planner.plan->ResolveOperatorTypes();
		if (planner.plan->GetColumnBindings().size() == output_names.size()) {
			auto facts = BuildCreateMVPlanFacts(planner.plan.get(), current_catalog);
			outputs = ExtractDerivedAggregateOutputs(context, *planner.plan, facts, output_names, {});
		}
	});
	return outputs;
}

// Tracked leaves resolve to physical table names. Read their types without binding a query.
static RowIdentity ReadSemiAntiLeafIdentity(ClientContext &context, const string &table_sql) {
	auto path = SqlUtils::ParseQualifiedIdentifier(table_sql);
	if (path.size() == 3) {
		auto entry = SqlUtils::TryGetEntry(context, CatalogType::TABLE_ENTRY, path[0], path[1], path[2]);
		if (entry && entry->type == CatalogType::TABLE_ENTRY) {
			RowIdentity identity {Settings::Get<DefaultCollationSetting>(context)};
			for (auto &column : entry->Cast<TableCatalogEntry>().GetColumns().Logical()) {
				identity.columns.push_back(column.Name().GetIdentifierName());
				identity.types.push_back(column.Type());
			}
			return identity;
		}
	}
	return BindRefreshRowIdentity(context, SqlDialect::DUCKDB, table_sql, "openivm_saj_leaf", {});
}

// These strategies compute their own affected rows instead of using ComputeDelta.
static const char *DeltaProductionSkipReason(RefreshType type) {
	switch (type) {
	case RefreshType::DISTINCT_INCREMENTAL:
	case RefreshType::COUNT_DISTINCT_INCREMENTAL:
	case RefreshType::SEMI_ANTI_RECOMPUTE:
	case RefreshType::GROUP_RECOMPUTE:
	case RefreshType::WINDOW_PARTITION:
	case RefreshType::FULL_REFRESH:
		return RefreshTypeName(type);
	default:
		return nullptr;
	}
}

static void
ApplyGroupRecomputeSourceOccurrences(vector<GroupRecomputeDeltaSpec> &delta_specs,
                                     const vector<RefreshMetadata::GroupRecomputeSourceOccurrence> &occurrences) {
	for (auto &spec : delta_specs) {
		for (auto &occurrence : occurrences) {
			if (StringUtil::CIEquals(spec.source_sql, occurrence.table_name) ||
			    StringUtil::CIEquals(spec.base_table, occurrence.table_name)) {
				spec.source_occurrences = occurrence.count == 0 ? 1 : occurrence.count;
				spec.source_key = occurrence.source_key;
				break;
			}
		}
	}
}

static string ResolveSourceTableSQL(RefreshMetadata &metadata, const RefreshTarget &target, const string &metadata_key,
                                    const string &table_name) {
	auto loc =
	    metadata.GetSourceLocation(target.view_name, metadata_key, target.SourceCatalog(), target.SourceSchema());
	if (loc.catalog_name.empty()) {
		return table_name;
	}
	if (loc.schema_name.empty()) {
		loc.schema_name = "main";
	}
	return SqlUtils::FullName(loc.catalog_name, loc.schema_name, BaseTableNameFromDeltaKey(loc.table_name));
}

// A short fact key only identifies a source if it matches one table in the whole view.
static bool AmbiguousDeltaShapeSource(const string &key, const vector<RefreshMetadata::DeltaSource> &sources) {
	auto parts = SqlUtils::ParseQualifiedIdentifier(key);
	if (parts.size() >= 3) {
		return false;
	}
	optional_ptr<const RefreshMetadata::DeltaSource> match;
	for (auto &source : sources) {
		if (parts.size() == 2 && !StringUtil::CIEquals(parts.front(), source.schema_name)) {
			continue;
		}
		// Native metadata keys name the delta table; DuckLake ones name the source itself.
		auto key_name = RefreshMetadata::SourceTableName(source.table_name, source.catalog_name, source.schema_name);
		auto name =
		    StringUtil::CIEquals(source.catalog_type, "ducklake") ? key_name : BaseTableNameFromDeltaKey(key_name);
		if (!StringUtil::CIEquals(parts.back(), name)) {
			continue;
		}
		if (match && (!StringUtil::CIEquals(match->catalog_name, source.catalog_name) ||
		              !StringUtil::CIEquals(match->schema_name, source.schema_name))) {
			return true;
		}
		match = &source;
	}
	return false;
}

static void IgnoreAmbiguousDeltaShapes(openivm::CompileFacts &facts,
                                       const vector<RefreshMetadata::DeltaSource> &sources) {
	if (sources.size() < 2) {
		return;
	}
	for (auto entry = facts.delta_shape.begin(); entry != facts.delta_shape.end();) {
		if (AmbiguousDeltaShapeSource(entry->first, sources)) {
			OPENIVM_DEBUG_PRINT("[UPSERT] Ignoring ambiguous delta shape for %s\n", entry->first.c_str());
			entry = facts.delta_shape.erase(entry);
		} else {
			++entry;
		}
	}
}

static TrackedSourceInput ResolveTrackedSourceInput(RefreshMetadata &metadata, const RefreshTarget &target,
                                                    const string &table_name, const vector<string> &delta_table_names) {
	const auto &view_name = target.view_name;
	TrackedSourceInput input;
	string metadata_key = ResolveDeltaMetadataKey(metadata, view_name, table_name, delta_table_names);
	if (metadata.IsDuckLakeTable(view_name, metadata_key)) {
		auto loc = ResolveDuckLakeSourceLocation(metadata, target, metadata_key);
		int64_t last_snapshot_id = metadata.GetLastSnapshotId(view_name, metadata_key);
		int64_t current_snapshot_id = metadata.GetDuckLakeSourceSnapshot(loc.catalog_name);
		if (last_snapshot_id < 0 || current_snapshot_id < last_snapshot_id) {
			throw Exception(ExceptionType::CATALOG, "IVM: missing DuckLake snapshot metadata for "
			                                        "refresh of view '" +
			                                            view_name + "', table '" + metadata_key + "'");
		}
		input.table_sql = SqlUtils::FullName(loc.catalog_name, loc.schema_name, loc.table_name);
		input.delta_sql = BuildDuckLakeSignedDeltaRelation(loc, last_snapshot_id, current_snapshot_id);
		input.last_update = DUCKLAKE_SYNTHETIC_LAST_UPDATE;
		OPENIVM_DEBUG_PRINT("[UPSERT] Snapshot-backed source %s for '%s': %lld -> %lld\n", input.table_sql.c_str(),
		                    view_name.c_str(), static_cast<long long>(last_snapshot_id),
		                    static_cast<long long>(current_snapshot_id));
		return input;
	}

	input.table_sql = ResolveSourceTableSQL(metadata, target, metadata_key, table_name);
	input.delta_sql =
	    metadata.ResolveDeltaQualifiedName(view_name, metadata_key, target.view_catalog_name, target.view_schema_name);
	input.last_update = metadata.GetLastUpdate(view_name, metadata_key);
	return input;
}

// Before derived_left, a subquery left input was stored as an opaque wrapper whose left-side deltas
// refresh never read (#225).
static void RequireMaintainableSemiAntiLeft(RefreshMetadata &metadata, const RefreshMetadata::SemiAntiAuxMeta &meta,
                                            const string &view_name) {
	if (!meta.derived_left && StringUtil::StartsWith(meta.left_table, "(")) {
		auto sql_name = metadata.GetViewSQLName(view_name);
		throw InvalidInputException("Materialized view '%s' was created by an OpenIVM version that cannot maintain "
		                            "its subquery left input; recreate the materialized view",
		                            sql_name.empty() ? view_name : sql_name);
	}
}

static bool HasPendingDeltaRows(RefreshMetadata &metadata, const string &view_name, const string &delta_table,
                                const string &view_catalog_name, const string &view_schema_name) {
	if (metadata.IsDuckLakeTable(view_name, delta_table)) {
		auto loc =
		    ResolveDuckLakeSourceLocation(metadata, {view_name, view_catalog_name, view_schema_name}, delta_table);
		auto last_snapshot = metadata.GetLastSnapshotId(view_name, delta_table);
		auto current_snapshot = metadata.GetDuckLakeSourceSnapshot(loc.catalog_name);
		if (last_snapshot < 0 || current_snapshot < last_snapshot) {
			return true;
		}
		auto stats = GetDuckLakeDeltaChangeStats(metadata, loc, last_snapshot, current_snapshot);
		return !stats.ok || stats.total > 0;
	}
	string last_update = metadata.GetLastUpdate(view_name, delta_table);
	if (last_update.empty()) {
		return false;
	}
	string delta_table_sql =
	    metadata.ResolveDeltaQualifiedName(view_name, delta_table, view_catalog_name, view_schema_name);
	auto stats = metadata.GetStandardDeltaChangeStats(delta_table_sql, last_update);
	return !stats.ok || stats.total > 0;
}

static void RequireNoPendingAuxRepairDeltas(RefreshMetadata &metadata, const string &view_name,
                                            const vector<string> &delta_tables, const string &aux_table,
                                            const string &view_catalog_name, const string &view_schema_name) {
	for (auto &delta_table : delta_tables) {
		if (HasPendingDeltaRows(metadata, view_name, delta_table, view_catalog_name, view_schema_name)) {
			throw CatalogException("Cannot repair auxiliary state table '" + aux_table + "' for materialized view '" +
			                       view_name +
			                       "' while source deltas are pending. Recreate the "
			                       "view or restore the aux table.");
		}
	}
}

template <class BuildSQL>
static void EnsureAuxState(RefreshMetadata &metadata, Connection &con, const string &view_name, const string &aux_table,
                           const vector<string> &expected_columns, const string &internal_catalog_name,
                           const string &internal_schema_name, const vector<string> &pending_delta_tables,
                           const string &view_catalog_name, const string &view_schema_name, const BuildSQL &build_sql) {
	if (metadata.TableColumnsMatch(internal_catalog_name, internal_schema_name, aux_table, expected_columns)) {
		return;
	}
	RequireNoPendingAuxRepairDeltas(metadata, view_name, pending_delta_tables, aux_table, view_catalog_name,
	                                view_schema_name);
	auto result = con.Query(build_sql());
	if (result->HasError()) {
		throw CatalogException("Could not repair auxiliary state table '" + aux_table + "' for materialized view '" +
		                       view_name + "': " + result->GetError());
	}
}

} // namespace

string GenerateRefreshSQL(ClientContext &context, const RefreshTarget &target, string *out_pre_meta,
                          string *out_post_meta, RefreshCompileProfile *compile_profile,
                          const DeltaActivityResult *precomputed_delta_activity,
                          RefreshCostEstimate *out_adaptive_estimate, const openivm::CompileFacts *facts_in,
                          Connection *metadata_connection, ProjectionDeleteRetryPlan *delete_retry_plan,
                          bool write_query_file, vector<string> *deferred_cleanup,
                          shared_ptr<const RefreshMetadata::ViewRecord> view_record, bool guard_nonfinite_repair,
                          bool *disable_row_group_pruner, bool reuse_execution_connection,
                          DuckLakeRefreshHints *lake_hints, Connection *pinned_reader) {
	const auto &view_catalog_name = target.view_catalog_name;
	const auto &view_schema_name = target.view_schema_name;
	const auto &view_name = target.view_name;
	const bool cross_system = target.cross_system;
	// Cross-system programs journal refresh_in_progress only through these outputs.
	if (cross_system && (!out_pre_meta || !out_post_meta)) {
		throw InternalException("OpenIVM cross-system refresh compilation requires pre/post metadata outputs");
	}
	// Generated refresh plans are deep; plan them with the refresh optimizer overrides.
	ScopedDisabledOptimizers refresh_optimizers(context, openivm::REFRESH_DISABLED_OPTIMIZERS);
	if (delete_retry_plan) {
		*delete_retry_plan = {};
	}
	// Resolve the active CompileFacts. Three sources, in priority order:
	//   1. Explicit `facts_in` (set by direct C++ callers that own a facts
	//      instance — e.g. the openivm_compile_with_facts table function
	//      passes its parsed JSON facts here in a future commit).
	//   2. The ClientContext slot installed by CompileFactsContextSlot.
	//   3. A default-constructed CompileFacts (compile_only=false,
	//      target_dialect=DUCKDB). This preserves native PRAGMA refresh
	//      behaviour for callers that never construct a slot.
	openivm::CompileFacts active_facts = facts_in ? *facts_in : openivm::CompileFactsContextSlot::Get(context);
	const auto target_dialect = active_facts.target_dialect;
	const bool duckdb_target = target_dialect == SqlDialect::DUCKDB;
	auto profile_now = []() {
		return std::chrono::steady_clock::now();
	};
	auto add_profile_step = [&](const string &step_name, std::chrono::steady_clock::time_point start,
	                            const string &detail = string()) {
		if (compile_profile) {
			compile_profile->AddStep(step_name, start, detail);
		}
	};
	auto context_start = profile_now();

	const bool caller_transaction = metadata_connection != nullptr;
	D_ASSERT(!caller_transaction || !pinned_reader);
	unique_ptr<Connection> fresh;
	if (!metadata_connection && !pinned_reader) {
		fresh = make_uniq<Connection>(*context.db.get());
		RefreshMetadata::UseCatalog(context, *fresh, view_catalog_name);
	}
	auto helper = pinned_reader ? pinned_reader : fresh.get();
	auto &con = helper ? *helper : *metadata_connection;
	auto &planning_context = helper ? *con.context : context;
	if (helper) {
		// Its planning transactions only read committed metadata: no caller snapshot to copy.
		RefreshMetadata::MarkPlanningHelper(planning_context);
	}
	PropagateRefreshPlanningSettings(context, planning_context);
	// Mirror the active CompileFacts onto the inner connection's ClientContext
	// so the optimizer rules invoked via `Optimizer(*con.context)` below
	// (cost estimator + main IVM rewriter) see the same facts as the outer
	// caller. Without this, ClientContext::registered_state lookups in
	// `join.cpp` / `refresh_insert_rule.cpp` would silently fall back to
	// `CompileFacts::Default()` and lose `compile_only` semantics, producing
	// `SELECT NULL ... WHERE false` placeholders for views compiled with
	// no pending deltas.
	auto inner_facts_slot_facts = make_shared_ptr<openivm::CompileFacts>(active_facts);
	openivm::CompileFactsContextSlot inner_facts_slot(planning_context, inner_facts_slot_facts);
	Settings::Set<MaxExpressionDepthSetting>(*con.context, SetScope::SESSION, Value::UBIGINT(10000));
	bool skip_empty_enabled = SqlUtils::GetBoolSetting(context, "openivm_skip_empty_deltas", true);
	// Control metadata has its own schema; internal objects never follow it.
	auto metadata_location = RefreshMetadata::CurrentLocation(con);
	string default_db = metadata_location.catalog;
	add_profile_step("generate_refresh_sql.context", context_start,
	                 "cross_system=" + string(cross_system ? "true" : "false"));
	// The helper connection selected the metadata location (catalog and schema).
	string metadata_prefix;
	if (!default_db.empty()) {
		metadata_prefix = SqlUtils::QualifiedPrefix(default_db, metadata_location.schema);
	}
	auto views_metadata_table = metadata_prefix + SqlUtils::QuoteIdentifier(openivm::VIEWS_TABLE);
	auto delta_metadata_table = metadata_prefix + SqlUtils::QuoteIdentifier(openivm::DELTA_TABLES_TABLE);
	string catalog_prefix;
	if (!view_catalog_name.empty()) {
		catalog_prefix =
		    SqlUtils::QuoteIdentifier(view_catalog_name) + "." + SqlUtils::QuoteIdentifier(view_schema_name) + ".";
	}
	string internal_catalog_name = view_catalog_name;
	string internal_schema_name = view_schema_name;
	string internal_catalog_prefix = catalog_prefix;
	auto metadata_start = profile_now();
	RefreshMetadata metadata(con, helper ? nullptr : &context);
	// Read the view's metadata once (or reuse the caller's read from this refresh) instead of per column.
	if (view_record) {
		metadata.UseView(view_record);
	} else {
		view_record = metadata.LoadView(view_name);
	}
	if (helper) {
		RefreshMetadata::RegisterPlanningView(planning_context, view_record);
	}
	// Plan (and run repair or probe queries) under the view's collation and TimeZone, restoring a caller's context.
	auto creation_collation = metadata.GetRefreshCollation(view_name, context);
	ScopedDefaultCollation planning_collation(planning_context, creation_collation);
	auto creation_timezone = metadata.GetCreationTimeZone(view_name);
	ScopedTimeZone planning_timezone(planning_context, creation_timezone);
	auto creation_search_path = metadata.GetCreationSearchPath(view_name);
	ScopedDefaultCollation metadata_collation(*con.context, helper ? Value() : creation_collation);
	ScopedTimeZone metadata_timezone(*con.context, helper ? Value() : creation_timezone);
	RowIdentity row_identity {Settings::Get<DefaultCollationSetting>(planning_context), target_dialect};
	auto delta_metadata_tables =
	    duckdb_target ? RefreshMetadata::MetadataTables(con, openivm::DELTA_TABLES_TABLE) : vector<string>();
	bool target_is_ducklake = metadata.IsDuckLakeCatalog(view_catalog_name);
	// A native view catalog keeps its internal tables even when its metadata lives in another
	// database (openivm_metadata_catalog); only other external catalogs place them in the
	// physical default database.
	bool target_is_native = !view_catalog_name.empty() && metadata.IsNativeCatalog(view_catalog_name);
	bool split_native_metadata = cross_system && target_is_native;
	auto physical_default_db = MetadataLocator::PhysicalDefaultCatalog(*context.db);
	if (!target_is_ducklake && !target_is_native && cross_system && !physical_default_db.empty() &&
	    physical_default_db != "memory" && view_catalog_name != physical_default_db) {
		internal_catalog_name = physical_default_db;
		internal_schema_name = DEFAULT_SCHEMA;
		internal_catalog_prefix = SqlUtils::QualifiedPrefix(physical_default_db, DEFAULT_SCHEMA);
	}
	if (StringUtil::CIEquals(internal_catalog_name, view_catalog_name)) {
		auto internal_schema = metadata.GetInternalSchema(view_name);
		if (!internal_schema.empty()) {
			internal_schema_name = internal_schema;
			internal_catalog_prefix = SqlUtils::QualifiedPrefix(internal_catalog_name, internal_schema_name);
		}
	}
	// The database a cross-system data transaction writes. When the caller collects deferred
	// cleanup, source-delta cleanup of any other database (a native source of a DuckLake view,
	// or a source stored in the metadata catalog) is collected and runs after the watermarks.
	const string cleanup_data_catalog = cross_system ? internal_catalog_name : string();
	string data_table_bare = IncrementalTableNames::DataTableName(view_name);
	const bool native_shared_storage =
	    target_is_native &&
	    SharesNativePublicationStorage(context, internal_catalog_name, internal_schema_name, view_name);
	bool shared_storage = duckdb_target && native_shared_storage;
	RefreshType view_query_type = metadata.GetViewType(view_name);
	auto view_query_sql = metadata.GetViewQuery(view_name);
	if (view_query_sql.empty()) {
		throw ParserException("View not found! Please call IVM with a materialized view.");
	}
	// Older views can share storage even though their join needs a scoped recompute.
	const bool split_shared_storage = shared_storage && view_query_type == RefreshType::SIMPLE_PROJECTION &&
	                                  metadata.HasJoin(view_name) &&
	                                  HasDerivedProjectionJoinInput(view_query_sql, false);
	shared_storage &= !split_shared_storage;
	if (shared_storage) {
		data_table_bare = PublishedViewName(view_name);
	}
	string data_table = internal_catalog_prefix + SqlUtils::QuoteIdentifier(data_table_bare);
	// A window view's partitions are recomputed by statements that read its rows as the view stores them:
	// they read the data view, which leaves the publication ordinal out, and write the table under it.
	const bool shared_recompute = shared_storage && view_query_type == RefreshType::WINDOW_PARTITION;
	const string recompute_table =
	    shared_recompute
	        ? internal_catalog_prefix + SqlUtils::QuoteIdentifier(IncrementalTableNames::DataTableName(view_name))
	        : data_table;
	const bool needs_group_key_collation =
	    duckdb_target && SqlUtils::ContainsCollatedString(LogicalType::VARCHAR, row_identity.collation) &&
	    (view_query_type == RefreshType::AGGREGATE_GROUP || view_query_type == RefreshType::AGGREGATE_HAVING ||
	     view_query_type == RefreshType::DISTINCT_INCREMENTAL || view_query_type == RefreshType::GROUP_RECOMPUTE);
	string split_storage_sql;
	if (split_shared_storage) {
		const auto published_data = internal_catalog_prefix + SqlUtils::QuoteIdentifier(PublishedViewName(view_name));
		split_storage_sql = "DROP VIEW " + data_table + ";\nCREATE TABLE " + data_table + " AS SELECT * EXCLUDE (" +
		                    openivm::PUBLISHED_ORDINAL_COL + ") FROM " + published_data + ";\n";
		OPENIVM_DEBUG_PRINT("[UPSERT] Separating maintenance storage for derived join '%s'\n", view_name.c_str());
	}
	OPENIVM_DEBUG_PRINT("[UPSERT] Looking up delta view '%s' in catalog '%s.%s'\n",
	                    SqlUtils::DeltaName(view_name).c_str(), view_catalog_name.c_str(), view_schema_name.c_str());
	optional_ptr<TableCatalogEntry> delta_view_catalog_entry;
	optional_ptr<CatalogEntry> index_delta_view_catalog_entry;
	case_insensitive_map_t<LogicalType> collated_data_types;
	if (internal_catalog_prefix.empty() || internal_catalog_name == default_db || target_is_native) {
		con.BeginTransaction();
		delta_view_catalog_entry = &SqlUtils::GetTable(planning_context, internal_catalog_name, internal_schema_name,
		                                               SqlUtils::DeltaName(view_name));
		index_delta_view_catalog_entry =
		    SqlUtils::TryGetEntry(planning_context, CatalogType::INDEX_ENTRY, internal_catalog_name,
		                          internal_schema_name, data_table_bare + openivm::INDEX_SUFFIX);
		// Delta DDL round-trips types through DESCRIBE, which omits explicit collations.
		// Window diffs and projection deletes compare the stored data columns.
		if (target_is_native && duckdb_target &&
		    (needs_group_key_collation || view_query_type == RefreshType::WINDOW_PARTITION ||
		     (view_query_type == RefreshType::SIMPLE_PROJECTION &&
		      !SqlUtils::ContainsCollatedString(LogicalType::VARCHAR, row_identity.collation)))) {
			const auto stored_data_name = split_shared_storage ? PublishedViewName(view_name) : data_table_bare;
			const auto &entry =
			    SqlUtils::GetTable(planning_context, internal_catalog_name, internal_schema_name, stored_data_name);
			for (const auto &column : entry.GetColumns().Logical()) {
				if (SqlUtils::IsCollatedString(column.Type(), "")) {
					collated_data_types.emplace(column.Name().GetIdentifierName(), column.Type());
				}
			}
		}
		con.Rollback();
	}
	OPENIVM_DEBUG_PRINT("[UPSERT] View: %s, Type: %d, Query: %s\n", view_name.c_str(), (int)view_query_type,
	                    view_query_sql.c_str());
	auto delta_sources = metadata.GetDeltaSources(view_name);
	IgnoreAmbiguousDeltaShapes(*inner_facts_slot_facts, delta_sources);
	vector<string> delta_table_names;
	delta_table_names.reserve(delta_sources.size());
	for (auto &source : delta_sources) {
		delta_table_names.push_back(source.table_name);
	}
	add_profile_step("generate_refresh_sql.metadata_lookup", metadata_start,
	                 "refresh_type=" + string(RefreshTypeName(view_query_type)) +
	                     "; delta_tables=" + to_string(delta_table_names.size()) +
	                     "; target_ducklake=" + string(target_is_ducklake ? "true" : "false"));
	// Reuse one read snapshot for the private DuckLake planner. Otherwise every
	// catalog lookup and affected-key probe opens the same remote catalog anew.
	bool adaptive_refresh = SqlUtils::GetBoolSetting(context, "openivm_adaptive_refresh", false);
	const bool plan_snapshot = target_is_ducklake && helper && duckdb_target && precomputed_delta_activity &&
	                           precomputed_delta_activity->all_ducklake && !active_facts.compile_only &&
	                           !adaptive_refresh;
	D_ASSERT(!pinned_reader || plan_snapshot);
	if (plan_snapshot && !pinned_reader) {
		con.BeginTransaction();
	}
	auto qualify_start = profile_now();
	auto view_time_travel_pins = PrepareViewQuerySources(con, target, view_query_sql, delta_sources);
	// Zero-sign state is partly DuckDB-only: only the native program repairs nested keys from the nested counts, and
	// only DuckDB evaluates the openivm_neg_sign witness. Every other target starts from a stored query whose nested
	// zero-sign counts count nothing and whose witness is the target's own expression (in the bound plan, not by
	// editing SQL text), so no path can carry DuckDB-only state into its program (finalize_refresh_sql checks this).
	auto target_view_query = [&](const string &query) {
		if (duckdb_target || (query.find(openivm::GROUP_NEGATIVE_ZERO_COUNT_COL_PREFIX) == string::npos &&
		                      !StringUtil::Contains(query, openivm::NEGATIVE_SIGN_FUNCTION))) {
			return query;
		}
		return RenderStoredViewQueryForDialect(con, query, {}, SqlDialect::DUCKDB, view_time_travel_pins,
		                                       creation_search_path, false, "", target_dialect);
	};
	view_query_sql = target_view_query(view_query_sql);
	// Text-only refresh paths still need restoration. Plan-based paths already carry typed snapshots;
	// DuckDB output uses the unpinned local source query and must not acquire foreign pins.
	// A direct native refresh executes this program at once, under the mutation gate and in one
	// transaction. Publication consumers can then be read now, and the interruption marker is
	// never visible to anyone. Reusable programs keep the runtime check and the marker.
	bool direct_native_refresh =
	    !facts_in && helper && !active_facts.compile_only && !cross_system && !target_is_ducklake && duckdb_target;
	bool private_native_refresh = direct_native_refresh && !reuse_execution_connection;
	string publication_sql;
	vector<string> publication_columns;
	vector<LogicalType> publication_types;
	string publication_query;
	bool global_publication = false;
	bool publication_has_filter = false;
	string publication_source_query;
	string publication_prefix = internal_catalog_prefix;
	auto published_query = metadata.GetPublishedQuery(view_name);
	bool snapshot_publication = target_is_ducklake && IsSnapshotPublication(*con.context, internal_catalog_name,
	                                                                        internal_schema_name, view_name);
	if (snapshot_publication && !duckdb_target) {
		throw NotImplementedException("Snapshot publication is only supported by "
		                              "the native DuckLake executor");
	}
	bool publication_consumers_absent = false;
	if (!snapshot_publication && !published_query.IsNull()) {
		publication_consumers_absent =
		    direct_native_refresh && !PublishedDeltaHasConsumers(con, view_name, publication_prefix,
		                                                         delta_metadata_table, delta_metadata_tables);
		auto record_column = [&](const ColumnDefinition &column) {
			publication_columns.push_back(column.Name().GetIdentifierName());
			publication_types.push_back(column.Type());
		};
		if (target_is_ducklake) {
			auto table = con.TableInfo(Identifier(internal_catalog_name), Identifier(internal_schema_name),
			                           Identifier(PublishedViewName(view_name)));
			if (!table) {
				throw CatalogException("Missing publication table for materialized view '%s'", view_name);
			}
			for (auto &column : table->columns) {
				record_column(column);
			}
		} else {
			auto &published_entry =
			    SqlUtils::GetTable(context, internal_catalog_name, internal_schema_name, PublishedViewName(view_name));
			for (auto &column : published_entry.GetColumns().Logical()) {
				record_column(column);
			}
		}
		if (!shared_storage) {
			publication_query = published_query.ToString();
			publication_source_query = publication_query;
			Parser publication_parser(SqlUtils::BuiltinParserOptions(context));
			publication_parser.ParseQuery(publication_query);
			auto &node = publication_parser.statements[0]->Cast<SelectStatement>().node;
			publication_has_filter =
			    node->type != QueryNodeType::SELECT_NODE || bool(node->Cast<SelectNode>().where_clause);
			for (auto &modifier : node->modifiers) {
				global_publication |= modifier->type == ResultModifierType::LIMIT_MODIFIER ||

				                      modifier->type == ResultModifierType::ORDER_MODIFIER;
			}

			if (disable_row_group_pruner && duckdb_target && !target_is_ducklake && global_publication) {
				// Native row-group pruning can omit a Top-N winner after deletes (#284).
				*disable_row_group_pruner = SqlUtils::HasRowLimit(*publication_parser.statements[0]);
			}
			if (target_dialect == SqlDialect::SPARK) {
				if (!internal_catalog_prefix.empty()) {
					publication_prefix = DialectQuoteIdent(internal_catalog_name, SqlDialect::SPARK) + "." +
					                     DialectQuoteIdent(internal_schema_name, SqlDialect::SPARK) + ".";
				}
				if (native_shared_storage) {
					// The local data view expands to the publication table. Spark publishes from
					// its own backing table, which holds the same columns apart from the ordinal.
					publication_source_query = "SELECT *, CAST(0 AS BIGINT) AS " +
					                           DialectQuoteIdent(openivm::PUBLISHED_ORDINAL_COL, target_dialect) +
					                           " FROM " + publication_prefix +
					                           DialectQuoteIdent(data_table_bare, target_dialect);
				} else {
					publication_source_query =
					    RenderStoredViewQueryForDialect(con, publication_query, publication_columns, target_dialect,
					                                    openivm::TimeTravelPins(), creation_search_path);
				}
			}

			publication_sql = BuildPublishViewSQL(
			    view_name, publication_prefix, publication_source_query, publication_columns, publication_types,
			    target_is_ducklake, delta_metadata_table, {}, "", target_dialect, "", "", delta_metadata_tables,
			    publication_consumers_absent, private_native_refresh, row_identity);
		}
	}
	auto publish_shared_full_refresh = [&](string refresh_sql) {
		if (!shared_storage) {
			return refresh_sql;
		}
		if (publication_consumers_absent) {
			auto delta = SqlUtils::DeltaName(PublishedViewName(view_name));
			return refresh_sql + "DELETE FROM " + publication_prefix + SqlUtils::QuoteIdentifier(delta) + ";\n";
		}
		// Full refresh has no signed projection delta to forward. Compare
		// the visible bag before and after the shared table is updated.
		auto previous = SqlUtils::QuoteIdentifier("openivm_publish_previous_" + view_name);
		auto snapshot = "CREATE TEMP TABLE " + previous + " AS SELECT * FROM " + data_table + ";\n";
		auto publish =
		    BuildPublishViewSQL(view_name, publication_prefix, "", publication_columns, publication_types, false,
		                        delta_metadata_table, {}, "", SqlDialect::DUCKDB, "", "", delta_metadata_tables, false,
		                        private_native_refresh, row_identity, previous);
		return snapshot + refresh_sql + publish + (private_native_refresh ? "" : "DROP TABLE " + previous + ";\n");
	};
	auto finalize_refresh_sql = [&](string refresh_sql, bool publish = true, bool embeds_stored_query = false) {
		if (!duckdb_target &&
		    ContainsDuckDBOnlySyntax(refresh_sql, target_dialect,
		                             embeds_stored_query &&
		                                 SqlUtils::GetBoolSetting(context, OPENIVM_SPARK_SCHEMA_ONLY_SETTING, false))) {
			throw InternalException("OpenIVM emitted DuckDB-only syntax into a %s program for '%s'",
			                        SqlDialectToString(target_dialect), RefreshMetadata::KeyDisplayName(view_name));
		}
		if (publish) {
			refresh_sql = publish_shared_full_refresh(std::move(refresh_sql));
			refresh_sql += publication_sql;
			if (target_dialect == SqlDialect::SPARK) {
				refresh_sql = SparkPortableRefreshSQL(std::move(refresh_sql));
			}
		}
		if (view_time_travel_pins.Empty() || duckdb_target) {
			return refresh_sql;
		}
		return view_time_travel_pins.RestoreIntoSql(refresh_sql, target_dialect);
	};
	add_profile_step("generate_refresh_sql.qualify_sources", qualify_start,
	                 "query_bytes=" + to_string(view_query_sql.size()));
	auto aux_table_sql = [&](const string &aux_table) {
		return internal_catalog_prefix + SqlUtils::QuoteIdentifier(aux_table);
	};
	auto aux_source_key = [&](const string &source) {
		return ResolveDeltaMetadataKey(metadata, view_name, source, delta_table_names);
	};
	auto aux_source_table = [&](const string &source) {
		return ResolveSourceTableSQL(metadata, target, aux_source_key(source), source);
	};
	// Rebuilds auxiliary state from its sources when its columns no longer match the metadata.
	auto ensure_aux_state = [&](const string &aux_table, const vector<string> &expected_columns,
	                            const vector<string> &sources, const std::function<string()> &build_sql) {
		if (active_facts.compile_only) {
			return;
		}
		vector<string> source_keys;
		for (auto &source : sources) {
			source_keys.push_back(aux_source_key(source));
		}
		EnsureAuxState(metadata, con, view_name, aux_table, expected_columns, internal_catalog_name,
		               internal_schema_name, source_keys, view_catalog_name, view_schema_name, build_sql);
	};
	auto check_distinct_identity = [&](const RefreshMetadata::DistinctAuxMeta &meta) {
		if (!meta.SelectionTable().empty() && meta.selected_view_sql.empty()) {
			throw CatalogException("Maintained DISTINCT selection metadata is missing; recreate the materialized view");
		}
		if (!duckdb_target && (meta.representative_input || RequiresNativeValueIdentity(meta.source_exprs) ||
		                       RequiresNativeValueIdentity(meta.selected_identity_exprs))) {
			throw NotImplementedException(
			    "Lossless DISTINCT identity for this input type requires native DuckDB execution");
		}
	};
	auto build_distinct_aux = [&](const RefreshMetadata::DistinctAuxMeta &meta) {
		check_distinct_identity(meta);
		return BuildDistinctAuxStateCreateSQL(aux_table_sql(meta.aux_table), meta, aux_source_table(meta.source),
		                                      /*replace=*/true);
	};
	// Seed the aggregate and its support counts from the same representatives, even
	// when parallel GROUP BY execution chooses different SQL-equal input values.
	auto rebuild_distinct_aux = [&](string &source_sql) -> string {
		RefreshMetadata::DistinctAuxMeta meta;
		if (!metadata.GetDistinctAuxMeta(view_name, meta)) {
			return "";
		}
		if (meta.representative_input || !meta.sign_columns.empty()) {
			source_sql = UseDistinctRepresentatives(source_sql, meta, aux_table_sql(meta.aux_table));
		}
		OPENIVM_DEBUG_PRINT("[UPSERT] Rebuilding DISTINCT support counts for %s with full refresh\n",
		                    view_name.c_str());
		auto query = build_distinct_aux(meta) + ";\n";
		if (!meta.SelectionTable().empty()) {
			query += BuildDistinctSelectionCreateSQL(aux_table_sql(meta.SelectionTable()), meta,
			                                         aux_table_sql(meta.aux_table)) +
			         ";\n";
			// Stored SQL like the view query: the same target choke point applies.
			source_sql = target_view_query(SqlUtils::ReplaceTableReferences(
			    meta.selected_view_sql, "openivm_distinct_selected", aux_table_sql(meta.SelectionTable())));
		}
		return query;
	};
	auto build_count_distinct_aux = [&](const RefreshMetadata::CountDistinctAuxMeta &meta) {
		return BuildCountDistinctAuxStateCreateSQL(aux_table_sql(meta.aux_table), meta, aux_source_table(meta.source),
		                                           true);
	};
	auto build_filtered_group_count_aux = [&](const RefreshMetadata::FilteredGroupCountAuxMeta &meta) {
		return BuildFilteredGroupCountAuxStateCreateSQL(aux_table_sql(meta.aux_table), meta,
		                                                aux_source_table(meta.source), true);
	};
	// Semi/anti aux state over the current sources. A full recompute rebuilds it too: its watermarks
	// consume the deltas a later incremental refresh would otherwise apply to the stale state.
	auto build_semi_anti_aux = [&](const RefreshMetadata::SemiAntiAuxMeta &meta) {
		RequireMaintainableSemiAntiLeft(metadata, meta, view_name);
		auto left_source = SemiAntiInputRelation(meta.left_table, meta.derived_left, aux_source_table);
		RowIdentity identity;
		if (duckdb_target) {
			con.context->RunFunctionInTransaction([&] {
				identity = BindRefreshRowIdentity(planning_context, target_dialect, left_source, meta.left_alias,
				                                  meta.left_cols, meta.left_exprs);
			});
		}
		auto right_source = SemiAntiInputRelation(meta.right_table, meta.derived_right, aux_source_table);
		auto sql = BuildSemiAntiAuxStateCreateSQL(aux_table_sql(meta.aux_table), meta, left_source, right_source, true,
		                                          identity);
		auto stats = RefreshMetadata::SemiAntiRightStatsTable(meta);
		if (!stats.empty()) {
			sql += ";\n" + BuildSemiAntiRightStatsCreateSQL(aux_table_sql(stats), meta, right_source, true);
		}
		return sql;
	};
	// A full recompute leaves the semi/anti aux state behind its new watermarks, so it renames the state
	// aside (constant time); the next refresh finding it missing recomputes the view again and rebuilds
	// the state with it (semi_anti_aux_stale), dropping the renamed tables.
	bool semi_anti_aux_stale = false;
	auto rebuild_aux_state = [&](string &source_sql) {
		auto query = rebuild_distinct_aux(source_sql);
		// The rebuilt result consumes the same deltas as its per-group support state.
		if (view_query_type == RefreshType::COUNT_DISTINCT_INCREMENTAL) {
			RefreshMetadata::CountDistinctAuxMeta meta;
			if (metadata.GetCountDistinctAuxMeta(view_name, meta)) {
				query += build_count_distinct_aux(meta) + ";\n";
			}
		} else if (view_query_type == RefreshType::SIMPLE_AGGREGATE) {
			RefreshMetadata::FilteredGroupCountAuxMeta meta;
			if (metadata.GetFilteredGroupCountAuxMeta(view_name, meta)) {
				query += build_filtered_group_count_aux(meta) + ";\n";
			}
		}
		RefreshMetadata::SemiAntiAuxMeta semi_anti;
		if (view_query_type != RefreshType::SEMI_ANTI_RECOMPUTE || !metadata.GetSemiAntiAuxMeta(view_name, semi_anti)) {
			return query;
		}
		if (semi_anti_aux_stale) {
			OPENIVM_DEBUG_PRINT("[UPSERT] Rebuilding semi/anti aux state for %s\n", view_name.c_str());
			query += build_semi_anti_aux(semi_anti) + ";\n";
		}
		for (auto &table : {semi_anti.aux_table, RefreshMetadata::SemiAntiRightStatsTable(semi_anti)}) {
			if (!table.empty()) {
				auto stale = RefreshMetadata::StaleAuxTableName(table);
				query += "DROP TABLE IF EXISTS " + aux_table_sql(stale) + ";\n";
				if (!semi_anti_aux_stale) {
					query += "ALTER TABLE IF EXISTS " + aux_table_sql(table) + " RENAME TO " +
					         SqlUtils::QuoteIdentifier(stale) + ";\n";
				}
			}
		}
		if (semi_anti_aux_stale) {
			// The data table holds exactly the visible aux rows.
			source_sql = BuildSemiAntiDataRowsSQL(aux_table_sql(semi_anti.aux_table), semi_anti);
			return query;
		}
		// The stored query can carry hidden columns the semi/anti data table does not have.
		auto columns = semi_anti.output_cols;
		if (semi_anti.distinct_output) {
			columns.push_back(openivm::DISTINCT_COUNT_COL);
		}
		source_sql = "SELECT " + SqlUtils::JoinQuotedColumns(columns) + " FROM (" + source_sql + ") openivm_saj_q";
		return query;
	};
	auto in_progress_sql = [&](bool value) {
		return "UPDATE " + views_metadata_table + " SET refresh_in_progress = " + (value ? "true" : "false") +
		       " WHERE " + RefreshMetadata::ViewKeyPredicate(view_name, "view_name", target_dialect) + ";\n";
	};
	auto build_ducklake_checkpoint = [&](const RefreshMetadata::DeltaSource &source, bool update_identity) {
		DuckLakeSourceLocation loc;
		loc.catalog_name = source.catalog_name;
		if (update_identity || loc.catalog_name.empty()) {
			loc = ResolveDuckLakeSourceLocation(metadata, target, source.table_name);
		}
		string snapshot_expr =
		    cross_system ? DuckLakeSnapshotPlaceholder(loc.catalog_name)
		                 : "(SELECT id FROM " + SqlUtils::QuoteIdentifier(loc.catalog_name) + ".current_snapshot())";
		string source_table_id;
		if (update_identity) {
			source_table_id = "(" +
			                  RefreshMetadata::BuildDuckLakeTableIdAtSQL(loc.catalog_name, loc.schema_name,
			                                                             loc.table_name, snapshot_expr) +
			                  ")";
		}
		return RefreshMetadata::BuildDuckLakeRefreshMetadataSQL(view_name, {source.table_name}, snapshot_expr,
		                                                        delta_metadata_table, source_table_id, target_dialect);
	};
	// Shared storage needs the visible target columns. A keyed upsert also needs the
	// indexed table's column types to keep floating zero keys in sync.
	vector<string> upsert_columns;
	vector<LogicalType> upsert_types;
	auto read_upsert_columns = [&]() {
		if (shared_storage) {
			upsert_columns = publication_columns;
			upsert_columns.erase(
			    std::remove(upsert_columns.begin(), upsert_columns.end(), openivm::PUBLISHED_ORDINAL_COL),
			    upsert_columns.end());
			return;
		}
		if (!index_delta_view_catalog_entry || !duckdb_target || !upsert_columns.empty()) {
			return;
		}
		con.context->RunFunctionInTransaction([&]() {
			auto &entry =
			    SqlUtils::GetTable(*con.context, internal_catalog_name, internal_schema_name, data_table_bare);
			upsert_columns = entry.GetColumns().GetColumnNames();
			for (auto &column : entry.GetColumns().Logical()) {
				upsert_types.push_back(column.GetType());
			}
		});
	};
	// Recompute the whole view, separating legacy storage before writing to it. Recovery clears the
	// interruption marker once the recomputed state and its watermarks have both committed.
	auto build_full_recompute = [&](bool recovering) {
		auto source_sql = view_query_sql;
		auto aux_rebuild = rebuild_aux_state(source_sql);
		if (target_dialect == SqlDialect::SPARK || (!view_time_travel_pins.Empty() && !duckdb_target)) {
			source_sql = RenderStoredViewQueryForDialect(
			    con, source_sql, vector<string>(), target_dialect, view_time_travel_pins, creation_search_path,
			    /*infer_spark_case_null_type=*/target_dialect == SqlDialect::SPARK);
		}
		string ducklake_checkpoints;
		for (auto &source : delta_sources) {
			if (StringUtil::CIEquals(source.catalog_type, "ducklake")) {
				ducklake_checkpoints += build_ducklake_checkpoint(source, true);
			}
		}
		read_upsert_columns();
		auto query =
		    aux_rebuild + BuildRecomputeQuery(metadata, view_name, source_sql, ducklake_checkpoints, upsert_columns,
		                                      upsert_types, cross_system, caller_transaction, target_dialect,
		                                      target.attached_db_catalog_name, target.attached_db_schema_name,
		                                      internal_catalog_prefix, metadata_prefix, out_post_meta, deferred_cleanup,
		                                      delta_metadata_tables, cleanup_data_catalog,
		                                      shared_storage ? data_table : string());
		if (cross_system && out_pre_meta && out_post_meta) {
			*out_pre_meta = in_progress_sql(true);
			*out_post_meta += in_progress_sql(false);
		} else if (recovering) {
			query += "\n" + in_progress_sql(false);
		}
		return split_storage_sql + query;
	};
	auto recovery_start = profile_now();
	bool recover_with_cascade_delta = false;
	{
		auto flag_result = con.Query("SELECT refresh_in_progress FROM " + string(openivm::VIEWS_TABLE) + " WHERE " +
		                             RefreshMetadata::ViewKeyPredicate(view_name));
		bool interrupted = !flag_result->HasError() && flag_result->RowCount() > 0 &&
		                   !flag_result->Collection().GetValue(0, 0).IsNull() &&
		                   flag_result->Collection().GetValue(0, 0).GetValue<bool>();
		if (interrupted) {
			Printer::Print("Warning: recovering '" + RefreshMetadata::KeyDisplayName(view_name) +
			               "' from interrupted refresh via full recompute.");
		}
		// Dependent views read this view's delta. A plain recompute would replace the rows
		// without emitting the change, so recover through the cascading full refresh below.
		recover_with_cascade_delta = interrupted && metadata.HasDownstreamViews(view_name, false);
		if (interrupted && !recover_with_cascade_delta) {
			return finalize_refresh_sql(build_full_recompute(true));
		}
	}
	add_profile_step("generate_refresh_sql.recovery_check", recovery_start);
	bool source_has_left_join = metadata.HasLeftJoin(view_name);
	bool source_has_full_outer = source_has_left_join && metadata.HasFullOuter(view_name);
	bool left_join_merge = source_has_left_join && !source_has_full_outer &&
	                       SqlUtils::GetBoolSetting(context, "openivm_left_join_merge", false);
	bool full_outer_merge =
	    source_has_full_outer && SqlUtils::GetBoolSetting(context, "openivm_full_outer_merge", false);
	bool has_minmax = metadata.HasMinMax(view_name) || view_query_type == RefreshType::AGGREGATE_HAVING ||
	                  (source_has_left_join && !source_has_full_outer && !left_join_merge) ||
	                  (source_has_full_outer && !full_outer_merge);
	bool force_full_refresh = StringUtil::CIEquals(SqlUtils::GetStringSetting(context, "openivm_refresh_mode"), "full");
	// The cascading full refresh clears refresh_in_progress with the watermarks (meta_post).
	force_full_refresh = force_full_refresh || recover_with_cascade_delta;
	bool metadata_requires_full_refresh =
	    precomputed_delta_activity && precomputed_delta_activity->requires_full_refresh;
	DeltaActivityResult local_delta_activity;
	const DeltaActivityResult *refresh_delta_activity = precomputed_delta_activity;
	if (!refresh_delta_activity && !force_full_refresh && view_query_type != RefreshType::FULL_REFRESH) {
		auto activity_start = profile_now();
		local_delta_activity = BuildDeltaActivityResult(metadata, con, target, delta_table_names);
		refresh_delta_activity = &local_delta_activity;
		metadata_requires_full_refresh = local_delta_activity.requires_full_refresh;
		add_profile_step(
		    "generate_refresh_sql.delta_activity", activity_start,
		    "active_sources=" + to_string(local_delta_activity.active_delta_table_names.size()) +
		        "; requires_full_refresh=" + string(local_delta_activity.requires_full_refresh ? "true" : "false"));
	}
	// The DuckLake N-term compiler runs later through the optimizer extension. Reuse the source activity
	// already established above instead of probing every leaf's snapshot manifest a second time.
	if (refresh_delta_activity && !active_facts.compile_only) {
		for (auto &source : refresh_delta_activity->sources) {
			if (!source.ducklake && source.ok && source.delete_rows >= 0 && !source.catalog_name.empty() &&
			    !source.schema_name.empty() && !source.last_update.IsNull()) {
				// Join compilation reuses these counts and watermarks instead of re-reading every leaf.
				openivm::SourceDeltaActivity activity;
				activity.delta_key = source.delta_table_name;
				activity.delta_table_sql = source.delta_table_sql;
				activity.last_update = source.last_update;
				activity.pending_rows = source.pending_rows;
				activity.delete_rows = source.delete_rows;
				inner_facts_slot_facts->delta_activity[SqlUtils::FullName(source.catalog_name, source.schema_name,
				                                                          source.source_table_name)] = activity;
				continue;
			}
			if (!source.ducklake || !source.ok || source.source_table_name.empty()) {
				continue;
			}
			if (source.has_deletes && !source.single_change.empty()) {
				auto scan = BuildDuckLakeSignedDeltaRelation(
				    {source.catalog_name, source.schema_name, source.source_table_name}, source.last_snapshot_id,
				    source.current_snapshot_id);
				inner_facts_slot_facts->ducklake_single_changes.emplace(std::move(scan), source.single_change);
			}
			const char *shape = !source.has_changes ? "UNCHANGED" : (source.has_deletes ? "MIXED" : "INSERT_ONLY");
			inner_facts_slot_facts
			    ->delta_shape[SqlUtils::FullName(source.catalog_name, source.schema_name, source.source_table_name)] =
			    shape;
		}
	}

	bool adaptive_recompute = false;
	if (adaptive_refresh) {
		auto adaptive_start = profile_now();
		if (!refresh_delta_activity) {
			local_delta_activity = BuildDeltaActivityResult(metadata, con, target, delta_table_names);
		}
		con.BeginTransaction();
		auto cost_estimate = EstimateViewRefreshCost(
		    planning_context, view_query_sql, view_name,
		    refresh_delta_activity ? *refresh_delta_activity : local_delta_activity, creation_search_path);
		con.Rollback();
		if (out_adaptive_estimate) {
			*out_adaptive_estimate = cost_estimate;
		}
		adaptive_recompute = cost_estimate.ShouldRecompute();
		if (adaptive_recompute) {
			OPENIVM_DEBUG_PRINT("[ADAPTIVE] Full recompute is cheaper — skipping IVM\n");
		}
		add_profile_step("generate_refresh_sql.adaptive_cost", adaptive_start,
		                 adaptive_recompute ? "strategy=full" : "strategy=incremental");
	}

	string delta_view_name_bare = SqlUtils::DeltaName(view_name);
	string delta_view_name = internal_catalog_prefix + SqlUtils::QuoteIdentifier(delta_view_name_bare);
	// Within this locked attempt the owner's check included both published
	// and direct consumers. A negative result covers this narrower question.
	bool standalone = view_record && !view_record->invalidated && view_record->standalone_ducklake;
	bool has_downstream = !standalone && metadata.HasDownstreamViews(view_name, false);
	bool full_recompute_needs_cascade_delta = has_downstream || active_facts.force_view_delta_cascade;
	bool use_full_recompute = force_full_refresh || metadata_requires_full_refresh ||
	                          view_query_type == RefreshType::FULL_REFRESH || adaptive_recompute;
	RefreshMetadata::SemiAntiAuxMeta semi_anti_meta;
	// The empty-refresh probe already found the aux state current for a direct refresh. A compiled
	// program (transaction, pipeline) runs in the caller's transaction, where an earlier full refresh
	// may have renamed the aux state aside: it looks for the state in the caller's own catalog.
	auto missing_in_caller = [&](const string &table) {
		return !table.empty() && !SqlUtils::TryGetEntry(context, CatalogType::TABLE_ENTRY, internal_catalog_name,
		                                                internal_schema_name, table);
	};
	if (view_query_type == RefreshType::SEMI_ANTI_RECOMPUTE &&
	    (active_facts.compile_only ? duckdb_target : !precomputed_delta_activity) &&
	    metadata.GetSemiAntiAuxMeta(view_name, semi_anti_meta) &&
	    (active_facts.compile_only
	         ? missing_in_caller(semi_anti_meta.aux_table) ||
	               missing_in_caller(RefreshMetadata::SemiAntiRightStatsTable(semi_anti_meta))
	         : metadata.AuxStateNeedsRepair(view_name, internal_catalog_name, internal_schema_name))) {
		semi_anti_aux_stale = true;
		use_full_recompute = true;
	}

	if (use_full_recompute && !full_recompute_needs_cascade_delta) {
		auto full_refresh_start = profile_now();
		// A recomputed MV committed without its new watermarks would replay the old deltas incrementally.
		auto recompute_query = build_full_recompute(false);
		add_profile_step("generate_refresh_sql.dispatch", full_refresh_start,
		                 "full_recompute=true; metadata_requires_full_refresh=" +
		                     string(metadata_requires_full_refresh ? "true" : "false") +
		                     "; adaptive_recompute=" + string(adaptive_recompute ? "true" : "false") +
		                     "; sql_bytes=" + to_string(recompute_query.size()));
		return finalize_refresh_sql(recompute_query);
	}
	RefreshType dispatch_refresh_type = use_full_recompute ? RefreshType::FULL_REFRESH : view_query_type;
	auto delta_skip_reason = DeltaProductionSkipReason(dispatch_refresh_type);
	auto group_cols = dispatch_refresh_type == RefreshType::WINDOW_PARTITION
	                      ? metadata.GetWindowPartitionColumns(view_name)
	                      : metadata.GetGroupColumns(view_name);
	RefreshPublicationScope retained_publication_scope;
	auto publication_scope = !publication_query.empty() && !global_publication && target_is_ducklake && duckdb_target
	                             ? &retained_publication_scope
	                             : nullptr;
	auto can_publish = [&](const vector<string> &columns) {
		return std::all_of(columns.begin(), columns.end(),
		                   [&](const string &column) { return VectorContains(publication_columns, column); });
	};
	auto visible_publication_columns = [&]() {
		vector<string> columns;
		for (auto &column : publication_columns) {
			if (column != openivm::PUBLISHED_ORDINAL_COL) {
				columns.push_back(column);
			}
		}
		return columns;
	};
	vector<string> window_publication_keys;
	if (dispatch_refresh_type == RefreshType::WINDOW_PARTITION && !group_cols.empty() && !publication_query.empty() &&
	    !global_publication && !target_is_ducklake && duckdb_target &&
	    std::none_of(delta_sources.begin(), delta_sources.end(), [](const RefreshMetadata::DeltaSource &source) {
		    return StringUtil::CIEquals(source.catalog_type, "ducklake");
	    })) {
		// Recompute emits exact old/new rows, not aggregate arithmetic. Restrict
		// publication to their visible tuples instead of every row in a partition.
		window_publication_keys = visible_publication_columns();
	}
	bool emit_cascade_delta_for_recompute =
	    (active_facts.force_view_delta_cascade || !window_publication_keys.empty() ||
	     (shared_recompute && !group_cols.empty())) &&
	    (dispatch_refresh_type == RefreshType::WINDOW_PARTITION ||
	     dispatch_refresh_type == RefreshType::GROUP_RECOMPUTE);
	auto column_metadata_start = profile_now();
	vector<string> column_names;
	vector<LogicalType> column_types;
	bool has_ts_col = false;
	auto read_delta_columns = [&](TableCatalogEntry &entry) {
		for (auto &column : entry.GetColumns().Logical()) {
			const auto &name = column.Name().GetIdentifierName();
			if (name == openivm::TIMESTAMP_COL) {
				has_ts_col = true;
				continue;
			}
			column_names.push_back(name);
			column_types.push_back(column.GetType());
		}
	};
	if (delta_view_catalog_entry) {
		read_delta_columns(*delta_view_catalog_entry);
	} else {
		// Global column enumeration binds every snapshot publication view. Read only
		// this delta table and copy its schema while the catalog transaction is live.
		// Metadata is read first: a read the view's record cannot serve queries `con`, whose context the
		// transaction function holds locked.
		const auto sql_name = metadata.GetViewSQLName(view_name);
		con.context->RunFunctionInTransaction([&]() {
			auto &entry = SqlUtils::GetTable(*con.context, internal_catalog_name, internal_schema_name,
			                                 SqlUtils::DeltaName(view_name));
			read_delta_columns(entry);
			if (target_is_ducklake && duckdb_target &&
			    (view_query_type == RefreshType::WINDOW_PARTITION ||
			     (needs_group_key_collation &&
			      std::any_of(column_types.begin(), column_types.end(),
			                  [](const LogicalType &type) { return type.id() == LogicalTypeId::VARCHAR; })))) {
				// DuckLake strips collations from storage. The public view preserves the bound output types.
				auto &view = Catalog::GetEntry<ViewCatalogEntry>(
				    *con.context, QualifiedName(Identifier(view_catalog_name), Identifier(view_schema_name),
				                                Identifier(sql_name.empty() ? view_name : sql_name)));
				if (snapshot_publication && PlainSnapshotProjection(view, PublishedViewName(view_name))) {
					return;
				}
				view.BindView(*con.context);
				auto columns = view.GetColumnInfo();
				for (idx_t i = 0; i < columns->names.size(); i++) {
					if (SqlUtils::IsCollatedString(columns->types[i], "")) {
						collated_data_types.emplace(columns->names[i].GetIdentifierName(), columns->types[i]);
					}
				}
			}
		});
	}
	if (dispatch_refresh_type == RefreshType::GROUP_RECOMPUTE &&
	    std::any_of(group_cols.begin(), group_cols.end(),
	                [&](const string &key) { return !VectorContains(column_names, key); })) {
		// Legacy metadata sanitized the bound names before CTAS deduplicated the physical names.
		vector<string> prepared;
		con.context->RunFunctionInTransaction([&]() {
			ScopedViewSearchPath binding_path(*con.context, creation_search_path);
			Parser parser(SqlUtils::BuiltinParserOptions(*con.context));
			parser.ParseQuery(view_query_sql);
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			prepared = PrepareOutputNames(nullptr, IdentifiersToStrings(planner.names));
		});
		for (auto &key : group_cols) {
			auto alias = std::find(prepared.begin(), prepared.end(), key);
			if (alias != prepared.end() && idx_t(alias - prepared.begin()) < column_names.size()) {
				key = column_names[alias - prepared.begin()];
			}
		}
	}
	auto restore_collations = [&](const vector<string> &names, vector<LogicalType> &types) {
		for (idx_t i = 0; i < names.size(); i++) {
			auto match = collated_data_types.find(names[i]);
			if (match != collated_data_types.end()) {
				types[i] = match->second;
			}
		}
	};
	restore_collations(column_names, column_types);
	if (target_is_ducklake) {
		// Publication reads the same uncollated backing columns as refresh.
		restore_collations(publication_columns, publication_types);
	}
	row_identity.columns = column_names;
	row_identity.types = column_types;
	add_profile_step("generate_refresh_sql.column_metadata", column_metadata_start,
	                 "columns=" + to_string(column_names.size()));

	string upsert_query;
	string shared_projection_net;
	// The ranked rowid-delete program that replaces an exhaustive tuple delete removing too many rows.
	string fallback_upsert_query;
	string appended_projection_rows;
	bool window_uses_suffix = false;
	string delta_ts_filter =
	    BuildDeltaTimestampFilter(con, view_name, has_ts_col, standalone ? view_record.get() : nullptr);
	bool has_left_join = VectorContains(column_names, openivm::LEFT_KEY_COL);
	bool has_full_outer = VectorContains(column_names, openivm::RIGHT_KEY_COL);
	OPENIVM_DEBUG_PRINT("[UPSERT] has_left_join=%d has_full_outer=%d\n", has_left_join, has_full_outer);

	auto fast_path_start = profile_now();
	// The semi/anti upsert has no insert-only fast path; skip classifying the batch.
	DeltaFastPathFlags fast_paths;
	if (view_query_type == RefreshType::SEMI_ANTI_RECOMPUTE) {
		fast_paths.active_delta_table_names = refresh_delta_activity && !active_facts.compile_only
		                                          ? refresh_delta_activity->active_delta_table_names
		                                          : delta_table_names;
	} else {
		fast_paths = ResolveDeltaFastPathFlags(context, metadata, con, target, view_query_type, delta_table_names,
		                                       refresh_delta_activity, &active_facts);
	}
	add_profile_step("generate_refresh_sql.delta_fast_paths", fast_path_start,
	                 "insert_only=" + string(fast_paths.insert_only ? "true" : "false") +
	                     "; skip_agg_delete=" + string(fast_paths.skip_agg_delete ? "true" : "false") +
	                     "; skip_proj_delete=" + string(fast_paths.skip_proj_delete ? "true" : "false") +
	                     "; minmax_incremental=" + string(fast_paths.minmax_incremental ? "true" : "false") +
	                     (refresh_delta_activity && !refresh_delta_activity->current_source_query.empty()
	                          ? "; current_publication=true"
	                          : ""));
	bool insert_only = fast_paths.insert_only;
	bool skip_agg_delete = fast_paths.skip_agg_delete;
	bool use_transient_mv_delta = target_is_ducklake && !has_downstream && !insert_only && has_left_join &&
	                              dispatch_refresh_type == RefreshType::SIMPLE_PROJECTION && duckdb_target;
	bool skip_proj_delete = fast_paths.skip_proj_delete;
	inner_facts_slot_facts->append_projection_delta =
	    dispatch_refresh_type == RefreshType::SIMPLE_PROJECTION && (skip_proj_delete || (insert_only && has_left_join));
	bool minmax_incremental = fast_paths.minmax_incremental;
	bool running_window_incremental =
	    (active_facts.running_window_incremental && active_facts.assume_insert_only &&
	     !fast_paths.retracts_on_insert) ||
	    (insert_only && SqlUtils::GetBoolSetting(context, "openivm_running_window_incremental", false));
	auto agg_types = metadata.GetAggregateTypes(view_name);
	auto derived_output_info = metadata.GetDerivedAggregateOutputs(view_name);
	string scalar_outputs_metadata_sql;
	string distinct_collations_metadata_sql;
	if (dispatch_refresh_type == RefreshType::SIMPLE_AGGREGATE && !has_minmax &&
	    ScalarAggregateNeedsOutputBindings(column_names, derived_output_info)) {
		auto columns = SqlUtils::WithoutMultiplicity(column_names);
		{
			ScopedViewSearchPath binding_path(*con.context, creation_search_path);
			derived_output_info = BindStoredScalarOutputs(con, view_query_sql, columns, default_db);
		}
		if (!derived_output_info.complete || ScalarAggregateNeedsOutputBindings(columns, derived_output_info)) {
			throw BinderException("Could not resolve legacy scalar aggregate outputs for '%s'", view_name);
		}
		OPENIVM_DEBUG_PRINT("[UPSERT] Recovered bound scalar aggregate outputs for %s\n", view_name.c_str());
		if (!active_facts.compile_only && view_record && view_record->view.count("derived_aggregate_outputs_json")) {
			scalar_outputs_metadata_sql =
			    "UPDATE " + views_metadata_table + " SET derived_aggregate_outputs_json = " +
			    DialectQuoteString(RefreshMetadata::DerivedAggregateOutputsToJson(derived_output_info),
			                       target_dialect) +
			    " WHERE " + RefreshMetadata::ViewKeyPredicate(view_name, "view_name", target_dialect) + ";\n";
		}
	}
	DerivedAggregateOutputRenderer render_derived_output;
	if (!duckdb_target && !derived_output_info.outputs.empty()) {
		OPENIVM_DEBUG_PRINT("[UPSERT] Rendering %zu derived aggregate outputs in the target dialect\n",
		                    derived_output_info.outputs.size());
		render_derived_output = [&](const string &expression_sql, const unordered_map<string, string> &replacements) {
			return RenderStoredExpressionForDialect(con, expression_sql, data_table,
			                                        SqlUtils::WithoutMultiplicity(column_names), target_dialect,
			                                        replacements, creation_search_path);
		};
	}
	unordered_map<string, string> derived_output_expressions;
	for (auto &output : derived_output_info.outputs) {
		if (!VectorContains(group_cols, output.output_column)) {
			derived_output_expressions[output.output_column] = output.expression_sql;
		}
	}
	bool has_unstripped_having =
	    view_query_type == RefreshType::AGGREGATE_HAVING && metadata.GetHavingPredicate(view_name).empty();
	bool has_argminmax = std::any_of(agg_types.begin(), agg_types.end(), IsRecomputeOnlyAggregate);
	bool aggregate_insert_only = !has_argminmax && (has_minmax ? insert_only && minmax_incremental : skip_agg_delete);

	// AGGREGATE_GROUP cascade-delta dispatch.
	//
	// When force_view_delta_cascade=true, CompileAggregateGroups's recompute
	// branch emits the cascade-delta via the LPTS ComputeDelta query plus a
	// NULL-padded retract/add-back companion. For MIN/MAX (and other
	// recompute-driving aggregates) the LPTS sum-delta produces rows with
	// stale non-key values, and the NULL companion cancels out when a
	// downstream SIMPLE_PROJECTION aggregates by (key, non-key) — so
	// downstream INNER JOINs on the non-key columns evaluate to UNKNOWN and
	// the stale row is never deleted from the downstream MV.
	//
	// Route through CompileGroupRecompute with emit_cascade_delta=true so the
	// cascade-delta is built from real openivm_old_<view> / openivm_new_<view>
	// snapshots + signed-multiset insert.
	//
	// Excluded:
	//   - source_has_full_outer — handled by BuildFullOuterAffectedGroupRefresh
	//     with its own semantics.
	//   - AGGREGATE_HAVING — an outer-join path below discovers additional
	//     NULL-extended keys before publishing changed groups.
	// Compile-only callers receive the refresh SQL template and re-run it against their own deltas,
	// so every source counts as active even when its local delta is empty.
	auto group_recompute_sources = fast_paths.active_delta_table_names;
	if (group_recompute_sources.empty() && active_facts.compile_only) {
		group_recompute_sources = delta_table_names;
	}
	auto build_group_recompute_specs = [&]() {
		return BuildGroupRecomputeDeltaSpecs(metadata, target, con, group_recompute_sources,
		                                     duckdb_target && !active_facts.compile_only ? refresh_delta_activity
		                                                                                 : nullptr);
	};
	auto compile_group_recompute = [&](vector<string> keys, GroupRecomputeAffectedMode affected_mode,
	                                   const string &affected_query, bool emit_cascade,
	                                   const GroupRecomputeOutputOptions &output = {}) -> string {
		if (group_recompute_sources.empty() && !active_facts.compile_only) {
			OPENIVM_DEBUG_PRINT("[UPSERT] GROUP_RECOMPUTE has no active deltas after filtering\n");
			return "";
		}
		if (affected_mode == GroupRecomputeAffectedMode::DIRECT_SOURCE_KEYS ||
		    affected_mode == GroupRecomputeAffectedMode::UNION_DELTA_KEYS) {
			// Scope even unchanged UNION arms to the keys discovered on the active arms;
			// UNION key discovery replaces every current scan, including those with an empty delta.
			group_recompute_sources = delta_table_names;
		}
		auto delta_specs = build_group_recompute_specs();
		auto occurrences = metadata.GetGroupRecomputeSourceOccurrences(view_name);
		ApplyGroupRecomputeSourceOccurrences(delta_specs, occurrences);
		// In a grouped self-join the same direct key restricts both arms. Never
		// bake a run-time proof about the sum into a reusable compiled program.
		if (affected_mode == GroupRecomputeAffectedMode::CURRENT_DIFF && duckdb_target && target_is_ducklake &&
		    !active_facts.compile_only && delta_table_names.size() == 1 && delta_specs.size() == 1 &&
		    !delta_specs.front().source_key.empty()) {
			vector<DuckLakeSourceSpec> sources;
			if (occurrences.size() == 1 && !occurrences.front().exact_sum_input.empty() &&
			    BuildDuckLakeSourceSpecs(metadata, target, delta_table_names, sources) &&
			    CanRepairDuckLakeGroups(con, sources.front(), occurrences.front().exact_sum_input)) {
				affected_mode = GroupRecomputeAffectedMode::DIRECT_SOURCE_KEYS;
				keys = {delta_specs.front().source_key};
				auto &additional = occurrences.front().additional_keys;
				if (!additional.empty()) {
					keys.insert(keys.end(), additional.begin(), additional.end());
					// No rename is needed. Use the existing multi-column key path.
					delta_specs.front().source_key.clear();
				}
			}
		}
		bool has_source_deletes =
		    fast_paths.retracts_on_insert ||
		    (active_facts.compile_only ? !active_facts.assume_insert_only
		                               : !refresh_delta_activity || refresh_delta_activity->any_has_deletes);
		OPENIVM_DEBUG_PRINT("[UPSERT] GROUP_RECOMPUTE (%zu group cols, %zu sources, affected_mode=%s)\n", keys.size(),
		                    delta_specs.size(), GroupRecomputeAffectedModeName(affected_mode));
		return CompileGroupRecompute(*con.context, view_name, view_query_sql, keys, delta_specs,
		                             internal_catalog_prefix, emit_cascade, affected_mode, affected_query,
		                             has_source_deletes, row_identity, output);
	};
	auto render_spark_group_query = [&](const string &query, const vector<string> &names) {
		return RenderStoredViewQueryForDialect(con, query, names, target_dialect, view_time_travel_pins,
		                                       creation_search_path,
		                                       /*infer_spark_case_null_type=*/true);
	};
	auto render_spark_guarded_query = [&](const string &query, const vector<string> &names,
	                                      const vector<GroupRecomputeScanGuard> &guards) {
		return RenderStoredViewQueryForDialect(con, query, names, target_dialect, view_time_travel_pins,
		                                       creation_search_path, /*infer_spark_case_null_type=*/true, "",
		                                       SqlDialect::DUCKDB, guards);
	};
	auto compile_join_recompute = [&](const vector<string> &keys, GroupRecomputeAffectedMode affected_mode,
	                                  bool indexed = false) {
		// The join's primary delta cannot name every changed key through a derived input.
		// Compile the affected variants and skip primary delta production.
		delta_skip_reason = RefreshTypeName(RefreshType::GROUP_RECOMPUTE);
		use_transient_mv_delta = false;
		// Emit both affected row images for native raw consumers. A set difference would
		// cancel SQL-equal values that a downstream expression can distinguish.
		const bool projection = dispatch_refresh_type == RefreshType::SIMPLE_PROJECTION;
		has_downstream |= projection && active_facts.force_view_delta_cascade;
		emit_cascade_delta_for_recompute = projection && has_downstream && duckdb_target;
		bool scope_publication = !emit_cascade_delta_for_recompute && duckdb_target && !publication_query.empty() &&
		                         !global_publication && can_publish(keys);
		GroupRecomputeOutputOptions output;
		if (split_shared_storage) {
			output.identity_source = internal_catalog_prefix + SqlUtils::QuoteIdentifier(PublishedViewName(view_name));
		}
		output.indexed = indexed;
		output.publication_scope = scope_publication ? &retained_publication_scope : nullptr;
		if (indexed || target_dialect == SqlDialect::SPARK) {
			output.data_columns = SqlUtils::WithoutMultiplicity(column_names);
		}
		if (indexed && std::any_of(column_types.begin(), column_types.end(),
		                           [](const LogicalType &type) { return type.IsFloating(); })) {
			for (idx_t i = 0; i < column_names.size(); i++) {
				if (column_names[i] != openivm::MULTIPLICITY_COL) {
					output.data_column_types.push_back(column_types[i]);
				}
			}
		}
		if (target_dialect == SqlDialect::SPARK) {
			output.render_query = render_spark_group_query;
		}
		return compile_group_recompute(keys, affected_mode, "", emit_cascade_delta_for_recompute, output);
	};
	AggregateGroupsOutcome aggregate_outcome;
	vector<GroupRecomputeDeltaSpec> aggregate_recompute_delta_specs;
	if (active_facts.force_view_delta_cascade && dispatch_refresh_type == RefreshType::AGGREGATE_GROUP &&
	    !source_has_full_outer && !group_cols.empty() && !group_recompute_sources.empty()) {
		aggregate_recompute_delta_specs = build_group_recompute_specs();
	}
	auto repair_guard = NonFiniteRepairGuard::NONE;
	if (guard_nonfinite_repair && !active_facts.compile_only && duckdb_target) {
		// Only use RETURNING on native backing data. DuckLake writes do not support it.
		repair_guard =
		    direct_native_refresh || target_is_native ? NonFiniteRepairGuard::RETURNING : NonFiniteRepairGuard::PROBE;
	}

	AggregateRepairQueryRenderer render_repair_query;
	if (!duckdb_target) {
		render_repair_query = [&](const string &query, const string &scan_guard) {
			return RenderStoredViewQueryForDialect(con, query, SqlUtils::WithoutMultiplicity(column_names),
			                                       target_dialect, view_time_travel_pins, creation_search_path,
			                                       /*infer_spark_case_null_type=*/false, scan_guard);
		};
	}

	auto aggregate_options = [&](bool aggregate_has_minmax, bool aggregate_insert_only_flag) {
		AggregateGroupsOptions options;
		options.unique_index = index_delta_view_catalog_entry;
		options.view_query_sql = view_query_sql;
		options.has_minmax = aggregate_has_minmax;
		options.delta_ts_filter = delta_ts_filter;
		options.group_column_names = group_cols;
		options.catalog_prefix = internal_catalog_prefix;
		options.insert_only = aggregate_insert_only_flag;
		options.spark_merge_actions =
		    target_dialect == SqlDialect::SPARK && dispatch_refresh_type == RefreshType::AGGREGATE_GROUP;
		options.use_ducklake_rowid_upsert = target_is_ducklake && insert_only && !source_has_full_outer &&
		                                    dispatch_refresh_type == RefreshType::AGGREGATE_GROUP && duckdb_target;
		options.multi_action_merge = direct_native_refresh;
		options.aggregate_types = agg_types;
		options.aggregate_inputs = derived_output_info.inputs;
		options.derived_output_expressions = derived_output_expressions;
		options.render_derived_output = render_derived_output;
		options.derived_output_expressions_complete = derived_output_info.complete;
		options.column_types = column_types;
		options.row_identity = row_identity;
		options.dialect = target_dialect;
		options.nonfinite_repair_guard = repair_guard;
		options.render_repair_query = render_repair_query;
		if (target_dialect == SqlDialect::SPARK) {
			options.render_recompute_query = render_spark_group_query;
		}
		return options;
	};
	// Plan ComputeDelta(<view>[, mode]); the rewrite rule compiles the delta plan while it is optimized.
	auto plan_compute_delta = [&](const string &mode) {
		string compute_delta = "select * from ComputeDelta('" + SqlUtils::EscapeValue(internal_catalog_name) + "','" +
		                       SqlUtils::EscapeValue(internal_schema_name) + "','" + SqlUtils::EscapeValue(view_name) +
		                       "'" + (mode.empty() ? string() : ",'" + mode + "'") + ");";
		OPENIVM_DEBUG_PRINT("[UPSERT] Planning ComputeDelta query: %s\n", compute_delta.c_str());
		Parser p(SqlUtils::BuiltinParserOptions(context));
		p.ParseQuery(compute_delta);
		if (!plan_snapshot) {
			con.BeginTransaction();
		}
		Planner planner(planning_context);
		planner.CreatePlan(std::move(p.statements[0]));
		// deliminator: overflow guard on the deep generated SQL. Template set: keep the serialized
		// delta plan data-independent (the rewrite rule fires within this Optimize()).
		ScopedDisabledOptimizers disabled_optimizers(planning_context,
		                                             string(openivm::REFRESH_DISABLED_OPTIMIZERS) + "," +
		                                                 FinalPlanDisabledOptimizers(planning_context, cross_system));
		Optimizer optimizer(*planner.binder, planning_context);
		auto plan = optimizer.Optimize(std::move(planner.plan));
		LowerNegativeSignWitness(planning_context, *plan, target_dialect);
		if (!plan_snapshot) {
			con.Rollback();
		}
		if (!duckdb_target) {
			NeutralizeNestedZeroCounts(*plan);
		}
		return plan;
	};
	// A window over a nested top-k: SELECT the partition keys of the rows its input gained or lost, or "" if none.
	auto render_window_partition_keys = [&]() {
		auto plan = plan_compute_delta(openivm::COMPUTE_DELTA_WINDOW_PARTITION_KEYS);
		if (IsEmptyDeltaPlan(plan.get())) {
			return string();
		}
		SqlDialect dialect = target_dialect;
		auto ast =
		    LogicalPlanToAst(planning_context, plan, dialect,
		                     dialect == SqlDialect::DUCKDB ? SnapshotResolver() : view_time_travel_pins.Resolver(),
		                     CommonSubplanReusePolicy::PRESERVE_SOURCE_OCCURRENCES);
		return MarkSparkBridgeLiterals(
		    planning_context, dialect,
		    SqlUtils::StripTrailingSemicolon(
		        AstToCteList(*ast, dialect)->ToQuery(false, PartitionOutputColumns(group_cols))));
	};
	auto resolve_tracked_source = [&](const string &table) {
		return ResolveTrackedSourceInput(metadata, target, table, delta_table_names);
	};
	OPENIVM_DEBUG_PRINT("[UPSERT] Compiling upsert for type: %s\n", RefreshTypeName(dispatch_refresh_type));
	auto dispatch_start = profile_now();
	bool embeds_stored_query = dispatch_refresh_type == RefreshType::WINDOW_PARTITION;
	switch (dispatch_refresh_type) {
	case RefreshType::AGGREGATE_HAVING: {
		// Without HAVING MERGE every delta shape recomputes the affected groups.
		bool having_merge = SqlUtils::GetBoolSetting(context, "openivm_having_merge", true);
		if (source_has_left_join &&
		    !LeftJoinDeltaNullableQuiet(metadata, view_name, fast_paths.active_delta_table_names)) {
			bool indexed = index_delta_view_catalog_entry && duckdb_target;
			auto affected_mode = has_unstripped_having ? GroupRecomputeAffectedMode::CURRENT_DIFF
			                                           : GroupRecomputeAffectedMode::SOURCE_DELTA;
			upsert_query = compile_join_recompute(group_cols, affected_mode, indexed);
			break;
		}
		bool having_insert_only = having_merge && aggregate_insert_only;
		auto options = aggregate_options(!having_merge || has_minmax, having_insert_only);
		options.use_current_diff_affected_keys = has_unstripped_having;
		upsert_query = CompileAggregateGroups(view_name, column_names, options, &aggregate_outcome);
		break;
	}
	case RefreshType::AGGREGATE_GROUP: {
		if (source_has_full_outer && !full_outer_merge) {
			upsert_query = BuildFullOuterAffectedGroupRefresh(metadata, view_name, delta_table_names, group_cols,
			                                                  data_table, view_query_sql, delta_ts_filter,
			                                                  internal_catalog_prefix, "openivm_recompute");
		} else if (source_has_full_outer && full_outer_merge) {
			upsert_query = CompileAggregateGroups(view_name, column_names,
			                                      aggregate_options(has_argminmax, !has_argminmax && skip_agg_delete));
			upsert_query += BuildFullOuterAffectedGroupRefresh(metadata, view_name, delta_table_names, group_cols,
			                                                   data_table, view_query_sql, delta_ts_filter,
			                                                   internal_catalog_prefix, "openivm_unmatched");
		} else {
			// The inline merge-temp cascade snapshots affected groups into TEMP TABLEs
			// and reads them back later in the refresh program. Spark executes the
			// compile-only program statement-by-statement, so those temps do not
			// survive. For Spark, let the split-safe companion below emit the view
			// delta instead.
			bool inline_merge_cascade = active_facts.force_view_delta_cascade && target_dialect != SqlDialect::SPARK;
			// LEFT JOIN pipeline secondary delta (Larson & Zhou). Fetch it before compiling the MERGE so we can
			// tell CompileAggregateGroups which preserved-side aggregate columns must NOT be gated by the
			// (inner-side) openivm_match_count. The secondary INSERT itself is prepended to the MERGE below.
			RefreshMetadata::LeftJoinSecondaryMeta ljsec;
			bool have_ljsec = source_has_left_join && !source_has_full_outer &&
			                  metadata.GetLeftJoinSecondaryMeta(view_name, ljsec) && !ljsec.sql.empty();
			bool force_lj_group_recompute = source_has_left_join && !source_has_full_outer && !have_ljsec;
			// Resolve the per-level inner delta placeholders. Regular tables read their delta table;
			// DuckLake tables have none and must read ducklake_table_insertions/deletions between the
			// last-refreshed and current snapshot -- IDs that exist only here, not at CREATE time.
			if (have_ljsec) {
				auto lj_sources = metadata.GetDeltaSources(view_name, target.attached_db_catalog_name,
				                                           target.attached_db_schema_name);
				unordered_map<string, string> lj_delta_source_cache;
				unordered_map<string, int64_t> lj_snapshot_cache;
				auto build_ljsec_delta_source = [&](const string &base_table, const string &key_col) -> string {
					string cache_key = StringUtil::Lower(base_table) + "\n" + StringUtil::Lower(key_col);
					auto cached = lj_delta_source_cache.find(cache_key);
					if (cached != lj_delta_source_cache.end()) {
						return cached->second;
					}
					// Empty when the source cannot be resolved.
					auto &result = lj_delta_source_cache[cache_key];
					auto metadata_key = ResolveDeltaMetadataKey(metadata, view_name, base_table, delta_table_names);
					auto source = std::find_if(lj_sources.begin(), lj_sources.end(),
					                           [&](const RefreshMetadata::DeltaSource &entry) {
						                           return StringUtil::CIEquals(entry.table_name, metadata_key);
					                           });
					if (source == lj_sources.end()) {
						return result;
					}
					string delta_name = source->table_name;
					string relation;
					string where_clause;
					if (StringUtil::CIEquals(source->catalog_type, "ducklake")) {
						int64_t last_snap = metadata.GetLastSnapshotId(view_name, delta_name);
						auto snapshot = lj_snapshot_cache.find(source->catalog_name);
						if (snapshot == lj_snapshot_cache.end()) {
							snapshot = lj_snapshot_cache
							               .emplace(source->catalog_name,
							                        metadata.GetDuckLakeSourceSnapshot(source->catalog_name))
							               .first;
						}
						int64_t cur_snap = snapshot->second;
						if (source->catalog_name.empty() || last_snap < 0 || cur_snap < 0) {
							return result;
						}
						relation = BuildDuckLakeSignedDeltaRelation(
						    {source->catalog_name, source->schema_name,
						     metadata.GetSourceLocation(view_name, delta_name).table_name},
						    last_snap, cur_snap);
					} else {
						relation = metadata.ResolveDeltaQualifiedName(view_name, delta_name, view_catalog_name,
						                                              view_schema_name);
						where_clause = " WHERE " + string(openivm::TIMESTAMP_COL) + " >= (SELECT last_update FROM " +
						               delta_metadata_table + " WHERE " +
						               RefreshMetadata::DeltaSourceKeyPredicate(view_name, delta_name, target_dialect) +
						               ")";
					}
					// Insertions carry weight +1 and deletions -1.
					string projection = key_col.empty() ? "*"
					                                    : SqlUtils::QuoteIdentifier(key_col) + " AS __k, " +
					                                          string(openivm::MULTIPLICITY_COL) + " AS __m";
					return result = "(SELECT " + projection + " FROM " + relation + where_clause + ")";
				};
				// One inner-delta placeholder PER LEFT JOIN level; identities are index-aligned arrays.
				auto &lj_it = ljsec.inner_tables;
				auto &lj_ik = ljsec.inner_keys;
				// Views created before ff8a472b also stored a preserved-side placeholder
				// (__OPENIVM_LJSEC_PRES_DELTA_<n>__) that refresh no longer resolves.
				bool lj_ok = !lj_it.empty() && lj_it.size() == lj_ik.size() &&
				             ljsec.sql.find("__OPENIVM_LJSEC_PRES_DELTA_") == string::npos;
				unordered_map<string, string> source_replacements;
				for (size_t lvl = 0; lj_ok && lvl < lj_it.size(); lvl++) {
					string inner_src = build_ljsec_delta_source(lj_it[lvl], lj_ik[lvl]);
					if (inner_src.empty()) {
						lj_ok = false;
						break;
					}
					source_replacements.emplace(string(openivm::LJSEC_INNER_DELTA_PREFIX) + to_string(lvl) +
					                                openivm::LJSEC_PLACEHOLDER_SUFFIX,
					                            std::move(inner_src));
				}
				// Scan the stored DuckDB SQL before inserting fragments with target-dialect quoting.
				ljsec.sql = SqlUtils::RewriteTableReferences(ljsec.sql, [&](const vector<string> &parts) -> string {
					if (parts.size() != 1) {
						return "";
					}
					auto cached = source_replacements.find(parts[0]);
					if (cached != source_replacements.end()) {
						return cached->second;
					}
					if (StringUtil::StartsWith(parts[0], openivm::LJSEC_OLD_NATIVE_DELTA_PREFIX)) {
						auto source = parts[0].substr(string(openivm::LJSEC_OLD_NATIVE_DELTA_PREFIX).size());
						auto delta = build_ljsec_delta_source(source, "");
						lj_ok = lj_ok && !delta.empty();
						return delta;
					}
					if (!StringUtil::StartsWith(parts[0], openivm::LJSEC_OLD_SOURCE_PREFIX)) {
						return "";
					}
					auto source = parts[0].substr(string(openivm::LJSEC_OLD_SOURCE_PREFIX).size());
					auto key = ResolveDeltaMetadataKey(metadata, view_name, source, delta_table_names);
					if (metadata.IsDuckLakeTable(view_name, key)) {
						auto snapshot = metadata.GetLastSnapshotId(view_name, key);
						if (snapshot < 0) {
							throw CatalogException("Missing previous LEFT JOIN snapshot for '%s'", source);
						}
						return source_replacements[parts[0]] = source + " AT (VERSION => " + to_string(snapshot) + ")";
					}
					auto input = resolve_tracked_source(source);
					return source_replacements[parts[0]] = SqlUtils::BuildPreviousSourceRowsSQL(
					           input.table_sql, input.delta_sql, SqlUtils::DeltaSinceWatermarkSQL(input.last_update));
				});

				if (!lj_ok) {
					// Could not resolve a row source (e.g. missing snapshot metadata). Emitting the SQL with
					// placeholders intact would be a syntax error. The primary MERGE is not correct without
					// the complete secondary, so rebuild the affected groups instead.
					OPENIVM_DEBUG_PRINT("[UPSERT] LEFT JOIN secondary unresolved; forcing affected-group recompute\n");
					have_ljsec = false;
					force_lj_group_recompute = true;
				}
			}
			auto options = aggregate_options(has_minmax, aggregate_insert_only);
			if (!aggregate_recompute_delta_specs.empty()) {
				options.cascade_delta_specs = &aggregate_recompute_delta_specs;
				options.cascade_context = con.context.get();
			}
			options.inline_cascade_delta = inline_merge_cascade;
			options.preserved_side_cols = std::move(ljsec.preserved_cols);
			options.force_group_recompute = force_lj_group_recompute;
			upsert_query = CompileAggregateGroups(view_name, column_names, options, &aggregate_outcome);
			// Run the secondary-delta INSERT (NULL-padded reappearance rows for deepest-join match-count
			// transitions) AFTER the primary-delta INSERT and BEFORE the MERGE consolidation below.
			// ONLY meaningful when CompileAggregateGroups actually emitted the delta-arithmetic MERGE: the
			// secondary corrects THAT arithmetic. If it fell back to group-recompute (openivm_left_join_merge
			// =false, real MIN/MAX, a non-summable column, or derived-aggregate orphans), affected groups are
			// rebuilt from the base tables, so the corrected values are recomputed anyway and these rows only
			// widen the affected-group set. Skipping them is the correct scoping, not a bug fix: no observed
			// wrong-result case is attributable to emitting them here.
			if (have_ljsec && !aggregate_outcome.used_group_recompute) {
				upsert_query = ljsec.sql + "\n" + upsert_query;
			}
		}
		break;
	}
	case RefreshType::SIMPLE_PROJECTION: {
		if (shared_storage) {
			if (!skip_proj_delete && !publication_consumers_absent) {
				shared_projection_net = SqlUtils::QuoteIdentifier("openivm_projection_net_" + view_name);
			}
			upsert_query = CompileProjectionDelta(data_table, delta_view_name, column_names, column_types,
			                                      delta_ts_filter, skip_proj_delete,
			                                      publication_consumers_absent ? nullptr : &appended_projection_rows,
			                                      row_identity, true, shared_projection_net);
			break;
		}
		bool derived_input =
		    split_shared_storage ||
		    (metadata.HasJoin(view_name) && HasDerivedProjectionJoinInput(view_query_sql, source_has_left_join));
		if (derived_input || (source_has_left_join && !has_left_join && !has_full_outer &&
		                      !LeftJoinDeltaNullableQuiet(metadata, view_name, fast_paths.active_delta_table_names))) {
			upsert_query = compile_join_recompute(SqlUtils::WithoutMultiplicity(column_names),
			                                      GroupRecomputeAffectedMode::SOURCE_DELTA);
		} else if (!has_full_outer && !has_left_join &&
		           TryBuildDuckLakeProjectionKeyRefresh(metadata, target, delta_table_names, data_table, view_query_sql,
		                                                upsert_query, refresh_delta_activity, publication_scope)) {
			delta_skip_reason = "SIMPLE_PROJECTION_KEY";
		} else {
			bool use_runtime_shape = cross_system && !active_facts.compile_only &&
			                         !(refresh_delta_activity && refresh_delta_activity->published_preserved_input);
			// Outer-join key repairs reinsert rows from the stored query, just like window partitions.
			embeds_stored_query = has_left_join || has_full_outer;
			auto compile_projection = [&](ProjectionDeleteRetryPlan *retry, string *appended_rows) {
				return CompileProjectionRefresh(
				    metadata, view_name, delta_table_names, data_table, view_query_sql, delta_ts_filter,
				    internal_catalog_prefix, has_full_outer, has_left_join, skip_proj_delete, insert_only,
				    fast_paths.active_delta_table_names, use_runtime_shape, retry, appended_rows, row_identity,
				    inner_facts_slot_facts->left_join_scope_keys_only ? &retained_publication_scope : nullptr,
				    use_transient_mv_delta && !active_facts.compile_only && !active_facts.force_view_delta_cascade
				        ? &inner_facts_slot_facts->left_join_scope_keys_only
				        : nullptr);
			};
			// Natively every LEFT JOIN projection refresh but the insert-only append deletes and recomputes the
			// delta's scope keys, and reads nothing else from it.
			inner_facts_slot_facts->left_join_scope_keys_only =
			    has_left_join && !has_full_outer && !cross_system && !active_facts.compile_only && duckdb_target &&
			    !target_is_ducklake &&
			    !(insert_only && LeftJoinDeltaNullableQuiet(metadata, view_name, fast_paths.active_delta_table_names));
			if (inner_facts_slot_facts->left_join_scope_keys_only && refresh_delta_activity) {
				retained_publication_scope.lookup_patches =
				    VerifiedLeftJoinLookupPatches(metadata, con, view_name, delta_table_names, *refresh_delta_activity);
			}
			upsert_query = compile_projection(delete_retry_plan, &appended_projection_rows);
			// Snapshot readers consume changes to the maintenance table. A
			// standalone projection can keep its own signed rows local to apply.
			if (snapshot_publication && !has_downstream && !active_facts.compile_only &&
			    !active_facts.force_view_delta_cascade) {
				const bool direct_append =
				    skip_proj_delete && delta_sources.size() == 1 && !metadata.HasJoin(view_name);
				if (direct_append || (standalone && !source_has_left_join && !has_left_join && !has_full_outer)) {
					use_transient_mv_delta = true;
				}
				if (direct_append && refresh_delta_activity && refresh_delta_activity->sources.size() == 1 &&
				    duckdb_target) {
					const auto &source = refresh_delta_activity->sources.front();
					if (source.ducklake && source.ok && source.has_changes && !source.has_deletes &&
					    !source.requires_full_refresh && !source.backfill_source_table_id &&
					    source.last_snapshot_id >= 0) {
						inner_facts_slot_facts->ducklake_append = {
						    SqlUtils::FullName(source.catalog_name, source.schema_name, source.source_table_name),
						    source.last_snapshot_id, source.current_snapshot_id};
					}
				}
			}
			if (delete_retry_plan && delete_retry_plan->IsActive()) {
				fallback_upsert_query = compile_projection(nullptr, nullptr);
			}
			if (retained_publication_scope.patched_signed_rows.empty()) {
				retained_publication_scope.lookup_patches.clear();
			}
			for (auto &lookup : retained_publication_scope.lookup_patches) {
				inner_facts_slot_facts->left_join_patched_sources.push_back(lookup.source);
			}
		}
		break;
	}

	case RefreshType::SIMPLE_AGGREGATE: {
		RefreshMetadata::FilteredGroupCountAuxMeta aux_meta;
		if (metadata.GetFilteredGroupCountAuxMeta(view_name, aux_meta)) {
			ensure_aux_state(aux_meta.aux_table, RefreshMetadata::ExpectedFilteredGroupCountAuxColumns(aux_meta),
			                 {aux_meta.source}, [&]() { return build_filtered_group_count_aux(aux_meta); });
			auto source_input = resolve_tracked_source(aux_meta.source);
			upsert_query = CompileFilteredGroupCount(view_name, aux_meta, source_input, internal_catalog_prefix);
			OPENIVM_DEBUG_PRINT("[UPSERT] Compiling SIMPLE_AGGREGATE "
			                    "filtered-group-count aux (%s, sum=%s %s %s)\n",
			                    aux_meta.group_col.c_str(), aux_meta.sum_col.c_str(), aux_meta.comparison_op.c_str(),
			                    aux_meta.threshold_sql.c_str());
		} else {
			string rendered_recompute;
			if (has_minmax && target_dialect == SqlDialect::SPARK) {
				rendered_recompute =
				    render_spark_group_query(view_query_sql, SqlUtils::WithoutMultiplicity(column_names));
			}
			const auto &scalar_query = rendered_recompute.empty() ? view_query_sql : rendered_recompute;
			upsert_query =
			    CompileSimpleAggregates(view_name, column_names, scalar_query, has_minmax, delta_ts_filter,
			                            internal_catalog_prefix, column_types, derived_output_info,
			                            render_derived_output, target_dialect, repair_guard, render_repair_query);
		}
		break;
	}
	case RefreshType::WINDOW_PARTITION: {
		bool has_join = refresh_delta_activity ? refresh_delta_activity->has_join : metadata.HasJoin(view_name);
		auto compile_window = [&](RefreshPublicationScope *scope) {
			return BuildWindowPartitionRefresh(
			    metadata, con, target, view_query_sql, delta_table_names, column_names, column_types, recompute_table,
			    delta_ts_filter, internal_catalog_prefix, has_join,
			    active_facts.compile_only ? nullptr : refresh_delta_activity, !context.transaction.IsAutoCommit(),
			    emit_cascade_delta_for_recompute, running_window_incremental, &window_uses_suffix, scope,
			    !cross_system && !active_facts.compile_only && duckdb_target ? views_metadata_table : string(),
			    row_identity, render_window_partition_keys, standalone ? lake_hints : nullptr);
		};
		if (!shared_recompute) {
			retained_publication_scope.keys_replace_delta =
			    !has_downstream && !active_facts.force_view_delta_cascade && !window_publication_keys.empty();
			// A native whole-view recompute tells publication which keys it changed.
			upsert_query =
			    compile_window(publication_scope || publication_query.empty() || global_publication || !duckdb_target
			                       ? publication_scope
			                       : &retained_publication_scope);
			break;
		}
		// Consumers of a shared table read the rows the refresh changed: the rows it names, or else the rows
		// it removes and adds.
		retained_publication_scope.stored_table = data_table;
		upsert_query = compile_window(&retained_publication_scope);
		if (!emit_cascade_delta_for_recompute && retained_publication_scope.signed_rows.empty()) {
			retained_publication_scope = RefreshPublicationScope();
			emit_cascade_delta_for_recompute = true;
			upsert_query = compile_window(nullptr);
		}
		upsert_query = SqlUtils::RetargetDataModifications(
		    upsert_query, recompute_table, data_table,
		    SqlUtils::JoinQuotedColumns(SqlUtils::WithoutMultiplicity(column_names)));
		break;
	}
	case RefreshType::COUNT_DISTINCT_INCREMENTAL: {
		RefreshMetadata::CountDistinctAuxMeta aux_meta;
		if (!metadata.GetCountDistinctAuxMeta(view_name, aux_meta)) {
			throw InvalidInputException("COUNT_DISTINCT_INCREMENTAL view '%s' has no aux metadata",
			                            RefreshMetadata::KeyDisplayName(view_name));
		}
		ensure_aux_state(aux_meta.aux_table, RefreshMetadata::ExpectedCountDistinctAuxColumns(aux_meta),
		                 {aux_meta.source}, [&]() { return build_count_distinct_aux(aux_meta); });
		auto source_input = resolve_tracked_source(aux_meta.source);
		string count_star_col =
		    VectorContains(column_names, openivm::COUNT_STAR_COL) ? string(openivm::COUNT_STAR_COL) : string();
		upsert_query = CompileCountDistinctIncremental(view_name, aux_meta, source_input, count_star_col, column_names,
		                                               column_types, target_dialect, internal_catalog_prefix);
		OPENIVM_DEBUG_PRINT("[UPSERT] Compiling upsert for type: COUNT_DISTINCT_INCREMENTAL (%zu group cols, "
		                    "distinct=%s, out=%s)\n",
		                    aux_meta.group_cols.size(), aux_meta.distinct_expr.c_str(), aux_meta.output_col.c_str());
		break;
	}
	case RefreshType::DISTINCT_INCREMENTAL: {
		RefreshMetadata::DistinctAuxMeta aux_meta;
		if (metadata.GetDistinctAuxMeta(view_name, aux_meta)) {
			check_distinct_identity(aux_meta);
			if (aux_meta.repair_representative_collations) {
				OPENIVM_DEBUG_PRINT("[UPSERT] Repairing legacy DISTINCT representative collations for %s\n",
				                    view_name.c_str());
				distinct_collations_metadata_sql =
				    "UPDATE " + views_metadata_table + " SET distinct_aux_meta_json = " +
				    DialectQuoteString(RefreshMetadata::DistinctAuxMetaToJson(aux_meta), target_dialect) + " WHERE " +
				    RefreshMetadata::ViewKeyPredicate(view_name, "view_name", target_dialect) + ";\n";
			}
			ensure_aux_state(
			    aux_meta.aux_table, RefreshMetadata::ExpectedDistinctAuxColumns(aux_meta), {aux_meta.source}, [&]() {
				    // Counts can be reconstructed, but the previously chosen
				    // representative cannot be inferred from today's row order.
				    if (aux_meta.representative_input || !aux_meta.sign_columns.empty()) {
					    OPENIVM_DEBUG_PRINT("[UPSERT] Cannot reconstruct DISTINCT representative state for %s\n",
					                        view_name.c_str());
					    throw CatalogException("Cannot repair DISTINCT representative state from current source "
					                           "data; restore the auxiliary table or recreate the materialized view");
				    }
				    return build_distinct_aux(aux_meta);
			    });
			if (!active_facts.compile_only && !aux_meta.SelectionTable().empty() &&
			    !metadata.TableColumnsMatch(internal_catalog_name, internal_schema_name, aux_meta.SelectionTable(),
			                                aux_meta.selected_input_columns)) {
				throw CatalogException(
				    "Maintained DISTINCT selection is missing or incompatible; restore the selection "
				    "table or recreate the materialized view");
			}
			auto source_input = resolve_tracked_source(aux_meta.source);
			auto options = aggregate_options(false, insert_only && aux_meta.selected_input_sql.empty());
			// Tuple transitions already apply the source watermark and have no timestamp column.
			options.delta_ts_filter.clear();
			string input_relation = aux_table_sql(aux_meta.aux_table);
			auto input_columns = &aux_meta.cols;
			if (!aux_meta.selected_input_sql.empty()) {
				input_columns = &aux_meta.selected_input_columns;
				if (aux_meta.representative_input) {
					string touched;
					if (!aux_meta.repair_representative_collations) {
						touched = " SEMI JOIN " + SqlUtils::QuoteIdentifier("openivm_dinput_" + view_name) + " i ON " +
						          aux_meta.RepresentativeMatch("openivm_candidates", "i");
					}
					string candidate_bag =
					    "(SELECT " +
					    SqlUtils::JoinQualifiedQuotedColumns(aux_meta.selected_source_columns, "openivm_candidates") +
					    " FROM " + aux_table_sql(aux_meta.aux_table) + " openivm_candidates" + touched + " WHERE " +
					    SqlUtils::QuoteIdentifier(aux_meta.InternalColumn("_count")) + " > 0 AND " +
					    SqlUtils::QuoteIdentifier(aux_meta.InternalColumn("openivm_selected")) + ")";
					aux_meta.selected_input_sql = SqlUtils::ReplaceTableReferences(
					    aux_meta.selected_input_sql, "openivm_topk_candidates", candidate_bag);
				} else {
					aux_meta.selected_input_sql =
					    DistinctSelectionInputSQL(aux_meta, aux_table_sql(aux_meta.aux_table));
				}
				input_relation = "(" + aux_meta.selected_input_sql + ")";
				if (!duckdb_target) {
					aux_meta.selected_input_sql = RenderStoredViewQueryForDialect(
					    con, aux_meta.selected_input_sql, aux_meta.selected_input_columns, target_dialect, {},
					    creation_search_path);
				}
			}
			std::function<string(const string &)> render_input_expression;
			if (!duckdb_target) {
				render_input_expression = [&](const string &expression) {
					return RenderStoredExpressionForDialect(con, expression, input_relation, *input_columns,
					                                        target_dialect, {}, creation_search_path);
				};
			}
			upsert_query = CompileDistinctIncremental(view_name, aux_meta, source_input.delta_sql,
			                                          source_input.last_update, column_names, std::move(options),
			                                          derived_output_info, render_input_expression, input_relation);
			OPENIVM_DEBUG_PRINT("[UPSERT] Compiling upsert for type: "
			                    "DISTINCT_INCREMENTAL (%zu distinct cols, "
			                    "%zu group cols, sum_arg=%s, sum_out=%s)\n",
			                    aux_meta.cols.size(), group_cols.size(), aux_meta.sum_arg.c_str(),
			                    aux_meta.sum_out.c_str());
			break;
		}
		throw InvalidInputException("DISTINCT_INCREMENTAL view '%s' has no aux metadata",
		                            RefreshMetadata::KeyDisplayName(view_name));
	}
	case RefreshType::SEMI_ANTI_RECOMPUTE: {
		RefreshMetadata::SemiAntiAuxMeta aux_meta;
		if (metadata.GetSemiAntiAuxMeta(view_name, aux_meta)) {
			auto &resolve = resolve_tracked_source;
			RequireMaintainableSemiAntiLeft(metadata, aux_meta, view_name);
			RowIdentity aux_identity {Settings::Get<DefaultCollationSetting>(planning_context), target_dialect};
			if (duckdb_target) {
				con.context->RunFunctionInTransaction([&] {
					auto &table = SqlUtils::GetTable(planning_context, internal_catalog_name, internal_schema_name,
					                                 aux_meta.aux_table);
					aux_identity.columns = aux_meta.left_cols;
					for (auto &column : aux_meta.left_cols) {
						aux_identity.types.push_back(table.GetColumn(Identifier(column)).GetType());
					}
				});
			}
			bool skip_empty = SqlUtils::GetBoolSetting(context, "openivm_skip_empty_deltas", true);
			// Whether a leaf has rows to apply, from the delta activity this refresh already read.
			// A compile-only program runs later, possibly in another transaction: every leaf may change.
			auto leaf_changed = [&](const string &key) {
				if (active_facts.compile_only) {
					return true;
				}
				if (refresh_delta_activity) {
					auto &active = refresh_delta_activity->active_delta_table_names;
					return refresh_delta_activity->requires_full_refresh || VectorContains(active, key);
				}
				return HasPendingDeltaRows(metadata, view_name, key, view_catalog_name, view_schema_name);
			};
			// A derived input reads the deltas of its leaf relations; a leaf without pending rows
			// contributes nothing. The aux state is known to be current (semi_anti_aux_stale).
			auto resolve_input = [&](const string &input, bool derived, bool nonlinear, const vector<string> &cols,
			                         string old_rows, const RowIdentity &input_identity,
			                         const vector<string> &scope_cols = {}, const string &scope_col = "",
			                         const string &scope_collation = "") {
				if (!derived) {
					return resolve(input);
				}
				TrackedSourceInput result;
				vector<SemiAntiInputSource> leaves;
				for (auto &leaf : SemiAntiInputSourceNames(input)) {
					auto key = aux_source_key(leaf);
					if (skip_empty && !leaf_changed(key)) {
						leaves.push_back({ResolveSourceTableSQL(metadata, target, key, leaf), "", ""});
						continue;
					}
					auto leaf_input = resolve(leaf);
					leaves.push_back({leaf_input.table_sql, leaf_input.delta_sql, leaf_input.last_update});
					result.last_update = result.last_update.empty() ? leaf_input.last_update : result.last_update;
				}
				result.table_sql = RenderSemiAntiInput(input, leaves);
				// A key-scoped non-linear input is diffed only over the keys its changed leaves carry.
				SemiAntiInputScope scope;
				bool scoped = nonlinear && !active_facts.compile_only && scope_cols.size() == leaves.size() &&
				              !result.last_update.empty();
				vector<string> key_reads;
				for (idx_t i = 0; scoped && i < leaves.size(); i++) {
					if (leaves[i].last_update.empty()) {
						continue;
					}
					scoped = !scope_cols[i].empty();
					key_reads.push_back("SELECT " + SqlUtils::QuoteIdentifier(scope_cols[i]) + " AS k FROM " +
					                    leaves[i].delta_sql + " WHERE " +
					                    SqlUtils::DeltaSinceWatermarkSQL(leaves[i].last_update));
				}
				static constexpr idx_t MAX_SCOPED_KEYS = 1000;
				auto keys = scoped ? con.Query("SELECT DISTINCT k FROM (" + StringUtil::Join(key_reads, " UNION ALL ") +
				                               ") LIMIT " + std::to_string(MAX_SCOPED_KEYS + 1))
				                   : nullptr;
				if (keys && !keys->HasError() && keys->RowCount() <= MAX_SCOPED_KEYS) {
					vector<string> values;
					for (idx_t row = 0; row < keys->RowCount(); row++) {
						auto value = keys->Collection().GetValue(0, row);
						if (value.IsNull()) {
							scope.with_null = true;
						} else {
							values.push_back(value.ToSQLString());
						}
					}
					scope.leaf_cols = scope_cols;
					scope.values = values.empty() ? "NULL" : StringUtil::Join(values, ", ");
					scope.collation = scope_collation;
					auto key = SqlUtils::QuoteIdentifier(scope_col);
					auto compared = scope_collation.empty() ? key : key + " COLLATE " + scope_collation;
					old_rows += " WHERE " + compared + " IN (" + scope.values + ")" +
					            (scope.with_null ? " OR " + key + " IS NULL" : "");
					OPENIVM_DEBUG_PRINT("[SEMI/ANTI] Left input scoped to %zu keys\n", values.size());
				}
				RowIdentity right_identity;
				if (nonlinear && old_rows.empty() && !result.last_update.empty() && duckdb_target) {
					// Consolidate the old bag by physical identity where a changed leaf's collation
					// could erase a case-only update before the derived query observes it.
					con.context->RunFunctionInTransaction([&]() {
						bool collated = SqlUtils::ContainsCollatedString(LogicalType::VARCHAR, aux_identity.collation);
						for (auto &leaf : leaves) {
							if (leaf.last_update.empty()) {
								continue;
							}
							leaf.identity = ReadSemiAntiLeafIdentity(planning_context, leaf.table_sql);
							collated |= leaf.identity.KeyList(leaf.identity.columns, leaf.identity.types) !=
							            SqlUtils::JoinQuotedColumns(leaf.identity.columns);
						}
						if (collated || StringUtil::Contains(StringUtil::Upper(input), " COLLATE ")) {
							right_identity = BindRefreshRowIdentity(planning_context, target_dialect, result.table_sql,
							                                        "openivm_saj_right", cols);
						}
					});
				}
				const auto &delta_identity = right_identity.columns.empty() ? input_identity : right_identity;
				result.delta_sql = BuildSemiAntiInputDelta(input, cols, leaves, result.last_update, !nonlinear,
				                                           old_rows, internal_catalog_prefix,
				                                           scope.leaf_cols.empty() ? nullptr : &scope, delta_identity);
				if (target_dialect == SqlDialect::SPARK && !scope.leaf_cols.empty()) {
					// The scoped predicates must survive DuckDB parsing before emitting Spark literals.
					result.delta_sql =
					    MarkSparkBridgeLiterals(planning_context, target_dialect,
					                            RenderNativeStringLiteralsForSpark(std::move(result.delta_sql)));
				}
				return result;
			};
			auto left_input = resolve_input(
			    aux_meta.left_table, aux_meta.derived_left, aux_meta.left_nonlinear, aux_meta.left_cols,
			    "SELECT " + SqlUtils::JoinQuotedColumns(aux_meta.left_cols) + ", -_left_count FROM " +
			        aux_table_sql(aux_meta.aux_table),
			    aux_identity, aux_meta.left_scope_cols, aux_meta.left_scope_col, aux_meta.left_scope_collation);
			auto right_cols = aux_meta.derived_right ? SemiAntiInputColumns(aux_meta.right_table) : vector<string>();
			auto right_input = resolve_input(aux_meta.right_table, aux_meta.derived_right, aux_meta.right_nonlinear,
			                                 right_cols, "", {});
			// A plain source's delta is skipped like a derived input's leaf when it has no pending rows.
			auto plain_changed = [&](const string &table, bool derived) {
				return derived || !skip_empty || leaf_changed(aux_source_key(table));
			};
			bool has_right_delta =
			    !right_input.delta_sql.empty() && plain_changed(aux_meta.right_table, aux_meta.derived_right);
			if (!plain_changed(aux_meta.left_table, aux_meta.derived_left)) {
				left_input.last_update.clear();
			}
			if (right_input.delta_sql.empty()) {
				// No right leaf changed: an empty delta over the input's columns.
				right_input.last_update = "epoch";
				right_input.delta_sql = "(SELECT *, 0::INTEGER AS " + string(openivm::MULTIPLICITY_COL) +
				                        ", 'epoch'::TIMESTAMP AS " + string(openivm::TIMESTAMP_COL) + " FROM " +
				                        right_input.table_sql + " openivm_saj_none WHERE false)";
			}
			upsert_query =
			    CompileSemiAntiRecompute(view_name, aux_meta, left_input, right_input, internal_catalog_prefix,
			                             target_is_ducklake, has_right_delta, active_facts.compile_only, aux_identity);
			OPENIVM_DEBUG_PRINT("[UPSERT] Compiling upsert for type: SEMI_ANTI_RECOMPUTE (%s, %zu left cols)\n",
			                    SEMI_ANTI_JOIN_TYPE_NAMES[static_cast<idx_t>(aux_meta.join_type)],
			                    aux_meta.left_cols.size());
			break;
		}
		throw InvalidInputException("SEMI_ANTI_RECOMPUTE view '%s' has no aux metadata",
		                            RefreshMetadata::KeyDisplayName(view_name));
	}
	case RefreshType::GROUP_RECOMPUTE: {
		auto affected_mode = metadata.GetGroupRecomputeAffectedMode(view_name);
		if (target_dialect == SqlDialect::SPARK && affected_mode == GroupRecomputeAffectedMode::DIRECT_SOURCE_KEYS) {
			// DIRECT_SOURCE_KEYS rewrites the stored DuckDB query text and cannot render it for Spark.
			// A non-DISTINCT view whose key is renamed on its way to the output (#367) keeps the
			// rendered CURRENT_DIFF plan it had. Grouped DISTINCT partitions (stored with a distinct count)
			// keep their scoped plan.
			bool renamed_key = false;
			for (auto &occurrence : metadata.GetGroupRecomputeSourceOccurrences(view_name)) {
				if (!occurrence.source_key.empty() && !VectorContains(group_cols, occurrence.source_key)) {
					renamed_key = true;
				}
			}
			auto distinct_count = std::find(column_names.begin(), column_names.end(), openivm::DISTINCT_COUNT_COL);
			if (renamed_key && distinct_count == column_names.end()) {
				affected_mode = GroupRecomputeAffectedMode::CURRENT_DIFF;
			}
		}
		GroupRecomputeOutputOptions output;
		if (plan_snapshot && !refresh_delta_activity->current_source_query.empty()) {
			output.union_source_query = refresh_delta_activity->current_source_query;
			PrepareViewQuerySources(con, target, output.union_source_query, delta_sources);
		}
		// Every Spark query text is the target's own rendering of the stored plan: DIRECT_SOURCE_KEYS guards its
		// source scans in the rendered AST, since its affected-key table cannot be bound at compile time.
		if (target_dialect == SqlDialect::SPARK) {
			output.data_columns = SqlUtils::WithoutMultiplicity(column_names);
			if (affected_mode == GroupRecomputeAffectedMode::DIRECT_SOURCE_KEYS) {
				output.render_guarded_query = render_spark_guarded_query;
			} else {
				output.render_query = render_spark_group_query;
			}
		}
		if (!emit_cascade_delta_for_recompute && duckdb_target && !publication_query.empty() && !global_publication &&
		    !group_cols.empty() && can_publish(group_cols)) {
			// Only the recomputed groups can change what is published.
			output.publication_scope = &retained_publication_scope;
		}
		upsert_query = compile_group_recompute(group_cols, affected_mode,
		                                       target_view_query(metadata.GetGroupRecomputeAffectedQuery(view_name)),
		                                       emit_cascade_delta_for_recompute, output);
		break;
	}
	case RefreshType::TOP_K:
		[[fallthrough]];
	case RefreshType::FULL_REFRESH: {
		string full_recompute_query = view_query_sql;
		auto aux_rebuild = rebuild_aux_state(full_recompute_query);
		if (target_dialect == SqlDialect::SPARK) {
			full_recompute_query =
			    RenderStoredViewQueryForDialect(con, full_recompute_query, SqlUtils::WithoutMultiplicity(column_names),
			                                    target_dialect, view_time_travel_pins, creation_search_path);
		}
		// Invariant: like the non-cascade recompute path in BuildRecomputeQuery, this path passes the
		// data table's unique keys so the recompute upserts instead of deleting and re-inserting them.
		// DuckDB's on-disk unique index still reports keys deleted earlier in the same transaction, so
		// a DELETE + INSERT of surviving groups on a reopened persistent database would raise
		// "Duplicate key ... violates unique constraint". Only a persistent (reopened) database
		// exercises this; covered by test/sql/full_refresh_cascade_unique_index.test.
		//
		// Restricted to DuckDB output: the safe form emits a keyed MERGE upsert against the index. DuckLake output also
		// has no unique indexes for ON CONFLICT.
		vector<string> recompute_unique_keys;
		if (shared_storage) {
			read_upsert_columns();
		} else if (index_delta_view_catalog_entry && duckdb_target &&
		           (view_query_type == RefreshType::AGGREGATE_GROUP ||
		            view_query_type == RefreshType::AGGREGATE_HAVING)) {
			recompute_unique_keys = group_cols;
			read_upsert_columns();
		}
		upsert_query =
		    aux_rebuild +
		    (shared_storage
		         ? SqlUtils::BuildFullRecomputeSQL(data_table, full_recompute_query, {}, "", upsert_columns, {}, true)
		         : CompileFullRecompute(view_name, full_recompute_query, internal_catalog_prefix, false,
		                                recompute_unique_keys, upsert_columns, upsert_types));
		OPENIVM_DEBUG_PRINT("[UPSERT] Compiling upsert for type: %s\n", RefreshTypeName(dispatch_refresh_type));
		break;
	}
	default:
		throw InternalException("Invalid refresh type %d while compiling refresh for materialized view '%s'",
		                        static_cast<int>(dispatch_refresh_type), RefreshMetadata::KeyDisplayName(view_name));
	}
	add_profile_step("generate_refresh_sql.dispatch", dispatch_start,
	                 "refresh_type=" + string(RefreshTypeName(dispatch_refresh_type)) +
	                     "; upsert_bytes=" + to_string(upsert_query.size()));
	OPENIVM_DEBUG_PRINT("[UPSERT] Upsert query:\n%s\n", upsert_query.c_str());
	string delta_query;
	string inline_delta_select_query;
	string companion_query;
	string pre_companion;
	string post_companion;
	string compact_delta_view_query;
	string delete_from_view_query;
	// Forced cascade compilation supplies signed rows even when downstream views
	// are not registered locally. Window and group recompute supply their own rows.
	if ((active_facts.force_view_delta_cascade && (dispatch_refresh_type == RefreshType::AGGREGATE_GROUP ||
	                                               dispatch_refresh_type == RefreshType::AGGREGATE_HAVING ||
	                                               dispatch_refresh_type == RefreshType::SIMPLE_AGGREGATE ||
	                                               dispatch_refresh_type == RefreshType::FULL_REFRESH)) ||
	    emit_cascade_delta_for_recompute) {
		has_downstream = true;
	}
	bool recompute_handles_own_cascade_delta =
	    aggregate_outcome.handled_cascade_delta || emit_cascade_delta_for_recompute;
	bool split_safe_full_refresh_cascade =
	    dispatch_refresh_type == RefreshType::FULL_REFRESH && target_dialect == SqlDialect::SPARK;
	bool snapshot_cascade_is_netted = false;
	auto build_snapshot_companion = [&]() {
		auto dialect = target_dialect;
		auto rows = BuildSignedRowLists(column_names, "", "", dialect);
		string snapshot = SqlUtils::QuoteIdentifier(string(openivm::TEMP_TABLE_PREFIX) + view_name);
		snapshot = QualifySparkRefreshStage(snapshot, data_table, dialect);
		auto data_columns = SqlUtils::WithoutMultiplicity(column_names);
		string user_cols = StringUtil::Join(data_columns, data_columns.size(), ", ",
		                                    [&](const string &column) { return DialectQuoteIdent(column, dialect); });
		string decoded_cols;
		if (dialect == SqlDialect::SPARK) {
			// A Spark set operation normalizes floating keys, including the values it returns.
			// Compare their round-trip strings and restore their types after the difference.
			vector<string> encoded;
			vector<string> decoded;
			bool has_floating = false;
			for (idx_t i = 0; i < column_names.size(); i++) {
				if (column_names[i] == openivm::MULTIPLICITY_COL) {
					continue;
				}
				auto column = DialectQuoteIdent(column_names[i], dialect);
				auto value = SqlUtils::SparkFloatingValueSQL(column, column_types[i]);
				if (value != column) {
					has_floating = true;
					encoded.push_back(value + " AS " + column);
					decoded.push_back(SqlUtils::SparkFloatingValueSQL(column, column_types[i], true) + " AS " + column);
				} else {
					encoded.push_back(column);
					decoded.push_back(column);
				}
			}
			if (has_floating) {
				user_cols = StringUtil::Join(encoded, ", ");
				decoded_cols = StringUtil::Join(decoded, ", ");
			}
		} else if (dialect == SqlDialect::DUCKDB) {
			// Compare the raw spelling of collated values and the representation of other SQL-equal values.
			auto witnesses = row_identity.SelectKeys();
			for (idx_t i = 0; i < column_names.size(); i++) {
				const auto &type = column_types[i];
				if (!SqlUtils::EqualityCanHideValueIdentity(type)) {
					continue;
				}
				auto column = SqlUtils::QuoteIdentifier(column_names[i]);
				if (row_identity.KeySQL(column, type).empty()) {
					witnesses += ", " + SqlUtils::ValueIdentitySQL(column, type);
				}
			}
			if (!witnesses.empty()) {
				decoded_cols = user_cols;
				user_cols += witnesses;
			}
		}
		snapshot_cascade_is_netted = true;
		auto difference = [&](const string &positive, const string &negative) {
			string query = "(SELECT " + user_cols + " FROM " + positive + " EXCEPT ALL SELECT " + user_cols + " FROM " +
			               negative + ")";
			if (!decoded_cols.empty()) {
				query = "(SELECT " + decoded_cols + " FROM " + query + " openivm_encoded_rows)";
			}
			return query;
		};
		pre_companion = dialect == SqlDialect::SPARK
		                    ? BuildRefreshStageSQL(snapshot, "SELECT * FROM " + data_table, dialect)
		                    : "CREATE OR REPLACE TEMP TABLE " + snapshot + " AS SELECT * FROM " + data_table + ";\n";
		post_companion = BuildDeltaResetSQL(delta_view_name, delta_ts_filter) + "INSERT INTO " + delta_view_name +
		                 " (" + rows.columns + ") SELECT " + rows.old_rows + " FROM " +
		                 difference(snapshot, data_table) + " openivm_diff UNION ALL SELECT " + rows.new_rows +
		                 " FROM " + difference(data_table, snapshot) + " openivm_diff;\nDROP TABLE IF EXISTS " +
		                 snapshot + ";\n";
		OPENIVM_DEBUG_PRINT("[UPSERT] Pre-companion: %s\n", pre_companion.c_str());
		OPENIVM_DEBUG_PRINT("[UPSERT] Post-companion: %s\n", post_companion.c_str());
	};
	auto build_split_safe_full_refresh_companion = [&]() {
		auto rows = BuildSignedRowLists(column_names, "", "", target_dialect);
		string insert_into = "INSERT INTO " + delta_view_name + " (" + rows.columns + ") SELECT ";
		pre_companion = BuildDeltaResetSQL(delta_view_name, delta_ts_filter) + insert_into + rows.old_rows + " FROM " +
		                data_table + ";\n";
		post_companion = insert_into + rows.new_rows + " FROM " + data_table + ";\n";
		OPENIVM_DEBUG_PRINT("[UPSERT] Split-safe full-refresh pre-companion: %s\n", pre_companion.c_str());
		OPENIVM_DEBUG_PRINT("[UPSERT] Split-safe full-refresh post-companion: %s\n", post_companion.c_str());
	};
	auto build_affected_snapshot_companion = [&](const vector<string> &keys) {
		const bool persistent_scratch = target_dialect == SqlDialect::SPARK && active_facts.force_view_delta_cascade;
		auto signed_delta =
		    BuildAffectedGroupSignedDelta(data_table, delta_view_name, keys, column_names, delta_ts_filter, view_name,
		                                  persistent_scratch, target_dialect);
		companion_query = std::move(signed_delta.snapshot);
		post_companion = std::move(signed_delta.publish);
		OPENIVM_DEBUG_PRINT("[UPSERT] Affected companion query:\n%s\n", companion_query.c_str());
		OPENIVM_DEBUG_PRINT("[UPSERT] Affected post-companion:\n%s\n", post_companion.c_str());
	};

	if (delta_skip_reason || aggregate_outcome.handled_cascade_delta) {
		OPENIVM_DEBUG_PRINT("[UPSERT] Skipping ComputeDelta for %s\n", aggregate_outcome.handled_cascade_delta
		                                                                   ? "AGGREGATE_GROUP_RECOMPUTE_CASCADE"
		                                                                   : delta_skip_reason);
		delta_query = "";
		if (has_downstream && !recompute_handles_own_cascade_delta) {
			if (split_safe_full_refresh_cascade) {
				build_split_safe_full_refresh_companion();
			} else {
				build_snapshot_companion();
			}
		}
	} else {
		auto compute_delta_plan_start = profile_now();
		auto plan = plan_compute_delta("");
		if (dispatch_refresh_type == RefreshType::SIMPLE_AGGREGATE && inner_facts_slot.UsesStoredResultDelta()) {
			// These are complete scalar result rows. Additive upsert can lose precision subtracting old state.
			upsert_query = CompileProjectionDelta(data_table, delta_view_name, column_names, column_types,
			                                      delta_ts_filter, false, nullptr, row_identity, true);
		}
		auto &con_ctx = planning_context;
		add_profile_step("generate_refresh_sql.compute_delta_plan", compute_delta_plan_start);
		string raw_refresh_sql;
		// The delta rows are written by position; name the internal delta table and its columns.
		auto insert_columns = SqlUtils::JoinQuotedColumns(column_names, target_dialect);
		string delta_insert_target = delta_view_name + " (" + insert_columns + ")";
		if (IsEmptyDeltaPlan(plan.get())) {
			raw_refresh_sql = BuildEmptyDeltaInsert(delta_insert_target, column_names, column_types, target_dialect);
			OPENIVM_DEBUG_PRINT("[UPSERT] Delta plan is empty; generated no-op delta insert for '%s'\n",
			                    view_name.c_str());
		} else {
			try {
				auto lpts_start = profile_now();
				SqlDialect dialect = target_dialect;
				if (needs_group_key_collation) {
					PreserveBinaryCollationsForSerialization(*plan);
				}
				auto ast = LogicalPlanToAst(con_ctx, plan, dialect,
				                            dialect == SqlDialect::DUCKDB ? SnapshotResolver()
				                                                          : view_time_travel_pins.Resolver(),
				                            CommonSubplanReusePolicy::PRESERVE_SOURCE_OCCURRENCES);
				if (ast->NodeType() == "Insert") {
					auto &insert = static_cast<AstInsertNode &>(*ast);
					if (StringUtil::CIEquals(insert.target_table, delta_view_name_bare)) {
						insert.target_table = delta_insert_target;
					}
				}
				bool emit_spark_hints = dialect == SqlDialect::SPARK &&
				                        (active_facts.emit_spark_hints ||
				                         SqlUtils::GetBoolSetting(con_ctx, "openivm_emit_spark_hints", false));
				auto cte_list = AstToCteList(*ast, dialect, emit_spark_hints);
				raw_refresh_sql = MarkSparkBridgeLiterals(con_ctx, dialect, cte_list->ToQuery(false));
				if (use_transient_mv_delta && ast->NodeType() == "Insert" && ast->children.size() == 1) {
					auto inline_cte_list = AstToCteList(*ast->children[0], dialect, emit_spark_hints);
					inline_delta_select_query = MarkSparkBridgeLiterals(
					    con_ctx, dialect,
					    SqlUtils::StripTrailingSemicolon(inline_cte_list->ToQuery(false, column_names)));
				}
				add_profile_step("generate_refresh_sql.lpts", lpts_start,
				                 "delta_sql_bytes=" + to_string(raw_refresh_sql.size()));
				OPENIVM_DEBUG_PRINT("[UPSERT] ToQuery done. SQL:\n%s\n", raw_refresh_sql.c_str());
			} catch (const std::exception &e) {
				OPENIVM_DEBUG_PRINT("[UPSERT] LPTS serialization failed (%s) for view '%s'\n", e.what(),
				                    view_name.c_str());
				throw Exception(ExceptionType::EXECUTOR, "IVM: failed to serialize incremental delta plan for view '" +
				                                             view_name + "': " + e.what());
			}
		}
		delta_query += raw_refresh_sql;

		if (has_downstream && view_query_type == RefreshType::SIMPLE_AGGREGATE) {
			build_snapshot_companion();
		} else if ((view_query_type == RefreshType::AGGREGATE_GROUP ||
		            view_query_type == RefreshType::AGGREGATE_HAVING) &&
		           has_downstream) {
			// Dispatch on force_view_delta_cascade:
			//   false (default): build_affected_snapshot_companion(group_cols)
			//     uses TEMP TABLEs to snapshot the affected groups and
			//     emits signed (-1 old, +1 new) rows. Correctness path for
			//     downstream MVs that consume the cascade delta in the same
			//     session.
			//   true: emit inline per-key NULL retract/add-back rows. For
			//     callers whose downstream executor splits the refresh
			//     program statement-by-statement and recreates each delta
			//     table fresh per refresh, so the TEMP TABLE scratch does
			//     not survive across the split. NULLs in non-key columns
			//     rely on SUM(NULL)=NULL preservation downstream.
			const bool spark_group_recompute =
			    target_dialect == SqlDialect::SPARK && aggregate_outcome.used_group_recompute;
			if (spark_group_recompute && has_unstripped_having) {
				build_snapshot_companion();
			} else if (spark_group_recompute || !active_facts.force_view_delta_cascade ||
			           !derived_output_expressions.empty()) {
				build_affected_snapshot_companion(group_cols);
			} else {
				unordered_set<string> keys_set(group_cols.begin(), group_cols.end());
				auto key_rows = [&](const string &weight) {
					return StringUtil::Join(column_names, ", ", [&](const string &col) {
						return keys_set.count(col) ? "d." + SqlUtils::QuoteIdentifier(col, target_dialect)
						       : col == openivm::MULTIPLICITY_COL ? weight
						                                          : "NULL";
					});
				};
				string insert_into = "INSERT INTO " + delta_insert_target + " SELECT ";
				string mul = "d." + string(openivm::MULTIPLICITY_COL);
				string ts_predicate = delta_ts_filter.empty() ? "" : " AND d." + delta_ts_filter;
				string group_exists = " AND EXISTS (SELECT 1 FROM " + data_table + " m WHERE " +
				                      SqlUtils::BuildNullSafeKeyPredicate(group_cols, "d.", "m.", target_dialect);
				companion_query = insert_into + key_rows("-1") + " FROM " + delta_view_name + " d WHERE " + mul +
				                  " > 0" + ts_predicate + group_exists + ");\n";
				if (VectorContains(column_names, openivm::COUNT_STAR_COL)) {
					string count_star = string(openivm::COUNT_STAR_COL);
					companion_query += insert_into + key_rows("1") + " FROM " + delta_view_name + " d WHERE " + mul +
					                   " < 0 AND d." + count_star + " > 0" + ts_predicate + group_exists + " AND m." +
					                   count_star + " + " + mul + " * d." + count_star + " > 0);\n";
				}
				OPENIVM_DEBUG_PRINT("[UPSERT] Companion query:\n%s\n", companion_query.c_str());
			}
		}
	}

	auto assembly_start = profile_now();
	string transient_delta_preamble;
	string transient_delta_name;
	bool inline_mv_delta = false;
	if (use_transient_mv_delta) {
		string inline_relation = "(SELECT openivm_inline_delta.*, " + string(openivm::UTC_NOW_SQL) + " AS " +
		                         SqlUtils::QuoteIdentifier(string(openivm::TIMESTAMP_COL)) + " FROM (" +
		                         inline_delta_select_query + ") openivm_inline_delta)";
		auto inline_variants = SqlUtils::ReplaceEachPlainOccurrence(upsert_query, delta_view_name, inline_relation);
		auto fallback_variants =
		    SqlUtils::ReplaceEachPlainOccurrence(fallback_upsert_query, delta_view_name, inline_relation);
		if (!inline_delta_select_query.empty() && inline_variants.size() == 1 && companion_query.empty() &&
		    pre_companion.empty() && post_companion.empty() &&
		    (fallback_upsert_query.empty() || fallback_variants.size() == 1)) {
			upsert_query = std::move(inline_variants[0]);
			if (!fallback_upsert_query.empty()) {
				fallback_upsert_query = std::move(fallback_variants[0]);
			}
			delta_query.clear();
			inline_mv_delta = true;
			OPENIVM_DEBUG_PRINT("[UPSERT] Inlining single-use native delta for leaf DuckLake view %s\n",
			                    view_name.c_str());
		} else {
			transient_delta_name = SqlUtils::QuoteIdentifier("openivm_refresh_delta_" + view_name);
			// A transient key repair reads only the left key and its timestamp twice.
			// Avoid writing a row of typed NULLs for every changed key.
			if (inner_facts_slot_facts->left_join_scope_keys_only && !inline_delta_select_query.empty() &&
			    companion_query.empty() && pre_companion.empty() && post_companion.empty() &&
			    fallback_upsert_query.empty()) {
				delta_query =
				    "CREATE OR REPLACE TEMP TABLE " + transient_delta_name + " AS SELECT " +
				    SqlUtils::QuoteIdentifier(string(openivm::LEFT_KEY_COL)) + ", " + string(openivm::UTC_NOW_SQL) +
				    " AS " + SqlUtils::QuoteIdentifier(string(openivm::TIMESTAMP_COL)) + " FROM (" +
				    (target_is_ducklake && duckdb_target ? CombineDuckLakeLookupScans(inline_delta_select_query)
				                                         : inline_delta_select_query) +
				    ") openivm_scope;\n";
				if (lake_hints && standalone && skip_empty_enabled && split_storage_sql.empty() &&
				    publication_sql.empty()) {
					lake_hints->transient_left_keys = true;
				}
			} else {
				transient_delta_preamble = "CREATE OR REPLACE TEMP TABLE " + transient_delta_name + " (";
				for (idx_t i = 0; i < column_names.size(); i++) {
					transient_delta_preamble +=
					    SqlUtils::QuoteIdentifier(column_names[i]) + " " + column_types[i].ToString() + ", ";
				}
				transient_delta_preamble += SqlUtils::QuoteIdentifier(string(openivm::TIMESTAMP_COL)) +
				                            " TIMESTAMP DEFAULT " + string(openivm::UTC_NOW_SQL) + ");\n";
			}
			for (auto sql : {&delta_query, &companion_query, &upsert_query, &fallback_upsert_query, &post_companion}) {
				*sql = SqlUtils::ReplaceTableReferences(*sql, delta_view_name, transient_delta_name);
			}
			OPENIVM_DEBUG_PRINT("[UPSERT] Using transient native delta table %s for leaf DuckLake view %s\n",
			                    transient_delta_name.c_str(), view_name.c_str());
		}
	}
	if (has_downstream) {
		// The snapshot difference already nets rows by value identity. Spark grouping can
		// normalize signed zeros, so preserve the unnetted row images there.
		if (skip_empty_enabled && target_dialect != SqlDialect::SPARK && !recompute_handles_own_cascade_delta &&
		    !split_safe_full_refresh_cascade && !snapshot_cascade_is_netted) {
			compact_delta_view_query =
			    BuildCompactDeltaViewSQL(view_name, delta_view_name, column_names, delta_ts_filter, row_identity);
			OPENIVM_DEBUG_PRINT("[UPSERT] Compact delta-view query:\n%s\n", compact_delta_view_query.c_str());
		}
		delete_from_view_query = RefreshMetadata::BuildDeltaCleanupSQL(
		    delta_view_name, delta_view_name_bare, delta_metadata_table, nullptr, delta_metadata_tables, "", "", "",
		    !target_is_ducklake && duckdb_target, target_dialect);
	} else if (!inline_mv_delta) {
		// A standalone DuckLake key repair does not write a persistent
		// view delta. A transient delta still owns its temporary table.
		if (use_transient_mv_delta) {
			delete_from_view_query = "DROP TABLE IF EXISTS " + transient_delta_name + ";";
		} else if (!standalone || !duckdb_target || active_facts.compile_only ||
		           active_facts.force_view_delta_cascade || use_full_recompute || !delta_skip_reason ||
		           !delta_query.empty() || !companion_query.empty()) {
			delete_from_view_query = "DELETE FROM " + delta_view_name + ";";
		}
	}
	string delete_from_delta_table_query;
	string update_timestamp_query;
	string snapshot_update_query;
	// A native refresh advances every source's watermark in one statement: one statement per source
	// costs as much as a small refresh when a view reads many sources.
	bool batch_watermarks = !cross_system && !active_facts.compile_only && duckdb_target &&
	                        StringUtil::CIEquals(metadata_location.catalog_type, "duckdb");
	vector<string> watermark_rows;
	std::map<string, vector<string>> lake_checkpoints;
	OPENIVM_DEBUG_PRINT("[UPSERT] Building refresh metadata for %zu sources from one metadata snapshot\n",
	                    delta_sources.size());
	for (auto &source : delta_sources) {
		string dt = source.table_name;
		if (StringUtil::CIEquals(source.catalog_type, "ducklake")) {
			bool backfill_source_table_id =
			    refresh_delta_activity && std::any_of(refresh_delta_activity->sources.begin(),
			                                          refresh_delta_activity->sources.end(), [&](const auto &activity) {
				                                          return activity.delta_table_name == dt &&
				                                                 activity.backfill_source_table_id;
			                                          });
			const bool update_identity = dispatch_refresh_type == RefreshType::FULL_REFRESH || backfill_source_table_id;
			if (cross_system && duckdb_target && !active_facts.compile_only && !update_identity &&
			    !source.catalog_name.empty() && StringUtil::CIEquals(metadata_location.catalog_type, "duckdb")) {
				lake_checkpoints[source.catalog_name].push_back(dt);
			} else {
				snapshot_update_query += build_ducklake_checkpoint(source, update_identity);
			}
			continue;
		}
		string catalog_name = source.catalog_name.empty() ? view_catalog_name : source.catalog_name;
		string schema_name = source.schema_name.empty() ? view_schema_name : source.schema_name;
		if (schema_name.empty()) {
			schema_name = DEFAULT_SCHEMA;
		}
		// The physical delta may sit in an internal schema under a schema-qualified name.
		string physical_name = source.delta_table_name.empty()
		                           ? RefreshMetadata::SourceTableName(dt, source.catalog_name, source.schema_name)
		                           : source.delta_table_name;
		string delta_schema_name = source.delta_schema_name.empty() ? schema_name : source.delta_schema_name;
		string resolved = catalog_name.empty() ? SqlUtils::QuoteIdentifier(physical_name)
		                                       : SqlUtils::FullName(catalog_name, delta_schema_name, physical_name);
		if (batch_watermarks) {
			// The metadata supplies one row per source, even when their names collate equal.
			watermark_rows.push_back("SELECT '" + SqlUtils::EscapeValue(dt) + "' AS table_name, MAX(" +
			                         string(openivm::TIMESTAMP_COL) + ") + INTERVAL '1 microsecond' AS next FROM " +
			                         resolved);
		} else {
			auto watermark = caller_transaction ? SnapshotDeltaWatermarkSQL(resolved)
			                                    : "COALESCE((SELECT MAX(" + string(openivm::TIMESTAMP_COL) +
			                                          ") + INTERVAL '1 microsecond' FROM " + resolved + "), " +
			                                          openivm::UTC_NOW_SQL + ")";
			update_timestamp_query += "UPDATE " + delta_metadata_table + " SET last_update = " + watermark +
			                          ", last_refresh_ts = " + string(openivm::UTC_NOW_SQL) + " WHERE " +
			                          RefreshMetadata::DeltaSourceKeyPredicate(view_name, dt, target_dialect) + ";\n";
		}
		// A source this view had no pending rows for gains no rows every consumer has passed: rows
		// the view had already read were cleaned when a consumer last advanced past them. Skipping
		// its cleanup only ever defers garbage, so a delta that changed after the probe stays safe.
		bool idle_source = batch_watermarks && refresh_delta_activity &&
		                   std::any_of(refresh_delta_activity->sources.begin(), refresh_delta_activity->sources.end(),
		                               [&](const DeltaActivityResult::Source &activity) {
			                               return activity.delta_table_name == dt && !activity.ducklake &&
			                                      activity.ok && !activity.has_changes;
		                               });
		// Native inputs to a transactional DuckLake refresh need cleanup too;
		// the helper defers those writes until the data and watermarks commit.
		if (!idle_source && (!cross_system || split_native_metadata || deferred_cleanup)) {
			delete_from_delta_table_query += RefreshMetadata::BuildDeltaCleanupSQL(
			    resolved, dt, delta_metadata_table, deferred_cleanup, delta_metadata_tables, catalog_name, schema_name,
			    cleanup_data_catalog, duckdb_target, target_dialect);
		}
	}
	// One verified snapshot per catalog. Only advance the inputs included in this program.
	for (auto &batch : lake_checkpoints) {
		snapshot_update_query += RefreshMetadata::BuildDuckLakeRefreshMetadataSQL(
		    view_name, batch.second, DuckLakeSnapshotPlaceholder(batch.first), delta_metadata_table);
	}
	if (!watermark_rows.empty()) {
		update_timestamp_query =
		    "UPDATE " + delta_metadata_table + " AS openivm_m SET last_update = COALESCE(w.next, " +
		    string(openivm::UTC_NOW_SQL) + "), last_refresh_ts = " + string(openivm::UTC_NOW_SQL) + " FROM (" +
		    StringUtil::Join(watermark_rows, " UNION ALL ") + ") w WHERE " +
		    RefreshMetadata::ViewKeyPredicate(view_name, "openivm_m.view_name") +
		    " AND openivm_m.table_name = w.table_name COLLATE \"binary\";\n" + update_timestamp_query;
	}
	if (shared_recompute && !use_full_recompute) {
		// Consumers read what is left of the rows the recompute named, or removed and added.
		string net;
		if (!publication_consumers_absent) {
			auto columns = visible_publication_columns();
			auto types = publication_types;
			types.resize(columns.size());
			auto keys = row_identity.KeyList(columns, types);
			for (idx_t i = 0; i < columns.size(); i++) {
				auto column = SqlUtils::QuoteIdentifier(columns[i]);
				if (row_identity.KeySQL(column, types[i]).empty()) {
					auto key =
					    SqlUtils::ComparisonIdentitySQL(column, types[i], SqlDialect::DUCKDB, row_identity.collation);
					keys += key.empty() ? "" : ", " + key;
				}
			}
			auto mul = SqlUtils::QuoteIdentifier(string(openivm::MULTIPLICITY_COL));
			net = SqlUtils::QuoteIdentifier("openivm_publish_net_" + view_name);
			const auto &changed = retained_publication_scope.signed_rows.empty()
			                          ? delta_view_name
			                          : retained_publication_scope.signed_rows;
			publication_sql = "CREATE OR REPLACE TEMP TABLE " + net + " AS SELECT " +
			                  row_identity.GroupedSelect(columns, types) + ", SUM(" + mul + ") AS _net FROM " +
			                  changed + " GROUP BY " + keys + " HAVING SUM(" + mul + ") <> 0;\n";
		}
		publication_sql +=
		    BuildSharedProjectionDeltaSQL(view_name, publication_prefix, "", publication_columns, delta_metadata_table,
		                                  delta_metadata_tables, net, publication_consumers_absent);
		publication_sql += retained_publication_scope.cleanup_sql;
	} else if (shared_storage) {
		if (!use_full_recompute) {
			publication_sql = BuildSharedProjectionDeltaSQL(
			    view_name, publication_prefix, appended_projection_rows, publication_columns, delta_metadata_table,
			    delta_metadata_tables, shared_projection_net, publication_consumers_absent);
		}
	} else if (!publication_query.empty()) {
		vector<string> scope_columns = window_publication_keys;
		if (!scope_columns.empty() && !window_uses_suffix) {
			// Partition recompute emits every old/new row in the affected partitions.
			// Hashing those wide tuples adds work without narrowing publication.
			auto partition_columns = PartitionOutputColumns(group_cols);
			if (can_publish(partition_columns)) {
				scope_columns = std::move(partition_columns);
				OPENIVM_DEBUG_PRINT("[PUBLISH] Using partition keys for recomputed window %s\n", view_name.c_str());
			}
		}
		bool has_scopable_delta = dispatch_refresh_type == RefreshType::AGGREGATE_GROUP ||
		                          dispatch_refresh_type == RefreshType::AGGREGATE_HAVING ||
		                          (dispatch_refresh_type == RefreshType::SIMPLE_PROJECTION && !source_has_left_join &&
		                           !source_has_full_outer);
		if (!global_publication && has_scopable_delta && !delta_skip_reason && !inline_mv_delta &&
		    !use_transient_mv_delta) {
			scope_columns = group_cols;
			if (scope_columns.empty()) {
				scope_columns = visible_publication_columns();
			}
		}
		// Append-only maintenance does not imply append-only visible output for
		// ORDER BY/LIMIT. Keep the signed visible diff for those global wrappers.
		if (global_publication || !duckdb_target) {
			appended_projection_rows.clear();
		}
		if (!retained_publication_scope.rows.empty()) {
			scope_columns = retained_publication_scope.columns;
		}
		if (!can_publish(scope_columns)) {
			// A maintenance-only partition key is absent from both sides of the visible diff.
			scope_columns.clear();
		}
		// Reuse exact row changes where the published output is a row projection.
		// The existing compiler preserves NULLs and duplicate multiplicities.
		string signed_publication_rows;
		string signed_publication_filter;
		// A lookup patch already rewrote the data table: the visible rows take the same rewrite, and consumers
		// its signed rows.
		string patched_publication_rows;
		vector<string> window_columns;
		if (!retained_publication_scope.signed_rows.empty() && !global_publication && !publication_has_filter) {
			for (auto &column : column_names) {
				if (!IncrementalTableNames::IsInternalColumn(column)) {
					window_columns.push_back(column);
				}
			}
			if (publication_columns.size() == window_columns.size() + 1 &&
			    publication_columns.back() == openivm::PUBLISHED_ORDINAL_COL) {
				signed_publication_rows = std::move(retained_publication_scope.signed_rows);
				patched_publication_rows = std::move(retained_publication_scope.patched_signed_rows);
				if (!std::equal(window_columns.begin(), window_columns.end(), publication_columns.begin())) {
					// Replacement preserves publication columns positionally for existing consumers.
					vector<string> aliases(publication_columns.begin(), publication_columns.end() - 1);
					aliases.push_back(openivm::MULTIPLICITY_COL);
					auto renamed = " openivm_window_signed(" + SqlUtils::JoinQuotedColumns(aliases) + "))";
					signed_publication_rows = "(SELECT * FROM " + signed_publication_rows + renamed;
					if (!patched_publication_rows.empty()) {
						patched_publication_rows = "(SELECT * FROM " + patched_publication_rows + renamed;
					}
					OPENIVM_DEBUG_PRINT("[PUBLISH] Mapping signed window rows to retained publication columns\n");
				}
			}
		} else if (target_is_ducklake && duckdb_target && !global_publication &&
		           dispatch_refresh_type == RefreshType::SIMPLE_PROJECTION && !source_has_left_join &&
		           !source_has_full_outer && !delta_skip_reason && !inline_mv_delta && !use_transient_mv_delta &&
		           appended_projection_rows.empty()) {
			signed_publication_rows = publication_prefix + SqlUtils::QuoteIdentifier(SqlUtils::DeltaName(view_name));
			signed_publication_filter = delta_ts_filter;
		}
		if (!signed_publication_rows.empty()) {
			auto visible = publication_prefix + SqlUtils::QuoteIdentifier(PublishedViewName(view_name));
			auto visible_delta = "(SELECT *, CAST(0 AS BIGINT) AS " + string(openivm::PUBLISHED_ORDINAL_COL) +
			                     " FROM " + signed_publication_rows + ")";
			// A native publication also records the net rows for its consumers.
			auto net = target_is_ducklake ? string() : SqlUtils::QuoteIdentifier("openivm_publish_net_" + view_name);
			publication_sql =
			    CompileProjectionDelta(visible, visible_delta, publication_columns, publication_types,
			                           signed_publication_filter, false, nullptr, row_identity, false, net);
			if (!patched_publication_rows.empty()) {
				publication_sql =
				    BuildLookupPatchUpdateSQL(retained_publication_scope.lookup_patches, view_name, visible,
				                              [&](const string &column) {
					                              auto position =
					                                  std::find(window_columns.begin(), window_columns.end(), column);
					                              return publication_columns[position - window_columns.begin()];
				                              }) +
				    publication_sql;
				if (!net.empty()) {
					auto mul = SqlUtils::QuoteIdentifier(string(openivm::MULTIPLICITY_COL));
					publication_sql += "INSERT INTO " + net + " BY NAME SELECT * EXCLUDE (" + mul +
					                   "), CAST(0 AS BIGINT) AS " + string(openivm::PUBLISHED_ORDINAL_COL) + ", " +
					                   mul + " AS _net FROM " + patched_publication_rows + ";\n";
				}
			}
			if (!net.empty()) {
				publication_sql += BuildSharedProjectionDeltaSQL(view_name, publication_prefix, "", publication_columns,
				                                                 delta_metadata_table, delta_metadata_tables, net,
				                                                 publication_consumers_absent, true);
				retained_publication_scope.cleanup_sql += "DROP TABLE IF EXISTS " + net + ";\n";
			}
			OPENIVM_DEBUG_PRINT("[PUBLISH] Applying exact signed row changes for %s\n", view_name.c_str());
		} else {
			publication_sql = BuildPublishViewSQL(
			    view_name, publication_prefix, publication_source_query, publication_columns, publication_types,
			    target_is_ducklake, delta_metadata_table, scope_columns, "", target_dialect, appended_projection_rows,
			    retained_publication_scope.rows, delta_metadata_tables, publication_consumers_absent,
			    private_native_refresh, row_identity);
		}
		publication_sql += retained_publication_scope.cleanup_sql;
	}
	string meta_pre_sql = direct_native_refresh ? "" : in_progress_sql(true);
	// Source cleanup reads the minimum watermark of every consumer. Advance this
	// consumer first, while its source rows still exist for MAX(timestamp), then
	// remove only rows consumed by all views. Cross-catalog cleanup remains deferred
	// until commit by BuildDeltaCleanupSQL.
	string meta_post_sql = update_timestamp_query + snapshot_update_query + "\n" + delete_from_delta_table_query +
	                       scalar_outputs_metadata_sql + distinct_collations_metadata_sql +
	                       (direct_native_refresh ? "" : in_progress_sql(false));
	OPENIVM_DEBUG_PRINT("[UPSERT] Source delta cleanup follows consumer watermark updates for '%s'\n",
	                    view_name.c_str());
	if (target_dialect == SqlDialect::SPARK) {
		meta_post_sql = SparkPortableRefreshSQL(meta_post_sql);
	}
	bool split_metadata = cross_system && out_pre_meta != nullptr && out_post_meta != nullptr;
	if (split_metadata) {
		*out_pre_meta = meta_pre_sql;
		*out_post_meta = meta_post_sql;
	}
	auto build_program = [&](const string &upsert) {
		string data_sql = split_storage_sql + transient_delta_preamble + pre_companion + delta_query + "\n" +
		                  companion_query + "\n" + upsert + "\n" + post_companion + publication_sql +
		                  compact_delta_view_query + delete_from_view_query + "\n";
		if (use_full_recompute) {
			data_sql = publish_shared_full_refresh(std::move(data_sql));
		}
		if (target_dialect == SqlDialect::SPARK) {
			data_sql = SparkPortableRefreshSQL(data_sql);
		}
		return finalize_refresh_sql(split_metadata ? data_sql : meta_pre_sql + data_sql + meta_post_sql, false,
		                            embeds_stored_query);
	};
	string clean_query = build_program(upsert_query);
	if (!fallback_upsert_query.empty()) {
		delete_retry_plan->fallback_program = build_program(fallback_upsert_query);
	}
	auto files_path = SqlUtils::GetStringSetting(context, "openivm_files_path");
	if (write_query_file && !files_path.empty()) {
		string refresh_file_path = files_path + "/openivm_upsert_queries_" + view_name + ".sql";
		duckdb::SqlUtils::WriteFile(refresh_file_path, false, clean_query);
	}

	OPENIVM_DEBUG_PRINT("[UPSERT] Generated query:\n%s\n", clean_query.c_str());
	add_profile_step("generate_refresh_sql.assembly", assembly_start,
	                 "sql_bytes=" + to_string(clean_query.size()) +
	                     "; meta_post_bytes=" + to_string(meta_post_sql.size()));

	if (plan_snapshot && !pinned_reader) {
		con.Rollback();
	}
	return clean_query;
}

} // namespace duckdb
