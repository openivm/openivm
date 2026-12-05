#include "core/parser.hpp"

#include "core/openivm_debug.hpp"
#include "core/sql_utils.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/extension_callback_manager.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parser/grammar_extension.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/peg/compiled_grammar.hpp"
#include "duckdb/parser/peg/transformer/peg_transformer.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/parser/statement/extension_statement.hpp"
#include "lpts_parser.hpp"

namespace duckdb {

namespace {

static bool MaterializedViewGrammarEnabled(const ParserOptions &options) {
	if (!options.context ||
	    Settings::Get<AllowParserOverrideExtensionSetting>(*options.context) != AllowParserOverride::DEFAULT_OVERRIDE) {
		return true;
	}
	auto &selected = ClientConfig::GetConfig(*options.context).active_grammar_extensions;
	return std::any_of(selected.begin(), selected.end(),
	                   [](const string &name) { return StringUtil::CIEquals(name, "openivm"); });
}

static arena_ptr<TransformResultValue> TransformMaterializedViewDropType(PEGTransformer &transformer, ParseResult &) {
	if (!MaterializedViewGrammarEnabled(transformer.options)) {
		throw NotImplementedException("Cannot drop MATERIALIZED VIEW yet");
	}
	OPENIVM_DEBUG_PRINT("[MV PARSER] Parsed DROP MATERIALIZED VIEW as native DROP VIEW\n");
	return transformer.MakeResult<CatalogType>(CatalogType::VIEW_ENTRY);
}

static arena_ptr<TransformResultValue> TransformRefreshEvery(PEGTransformer &transformer, ParseResult &result) {
	auto &list = result.Cast<ListParseResult>();
	auto interval = transformer.Transform<string>(list.GetChild(1));
	return transformer.MakeResult<int64_t>(SqlUtils::ParseRefreshInterval(interval));
}

static arena_ptr<TransformResultValue> TransformRefreshClause(PEGTransformer &transformer, ParseResult &result) {
	return transformer.MakeResult<int64_t>(transformer.Transform<int64_t>(result.Cast<ListParseResult>().GetChild(1)));
}

static arena_ptr<TransformResultValue> TransformRefreshMode(PEGTransformer &transformer, ParseResult &result) {
	auto &choice = result.Cast<ListParseResult>().Child<ChoiceParseResult>(0).GetResult();
	return transformer.MakeResult<int64_t>(transformer.Transform<int64_t>(choice));
}

static arena_ptr<TransformResultValue> TransformRefreshManual(PEGTransformer &transformer, ParseResult &) {
	return transformer.MakeResult<int64_t>(-1);
}

static arena_ptr<TransformResultValue> TransformCreateMaterializedView(PEGTransformer &transformer,
                                                                       ParseResult &result) {
	if (!MaterializedViewGrammarEnabled(transformer.options)) {
		throw ParserException("Syntax error at or near MATERIALIZED");
	}

	auto &list = result.Cast<ListParseResult>();
	auto target = transformer.Transform<QualifiedName>(list.GetChild(4));
	int64_t refresh_interval = -1;

	bool is_replace = false;
	transformer.TransformOptional(list, 1, is_replace);
	transformer.TransformOptional(list, 5, refresh_interval);

	auto select = transformer.Transform<unique_ptr<SelectStatement>>(list.GetChild(7));
	// A top-level side-effecting CTE executes when the initial data table is
	// created, but DuckDB cannot bind it inside OpenIVM's refresh query. DuckDB
	// rejects nested side-effecting CTEs itself. Reject this one before execution.
	for (const auto &cte : select->node->cte_map.map) {
		auto type = cte.second->query_node->type;
		if (type == QueryNodeType::INSERT_QUERY_NODE || type == QueryNodeType::UPDATE_QUERY_NODE ||
		    type == QueryNodeType::DELETE_QUERY_NODE || type == QueryNodeType::MERGE_QUERY_NODE ||
		    type == QueryNodeType::COPY_QUERY_NODE) {
			throw ParserException("Materialized-view definitions cannot contain data-modifying or COPY CTEs");
		}
	}

	auto query = select->ToString();
	auto info = make_uniq<CreateTableInfo>(target);
	info->on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
	info->query = std::move(select);

	auto statement = make_uniq<CreateStatement>();
	statement->info = std::move(info);

	auto data = make_uniq<MaterializedViewParseData>(std::move(statement), refresh_interval);
	data->target_name = target.ToString();
	data->is_replace = is_replace;
	data->view_query = std::move(query);
	data->original_query =
	    string(is_replace ? "CREATE OR REPLACE" : "CREATE") + " MATERIALIZED VIEW " + data->target_name;
	if (refresh_interval >= 0) {
		data->original_query += " REFRESH EVERY '" + to_string(refresh_interval / 60) + " minutes'";
	}
	data->original_query += " AS " + data->view_query;

	OPENIVM_DEBUG_PRINT("[MV PARSER] Parsed CREATE for %s\n", data->target_name.c_str());
	unique_ptr<SQLStatement> extension = make_uniq<ExtensionStatement>(
	    MaterializedViewParserExtension(MaterializedViewParserExtension::ParseCreateFunction,
	                                    MaterializedViewParserExtension::PlanCreateFunction),
	    std::move(data));
	return transformer.MakeResult<unique_ptr<SQLStatement>>(std::move(extension));
}

static arena_ptr<TransformResultValue> TransformAlterMaterializedView(PEGTransformer &transformer,
                                                                      ParseResult &result) {
	if (!MaterializedViewGrammarEnabled(transformer.options)) {
		throw ParserException("Syntax error at or near MATERIALIZED");
	}

	auto &list = result.Cast<ListParseResult>();
	auto target = transformer.Transform<QualifiedName>(list.GetChild(3));
	auto refresh_interval = transformer.Transform<int64_t>(list.GetChild(6));

	auto statement = make_uniq<SelectStatement>();
	auto node = make_uniq<SelectNode>();
	node->select_list.push_back(ConstantExpression::Integer(1));
	statement->node = std::move(node);

	auto data = make_uniq<MaterializedViewParseData>(std::move(statement), refresh_interval);
	data->target_name = target.ToString();
	data->alter_sql = refresh_interval < 0 ? "NULL" : to_string(refresh_interval);
	data->original_query =
	    "ALTER MATERIALIZED VIEW " + data->target_name + " SET REFRESH " +
	    (refresh_interval < 0 ? "MANUAL" : "EVERY '" + to_string(refresh_interval / 60) + " minutes'");

	OPENIVM_DEBUG_PRINT("[MV PARSER] Parsed ALTER for %s\n", data->target_name.c_str());
	unique_ptr<SQLStatement> extension = make_uniq<ExtensionStatement>(
	    MaterializedViewParserExtension(MaterializedViewParserExtension::ParseAlterFunction,
	                                    MaterializedViewParserExtension::PlanAlterFunction),
	    std::move(data));
	return transformer.MakeResult<unique_ptr<SQLStatement>>(std::move(extension));
}

static grammar_transform_process_function_t Finalize(const transform_finalize_function_t &transform) {
	return [transform](PEGTransformer &transformer, ParseResult &result) {
		return transformer.MakeProcess<FinalizeTransformProcess>(transformer, result, transform);
	};
}

class MaterializedViewGrammar : public GrammarExtension {
public:
	MaterializedViewGrammar() : GrammarExtension("openivm", "Materialized-view lifecycle statements") {
	}

	vector<GrammarChange> GetChanges() const override {
		return {
		    GrammarChange::SetTransformProcess("MaterializedViewEntry", Finalize(TransformMaterializedViewDropType)),
		    GrammarChange::AddRule("OpenIVMCreate <- 'CREATE' OrReplace? 'MATERIALIZED' 'VIEW' QualifiedName "
		                           "OpenIVMCreateRefresh? 'AS' SelectStatementInternal",
		                           Finalize(TransformCreateMaterializedView)),
		    GrammarChange::AddRule("OpenIVMCreateRefresh <- 'REFRESH' OpenIVMRefreshEvery",
		                           Finalize(TransformRefreshClause)),
		    GrammarChange::AddRule("OpenIVMRefreshEvery <- 'EVERY' StringLiteral", Finalize(TransformRefreshEvery)),
		    GrammarChange::AddRule("OpenIVMRefreshManual <- 'MANUAL'", Finalize(TransformRefreshManual)),
		    GrammarChange::AddRule("OpenIVMRefreshMode <- OpenIVMRefreshEvery / OpenIVMRefreshManual",
		                           Finalize(TransformRefreshMode)),
		    GrammarChange::AddRule("OpenIVMAlter <- 'ALTER' 'MATERIALIZED' 'VIEW' QualifiedName 'SET' 'REFRESH' "
		                           "OpenIVMRefreshMode",
		                           Finalize(TransformAlterMaterializedView)),
		    GrammarChange::PrependChoice("Statement", "OpenIVMCreate"),
		    GrammarChange::PrependChoice("Statement", "OpenIVMAlter")};
	}
};

static shared_ptr<CompiledGrammar> StandaloneMaterializedViewGrammar() {
	static auto grammar = [] {
		MaterializedViewGrammar extension;
		return CompiledGrammar::Create({extension});
	}();
	return grammar;
}

} // namespace

void RegisterMaterializedViewGrammar(DatabaseInstance &db) {
	GrammarExtension::Register(db, make_shared_ptr<MaterializedViewGrammar>());
}

void SetOpenIvmInputDialect(ClientContext &context, SetScope scope, Value &parameter) {
	auto dialect = parameter.IsNull() ? SqlDialect::DUCKDB
	                                  : ParseSqlDialectSetting(parameter.ToString(), OPENIVM_INPUT_DIALECT_SETTING);
	for (auto &extension : ExtensionCallbackManager::Get(context).ParserExtensions()) {
		auto info = dynamic_cast<MaterializedViewParserExtensionInfo *>(extension.parser_info.get());
		if (info) {
			info->SetInputDialect(dialect);
		}
	}
}

ParserOverrideResult MaterializedViewParserExtension::OverrideFunction(ParserExtensionInfo *, const string &,
                                                                       ParserOptions &options) {
	if (options.context) {
		auto &config = ClientConfig::GetConfig(*options.context);
		if (!config.connected_grammar && !config.current_dialect &&
		    !options.compiled_grammar->GetRule("OpenIVMCreate")) {
			// The lazy parser reloads the cached grammar between statements. Only reuse the
			// compiled grammar: the transforms check each statement's opt-in settings.
			auto with_openivm = config.active_grammar_extensions;
			with_openivm.push_back("openivm");
			options.compiled_grammar = CompiledGrammar::Create(*options.context, with_openivm);
			config.cached_grammar = options.compiled_grammar;
		}
	} else {
		options.compiled_grammar = StandaloneMaterializedViewGrammar();
	}
	// Let DuckDB parse and execute statements in order, using its tokenizer and grammar.
	return ParserOverrideResult();
}

ParserExtensionParseResult MaterializedViewParserExtension::ParseCreateFunction(ParserExtensionInfo *info,
                                                                                const vector<SimpleToken> &tokens) {
	if (tokens.empty() || !StringUtil::CIEquals(tokens[0].text, "CREATE")) {
		return ParserExtensionParseResult();
	}
	return ParseFunction(info, tokens);
}

ParserExtensionParseResult MaterializedViewParserExtension::ParseAlterFunction(ParserExtensionInfo *info,
                                                                               const vector<SimpleToken> &tokens) {
	if (tokens.empty() || !StringUtil::CIEquals(tokens[0].text, "ALTER")) {
		return ParserExtensionParseResult();
	}
	return ParseFunction(info, tokens);
}

ParserExtensionParseResult MaterializedViewParserExtension::ParseFunction(ParserExtensionInfo *info,
                                                                          const vector<SimpleToken> &tokens) {
	// The native peeler uses this fallback when LOAD and CREATE share an input, or when a
	// non-DuckDB input dialect needs normalization before the MV grammar can accept its body.
	if (tokens.size() < 3 ||
	    (!StringUtil::CIEquals(tokens[0].text, "CREATE") && !StringUtil::CIEquals(tokens[0].text, "ALTER"))) {
		return ParserExtensionParseResult();
	}
	string query;
	idx_t consumed = 0;
	for (auto &token : tokens) {
		if (token.type == TokenType::END_OF_INPUT) {
			break;
		}
		query += token.text + " ";
		consumed++;
		if (token.type == TokenType::TERMINATOR) {
			break;
		}
	}
	auto dialect = info->Cast<MaterializedViewParserExtensionInfo>().InputDialect();
	auto options = ParserOptions::Builtin();
	options.compiled_grammar = StandaloneMaterializedViewGrammar();
	Parser parser(options);
	parser.ParseQuery(NormalizeInputSqlToDuckDB(query, dialect));
	if (parser.statements.size() != 1 || parser.statements[0]->type != StatementType::EXTENSION_STATEMENT) {
		return ParserExtensionParseResult();
	}
	auto &statement = parser.statements[0]->Cast<ExtensionStatement>();
	ParserExtensionParseResult parsed(std::move(statement.parse_data));
	parsed.consumed_tokens = NumericCast<int64_t>(consumed);
	return parsed;
}

} // namespace duckdb
