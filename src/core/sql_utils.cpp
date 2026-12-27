#include "core/sql_utils.hpp"

#include "core/openivm_constants.hpp"
#include "core/metadata_json.hpp"
#include "core/openivm_debug.hpp"
#include "duckdb.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/keyword_helper.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/query_node/cte_node.hpp"
#include "duckdb/parser/query_node/recursive_cte_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"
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
#include "duckdb/parser/peg/keyword_helper/duckdb_keyword_helper.hpp"
#include "duckdb/parser/peg/tokenizer/highlight_tokenizer.hpp"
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

static bool HasFloatingLeaf(const LogicalType &type) {
	return TypeVisitor::Contains(type, [](const LogicalType &child) { return child.IsFloating(); });
}

// A map is walked as its entries: a list of (key, value) structs.
static LogicalType MapEntriesType(const LogicalType &type) {
	return LogicalType::LIST(
	    LogicalType::STRUCT({{"key", MapType::KeyType(type)}, {"value", MapType::ValueType(type)}}));
}

// Whether the nested SQL below can reach every floating leaf of `type`: lists, arrays, structs, tuples, maps and
// unions at any depth. A floating leaf under any other kind cannot be walked in SQL, so it fails loudly instead of
// leaving a zero's sign unmaintained. (VARIANT has no typed leaves; DuckDB groups it by a sort key, which OpenIVM
// maintains by full refresh.)
static bool ReachesFloatingLeaves(const LogicalType &type) {
	if (!HasFloatingLeaf(type)) {
		return false;
	}
	switch (type.id()) {
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
		return true;
	case LogicalTypeId::LIST:
		return ReachesFloatingLeaves(ListType::GetChildType(type));
	case LogicalTypeId::ARRAY:
		return ReachesFloatingLeaves(ArrayType::GetChildType(type));
	case LogicalTypeId::MAP:
		return ReachesFloatingLeaves(MapEntriesType(type));
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::TUPLE:
		return std::all_of(StructType::GetChildTypes(type).begin(), StructType::GetChildTypes(type).end(),
		                   [](const child_list_t<LogicalType>::value_type &field) {
			                   return !HasFloatingLeaf(field.second) || ReachesFloatingLeaves(field.second);
		                   });
	case LogicalTypeId::UNION:
		for (idx_t i = 0; i < UnionType::GetMemberCount(type); i++) {
			auto &member = UnionType::GetMemberType(type, i);
			if (HasFloatingLeaf(member) && !ReachesFloatingLeaves(member)) {
				return false;
			}
		}
		return true;
	default:
		throw NotImplementedException("OpenIVM cannot maintain the sign of floating zeros inside %s", type.ToString());
	}
}

// Only DuckDB programs evaluate this (nested zero-sign state is DuckDB-only), but its lambda element names
// (openivm_zero_<depth>) let the refresh compiler refuse to emit it for any other target. A zero's sign
// is its sign bit, the same openivm_neg_sign witness as the scalar zero-sign counts.
static string NestedSignedZero(const string &value, const LogicalType &type, bool negative, idx_t depth) {
	if (type.IsFloating()) {
		return "CASE WHEN " + value + " = 0 THEN " + (negative ? "" : "NOT ") + openivm::NEGATIVE_SIGN_FUNCTION +
		       "(CAST(" + value + " AS DOUBLE)) ELSE false END";
	}
	if (type.id() == LogicalTypeId::LIST || type.id() == LogicalTypeId::ARRAY) {
		auto &child = type.id() == LogicalTypeId::LIST ? ListType::GetChildType(type) : ArrayType::GetChildType(type);
		auto element = "openivm_zero_" + to_string(depth);
		return "COALESCE(list_contains(list_transform(" + value + ", lambda " + element + ": COALESCE(" +
		       NestedSignedZero(element, child, negative, depth + 1) + ", false)), true), false)";
	}
	if (type.id() == LogicalTypeId::MAP) {
		return NestedSignedZero("map_entries(" + value + ")", MapEntriesType(type), negative, depth);
	}
	vector<string> fields;
	if (type.id() == LogicalTypeId::UNION) {
		// union_extract is NULL unless the member is the value's tag.
		for (idx_t i = 0; i < UnionType::GetMemberCount(type); i++) {
			auto &member = UnionType::GetMemberType(type, i);
			if (HasFloatingLeaf(member)) {
				auto name = Value(UnionType::GetMemberName(type, i).GetIdentifierName()).ToSQLString();
				fields.push_back(
				    "COALESCE(" +
				    NestedSignedZero("union_extract(" + value + ", " + name + ")", member, negative, depth) +
				    ", false)");
			}
		}
		return "(" + StringUtil::Join(fields, " OR ") + ")";
	}
	auto &children = StructType::GetChildTypes(type);
	const bool unnamed = StructType::IsUnnamed(type);
	for (idx_t i = 0; i < children.size(); i++) {
		if (HasFloatingLeaf(children[i].second)) {
			auto field = unnamed ? "struct_extract_at(" + value + ", " + to_string(i + 1) + ")"
			                     : "struct_extract(" + value + ", " + Value(children[i].first).ToSQLString() + ")";
			fields.push_back("COALESCE(" + NestedSignedZero(field, children[i].second, negative, depth) + ", false)");
		}
	}
	return "(" + StringUtil::Join(fields, " OR ") + ")";
}

static string NestedZeroSign(const string &value, const LogicalType &type, bool negative, idx_t depth) {
	if (!HasFloatingLeaf(type)) {
		return value;
	}
	if (type.IsFloating()) {
		return "CASE WHEN " + value + " = 0 THEN " + (negative ? "-" : "") + "abs(" + value + ") ELSE " + value +
		       " END";
	}
	if (type.id() == LogicalTypeId::LIST || type.id() == LogicalTypeId::ARRAY) {
		auto &child = type.id() == LogicalTypeId::LIST ? ListType::GetChildType(type) : ArrayType::GetChildType(type);
		auto element = "openivm_zero_" + to_string(depth);
		auto list = "list_transform(" + value + ", lambda " + element + ": " +
		            NestedZeroSign(element, child, negative, depth + 1) + ")";
		return type.id() == LogicalTypeId::LIST ? list : "CAST(" + list + " AS " + type.ToString() + ")";
	}
	if (type.id() == LogicalTypeId::MAP) {
		return "CASE WHEN " + value + " IS NULL THEN NULL ELSE map_from_entries(" +
		       NestedZeroSign("map_entries(" + value + ")", MapEntriesType(type), negative, depth) + ") END";
	}
	if (type.id() == LogicalTypeId::UNION) {
		// Rebuild the active member; a union of that one member casts back to the full union type.
		string cases;
		for (idx_t i = 0; i < UnionType::GetMemberCount(type); i++) {
			auto &member = UnionType::GetMemberType(type, i);
			if (!HasFloatingLeaf(member)) {
				continue;
			}
			auto &name = UnionType::GetMemberName(type, i).GetIdentifierName();
			auto literal = Value(name).ToSQLString();
			cases += " WHEN union_tag(" + value + ") = " + literal + " THEN CAST(union_value(" +
			         SqlUtils::QuoteIdentifier(name) +
			         " := " + NestedZeroSign("union_extract(" + value + ", " + literal + ")", member, negative, depth) +
			         ") AS " + type.ToString() + ")";
		}
		return "CASE WHEN " + value + " IS NULL THEN NULL" + cases + " ELSE " + value + " END";
	}
	vector<string> fields;
	auto &children = StructType::GetChildTypes(type);
	const bool unnamed = StructType::IsUnnamed(type);
	for (idx_t i = 0; i < children.size(); i++) {
		auto field = NestedZeroSign("struct_extract_at(" + value + ", " + to_string(i + 1) + ")", children[i].second,
		                            negative, depth);
		fields.push_back(unnamed ? field : SqlUtils::QuoteIdentifier(children[i].first) + " := " + field);
	}
	return "CASE WHEN " + value + " IS NULL THEN NULL ELSE " + (unnamed ? "row(" : "struct_pack(") +
	       StringUtil::Join(fields, ", ") + ") END";
}

string SqlUtils::NestedSignedZeroSQL(const string &value, const LogicalType &type, bool negative) {
	if (!type.IsNested() || !ReachesFloatingLeaves(type)) {
		return "";
	}
	return NestedSignedZero(value, type, negative, 0);
}

string SqlUtils::NestedZeroSignSQL(const string &value, const LogicalType &type, bool negative) {
	if (!type.IsNested() || !ReachesFloatingLeaves(type)) {
		return value;
	}
	return NestedZeroSign(value, type, negative, 0);
}

string SqlUtils::NestedZeroRepresentativeSQL(const string &value, const LogicalType &type, const string &negative_count,
                                             const string &positive_count) {
	if (!type.IsNested() || !ReachesFloatingLeaves(type)) {
		return value;
	}
	return "CASE WHEN " + negative_count + " = 0 AND " + NestedSignedZeroSQL(value, type, true) + " THEN " +
	       NestedZeroSignSQL(value, type, false) + " WHEN " + positive_count + " = 0 AND " +
	       NestedSignedZeroSQL(value, type, false) + " THEN " + NestedZeroSignSQL(value, type, true) + " ELSE " +
	       value + " END";
}

static string SparkFloatingValue(const string &value, const LogicalType &type, bool decode, idx_t depth) {
	if (type.IsFloating()) {
		auto target_type = decode ? (type.id() == LogicalTypeId::FLOAT ? "FLOAT" : "DOUBLE") : "STRING";
		return "CAST(" + value + " AS " + target_type + ")";
	}
	if (type.id() == LogicalTypeId::STRUCT) {
		vector<string> fields;
		bool changed = false;
		for (auto &field : StructType::GetChildTypes(type)) {
			auto name = DialectQuoteIdent(field.first.GetIdentifierName(), SqlDialect::SPARK);
			auto access = value + "." + name;
			auto converted = SparkFloatingValue(access, field.second, decode, depth);
			changed = changed || converted != access;
			fields.push_back(converted + " AS " + name);
		}
		if (changed) {
			return "CASE WHEN " + value + " IS NULL THEN NULL ELSE struct(" + StringUtil::Join(fields, ", ") + ") END";
		}
	}
	if (type.id() == LogicalTypeId::LIST || type.id() == LogicalTypeId::ARRAY) {
		const auto &child_type =
		    type.id() == LogicalTypeId::LIST ? ListType::GetChildType(type) : ArrayType::GetChildType(type);
		auto element = "openivm_element_" + to_string(depth);
		auto converted = SparkFloatingValue(element, child_type, decode, depth + 1);
		if (converted != element) {
			return "transform(" + value + ", " + element + " -> " + converted + ")";
		}
	}
	return value;
}

string SqlUtils::SparkFloatingValueSQL(const string &value, const LogicalType &type, bool decode) {
	return SparkFloatingValue(value, type, decode, 0);
}

string SqlUtils::ValueIdentitySQL(const string &value, const LogicalType &type, const string &default_collation) {
	if (type.IsFloating()) {
		return NegativeZeroSQL(value);
	}
	if (IsCollatedString(type, default_collation)) {
		return "unhex(hex(" + value + "))";
	}
	return EqualityCanHideValueIdentity(type) ? "openivm_internal_value_key(" + value + ")" : "";
}

string SqlUtils::ComparisonIdentitySQL(const string &value, const LogicalType &type, SqlDialect dialect,
                                       const string &default_collation) {
	if (type.IsFloating()) {
		return NegativeZeroSQL(value, dialect);
	}
	if (dialect != SqlDialect::DUCKDB) {
		return "";
	}
	if (type.id() == LogicalTypeId::VARCHAR && ContainsCollatedString(type, default_collation)) {
		// Byte comparison, without copying the string. Only for comparisons: the type stays VARCHAR.
		return "(" + value + ") COLLATE \"binary\"";
	}
	if (ContainsCollatedString(type, default_collation)) {
		return RowIdentity {default_collation, dialect}.KeySQL(value, type);
	}
	if (type.id() == LogicalTypeId::LIST && ListType::GetChildType(type).IsFloating()) {
		// Among SQL-equal lists only the signs of zeros differ.
		return "list_transform(" + value + ", lambda openivm_element: signbit(openivm_element))";
	}
	if (IsTextIdentityType(type)) {
		return "CAST(" + value + " AS VARCHAR)";
	}
	return EqualityCanHideValueIdentity(type) ? "openivm_internal_value_key(" + value + ")" : "";
}

bool SqlUtils::IsTextIdentityType(const LogicalType &type) {
	// Among SQL-equal values, the text form still shows interval components and the
	// signs of nested floating zeros. A VARIANT keeps the serialized value key.
	return !type.IsFloating() && EqualityCanHideValueIdentity(type) &&
	       !TypeVisitor::Contains(type, [](const LogicalType &child) { return child.id() == LogicalTypeId::VARIANT; });
}

void SqlUtils::CopyDefaultCollation(ClientContext &from, ClientContext &to) {
	auto collation = Settings::Get<DefaultCollationSetting>(from);
	if (collation != Settings::Get<DefaultCollationSetting>(to)) {
		Settings::Set<DefaultCollationSetting>(to, SetScope::SESSION, Value(std::move(collation)));
	}
}

bool SqlUtils::EqualityCanHideValueIdentity(const LogicalType &type) {
	return TypeVisitor::Contains(type, [](const LogicalType &child) {
		return child.id() == LogicalTypeId::VARIANT || child.id() == LogicalTypeId::INTERVAL || child.IsFloating();
	});
}

void SqlUtils::RunInTransaction(ClientContext &context, const std::function<void(ClientContext &context)> &function) {
	if (context.transaction.HasActiveTransaction()) {
		function(context);
	} else {
		context.RunFunctionInTransaction([&]() { function(context); });
	}
}

void SqlUtils::CopyExpressionDepth(ClientContext &from, ClientContext &to) {
	auto depth = Settings::Get<MaxExpressionDepthSetting>(from);
	if (depth != Settings::Get<MaxExpressionDepthSetting>(to)) {
		Settings::Set<MaxExpressionDepthSetting>(to, SetScope::SESSION, Value::UBIGINT(depth));
	}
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

// Mirrors DuckDB's collation binding: a column's own collation, else the default; these compare bytes.
static bool IsByteWiseCollation(const string &collation) {
	auto name = StringUtil::Lower(collation);
	return name.empty() || name == "binary" || name == "c" || name == "posix";
}

bool SqlUtils::IsCollatedString(const LogicalType &type, const string &default_collation) {
	return type.id() == LogicalTypeId::VARCHAR &&
	       (!StringType::GetCollation(type).empty() || !default_collation.empty());
}

bool SqlUtils::ContainsCollatedString(const LogicalType &type, const string &default_collation) {
	return TypeVisitor::Contains(type, [&](const LogicalType &child) {
		if (child.id() != LogicalTypeId::VARCHAR) {
			return false;
		}
		auto own = StringType::GetCollation(child);
		return !IsByteWiseCollation(own.empty() ? default_collation : own);
	});
}

string RowIdentity::KeySQL(const string &value, const LogicalType &type) const {
	if (dialect != SqlDialect::DUCKDB || !SqlUtils::ContainsCollatedString(type, collation)) {
		return "";
	}
	// A binary collation compares bytes at no extra cost; nested values compare their serialized form.
	return type.id() == LogicalTypeId::VARCHAR ? value + " COLLATE \"binary\""
	                                           : "openivm_internal_value_key(" + value + ")";
}

string RowIdentity::CollatedKeySQL(const string &value, const LogicalType &type) const {
	if (dialect == SqlDialect::DUCKDB && SqlUtils::IsCollatedString(type, "")) {
		const auto &bound = StringType::GetCollation(type);
		if (!StringUtil::CIEquals(bound, collation) &&
		    (!IsByteWiseCollation(bound) || !IsByteWiseCollation(collation))) {
			return "(" + value + ") COLLATE " + SqlUtils::QuoteIdentifier(bound);
		}
	}
	return value;
}

vector<LogicalType> RowIdentity::TypesOf(const vector<string> &names) const {
	vector<LogicalType> result;
	for (auto &name : names) {
		auto it = std::find(columns.begin(), columns.end(), name);
		result.push_back(it == columns.end() ? LogicalType::INTEGER : types[it - columns.begin()]);
	}
	return result;
}

string RowIdentity::Join(const vector<string> &names, const vector<LogicalType> &name_types, const string &separator,
                         const std::function<string(idx_t, const string &, const string &)> &term,
                         const Quote &quote) const {
	D_ASSERT(names.size() == name_types.size());
	vector<string> terms;
	for (idx_t i = 0; i < names.size(); i++) {
		auto name = quote ? quote(names[i]) : SqlUtils::QuoteIdentifier(names[i]);
		auto rendered = names[i] == openivm::MULTIPLICITY_COL ? "" : term(i, name, KeySQL(name, name_types[i]));
		if (!rendered.empty()) {
			terms.push_back(std::move(rendered));
		}
	}
	return StringUtil::Join(terms, separator);
}

string RowIdentity::KeyList(const vector<string> &names, const vector<LogicalType> &name_types, const string &prefix,
                            const Quote &quote) const {
	return Join(
	    names, name_types, ", ",
	    [&](idx_t i, const string &name, const string &key) {
		    return key.empty() ? prefix + name : KeySQL(prefix + name, name_types[i]);
	    },
	    quote);
}

string RowIdentity::GroupedSelect(const vector<string> &names, const vector<LogicalType> &name_types,
                                  const string &prefix, const Quote &quote) const {
	return Join(
	    names, name_types, ", ",
	    [&](idx_t, const string &name, const string &key) {
		    return key.empty() ? prefix + name : "any_value(" + prefix + name + ") AS " + name;
	    },
	    quote);
}

string RowIdentity::Match(const vector<string> &names, const vector<LogicalType> &name_types, const string &left,
                          const string &right) const {
	return Join(names, name_types, " AND ", [&](idx_t i, const string &name, const string &key) {
		return key.empty() ? left + "." + name + " IS NOT DISTINCT FROM " + right + "." + name
		                   : KeySQL(left + "." + name, name_types[i]) + " IS NOT DISTINCT FROM " +
		                         KeySQL(right + "." + name, name_types[i]);
	});
}

string RowIdentity::SelectKeys() const {
	return Join(columns, types, "", [&](idx_t i, const string &, const string &key) {
		return key.empty() ? "" : ", " + key + " AS " + SqlUtils::QuoteIdentifier("openivm_identity_" + to_string(i));
	});
}

string RowIdentity::DiffSelect(const vector<string> &keys) const {
	auto is_key = [&](idx_t i) {
		return std::any_of(keys.begin(), keys.end(),
		                   [&](const string &key) { return StringUtil::CIEquals(key, columns[i]); });
	};
	auto replaced = Join(columns, types, ", ", [&](idx_t i, const string &name, const string &key) {
		return key.empty() || is_key(i) ? "" : key + " AS " + name;
	});
	auto appended = Join(columns, types, "", [&](idx_t i, const string &, const string &key) {
		return key.empty() || !is_key(i)
		           ? ""
		           : ", " + key + " AS " + SqlUtils::QuoteIdentifier("openivm_identity_" + to_string(i));
	});
	return "SELECT *" + (replaced.empty() ? string() : " REPLACE (" + replaced + ")") + appended;
}

ScopedViewSearchPath::ScopedViewSearchPath(ClientContext &context, const Value &search_path) : context(context) {
	if (search_path.IsNull()) {
		return;
	}
	auto path = make_uniq<CatalogSearchPath>(context, CatalogSearchEntry::ParseList(search_path.ToString()));
	auto &current = ClientData::Get(context).catalog_search_path;
	previous = std::move(current);
	current = std::move(path);
	OPENIVM_DEBUG_PRINT("[REFRESH] Using the stored query's search path\n");
}

ScopedViewSearchPath::~ScopedViewSearchPath() {
	if (previous) {
		ClientData::Get(context).catalog_search_path = std::move(previous);
	}
}

SessionCollation SessionCollation::Capture(ClientContext &context) {
	return {context.config.user_settings.IsSet(DefaultCollationSetting::SettingIndex),
	        Settings::Get<DefaultCollationSetting>(context)};
}

void SessionCollation::Restore(ClientContext &context) const {
	auto &settings = context.config.user_settings;
	if (is_set) {
		settings.SetUserSetting(DefaultCollationSetting::SettingIndex, Value(value));
	} else {
		settings.ClearSetting(DefaultCollationSetting::SettingIndex);
	}
}

ScopedDefaultCollation::ScopedDefaultCollation(ClientContext &context, const Value &collation_p) : context(context) {
	if (collation_p.IsNull()) {
		return;
	}
	collation = collation_p.ToString();
	previous = SessionCollation::Capture(context);
	if (previous.is_set && previous.value == collation) {
		return;
	}
	Settings::Set<DefaultCollationSetting>(context, SetScope::SESSION, Value(collation));
	applied = true;
	OPENIVM_DEBUG_PRINT("[COLLATION] Using default_collation '%s' instead of '%s'\n", collation.c_str(),
	                    previous.value.c_str());
}

ScopedDefaultCollation::~ScopedDefaultCollation() {
	if (applied && Settings::Get<DefaultCollationSetting>(context) == collation) {
		previous.Restore(context);
	}
}

static constexpr const char *TIME_ZONE_SETTING = "TimeZone";
static constexpr const char *CALENDAR_SETTING = "Calendar";
// The calendar of the views that record a TimeZone: ICU's default, which reads local times as the SQL types do.
static constexpr const char *PINNED_CALENDAR = "gregorian";

void SqlUtils::CopyTimeZone(ClientContext &from, ClientContext &to) {
	CopySessionSetting(from, to, TIME_ZONE_SETTING);
	CopySessionSetting(from, to, CALENDAR_SETTING);
}

static void CaptureSessionSetting(ClientContext &context, const char *name, optional_idx &setting_index, Value &value) {
	ExtensionOption option;
	if (!DBConfig::GetConfig(context).TryGetExtensionOption(Identifier(name), option)) {
		return;
	}
	setting_index = option.setting_index;
	if (setting_index.IsValid() && context.config.user_settings.IsSet(setting_index.GetIndex())) {
		context.TryGetCurrentSetting(Identifier(name), value);
	}
}

// Sets a session value; NULL clears it, so the context follows the database default.
static void SetSessionSetting(ClientContext &context, const optional_idx &setting_index, const Value &value) {
	if (!setting_index.IsValid()) {
		return;
	}
	auto &settings = context.config.user_settings;
	if (value.IsNull()) {
		settings.ClearSetting(setting_index.GetIndex());
	} else {
		settings.SetUserSetting(setting_index.GetIndex(), value);
	}
}

SessionTimeZone SessionTimeZone::Capture(ClientContext &context) {
	SessionTimeZone result;
	CaptureSessionSetting(context, TIME_ZONE_SETTING, result.setting_index, result.value);
	CaptureSessionSetting(context, CALENDAR_SETTING, result.calendar_index, result.calendar);
	return result;
}

string SessionTimeZone::CreationTimeZone(ClientContext &context) {
	auto calendar = SqlUtils::GetStringSetting(context, CALENDAR_SETTING, PINNED_CALENDAR);
	if (!StringUtil::CIEquals(calendar, PINNED_CALENDAR)) {
		OPENIVM_DEBUG_PRINT("[TIMEZONE] Calendar '%s' leaves the view's TimeZone unpinned\n", calendar.c_str());
		return "";
	}
	return SqlUtils::GetStringSetting(context, TIME_ZONE_SETTING);
}

void SessionTimeZone::Restore(ClientContext &context) const {
	SetSessionSetting(context, setting_index, value);
	SetSessionSetting(context, calendar_index, calendar);
}

bool SessionTimeZone::Pins(const Value &time_zone) const {
	if (value.IsNull() || value.ToString() != time_zone.ToString()) {
		return false;
	}
	return !calendar_index.IsValid() ||
	       (!calendar.IsNull() && StringUtil::CIEquals(calendar.ToString(), PINNED_CALENDAR));
}

void SessionTimeZone::Pin(ClientContext &context, const Value &time_zone) const {
	SetSessionSetting(context, setting_index, time_zone);
	SetSessionSetting(context, calendar_index, Value(PINNED_CALENDAR));
}

ScopedTimeZone::ScopedTimeZone(ClientContext &context, const Value &time_zone_p) : context(context) {
	if (time_zone_p.IsNull()) {
		return;
	}
	previous = SessionTimeZone::Capture(context);
	if (!previous.setting_index.IsValid()) {
		// Without the setting, casts would use UTC and mix with rows computed under the recorded TimeZone.
		throw InvalidInputException("Cannot maintain a materialized view created under TimeZone '%s': the TimeZone "
		                            "setting is not available. Load the icu extension (LOAD icu) and retry",
		                            time_zone_p.ToString());
	}
	if (previous.Pins(time_zone_p)) {
		return;
	}
	time_zone = time_zone_p;
	previous.Pin(context, time_zone);
	applied = true;
	OPENIVM_DEBUG_PRINT("[TIMEZONE] Using TimeZone '%s' instead of '%s'\n", time_zone.ToString().c_str(),
	                    previous.value.ToString().c_str());
}

ScopedTimeZone::~ScopedTimeZone() {
	Value current;
	if (applied && context.TryGetCurrentSetting(Identifier(TIME_ZONE_SETTING), current) &&
	    current.ToString() == time_zone.ToString()) {
		previous.Restore(context);
	}
}

// A `BaseTableRef` whose unqualified name matches a CTE visible at that point is a reference to
// the CTE, not a scan of a same-named relation, so it must never be treated as an unpinned scan.
struct SourceRefVisitor {
	const std::function<void(unique_ptr<TableRef> &)> &callback;
	case_insensitive_set_t cte_names;
	// Optionally called for every query node, including CTE bodies, set-operation arms and subqueries.
	const std::function<void(QueryNode &)> *node_callback = nullptr;
	bool *has_table_function = nullptr;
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

void SqlUtils::VisitSubqueries(ParsedExpression &expr, const std::function<void(QueryNode &)> &visit) {
	ParsedExpressionIterator::VisitExpressionMutable<SubqueryExpression>(expr, [&](SubqueryExpression &subquery) {
		if (subquery.Subquery() && subquery.Subquery()->node) {
			visit(*subquery.Subquery()->node);
		}
	});
}

vector<TableRef *> SqlUtils::JoinInputs(TableRef &ref) {
	vector<TableRef *> inputs;
	std::function<void(TableRef &)> collect = [&](TableRef &table) {
		if (table.type == TableReferenceType::JOIN) {
			auto &join = table.Cast<JoinRef>();
			collect(*join.left);
			collect(*join.right);
		} else {
			inputs.push_back(&table);
		}
	};
	collect(ref);
	return inputs;
}

string SqlUtils::RelationAlias(TableRef &ref) {
	return ref.alias.empty() && ref.type == TableReferenceType::BASE_TABLE
	           ? ref.Cast<BaseTableRef>().Table().GetIdentifierName()
	           : ref.alias.GetIdentifierName();
}

void SqlUtils::VisitFrom(unique_ptr<TableRef> &ref, const std::function<void(unique_ptr<TableRef> &)> &table,
                         const std::function<void(ParsedExpression &)> &expression,
                         const std::function<void(QueryNode &)> &query) {
	if (!ref) {
		return;
	}
	switch (ref->type) {
	case TableReferenceType::JOIN: {
		auto &join = ref->Cast<JoinRef>();
		VisitFrom(join.left, table, expression, query);
		VisitFrom(join.right, table, expression, query);
		if (join.condition) {
			expression(*join.condition);
		}
		break;
	}
	case TableReferenceType::PIVOT: {
		auto &pivot = ref->Cast<PivotRef>();
		VisitFrom(pivot.source, table, expression, query);
		for (auto &aggregate : pivot.aggregates) {
			expression(*aggregate);
		}
		break;
	}
	case TableReferenceType::SUBQUERY:
	case TableReferenceType::TABLE_FUNCTION: {
		auto &subquery = ref->type == TableReferenceType::SUBQUERY ? ref->Cast<SubqueryRef>().subquery
		                                                           : ref->Cast<TableFunctionRef>().subquery;
		if (ref->type == TableReferenceType::TABLE_FUNCTION && ref->Cast<TableFunctionRef>().function) {
			expression(*ref->Cast<TableFunctionRef>().function);
		}
		if (subquery && subquery->node) {
			query(*subquery->node);
		}
		break;
	}
	case TableReferenceType::EXPRESSION_LIST:
		ParsedExpressionIterator::EnumerateTableRefChildren(*ref, [&](unique_ptr<ParsedExpression> &expr) {
			if (expr) {
				expression(*expr);
			}
		});
		break;
	default:
		break;
	}
	// The callback may replace the reference. Never descend into its replacement.
	table(ref);
}

static void SourceVisitQueryNode(QueryNode &node, const SourceRefVisitor &visitor) {
	if (visitor.node_callback) {
		(*visitor.node_callback)(node);
	}
	// Each CTE body sees preceding siblings, but not its own name.
	auto scoped = visitor;
	for (auto &cte : node.cte_map.map) {
		if (cte.second->query_node) {
			SourceVisitQueryNode(*cte.second->query_node, scoped);
		}
		scoped.cte_names.insert(cte.first.GetIdentifierName());
	}
	auto visit_expression = [&](ParsedExpression &expr) {
		SourceVisitExpression(expr, scoped);
	};
	auto visit_query = [&](QueryNode &child) {
		SourceVisitQueryNode(child, scoped);
	};
	switch (node.type) {
	case QueryNodeType::SELECT_NODE: {
		auto visit_table = [&](unique_ptr<TableRef> &ref) {
			if (ref->type == TableReferenceType::TABLE_FUNCTION && visitor.has_table_function) {
				*visitor.has_table_function = true;
			}
			if (visitor.callback && ref->type == TableReferenceType::BASE_TABLE) {
				const auto &name = ref->Cast<BaseTableRef>().GetQualifiedName();
				if (!name.Catalog().empty() || !name.Schema().empty() ||
				    !scoped.cte_names.count(name.Name().GetIdentifierName())) {
					visitor.callback(ref);
				}
			}
		};
		SqlUtils::VisitFrom(node.Cast<SelectNode>().from_table, visit_table, visit_expression, visit_query);
		break;
	}
	case QueryNodeType::SET_OPERATION_NODE:
		for (auto &child : node.Cast<SetOperationNode>().children) {
			if (child) {
				visit_query(*child);
			}
		}
		break;
	case QueryNodeType::RECURSIVE_CTE_NODE: {
		auto &cte = node.Cast<RecursiveCTENode>();
		auto recursive_scope = scoped;
		recursive_scope.cte_names.insert(cte.ctename.GetIdentifierName());
		for (auto *child : {cte.left.get(), cte.right.get()}) {
			if (child) {
				SourceVisitQueryNode(*child, recursive_scope);
			}
		}
		break;
	}
	case QueryNodeType::CTE_NODE: {
		auto &cte = node.Cast<CTENode>();
		if (cte.query) {
			visit_query(*cte.query);
		}
		if (cte.child) {
			auto child_scope = scoped;
			child_scope.cte_names.insert(cte.ctename.GetIdentifierName());
			SourceVisitQueryNode(*cte.child, child_scope);
		}
		break;
	}
	default:
		break;
	}
	SqlUtils::ForEachNodeExpression(node, visit_expression);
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

void SqlUtils::VisitSourceReferences(SQLStatement &statement, const std::function<void(BaseTableRef &)> &callback,
                                     bool *has_table_function) {
	const std::function<void(unique_ptr<TableRef> &)> visit = [&](unique_ptr<TableRef> &ref) {
		callback(ref->Cast<BaseTableRef>());
	};
	SourceVisitStatement(statement, SourceRefVisitor {visit, {}, nullptr, has_table_function});
}

// AND `predicate` over the base table's alias into the WHERE of the SELECT that reads only that table.
static void AddBaseTableFilter(SelectNode &select, const std::function<string(const string &)> &predicate) {
	auto &base = select.from_table->Cast<BaseTableRef>();
	auto alias = base.alias.empty() ? base.Table().GetIdentifierName() : base.alias.GetIdentifierName();
	auto filters = Parser::GetBuiltinParser().ParseExpressionList(predicate(alias));
	D_ASSERT(filters.size() == 1);
	auto condition = std::move(filters.front());
	if (select.where_clause) {
		condition = make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(select.where_clause),
		                                             std::move(condition));
	}
	select.where_clause = std::move(condition);
}

optional<string> SqlUtils::TryAddSingleSourceFilter(const string &sql, const QualifiedName &source,
                                                    const optional<QualifiedName> &public_source,
                                                    const std::function<string(const string &)> &predicate) {
	auto statement = TryParseSelect(sql);
	if (!statement) {
		return {};
	}
	SelectNode *source_select = nullptr;
	idx_t sources = 0, selects = 0, ctes = 0;
	bool linear = true;
	const std::function<void(unique_ptr<TableRef> &)> count_sources = [&](unique_ptr<TableRef> &) {
		sources++;
	};
	const std::function<void(QueryNode &)> inspect = [&](QueryNode &node) {
		if (!linear || node.type != QueryNodeType::SELECT_NODE || !node.modifiers.empty()) {
			linear = false;
			return;
		}
		auto &select = node.Cast<SelectNode>();
		if (!select.from_table || select.from_table->type != TableReferenceType::BASE_TABLE || select.sample ||
		    select.from_table->sample || select.aggregate_handling == AggregateHandling::FORCE_AGGREGATES ||
		    !select.groups.group_expressions.empty() || select.having) {
			linear = false;
			return;
		}
		selects++;
		ctes += node.cte_map.map.size();
		auto &base = select.from_table->Cast<BaseTableRef>();
		const auto &name = base.GetQualifiedName();
		if (base.column_name_alias.empty() && (name == source || (public_source && name == *public_source))) {
			source_select = &select;
		}
	};
	SourceVisitStatement(*statement, SourceRefVisitor {count_sources, {}, &inspect});
	// A subquery in a projection, filter or window adds a SELECT outside the CTE chain.
	if (!linear || sources != 1 || !source_select || selects != ctes + 1) {
		return {};
	}
	AddBaseTableFilter(*source_select, predicate);
	return statement->ToString();
}

string SqlUtils::AddSourceFilters(const string &sql, const vector<SourceFilter> &filters) {
	auto statement = TryParseSelect(sql);
	if (!statement) {
		return sql;
	}
	// The visitor reports references to tables, never to a CTE of the same name.
	unordered_set<TableRef *> tables;
	vector<SelectNode *> selects;
	const std::function<void(unique_ptr<TableRef> &)> collect_table = [&](unique_ptr<TableRef> &ref) {
		tables.insert(ref.get());
	};
	const std::function<void(QueryNode &)> collect_select = [&](QueryNode &node) {
		if (node.type == QueryNodeType::SELECT_NODE) {
			selects.push_back(&node.Cast<SelectNode>());
		}
	};
	SourceVisitStatement(*statement, SourceRefVisitor {collect_table, {}, &collect_select});
	bool filtered = false;
	for (auto *select : selects) {
		if (!select->from_table || !tables.count(select->from_table.get()) || select->sample ||
		    select->from_table->sample) {
			continue;
		}
		auto &base = select->from_table->Cast<BaseTableRef>();
		const auto &name = base.GetQualifiedName();
		for (auto &filter : filters) {
			if (base.column_name_alias.empty() &&
			    (name == filter.source || (filter.public_source && name == *filter.public_source))) {
				AddBaseTableFilter(*select, filter.predicate);
				filtered = true;
				break;
			}
		}
	}
	return filtered ? statement->ToString() : sql;
}

// Whether any SELECT of the query, including CTE bodies, set operations and subqueries, has HAVING.
bool SqlUtils::HasHaving(QueryNode &root) {
	bool found = false;
	const std::function<void(QueryNode &)> check = [&](QueryNode &node) {
		found = found || (node.type == QueryNodeType::SELECT_NODE && node.Cast<SelectNode>().having);
	};
	SourceVisitQueryNode(root, {nullptr, {}, &check});
	return found;
}

bool SqlUtils::HasRowSelectionModifier(QueryNode &node, bool include_distinct_on) {
	return std::any_of(node.modifiers.begin(), node.modifiers.end(), [&](const unique_ptr<ResultModifier> &modifier) {
		return modifier->type == ResultModifierType::LIMIT_MODIFIER ||
		       modifier->type == ResultModifierType::LEGACY_LIMIT_PERCENT_MODIFIER ||
		       (include_distinct_on && modifier->type == ResultModifierType::DISTINCT_MODIFIER &&
		        !modifier->Cast<DistinctModifier>().distinct_on_targets.empty());
	});
}

static bool HasRowSelection(SQLStatement &statement, bool include_windows, bool *has_set_operation = nullptr) {
	bool found = false;
	const std::function<void(QueryNode &)> find_selection = [&](QueryNode &node) {
		if (has_set_operation && node.type == QueryNodeType::SET_OPERATION_NODE) {
			*has_set_operation = true;
		}
		found = found || SqlUtils::HasRowSelectionModifier(node, include_windows);
		if (include_windows && !found) {
			// The stored SQL can represent DISTINCT ON as a row_number filter.
			SqlUtils::ForEachNodeExpression(
			    node, [&](ParsedExpression &expression) { found = found || expression.IsWindow(); });
		}
	};
	SourceRefVisitor visitor {nullptr, {}, &find_selection};
	SourceVisitStatement(statement, visitor);
	return found;
}

static bool HasRowSelection(const string &query_sql, bool include_windows, bool *has_set_operation = nullptr) {
	auto statement = SqlUtils::TryParseSelect(query_sql);
	// Unknown shape: report a limit, which only disables optimizations.
	return !statement || HasRowSelection(*statement, include_windows, has_set_operation);
}

bool SqlUtils::HasRowLimit(SQLStatement &statement) {
	return HasRowSelection(statement, false);
}

bool SqlUtils::HasRowLimit(const string &query_sql, bool *has_set_operation) {
	if (has_set_operation) {
		*has_set_operation = false;
	}
	return HasRowSelection(query_sql, false, has_set_operation);
}

bool SqlUtils::CanRetractOnInsert(const string &query_sql, bool projection) {
	return HasRowSelection(query_sql, projection);
}

static constexpr const char *CAST_EXPRESSION_PREFIX = "openivm_expr:";
static constexpr const char *CAST_COLUMN_PLACEHOLDER = "{openivm_column}";

static bool IsIdentifierChar(char c) {
	return static_cast<unsigned char>(c) >= 128 || std::isalnum(static_cast<unsigned char>(c)) || c == '_' || c == '$';
}

// Trim whitespace without stripping non-ASCII identifier bytes on signed-char builds.
string SqlUtils::TrimSQLFragment(const string &input) {
	return TrimCopy(input);
}

string SqlUtils::IdentifierEqualsSQL(const string &left, const string &right) {
	// SQL lower() folds Unicode, whereas StringUtil::CIEquals and catalog lookup
	// fold only A-Z. Preserve every other code point, including quoted identifiers.
	auto fold = [](const string &expression) {
		// A string literal (Value::ToSQLString) folds here instead of in every evaluation; quotes
		// inside it are doubled, so folding the SQL text folds exactly the literal's value.
		idx_t end = 0;
		string value;
		if (StringUtil::TryParseQuotedString(expression, end, value, '\'') && end == expression.size()) {
			return StringUtil::Lower(expression);
		}
		return "translate(" + expression + ", 'ABCDEFGHIJKLMNOPQRSTUVWXYZ', 'abcdefghijklmnopqrstuvwxyz')";
	};
	// An application collation must not widen physical identifier equality either.
	auto exact = "(" + fold(left) + " COLLATE \"binary\" = " + fold(right) + " COLLATE \"binary\")";
	// translate() rebuilds its character map for every row, which made each metadata lookup cost
	// linear time with a large constant in the number of views (#336). Identifiers that are equal
	// under A-Z folding are also equal under lower(), so a cheap lower() comparison rejects almost
	// every row first. CASE keeps that order (the optimizer may reorder AND), and its ELSE branch
	// returns the same false-or-NULL the exact comparison would.
	auto prefilter = "(lower(" + left + ") COLLATE \"binary\" = lower(" + right + ") COLLATE \"binary\")";
	return "(CASE WHEN " + prefilter + " THEN " + exact + " ELSE " + prefilter + " END)";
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
	return StringUtil::Replace(expression, CAST_COLUMN_PLACEHOLDER, column_expression);
}

string SqlUtils::ColumnPlaceholder() {
	return CAST_COLUMN_PLACEHOLDER;
}

string SqlUtils::BuildColumnExpressionSpec(const string &expression) {
	return CAST_EXPRESSION_PREFIX + expression;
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

static bool ReadIdentifierPart(const string &sql, idx_t &pos, string &part) {
	if (pos >= sql.size()) {
		return false;
	}
	if (sql[pos] == '"' || sql[pos] == '`') {
		return StringUtil::TryParseQuotedString(sql, pos, part, sql[pos]);
	}
	if (!IsIdentStart(sql[pos]) && static_cast<unsigned char>(sql[pos]) < 128) {
		return false;
	}
	auto start = pos;
	while (pos < sql.size() && IsIdentifierChar(sql[pos])) {
		pos++;
	}
	part = sql.substr(start, pos - start);
	return true;
}

// Standalone names allow whitespace around dots and must consume the entire input.
vector<string> SqlUtils::ParseQualifiedIdentifier(const string &name) {
	vector<string> parts;
	idx_t pos = 0;
	do {
		pos = SkipWhitespace(name, pos);
		string part;
		if (!ReadIdentifierPart(name, pos, part)) {
			break;
		}
		parts.push_back(std::move(part));
		pos = SkipWhitespace(name, pos);
		if (pos == name.size()) {
			return parts;
		}
	} while (name[pos++] == '.');
	throw ParserException("Invalid qualified identifier '%s'", name);
}

// Inside SQL, consume only adjacent name parts. For t.* leave the dot for the caller.
static vector<string> ReadIdentifierParts(const string &sql, idx_t start, idx_t &end, idx_t &last_start) {
	vector<string> parts;
	while (start < sql.size()) {
		auto pos = start;
		string part;
		if (!ReadIdentifierPart(sql, pos, part)) {
			break;
		}
		last_start = start;
		end = pos;
		parts.push_back(std::move(part));
		if (pos == sql.size() || sql[pos] != '.') {
			break;
		}
		start = pos + 1;
	}
	return parts;
}

vector<string> SqlUtils::ReadQualifiedIdentifier(const string &sql, idx_t start, idx_t &end) {
	idx_t last_start;
	return ReadIdentifierParts(sql, start, end, last_start);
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

void SqlUtils::ForEachSelectExpression(SelectNode &node,
                                       const std::function<void(unique_ptr<ParsedExpression> &)> &visit) {
	for (auto &expr : node.select_list) {
		visit(expr);
	}
	for (auto &expr : node.groups.group_expressions) {
		visit(expr);
	}
	for (auto *expr : {&node.where_clause, &node.having, &node.qualify}) {
		if (*expr) {
			visit(*expr);
		}
	}
}

void SqlUtils::ForEachNodeExpression(QueryNode &node, const std::function<void(ParsedExpression &)> &callback) {
	auto visit = [&](unique_ptr<ParsedExpression> &expr) {
		if (expr) {
			callback(*expr);
		}
	};
	if (node.type == QueryNodeType::SELECT_NODE) {
		ForEachSelectExpression(node.Cast<SelectNode>(), visit);
	}
	ParsedExpressionIterator::EnumerateQueryNodeModifiers(node, visit);
}

optional_ptr<CatalogEntry> SqlUtils::TryGetEntry(ClientContext &context, CatalogType type, const string &catalog,
                                                 const string &schema, const string &name) {
	return Catalog::GetEntry(
	    context, EntryLookupInfo(type, QualifiedName(Identifier(catalog), Identifier(schema), Identifier(name))),
	    OnEntryNotFound::RETURN_NULL);
}

optional_ptr<TableCatalogEntry> SqlUtils::TryGetTable(ClientContext &context, const string &catalog,
                                                      const string &schema, const string &name) {
	return Catalog::GetEntry<TableCatalogEntry>(
	    context, QualifiedName(Identifier(catalog), Identifier(schema), Identifier(name)),
	    OnEntryNotFound::RETURN_NULL);
}

TableCatalogEntry &SqlUtils::GetTable(ClientContext &context, const string &catalog, const string &schema,
                                      const string &name) {
	return Catalog::GetEntry<TableCatalogEntry>(
	    context, QualifiedName(Identifier(catalog), Identifier(schema), Identifier(name)));
}

ParserOptions SqlUtils::BuiltinParserOptions(ClientContext &context) {
	auto options = ParserOptions::Builtin();
	options.max_expression_depth = Settings::Get<MaxExpressionDepthSetting>(context);
	return options;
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

namespace {

class SQLDialectTokenizer : public Tokenizer {
public:
	explicit SQLDialectTokenizer(SqlDialect dialect) : Tokenizer(DuckDBKeywordHelper::Instance()), dialect(dialect) {
	}

protected:
	bool BackslashEscapesStringLiterals() const override {
		return DialectUsesBackslashStringEscapes(dialect);
	}

private:
	SqlDialect dialect;
};

} // namespace

vector<MatcherToken> SqlUtils::TokenizeSQL(const string &sql, SqlDialect dialect) {
	HighlightTokenizerBehavior behavior(sql);
	SQLDialectTokenizer(dialect).TokenizeInput(behavior);
	behavior.tokens.pop_back(); // End of input.
	return std::move(behavior.tokens);
}

vector<string> SqlUtils::SplitSQLStatements(const string &sql, SqlDialect dialect) {
	vector<string> statements;
	idx_t start = 0;
	for (auto &token : TokenizeSQL(sql, dialect)) {
		if (token.type != TokenType::TERMINATOR) {
			continue;
		}
		auto statement = TrimSQLFragment(sql.substr(start, token.offset - start));
		if (!statement.empty()) {
			statements.push_back(std::move(statement));
		}
		start = token.offset + 1;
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
	auto input = TrimCopy(raw);
	if (!input.empty() && input.front() == '[') {
		// Legacy metadata accepts a truncated list up to its last complete string.
		size_t pos = 1;
		for (MetadataJson::SkipSpace(input, pos, true); pos < input.size() && input[pos] != ']';
		     MetadataJson::SkipSpace(input, pos, true)) {
			if (input[pos] != '"') {
				return {};
			}
			string value;
			if (!MetadataJson::ParseString(input, pos, value)) {
				break;
			}
			columns.push_back(std::move(value));
		}
		return columns;
	}
	for (auto &value : StringUtil::Split(input, ',')) {
		StringUtil::Trim(value);
		if (value.size() >= 2 && value.front() == value.back() && (value.front() == '"' || value.front() == '\'')) {
			value = value.substr(1, value.size() - 2);
		}
		if (!value.empty()) {
			columns.push_back(std::move(value));
		}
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

string SqlUtils::JsonArray(const vector<string> &values) {
	return "[" + StringUtil::Join(values, ",", JsonQuote) + "]";
}

string SqlUtils::DuckLakeTableFunction(const string &function_name, const string &catalog, const string &schema,
                                       const string &table, int64_t last_snapshot_id, int64_t current_snapshot_id) {
	return function_name + "('" + EscapeValue(catalog) + "', '" + EscapeValue(schema) + "', '" + EscapeValue(table) +
	       "', " + to_string(last_snapshot_id) + ", " + to_string(current_snapshot_id) + ")";
}

string SqlUtils::DuckLakeChangesSQL(const string &select_list, const string &catalog, const string &schema,
                                    const string &table, int64_t last_snapshot_id, int64_t current_snapshot_id) {
	// DuckLake's lower bound is inclusive and the watermark has already been consumed.
	if (last_snapshot_id >= 0 && last_snapshot_id == current_snapshot_id) {
		return "SELECT " + select_list + " FROM " + FullName(catalog, schema, table) + " WHERE false";
	}
	auto start_snapshot_id = last_snapshot_id < 0 ? last_snapshot_id : last_snapshot_id + 1;
	auto rows = [&](const char *function_name) {
		return "SELECT " + select_list + " FROM " +
		       DuckLakeTableFunction(function_name, catalog, schema, table, start_snapshot_id, current_snapshot_id);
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

bool SqlUtils::IsDelta(const string &name) {
	return StringUtil::StartsWith(name, openivm::DELTA_PREFIX);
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

string SqlUtils::SanitizeColumnName(const string &raw, const string &fallback, const string &extra) {
	string clean;
	for (char c : raw) {
		if (std::isalnum(static_cast<unsigned char>(c)) || extra.find(c) != string::npos) {
			clean += c;
		} else if (!clean.empty() && clean.back() != '_') {
			clean += '_';
		}
	}
	if (!clean.empty() && clean.back() == '_') {
		clean.pop_back();
	}
	return clean.empty() ? fallback : clean;
}

string SqlUtils::QuoteIdentifier(const string &name, SqlDialect dialect) {
	auto quoted = QuoteIdentifier(name);
	return dialect == SqlDialect::SPARK && quoted != name ? DialectQuoteIdent(name, dialect) : quoted;
}

string SqlUtils::JoinQuotedColumns(const vector<string> &columns, SqlDialect dialect) {
	return StringUtil::Join(columns, ", ", [&](const string &column) { return QuoteIdentifier(column, dialect); });
}

string SqlUtils::JoinQualifiedQuotedColumns(const vector<string> &columns, const string &alias, SqlDialect dialect) {
	return StringUtil::Join(columns, ", ", [&](const string &c) { return alias + "." + QuoteIdentifier(c, dialect); });
}

string SqlUtils::JoinQualifiedAliasedColumns(const vector<string> &columns, const string &alias, SqlDialect dialect) {
	return StringUtil::Join(columns, ", ", [&](const string &c) {
		auto column = QuoteIdentifier(c, dialect);
		return alias + "." + column + " AS " + column;
	});
}

string SqlUtils::BuildAllNullPredicate(const vector<string> &columns) {
	return StringUtil::Join(columns, " AND ", [](const string &c) { return QuoteIdentifier(c) + " IS NULL"; });
}

string SqlUtils::BuildAnyNullPredicate(const vector<string> &columns, const string &prefix, SqlDialect dialect) {
	return StringUtil::Join(columns, " OR ",
	                        [&](const string &c) { return prefix + QuoteIdentifier(c, dialect) + " IS NULL"; });
}

string SqlUtils::BuildRowRepetitionSQL(const string &count, const string &alias, SqlDialect dialect) {
	auto quoted_alias = DialectQuoteIdent(alias, dialect);
	if (dialect == SqlDialect::SPARK) {
		return " LATERAL VIEW explode(" + SparkRepetitionArraySQL(count) + ") " + quoted_alias + " AS `range`";
	}
	return " CROSS JOIN range(CAST(" + count + " AS BIGINT)) " + quoted_alias;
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

string SqlUtils::DeltaSinceWatermarkSQL(const string &last_update, const string &column_prefix) {
	return column_prefix + openivm::TIMESTAMP_COL + " >= '" + EscapeValue(last_update) + "'::TIMESTAMP";
}

string SqlUtils::BuildNullSafeMatch(const vector<string> &columns, const string &lhs_alias, const string &rhs_alias) {
	return BuildNullSafeKeyPredicate(columns, lhs_alias + ".", rhs_alias + ".");
}

string SqlUtils::BuildNullSafeKeyMembership(const string &outer_key, const string &keys_from, const string &inner_key) {
	return "(" + outer_key + " IN (SELECT " + inner_key + " FROM " + keys_from + ") OR (" + outer_key +
	       " IS NULL AND EXISTS (SELECT 1 FROM " + keys_from + " WHERE " + inner_key + " IS NULL)))";
}

string SqlUtils::BuildNullSafeKeyPredicate(const vector<string> &columns, const string &left_prefix,
                                           const string &right_prefix, SqlDialect dialect) {
	return StringUtil::Join(columns, " AND ", [&](const string &c) {
		auto column = QuoteIdentifier(c, dialect);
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
			auto quoted = QuoteIdentifier(column, dialect);
			updates.push_back(quoted + " = d." + quoted);
		}
	}
	auto not_matched = "\nWHEN NOT MATCHED THEN INSERT (" + JoinQuotedColumns(columns, dialect) + ") VALUES (" +
	                   JoinQualifiedQuotedColumns(columns, "d", dialect) + ");\n";
	if (updates.empty() || key_match_only) {
		// Nothing is updated, or the row-id form is unavailable: match on the key directly.
		auto matched = updates.empty() ? "" : "\nWHEN MATCHED THEN UPDATE SET " + StringUtil::Join(updates, ", ");
		return "MERGE INTO " + data_table + " v USING " + source + " d ON " +
		       BuildNullSafeKeyPredicate(keys, "v.", "d.", dialect) + matched + not_matched;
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
                                       const vector<string> &columns, const vector<LogicalType> &column_types,
                                       bool use_insert_columns) {
	if (unique_keys.empty() || temp_table.empty()) {
		// Shared publication defaults its ordinal. The explicit target list preserves
		// the stored column names even when a source rename changes a query alias.
		auto target_columns = use_insert_columns ? " (" + JoinQuotedColumns(columns) + ")" : "";
		return "DELETE FROM " + data_table + ";\nINSERT INTO " + data_table + target_columns + " " + view_query_sql +
		       ";\n";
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
	sql += BuildRecomputedKeySignFixupSQL(data_table, temp_table, unique_keys, columns, column_types);
	sql += "DROP TABLE IF EXISTS " + temp_table + ";\n";
	return sql;
}

string SqlUtils::BuildRecomputedKeySignFixupSQL(const string &data_table, const string &source,
                                                const vector<string> &keys, const vector<string> &columns,
                                                const vector<LogicalType> &column_types) {
	// The upsert never rewrites a matched key, so a floating zero key would keep a sign that
	// the recomputed group no longer has. Replace the whole staged row because derived outputs can
	// also change sign while comparing equal. The indexed key makes this update a delete+insert.
	vector<string> zero_keys;
	vector<string> sign_changes;
	for (idx_t index = 0; index < columns.size() && index < column_types.size(); index++) {
		auto id = column_types[index].id();
		if ((id != LogicalTypeId::FLOAT && id != LogicalTypeId::DOUBLE) ||
		    std::find(keys.begin(), keys.end(), columns[index]) == keys.end()) {
			continue;
		}
		auto key = QuoteIdentifier(columns[index]);
		zero_keys.push_back("v." + key + " = 0");
		sign_changes.push_back(NegativeZeroSQL("v." + key, SqlDialect::DUCKDB) + " <> " +
		                       NegativeZeroSQL("openivm_new." + key, SqlDialect::DUCKDB));
	}
	if (sign_changes.empty()) {
		return "";
	}
	auto assignments = StringUtil::Join(columns, ", ", [](const string &column) {
		auto name = QuoteIdentifier(column);
		return name + " = openivm_new." + name;
	});
	return "UPDATE " + data_table + " AS v SET " + assignments + " FROM " + source + " AS openivm_new WHERE " +
	       BuildNullSafeKeyPredicate(keys, "v.", "openivm_new.") + " AND (" + StringUtil::Join(zero_keys, " OR ") +
	       ") AND (" + StringUtil::Join(sign_changes, " OR ") + ");\n";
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
	idx_t previous = 0;
	for (idx_t i = 0; i < sql.size();) {
		// Skip literals and comments but keep quoted identifiers.
		idx_t end, last_start;
		if (sql[i] != '"' && TryReadSkippableSqlSpan(sql, i, end)) {
			i = end;
			continue;
		}
		if (sql[i] != '"' && !IsIdentStart(sql[i])) {
			i++;
			continue;
		}
		auto parts = ReadIdentifierParts(sql, i, end, last_start);
		if (parts.empty()) {
			i++;
			continue;
		}
		i = end;
		if (!StringUtil::CIEquals(parts.back(), old_name)) {
			continue;
		}
		auto matches = [&](const string &name) {
			return qualifiers.count(StringUtil::Lower(name));
		};
		if (parts.size() == 1 ? allow_unqualified : std::any_of(parts.begin(), parts.end() - 1, matches)) {
			rewritten.append(sql, previous, last_start - previous);
			rewritten += QuoteIdentifier(new_name);
			previous = end;
		}
	}
	if (previous == 0) {
		return false;
	}
	rewritten.append(sql, previous, string::npos);
	sql = std::move(rewritten);
	return true;
}

struct TableReferenceMatch {
	idx_t start;
	idx_t end;
	//! Last name part: the implicit alias of an unaliased reference.
	string name;
};

static bool IsTableReferenceKeyword(const string &identifier) {
	return StringUtil::CIEquals(identifier, "from") || StringUtil::CIEquals(identifier, "join") ||
	       StringUtil::CIEquals(identifier, "update") || StringUtil::CIEquals(identifier, "into");
}

static idx_t ExtendPastTimeTravelClause(const string &sql, idx_t end) {
	idx_t at_pos = SkipWhitespace(sql, end);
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
	auto matches_table = [&](const vector<string> &parts) {
		return parts.size() >= target_parts.size() &&
		       std::equal(target_parts.rbegin(), target_parts.rend(), parts.rbegin(),
		                  [](const string &a, const string &b) { return StringUtil::CIEquals(a, b); });
	};
	bool expect_table = false;
	bool in_single_quote = false;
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
		if (!in_single_quote && (c == '"' || IsIdentStart(c))) {
			idx_t start = i;
			idx_t end;
			auto parts = SqlUtils::ReadQualifiedIdentifier(sql, start, end);
			if (!parts.empty()) {
				// `FROM (SELECT ...` / `FROM (WITH ...`: an unquoted reserved word is never a table name.
				bool reserved_word = parts.size() == 1 && sql[start] != '"' &&
				                     KeywordHelper::KeywordCategoryType(parts[0]) == KeywordCategory::KEYWORD_RESERVED;
				if (expect_table && !reserved_word && matches_table(parts)) {
					matches.push_back(
					    {start, include_time_travel_clause ? ExtendPastTimeTravelClause(sql, end) : end, parts.back()});
					i = matches.back().end;
					expect_table = false;
					continue;
				}
				i = end;
				expect_table = parts.size() == 1 && sql[start] != '"' && IsTableReferenceKeyword(parts[0]);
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
	pos = SkipWhitespace(sql, pos);
	if (pos < sql.size() && sql[pos] == '"') {
		return true;
	}
	idx_t end;
	string word;
	if (!TryReadIdentifierToken(sql, pos, end, word)) {
		return false;
	}
	if (StringUtil::CIEquals(word, "as")) {
		return true;
	}
	auto category = KeywordHelper::KeywordCategoryType(word);
	return category != KeywordCategory::KEYWORD_RESERVED && category != KeywordCategory::KEYWORD_TYPE_FUNC;
}

string SqlUtils::RetargetDataModifications(const string &sql, const string &table_name, const string &replacement,
                                           const string &insert_columns) {
	auto target_parts = ParseQualifiedIdentifier(table_name);
	string result;
	idx_t copied = 0;
	// The two keywords before a name tell a written table (`INSERT INTO t`, `DELETE FROM t`, `UPDATE t`,
	// `MERGE INTO t`) from one that is read.
	string keyword;
	string previous_keyword;
	bool expect_table = false;
	bool in_single_quote = false;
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
		if (!in_single_quote && (c == '"' || IsIdentStart(c))) {
			idx_t start = i;
			idx_t end;
			auto parts = ReadQualifiedIdentifier(sql, start, end);
			if (!parts.empty()) {
				bool written =
				    StringUtil::CIEquals(keyword, "into") || StringUtil::CIEquals(keyword, "update") ||
				    (StringUtil::CIEquals(keyword, "from") && StringUtil::CIEquals(previous_keyword, "delete"));
				if (expect_table && written && parts.size() >= target_parts.size() &&
				    std::equal(target_parts.rbegin(), target_parts.rend(), parts.rbegin(),
				               [](const string &a, const string &b) { return StringUtil::CIEquals(a, b); })) {
					result.append(sql, copied, start - copied);
					result += replacement;
					if (StringUtil::CIEquals(previous_keyword, "insert")) {
						// A positional insert names the columns the replacement shares with the table.
						auto next = SkipWhitespace(sql, end);
						bool has_columns = false;
						if (next < sql.size() && sql[next] == '(') {
							idx_t word_end;
							string word;
							has_columns =
							    !TryReadIdentifierToken(sql, SkipWhitespace(sql, next + 1), word_end, word) ||
							    (!StringUtil::CIEquals(word, "select") && !StringUtil::CIEquals(word, "with") &&
							     !StringUtil::CIEquals(word, "values") && !StringUtil::CIEquals(word, "from"));
						}
						if (!has_columns && !StringUtil::CIStartsWith(sql.substr(next, 3), "by ")) {
							result += " (" + insert_columns + ")";
						}
					} else if (!HasTableAlias(sql, end)) {
						result += " AS " + QuoteIdentifier(parts.back());
					}
					copied = end;
				}
				i = end;
				if (parts.size() == 1 && sql[start] != '"') {
					previous_keyword = std::move(keyword);
					keyword = parts[0];
				} else {
					keyword.clear();
				}
				expect_table = parts.size() == 1 && sql[start] != '"' && IsTableReferenceKeyword(parts[0]);
				continue;
			}
		}
		if (!std::isspace(static_cast<unsigned char>(c)) && c != '(') {
			expect_table = false;
		}
		i++;
	}
	if (copied == 0) {
		return sql;
	}
	return result.append(sql, copied, string::npos);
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

void SqlUtils::RequireNonNullArguments(const vector<Value> &values, const string &pragma_name) {
	for (auto &value : values) {
		if (value.IsNull()) {
			throw InvalidInputException("PRAGMA %s does not accept NULL arguments", pragma_name);
		}
	}
}

int64_t SqlUtils::ParseRefreshInterval(const string &interval_str) {
	std::regex interval_re(R"((\d+)\s*(minute|minutes|min|hour|hours|day|days))", std::regex::icase);
	std::smatch match;
	if (!std::regex_match(interval_str, match, interval_re)) {
		throw ParserException("Invalid REFRESH EVERY interval: '" + interval_str +
		                      "'. Expected format: '<N> <minutes|hours|days>'");
	}
	// The regex admits only minute, hour and day units.
	string unit = StringUtil::Lower(match[2].str());
	const int64_t unit_seconds = StringUtil::StartsWith(unit, "min")    ? 60
	                             : StringUtil::StartsWith(unit, "hour") ? 3600
	                                                                    : 86400;
	// Bound the interval so the daemon and refresh_status can add it to a timestamp. Compare the digit string
	// before converting: the number may not fit an int64.
	auto digits = match[1].str();
	digits.erase(0, MinValue<idx_t>(digits.find_first_not_of('0'), digits.size()));
	const int64_t max_value = MAX_REFRESH_INTERVAL_SECONDS / unit_seconds;
	if (digits.size() > to_string(max_value).size() || (!digits.empty() && std::stoll(digits) > max_value)) {
		throw ParserException("REFRESH EVERY interval is too large: '" + interval_str + "' (maximum " +
		                      to_string(MAX_REFRESH_INTERVAL_SECONDS / 86400) + " days)");
	}
	int64_t value = digits.empty() ? 0 : std::stoll(digits);
	if (value <= 0) {
		throw ParserException("REFRESH EVERY interval must be a positive number (got " + to_string(value) + ")");
	}
	return value * unit_seconds;
}

} // namespace duckdb
