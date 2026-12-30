#include "upsert/refresh_internal.hpp"

#include "core/compiled_sql_archive.hpp"
#include "core/vector_utils.hpp"
#include "core/openivm_constants.hpp"
#include "core/openivm_debug.hpp"
#include "core/parser_plan_helpers.hpp"
#include "core/plan_rewrite.hpp"
#include "core/sql_utils.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/expression/comparison_expression.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/planner/planner.hpp"
#include "rules/column_hider.hpp"

namespace duckdb {

// `SELECT DISTINCT <key_cols>` over the UNION ALL of the per-source changed-key arms.
static string ChangedPartitionKeysSQL(const string &key_cols, const vector<string> &arms) {
	return "SELECT DISTINCT " + key_cols + " FROM (" + StringUtil::Join(arms, " UNION ALL ") +
	       ") openivm_changed_partitions";
}

static string AffectedPartitionsTempTable(const string &view_name) {
	return SqlUtils::QuoteIdentifier(string(openivm::TEMP_TABLE_PREFIX) + "affected_" + view_name);
}

static bool DeltaHasColumn(Connection &con, const RefreshMetadata::SourceLocation &source, const string &column_name) {
	auto col_result = con.Query("SELECT 1 FROM information_schema.columns WHERE table_name = '" +
	                            SqlUtils::EscapeValue(source.delta_table_name) + "' AND table_catalog = '" +
	                            SqlUtils::EscapeValue(source.catalog_name) + "' AND table_schema = '" +
	                            SqlUtils::EscapeValue(source.delta_schema_name) + "' AND lower(column_name) = lower('" +
	                            SqlUtils::EscapeValue(column_name) + "') LIMIT 1");
	return !col_result->HasError() && col_result->RowCount() > 0;
}

static vector<WindowPartitionDeltaSpec> BuildWindowPartitionDeltaSpecs(RefreshMetadata &metadata, Connection &con,
                                                                       const string &view_name,
                                                                       const vector<string> &delta_table_names,
                                                                       const vector<string> &partition_cols) {
	vector<WindowPartitionDeltaSpec> partition_delta_specs;
	for (auto &raw_partition_col : partition_cols) {
		auto parsed = RefreshMetadata::ParseWindowColumn(raw_partition_col);
		for (auto &dt : delta_table_names) {
			if (DeltaHasColumn(con, metadata.GetSourceLocation(view_name, dt), parsed.second)) {
				string delta_table_sql = metadata.ResolveDeltaQualifiedName(view_name, dt);
				partition_delta_specs.push_back({dt, delta_table_sql, parsed.first, parsed.second});
			}
		}
	}
	return partition_delta_specs;
}

// A view's tracked sources, with the catalog and schema their unqualified names fall back to.
struct TrackedSources {
	RefreshMetadata &metadata;
	const string &view_name;
	const vector<string> &delta_table_names;
	string fallback_catalog;
	string fallback_schema;

	AffectedScopedQuery KeyedWindowSourceQuery(const string &view_query_sql, const string &key_collation,
	                                           const vector<RefreshMetadata::WindowPartitionLineageOp> &key_ops,
	                                           bool share_lookups = false) const;

	// The physical base or delta table of a source, or "" when it has none.
	string Resolve(const string &table_name, bool delta_table) const {
		string metadata_key = ResolveDeltaMetadataKey(metadata, view_name, table_name, delta_table_names);
		auto loc = metadata.GetSourceLocation(view_name, metadata_key, fallback_catalog, fallback_schema);
		// A delta may live in an internal schema under a schema-qualified name.
		string resolved_name = delta_table ? loc.delta_table_name : BaseTableNameFromDeltaKey(loc.table_name);
		string resolved_schema = delta_table ? loc.delta_schema_name : loc.schema_name;
		if (resolved_name.empty()) {
			return "";
		}
		if (loc.catalog_name.empty()) {
			return SqlUtils::QuoteIdentifier(resolved_name);
		}
		if (resolved_schema.empty()) {
			resolved_schema = "main";
		}
		return SqlUtils::FullName(loc.catalog_name, resolved_schema, resolved_name);
	}
};

static string BuildLineageColumnExpr(const string &column_name, const string &cast_type, const string &alias = "") {
	string column =
	    alias.empty() ? SqlUtils::QuoteIdentifier(column_name) : alias + "." + SqlUtils::QuoteIdentifier(column_name);
	return SqlUtils::ApplyCastSpec(column, cast_type);
}

static string ApplyWindowKeyCollation(const string &expression, const string &collation) {
	return collation.empty() ? expression : "(" + expression + ") COLLATE " + SqlUtils::QuoteIdentifier(collation);
}

// Keeps the rows of source `alias` whose key column names a partition in the affected-keys table.
static string AffectedSourceKeyFilter(const string &alias, const string &affected_table, const string &source_col,
                                      const string &collation) {
	// A local struct column named like the outer alias can capture alias.column.
	string key_alias = "openivm_window_source_key";
	if (StringUtil::CIEquals(alias, key_alias)) {
		key_alias += "_";
	}
	return SqlUtils::BuildNullSafeKeyMembership(
	    ApplyWindowKeyCollation(SqlUtils::QuoteIdentifier(alias) + "." + SqlUtils::QuoteIdentifier(source_col),
	                            collation),
	    affected_table + " AS openivm_window_source_keys(" + key_alias + ")",
	    ApplyWindowKeyCollation(key_alias, collation));
}

static string ProjectWindowKey(const string &expression, const string &output_col, const string &collation) {
	return ApplyWindowKeyCollation(expression, collation) + " AS " + SqlUtils::QuoteIdentifier(output_col);
}

static string DescribeColumnType(Connection &con, const string &table_sql, const string &column_name) {
	auto result = con.Query("DESCRIBE SELECT " + SqlUtils::QuoteIdentifier(column_name) + " FROM " + table_sql);
	if (result->HasError() || result->RowCount() == 0) {
		return "";
	}
	return StringUtil::Upper(result->Collection().GetValue(1, 0).ToString());
}

static bool LookupCastMetadataIsSafe(Connection &con, const string &delta_table, const string &source_col,
                                     const string &lookup_table, const string &lookup_col, const string &source_cast,
                                     const string &lookup_cast) {
	if (!source_cast.empty() || !lookup_cast.empty()) {
		return true;
	}
	string source_type = DescribeColumnType(con, delta_table, source_col);
	string lookup_type = DescribeColumnType(con, lookup_table, lookup_col);
	return !source_type.empty() && !lookup_type.empty() && StringUtil::CIEquals(source_type, lookup_type);
}

static string BuildStandardChangedValuesSQL(const TrackedSources &sources,
                                            const RefreshMetadata::WindowPartitionLineageOp &op,
                                            const string &key_collation, const string &delta_ts_filter,
                                            const string &data_table) {
	string delta_table = sources.Resolve(op.source, /*delta_table=*/true);
	if (delta_table.empty()) {
		return "";
	}
	if (!data_table.empty() && !op.order_col.empty() && !op.order_out.empty() && op.source_cast.empty()) {
		// A key whose pending rows all sort strictly after its materialized rank-1 row keeps that row.
		string changed_key = BuildLineageColumnExpr(op.source_col, "", "openivm_chg");
		string changed_order = BuildLineageColumnExpr(op.order_col, "", "openivm_chg");
		string current_key = BuildLineageColumnExpr(op.output_col, "", "openivm_cur");
		string current_order = BuildLineageColumnExpr(op.order_out, "", "openivm_cur");
		return "SELECT DISTINCT " + ProjectWindowKey(changed_key, op.output_col, key_collation) + " FROM " +
		       delta_table + " AS openivm_chg WHERE " + (delta_ts_filter.empty() ? "" : delta_ts_filter + " AND ") +
		       "NOT EXISTS (SELECT 1 FROM " + data_table + " AS openivm_cur WHERE " + current_key +
		       " IS NOT DISTINCT FROM " + changed_key + " AND " + changed_order + " < " + current_order + ")";
	}
	string filter = delta_ts_filter.empty() ? "" : " WHERE " + delta_ts_filter;
	return "SELECT DISTINCT " +
	       ProjectWindowKey(BuildLineageColumnExpr(op.source_col, op.source_cast), op.output_col, key_collation) +
	       " FROM " + delta_table + filter;
}

static string BuildStandardLookupChangedKeysSQL(const TrackedSources &sources, Connection &con,
                                                const RefreshMetadata::WindowPartitionLineageOp &op,
                                                const string &key_collation, const string &delta_ts_filter) {
	string delta_table = sources.Resolve(op.source, /*delta_table=*/true);
	string lookup_table = sources.Resolve(op.lookup, /*delta_table=*/false);
	if (delta_table.empty() || lookup_table.empty()) {
		return "";
	}
	if (!LookupCastMetadataIsSafe(con, delta_table, op.source_col, lookup_table, op.lookup_col, op.source_cast,
	                              op.lookup_cast)) {
		OPENIVM_DEBUG_PRINT("[UPSERT] WINDOW_PARTITION lookup cast metadata is incomplete for '%s' — "
		                    "full recompute fallback\n",
		                    sources.view_name.c_str());
		return "";
	}
	string source_expr = BuildLineageColumnExpr(op.source_col, op.source_cast);
	string lookup_expr = BuildLineageColumnExpr(op.lookup_col, op.lookup_cast);
	string lookup_out = BuildLineageColumnExpr(op.lookup_out, op.lookup_out_cast);
	string filter = delta_ts_filter.empty() ? "" : " WHERE " + delta_ts_filter;
	// A session collation can merge source keys that the lookup's explicit
	// collation distinguishes. Let the lookup perform matching before any deduplication.
	string source_keys = "SELECT " +
	                     string(Settings::Get<DefaultCollationSetting>(*con.context).empty() ? "DISTINCT " : "") +
	                     source_expr;
	if (op.null_safe) {
		string null_safe_lookup_expr = BuildLineageColumnExpr(op.lookup_col, op.lookup_cast, "openivm_lookup");
		string null_safe_lookup_out = BuildLineageColumnExpr(op.lookup_out, op.lookup_out_cast, "openivm_lookup");
		return "SELECT DISTINCT " + ProjectWindowKey(null_safe_lookup_out, op.output_col, key_collation) + " FROM " +
		       lookup_table + " AS openivm_lookup JOIN (" + source_keys + " AS openivm_join_key FROM " + delta_table +
		       filter + ") openivm_changed ON " + null_safe_lookup_expr +
		       " IS NOT DISTINCT FROM openivm_changed.openivm_join_key";
	}
	return "SELECT DISTINCT " + ProjectWindowKey(lookup_out, op.output_col, key_collation) + " FROM " + lookup_table +
	       " WHERE " + lookup_expr + " IN (" + source_keys + " FROM " + delta_table + filter + ")";
}

enum class LineageAffectedKeysResult : uint8_t { UNAVAILABLE, AVAILABLE, UNSAFE };

static bool CanUseCoalesceLineage(RefreshMetadata &metadata, const string &view_name,
                                  const vector<string> &delta_tables,
                                  const RefreshMetadata::WindowPartitionLineage &lineage, const string &column,
                                  optional_ptr<const DeltaActivityResult> activity) {
	if (!activity || activity->sources.size() != delta_tables.size() || lineage.coalesce_preserved_source.empty() ||
	    !VectorContains(lineage.coalesce_columns, StringUtil::Lower(column))) {
		return false;
	}
	auto preserved = ResolveDeltaMetadataKey(metadata, view_name, lineage.coalesce_preserved_source, delta_tables);
	bool found_preserved = false;
	for (const auto &source : activity->sources) {
		if (source.delta_table_name == preserved) {
			found_preserved = true;
		} else if (!source.ok || source.has_changes) {
			return false;
		}
	}
	return found_preserved;
}

// The plan below the window is linear (projections, filters, UNION ALL over scans), so evaluating
// the view query with every source occurrence replaced by that source's delta rows (both images)
// yields every partition key whose input rows changed. Any base reference left behind would
// evaluate an arm over current rows only and miss deleted keys, so it falls back instead.
static LineageAffectedKeysResult
BuildLinearAffectedKeysSQL(RefreshMetadata &metadata, ClientContext &context, const string &view_name,
                           const string &view_query_sql, const vector<string> &delta_table_names,
                           const vector<RefreshMetadata::WindowPartitionLineageOp> &key_ops, const string &key_col,
                           const string &delta_ts_filter, const TrackedSources &sources, const string &key_collation,
                           string &affected_keys_sql, AffectedScopedQuery &scoped_query) {
	auto decline = [&view_name](LineageAffectedKeysResult result, const char *reason) {
		OPENIVM_DEBUG_PRINT("[LINEAR WINDOW] affected keys declined for '%s': %s\n", view_name.c_str(), reason);
		return result;
	};
	string scoped = view_query_sql;
	// Sources that scan the key itself: rows of other keys contribute nothing to an affected partition.
	vector<std::pair<string, string>> keyed_sources;
	case_insensitive_map_t<string> replaced_tables;
	unordered_set<string> seen_sources;
	unordered_set<string> covered_sources;
	for (auto &op : key_ops) {
		if (op.kind != WindowLineageKind::LINEAR) {
			return decline(LineageAffectedKeysResult::UNSAFE, "mixed lineage kinds");
		}
		if (!seen_sources.insert(StringUtil::Lower(op.source)).second) {
			continue;
		}
		string delta_table = sources.Resolve(op.source, /*delta_table=*/true);
		string base_table = sources.Resolve(op.source, /*delta_table=*/false);
		if (delta_table.empty() || base_table.empty()) {
			return decline(LineageAffectedKeysResult::UNSAFE, "could not resolve tracked base or delta table");
		}
		string base_ref = SqlUtils::FindTableReference(scoped, base_table);
		if (base_ref.empty()) {
			return decline(LineageAffectedKeysResult::UNSAFE, "could not locate base table reference");
		}
		auto delta_rows = BuildStandardDeltaRowsSQL(delta_table, "", delta_ts_filter);
		scoped = SqlUtils::ReplaceTableReferences(scoped, base_ref, delta_rows);
		if (!op.source_col.empty()) {
			keyed_sources.emplace_back(base_ref, op.source_col);
		}
		auto base_name = QualifiedName::Parse(base_table).Name().GetIdentifierName();
		auto delta_name = QualifiedName::Parse(delta_table).Name().GetIdentifierName();
		if (!replaced_tables.emplace(std::move(base_name), std::move(delta_name)).second) {
			return decline(LineageAffectedKeysResult::UNSAFE, "ambiguous source table names");
		}
		covered_sources.insert(ResolveDeltaMetadataKey(metadata, view_name, op.source, delta_table_names));
	}
	auto count_sources = [&](const string &sql, case_insensitive_map_t<idx_t> &counts) {
		Parser parser(context);
		try {
			parser.ParseQuery(sql);
		} catch (const ParserException &ex) {
			OPENIVM_DEBUG_PRINT("[LINEAR WINDOW] could not parse scope: %s\n", ex.what());
			return false;
		}
		if (parser.statements.size() != 1 || parser.statements.front()->type != StatementType::SELECT_STATEMENT) {
			return false;
		}
		SqlUtils::VisitSourceReferences(*parser.statements.front(),
		                                [&](BaseTableRef &ref) { counts[ref.Table().GetIdentifierName()]++; });
		return true;
	};
	case_insensitive_map_t<idx_t> original_sources;
	case_insensitive_map_t<idx_t> scoped_sources;
	if (!count_sources(view_query_sql, original_sources) || !count_sources(scoped, scoped_sources)) {
		return decline(LineageAffectedKeysResult::UNSAFE, "expected one parseable SELECT per scope");
	}
	for (auto &entry : replaced_tables) {
		if (scoped_sources.count(entry.first)) {
			return decline(LineageAffectedKeysResult::UNSAFE,
			               "a base table reference remains after delta substitution");
		}
		if (original_sources[entry.first] == 0 || original_sources[entry.first] != scoped_sources[entry.second]) {
			return decline(LineageAffectedKeysResult::UNSAFE,
			               "delta substitution did not cover exactly the base references");
		}
	}
	for (auto &dt : delta_table_names) {
		if (!covered_sources.count(dt)) {
			return decline(LineageAffectedKeysResult::UNAVAILABLE, "a tracked source has no lineage coverage");
		}
	}
	if (covered_sources.empty()) {
		return decline(LineageAffectedKeysResult::UNAVAILABLE, "no covered sources");
	}
	affected_keys_sql = ChangedPartitionKeysSQL(SqlUtils::QuoteIdentifier(key_col), {scoped});
	if (!keyed_sources.empty()) {
		scoped_query = [view_query_sql, keyed_sources, key_collation](const string &affected_table) {
			auto filtered = view_query_sql;
			for (auto &source : keyed_sources) {
				filtered = SqlUtils::ReplaceTableReferences(
				    filtered, source.first,
				    "(SELECT * FROM " + source.first + " AS openivm_source WHERE " +
				        AffectedSourceKeyFilter("openivm_source", affected_table, source.second, key_collation) + ")");
			}
			return filtered;
		};
	}
	return LineageAffectedKeysResult::AVAILABLE;
}

// Build one key-selection arm per applicable lineage op and require coverage of every source.
static LineageAffectedKeysResult BuildLineageAffectedKeyArms(
    const string &output_col, const vector<RefreshMetadata::WindowPartitionLineageOp> &lineage_ops,
    const vector<string> &required_sources,
    const std::function<LineageAffectedKeysResult(const RefreshMetadata::WindowPartitionLineageOp &, string &,
                                                  string &)> &build_arm,
    vector<string> &arms) {
	unordered_set<string> covered_sources;
	for (auto &op : lineage_ops) {
		if (!StringUtil::CIEquals(op.output_col, output_col)) {
			continue;
		}
		string arm_sql;
		string source;
		auto result = build_arm(op, arm_sql, source);
		if (result == LineageAffectedKeysResult::UNSAFE) {
			return result;
		}
		if (result == LineageAffectedKeysResult::AVAILABLE) {
			arms.push_back(std::move(arm_sql));
			covered_sources.insert(std::move(source));
		}
	}
	bool covered = std::all_of(required_sources.begin(), required_sources.end(),
	                           [&](const string &source) { return covered_sources.count(source) > 0; });
	return covered && !arms.empty() ? LineageAffectedKeysResult::AVAILABLE : LineageAffectedKeysResult::UNAVAILABLE;
}

static LineageAffectedKeysResult BuildLineageStandardAffectedKeysSQL(
    RefreshMetadata &metadata, Connection &con, const RefreshTarget &target, const string &view_query_sql,
    const vector<string> &delta_table_names, const string &output_col, const string &key_collation,
    const string &delta_ts_filter, const string &data_table, bool require_proof,
    optional_ptr<const DeltaActivityResult> activity, const RefreshMetadata::WindowPartitionLineage &lineage,
    string &affected_keys_sql, AffectedScopedQuery &scoped_query) {
	const auto &view_name = target.view_name;
	if (lineage.ops.empty()) {
		return LineageAffectedKeysResult::UNAVAILABLE;
	}
	bool proven = lineage.IsProven(output_col);
	bool use_coalesce =
	    !proven && CanUseCoalesceLineage(metadata, view_name, delta_table_names, lineage, output_col, activity);
	if ((require_proof || lineage.proven_columns) && !proven && !use_coalesce) {
		return LineageAffectedKeysResult::UNAVAILABLE;
	}
	vector<RefreshMetadata::WindowPartitionLineageOp> key_ops;
	bool has_linear = false;
	for (auto &op : lineage.ops) {
		if (StringUtil::CIEquals(op.output_col, output_col)) {
			has_linear |= op.kind == WindowLineageKind::LINEAR;
			key_ops.push_back(op);
		}
	}
	TrackedSources sources {metadata, view_name, delta_table_names, target.SourceCatalog(), target.SourceSchema()};
	if (has_linear) {
		return BuildLinearAffectedKeysSQL(metadata, *con.context, view_name, view_query_sql, delta_table_names, key_ops,
		                                  output_col, delta_ts_filter, sources, key_collation, affected_keys_sql,
		                                  scoped_query);
	}
	const auto trim_data_table =
	    SqlUtils::GetBoolSetting(*con.context, "openivm_late_append_window_trim", false) ? data_table : "";
	auto build_arm = [&](const RefreshMetadata::WindowPartitionLineageOp &op, string &arm, string &source) {
		if (op.kind == WindowLineageKind::DIRECT) {
			arm = BuildStandardChangedValuesSQL(sources, op, key_collation, delta_ts_filter, trim_data_table);
		} else if (op.kind == WindowLineageKind::LOOKUP) {
			arm = BuildStandardLookupChangedKeysSQL(sources, con, op, key_collation, delta_ts_filter);
		}
		if (arm.empty()) {
			return LineageAffectedKeysResult::UNSAFE;
		}
		arm = "(" + arm + ")";
		source = ResolveDeltaMetadataKey(metadata, view_name, op.source, delta_table_names);
		return LineageAffectedKeysResult::AVAILABLE;
	};
	vector<string> arms;
	auto result = BuildLineageAffectedKeyArms(output_col, lineage.ops, delta_table_names, build_arm, arms);
	if (result != LineageAffectedKeysResult::AVAILABLE) {
		return result;
	}
	auto key_cols = SqlUtils::QuoteIdentifier(output_col);
	if (use_coalesce) {
		// The unchanged nullable inputs supply the alternative keys. A
		// changed preserved row can also move into or out of the NULL partition.
		arms.push_back("(SELECT NULL AS " + key_cols + ")");
	}

	affected_keys_sql = ChangedPartitionKeysSQL(key_cols, arms);
	if (proven && lineage.keyed_sources) {
		scoped_query = sources.KeyedWindowSourceQuery(view_query_sql, key_collation, key_ops);
	} else if (proven && delta_table_names.size() == 1 && key_ops.size() == 1 &&
	           key_ops[0].kind == WindowLineageKind::DIRECT && key_ops[0].source_cast.empty()) {
		// The key proof covers every window, so untouched keys contribute no rows to any affected
		// partition. Filter the one source before running the windows.
		auto source = QualifiedName::Parse(sources.Resolve(key_ops[0].source, /*delta_table=*/false));
		auto public_source =
		    ResolvePublicRefreshSource(metadata, source.Name().GetIdentifierName(),
		                               source.Catalog().GetIdentifierName(), source.Schema().GetIdentifierName());
		auto source_col = key_ops[0].source_col;
		scoped_query = [=](const string &affected_table) {
			auto filtered =
			    SqlUtils::TryAddSingleSourceFilter(view_query_sql, source, public_source, [&](const string &alias) {
				    return AffectedSourceKeyFilter(alias, affected_table, source_col, key_collation);
			    });
			return filtered ? *filtered : view_query_sql;
		};
	}
	return LineageAffectedKeysResult::AVAILABLE;
}

AffectedScopedQuery
TrackedSources::KeyedWindowSourceQuery(const string &view_query_sql, const string &key_collation,
                                       const vector<RefreshMetadata::WindowPartitionLineageOp> &key_ops,
                                       bool share_lookups) const {
	if (std::all_of(key_ops.begin(), key_ops.end(), [](const RefreshMetadata::WindowPartitionLineageOp &op) {
		    return op.source_cast.empty() && !op.source_col.empty() &&
		           (op.kind == WindowLineageKind::DIRECT || op.kind == WindowLineageKind::LINEAR ||
		            (op.kind == WindowLineageKind::LOOKUP && op.null_safe && op.lookup_cast.empty() &&
		             op.lookup_out_cast.empty()));
	    })) {
		// Rows of an affected key read only source rows of that key, and lookup rows of a join value that
		// a current row of that key carries. Every scan of a source keeps the rows any of its scans needs:
		// the others belong to keys or join values that reach no affected key.
		vector<std::pair<SqlUtils::SourceFilter, vector<RefreshMetadata::WindowPartitionLineageOp>>> keyed_sources;
		for (auto op : key_ops) {
			if (op.kind == WindowLineageKind::LOOKUP) {
				op.lookup = Resolve(op.lookup, /*delta_table=*/false);
			}
			auto known = std::find_if(keyed_sources.begin(), keyed_sources.end(), [&](const auto &source) {
				return StringUtil::CIEquals(source.second.front().source, op.source);
			});
			if (known != keyed_sources.end()) {
				known->second.push_back(op);
				continue;
			}
			auto source = QualifiedName::Parse(Resolve(op.source, /*delta_table=*/false));
			auto public_source =
			    ResolvePublicRefreshSource(metadata, source.Name().GetIdentifierName(),
			                               source.Catalog().GetIdentifierName(), source.Schema().GetIdentifierName());
			keyed_sources.emplace_back(SqlUtils::SourceFilter {std::move(source), std::move(public_source), nullptr},
			                           vector<RefreshMetadata::WindowPartitionLineageOp> {op});
		}
		// In the peer UNION every arm needs the same owner-to-peer sets.
		// Build each repeated lookup once, retaining the null-safe membership
		// tests and the original bag of rows in each arm.
		const string peer_prefix = "openivm_peer_values_";
		auto lower = StringUtil::Lower(view_query_sql);
		share_lookups = share_lookups && lower.find(peer_prefix) == string::npos;
		const bool share_owner =
		    share_lookups && StringUtil::Contains(lower, "union all") && !StringUtil::Contains(lower, "rowid");
		const bool share_peers =
		    share_lookups && keyed_sources.size() > 1 &&
		    std::all_of(keyed_sources.begin(), keyed_sources.end(), [](const auto &source) {
			    return std::any_of(source.second.begin(), source.second.end(),
			                       [](const auto &op) { return op.kind == WindowLineageKind::DIRECT; }) &&
			           std::any_of(source.second.begin(), source.second.end(),
			                       [](const auto &op) { return op.kind == WindowLineageKind::LOOKUP; });
		    });
		return [=](const string &affected_table) {
			vector<SqlUtils::SourceFilter> filters;
			vector<string> peers;
			unordered_map<string, string> names;
			for (auto &source : keyed_sources) {
				filters.push_back(source.first);
				auto ops = source.second;
				filters.back().predicate = [=, &names, &peers](const string &alias) {
					vector<string> needed;
					for (auto &op : ops) {
						if (op.kind != WindowLineageKind::LOOKUP) {
							needed.push_back(
							    AffectedSourceKeyFilter(alias, affected_table, op.source_col, key_collation));
							continue;
						}
						auto join_values =
						    "(SELECT " + SqlUtils::QuoteIdentifier(op.lookup_col) + " FROM " + op.lookup +
						    " AS openivm_lookup WHERE " +
						    AffectedSourceKeyFilter("openivm_lookup", affected_table, op.lookup_out, key_collation) +
						    ")";
						if (share_peers) {
							auto entry = names.emplace(join_values, peer_prefix + to_string(peers.size()));
							if (entry.second) {
								peers.push_back(entry.first->second + " AS MATERIALIZED " + join_values);
							}
							join_values = entry.first->second;
						}
						needed.push_back(AffectedSourceKeyFilter(alias, join_values, op.source_col, ""));
					}
					return "(" + StringUtil::Join(needed, " OR ") + ")";
				};
			}
			auto filtered = SqlUtils::AddSourceFilters(view_query_sql, filters);
			if (share_owner) {
				// In the point-in-time UNION a single owner supplies keys to
				// several lookups. Scope it once, before both arms are ranked.
				// Keep the event scans independent so each arm can prune by date.
				auto statement = SqlUtils::TryParseSelect(filtered);
				for (auto &source : keyed_sources) {
					const auto &ops = source.second;
					if (!statement || ops.size() != 1 || ops[0].kind != WindowLineageKind::DIRECT ||
					    std::count_if(key_ops.begin(), key_ops.end(), [&](const auto &op) {
						    return op.kind == WindowLineageKind::LOOKUP && op.lookup == ops[0].source &&
						           op.lookup_out == ops[0].source_col;
					    }) < 2) {
						continue;
					}
					const auto &owner = source.first.source;
					vector<BaseTableRef *> refs;
					SqlUtils::VisitSourceReferences(*statement, [&](BaseTableRef &ref) {
						if (ref.GetQualifiedName() == owner && !ref.alias.empty() && !ref.at_clause && !ref.sample &&
						    ref.column_name_alias.empty()) {
							refs.push_back(&ref);
						}
					});
					if (refs.size() < 2) {
						continue;
					}
					auto name = peer_prefix + to_string(peers.size());
					auto predicate =
					    AffectedSourceKeyFilter("openivm_owner", affected_table, ops[0].source_col, key_collation);
					peers.push_back(name + " AS MATERIALIZED (SELECT * FROM " + owner.ToString() +
					                " AS openivm_owner WHERE " + predicate + ")");
					for (auto ref : refs) {
						ref->SetQualifiedName(Identifier(name));
					}
					filtered = statement->ToString();
				}
			}
			return peers.empty() ? filtered
			                     : "WITH " + StringUtil::Join(peers, ", ") + " SELECT * FROM (" + filtered +
			                           ") openivm_peer_rows";
		};
	}
	return nullptr;
}

static string BuildDuckLakeLookupChangedKeysSQL(const DuckLakeSourceSpec &source_spec,
                                                const DuckLakeSourceSpec &lookup_spec,
                                                const RefreshMetadata::WindowPartitionLineageOp &op,
                                                const string &output_name, bool current_only) {
	string changed = BuildDuckLakeChangedValuesSQL(source_spec, op.source_col, op.source_cast, "openivm_join_key");
	string lookup_table =
	    SqlUtils::FullName(lookup_spec.loc.catalog_name, lookup_spec.loc.schema_name, lookup_spec.loc.table_name);
	string lookup_col = BuildLineageColumnExpr(op.lookup_col, op.lookup_cast, "l");
	string lookup_out = BuildLineageColumnExpr(op.lookup_out, op.lookup_out_cast, "l");
	string output_col = SqlUtils::QuoteIdentifier(output_name);
	string join_operator = op.null_safe ? " IS NOT DISTINCT FROM " : " = ";
	auto lookup_at = [&](int64_t snapshot) {
		// Only the set of owner keys is consumed. A repeated peer (including NULL)
		// must not multiply every owner by every changed row in its partition.
		return "SELECT " + lookup_out + " AS " + output_col + " FROM " + lookup_table + " AS l AT (VERSION => " +
		       to_string(snapshot) + ") SEMI JOIN " + changed + " c ON " + lookup_col + join_operator +
		       "c.openivm_join_key";
	};
	if (current_only) {
		return lookup_at(lookup_spec.current_snap);
	}
	return "(" + lookup_at(lookup_spec.current_snap) + " UNION ALL " + lookup_at(lookup_spec.old_snap) + ")";
}

static WindowLineageKind WindowTopKScope(const RefreshMetadata::WindowPartitionLineage &lineage) {
	for (auto &op : lineage.ops) {
		if (op.kind == WindowLineageKind::DELTA || op.kind == WindowLineageKind::ALL_PARTITIONS) {
			return op.kind;
		}
	}
	return WindowLineageKind::DIRECT;
}

static bool HasLegacyWindowTopK(Connection &con, const string &query) {
	auto lower = StringUtil::Lower(query);
	if (!StringUtil::Contains(lower, "limit") && !StringUtil::Contains(lower, "fetch") &&
	    !StringUtil::Contains(lower, "offset")) {
		return false;
	}
	auto statement = SqlUtils::TryParseSelect(query);
	if (!statement) {
		return false;
	}
	bool has_top_k = false;
	con.context->RunFunctionInTransaction([&] {
		Planner planner(*con.context);
		planner.CreatePlan(std::move(statement));
		InlineMaterializedCteRefs(*con.context, *planner.binder, planner.plan);
		has_top_k = WindowNeedsTopKScope(*planner.plan);
	});
	return has_top_k;
}

static bool AddWindowRowKeyColumns(const vector<string> &specs, const vector<string> &visible_columns,
                                   vector<string> &row_keys) {
	for (auto &spec : specs) {
		auto output_column = RefreshMetadata::ParseWindowColumn(spec).first;
		auto visible = std::find_if(visible_columns.begin(), visible_columns.end(),
		                            [&](const string &column) { return StringUtil::CIEquals(column, output_column); });
		if (visible == visible_columns.end()) {
			return false;
		}
		AddUniqueCI(row_keys, *visible);
	}
	return true;
}

struct WindowOutput {
	const vector<string> &column_names;
	const vector<LogicalType> &column_types;
	SqlDialect dialect;
	string default_collation;
	// The view's own delta table when this refresh must emit its signed row changes, else empty.
	string cascade_delta;
	DuckLakeRefreshHints *lake_hints;
	bool multiple_sources;

	string KeyCollation(const string &column) const {
		D_ASSERT(column_names.size() == column_types.size());
		if (dialect != SqlDialect::DUCKDB) {
			return "";
		}
		for (idx_t i = 0; i < column_names.size(); i++) {
			if (column_types[i].id() == LogicalTypeId::VARCHAR && StringUtil::CIEquals(column, column_names[i])) {
				// Deduplication in every source arm must use the destination key's collation.
				const auto &collation = StringType::GetCollation(column_types[i]);
				return collation.empty() ? (default_collation.empty() ? "binary" : default_collation) : collation;
			}
		}
		return "";
	}

	void TrackReplacementKeys(const string &stage, const string &column) const {
		if (lake_hints && KeyCollation(column) == "binary") {
			lake_hints->paired_key = column;
			lake_hints->pair_stage = "CREATE OR REPLACE TEMP TABLE " + stage + " AS";
		}
	}

	string PartitionKey(const string &column, const string &prefix = "") const {
		return ApplyWindowKeyCollation(prefix + SqlUtils::QuoteIdentifier(column), KeyCollation(column));
	}

	// Rows under `prefix` whose partition keys name a row of the affected-partitions table.
	string AffectedFilter(const vector<string> &keys, const string &affected_table, const string &prefix) const {
		auto affected = affected_table + " openivm_aff";
		if (keys.size() == 1) {
			return SqlUtils::BuildNullSafeKeyMembership(PartitionKey(keys[0], prefix), affected,
			                                            PartitionKey(keys[0], "openivm_aff."));
		}
		return "EXISTS (SELECT 1 FROM " + affected + " WHERE " + MatchPartitionKeys(keys, "openivm_aff.", prefix) + ")";
	}

	string MatchPartitionKeys(const vector<string> &keys, const string &left_prefix, const string &right_prefix) const {
		return StringUtil::Join(keys, keys.size(), " AND ", [&](const string &key) {
			return PartitionKey(key, left_prefix) + " IS NOT DISTINCT FROM " + PartitionKey(key, right_prefix);
		});
	}

	bool IsCollated(idx_t index) const {
		return dialect == SqlDialect::DUCKDB && column_types[index].id() == LogicalTypeId::VARCHAR &&
		       SqlUtils::ContainsCollatedString(column_types[index], default_collation);
	}

	// A column as compared in a row diff: collated strings compare their bytes.
	string ComparedColumn(const string &prefix, const string &column) const {
		auto value = prefix + SqlUtils::QuoteIdentifier(column);
		for (idx_t i = 0; i < column_names.size(); i++) {
			if (StringUtil::CIEquals(column_names[i], column) && IsCollated(i)) {
				return "(" + value + ") COLLATE \"binary\"";
			}
		}
		return value;
	}

	// skip_collated leaves out collated strings that ComparedColumn already compares by their bytes.
	vector<string> Identities(const string &prefix = "", bool skip_collated = false) const {
		D_ASSERT(column_names.size() == column_types.size());
		vector<string> identities;
		for (idx_t i = 0; i < column_names.size(); i++) {
			if (IncrementalTableNames::IsInternalColumn(column_names[i]) || (skip_collated && IsCollated(i))) {
				continue;
			}
			auto identity = SqlUtils::ComparisonIdentitySQL(prefix + SqlUtils::QuoteIdentifier(column_names[i]),
			                                                column_types[i], dialect, default_collation);
			if (!identity.empty()) {
				identities.push_back(std::move(identity));
			}
		}
		return identities;
	}

	// SQL equality alone loses changes such as a different sign of zero.
	string DistinctRows(const vector<string> &visible_columns) const {
		auto compared_columns = [&](const string &prefix) {
			return StringUtil::Join(visible_columns, visible_columns.size(), ", ",
			                        [&](const string &column) { return ComparedColumn(prefix, column); });
		};
		string distinct_rows =
		    "(" + compared_columns("openivm_old.") + ") IS DISTINCT FROM (" + compared_columns("openivm_new.") + ")";
		auto old_identities = Identities("openivm_old.", true);
		auto new_identities = Identities("openivm_new.", true);
		for (idx_t i = 0; i < old_identities.size(); i++) {
			distinct_rows += " OR ((" + old_identities[i] + ") IS DISTINCT FROM (" + new_identities[i] + "))";
		}
		return distinct_rows;
	}
};

static string BuildAffectedPartitionRefreshSQL(const string &view_name, const string &data_table,
                                               const string &view_query_sql, const string &affected_keys_sql,
                                               const vector<string> &partition_cols, const WindowOutput &output,
                                               RefreshPublicationScope *publication_scope) {
	auto affected_temp_table = AffectedPartitionsTempTable(view_name);
	auto output_columns = PartitionOutputColumns(partition_cols);
	string target_match = output.MatchPartitionKeys(output_columns, "openivm_aff.", "openivm_target.");
	string recompute_match = output.MatchPartitionKeys(output_columns, "openivm_aff.", "openivm_recompute.");
	if (publication_scope) {
		publication_scope->columns = output_columns;
	}
	if (!output.cascade_delta.empty()) {
		// Snapshot the affected partitions before and after so their signed difference feeds the view delta.
		OPENIVM_DEBUG_PRINT("[UPSERT] WINDOW_PARTITION emits its affected-partition delta for '%s'\n",
		                    view_name.c_str());
		string sql = "CREATE OR REPLACE TEMP TABLE " + affected_temp_table + " AS\n" + affected_keys_sql + ";\n\n";
		sql += BuildSnapshotDeltaRefreshSQL(
		    data_table, view_query_sql, output.cascade_delta,
		    SqlUtils::QuoteIdentifier(string(openivm::TEMP_TABLE_PREFIX) + view_name),
		    SqlUtils::QuoteIdentifier("openivm_new_" + view_name),
		    output.AffectedFilter(output_columns, affected_temp_table, "openivm_target."), false);
		auto cleanup = "DROP TABLE IF EXISTS " + affected_temp_table + ";\n";
		if (!publication_scope) {
			return sql + cleanup;
		}
		publication_scope->rows = affected_temp_table;
		publication_scope->cleanup_sql = cleanup;
		return sql;
	}
	// Append winners are both the deletion keys and the complete replacement.
	// Every row satisfies the null-safe membership test against its own stage.
	if (output.lake_hints && output_columns.size() == 1 && output.dialect == SqlDialect::DUCKDB &&
	    view_query_sql == "SELECT * FROM temp.main." + affected_temp_table) {
		output.TrackReplacementKeys(affected_temp_table, output_columns.front());
		output.lake_hints->entire_partition = true;
		recompute_match.clear();
	}
	return BuildAffectedKeyRefreshSQL(data_table, view_query_sql, affected_keys_sql, "openivm_target",
	                                  "openivm_recompute", "openivm_aff", target_match, recompute_match,
	                                  affected_temp_table, {}, "", publication_scope);
}

static string BuildDuckLakeWindowRowDiffRefreshSQL(const string &view_name, const string &data_table,
                                                   const string &view_query_sql, const string &affected_keys_sql,
                                                   const vector<string> &partition_cols,
                                                   const vector<string> &order_cols, const WindowOutput &output,
                                                   bool source_filtered, RefreshPublicationScope *publication_scope) {
	vector<string> visible_columns;
	for (auto &column : output.column_names) {
		// A stored column named rowid shadows the physical row identifier.
		if (StringUtil::CIEquals(column, "rowid")) {
			return "";
		}
		if (!IncrementalTableNames::IsInternalColumn(column)) {
			visible_columns.push_back(column);
		}
	}
	vector<string> row_keys;
	if (visible_columns.empty() || !AddWindowRowKeyColumns(partition_cols, visible_columns, row_keys) ||
	    !AddWindowRowKeyColumns(order_cols, visible_columns, row_keys) || row_keys.empty()) {
		return "";
	}

	string affected_table = AffectedPartitionsTempTable(view_name);
	string recompute_table = SqlUtils::QuoteIdentifier("openivm_window_recompute_" + view_name);
	string changed_table = SqlUtils::QuoteIdentifier("openivm_window_changed_" + view_name);
	// Global ranks are unique and can shift outside the input repair scope.
	// Match them directly across the output. Partition-local keys may repeat.
	const bool by_rank = partition_cols.empty() && affected_keys_sql.empty();
	if (!by_rank) {
		output.TrackReplacementKeys(changed_table, row_keys.front());
	}
	auto partition_output_columns = PartitionOutputColumns(partition_cols);
	string row_key_match = output.MatchPartitionKeys(row_keys, "openivm_old.", "openivm_new.");
	string old_columns = SqlUtils::JoinQualifiedQuotedColumns(visible_columns, "openivm_target");
	string new_columns = SqlUtils::JoinQualifiedQuotedColumns(visible_columns, "openivm_recompute");
	string changed_new_columns = SqlUtils::JoinQualifiedQuotedColumns(visible_columns, "openivm_new");
	string insert_columns = SqlUtils::JoinQuotedColumns(visible_columns);
	auto distinct_rows = output.DistinctRows(visible_columns);

	// Retain both row images from the diff already required for maintenance.
	// Publication can then apply the exact signed bag without comparing again.
	string old_publication_columns;
	if (!publication_scope && output.lake_hints && output.multiple_sources && !by_rank && row_keys.size() == 1 &&
	    output.dialect == SqlDialect::DUCKDB && output.default_collation.empty() &&
	    std::all_of(visible_columns.begin(), visible_columns.end(),
	                [&](const auto &col) { return output.KeyCollation(col) == "binary"; })) {
		// In text dimensions a value can change multiplicity without entering
		// or leaving the set. Check the two images while they are still here.
		auto &hints = *output.lake_hints;
		vector<string> checks;
		for (auto &name : visible_columns) {
			if (VectorContains(row_keys, name)) {
				continue;
			}
			auto old_column = "openivm_old_value_" + to_string(checks.size());
			if (ContainsCI(output.column_names, old_column)) {
				break;
			}
			auto column = SqlUtils::QuoteIdentifier(name);
			old_publication_columns += "openivm_old." + column + " AS " + old_column + ", ";
			auto encoded = "system.main.encode(" + column + ")";
			hints.set_check.columns.push_back(encoded);
			checks.push_back("NOT EXISTS (SELECT k FROM (SELECT system.main.encode(" + old_column +
			                 ") k, 0 side_id FROM " + changed_table +
			                 " WHERE openivm_old_rowid IS NOT NULL UNION ALL SELECT " + encoded + ", 1 FROM " +
			                 changed_table +
			                 " WHERE openivm_new_present) d GROUP BY k HAVING min(side_id) = max(side_id) "
			                 "EXCEPT SELECT " +
			                 encoded + " FROM openivm_untouched)");
		}
		if (!checks.empty()) {
			// A value on only one side of the diff also survives if an
			// untouched physical row carries it. One vector can prove
			// presence, never absence. A miss keeps the downstream check.
			hints.set_check.query = "WITH openivm_untouched AS MATERIALIZED (SELECT s.* FROM (SELECT rowid, * FROM " +
			                        data_table + " LIMIT " + to_string(STANDARD_VECTOR_SIZE) + ") s ANTI JOIN " +
			                        changed_table + " d ON s.rowid = d.openivm_old_rowid) SELECT " +
			                        StringUtil::Join(checks, ", ");
		}
	}
	if (publication_scope) {
		vector<string> old_projection;
		vector<string> scope_projection;
		for (idx_t i = 0; i < visible_columns.size(); i++) {
			auto column = SqlUtils::QuoteIdentifier(visible_columns[i]);
			auto old_column = SqlUtils::QuoteIdentifier("openivm_old_value_" + to_string(i));
			old_publication_columns += "openivm_old." + column + " AS " + old_column + ", ";
			old_projection.push_back(old_column + " AS " + column);
			if (VectorContains(row_keys, visible_columns[i])) {
				scope_projection.push_back("COALESCE(" + column + ", " + old_column + ") AS " + column);
			}
		}
		publication_scope->columns = row_keys;
		publication_scope->rows =
		    "(SELECT " + StringUtil::Join(scope_projection, ", ") + " FROM " + changed_table + ")";
		publication_scope->signed_rows = "(SELECT " + StringUtil::Join(old_projection, ", ") + ", -1::INTEGER AS " +
		                                 string(openivm::MULTIPLICITY_COL) + " FROM " + changed_table +
		                                 " WHERE openivm_old_rowid IS NOT NULL UNION ALL SELECT " + insert_columns +
		                                 ", 1::INTEGER AS " + string(openivm::MULTIPLICITY_COL) + " FROM " +
		                                 changed_table + " WHERE openivm_new_present)";
		publication_scope->cleanup_sql = "DROP TABLE IF EXISTS " + changed_table + ";\n";
	}
	auto partition_by = [&](const string &prefix) {
		return StringUtil::Join(row_keys, row_keys.size(), ", ",
		                        [&](const string &key) { return output.PartitionKey(key, prefix); });
	};
	auto match_id = [&](const string &prefix) {
		return by_rank ? "1" : "ROW_NUMBER() OVER (PARTITION BY " + partition_by(prefix) + ")";
	};
	string sql;
	string old_filter;
	if (!by_rank) {
		sql += "CREATE OR REPLACE TEMP TABLE " + affected_table + " AS\n" + affected_keys_sql + ";\n\n";
		old_filter = " WHERE " + output.AffectedFilter(partition_output_columns, affected_table, "openivm_target.");
	}
	sql += "CREATE OR REPLACE TEMP TABLE " + recompute_table + " AS\nSELECT * FROM (" + view_query_sql +
	       ") openivm_recompute";
	if (!by_rank && !source_filtered) {
		sql += "\nWHERE " + output.AffectedFilter(partition_output_columns, affected_table, "openivm_recompute.");
	}
	sql += ";\n\n";
	sql += "CREATE OR REPLACE TEMP TABLE " + changed_table + " AS\nWITH openivm_old AS (\n  SELECT " + old_columns +
	       ", openivm_target.rowid AS openivm_old_rowid,\n    " + match_id("openivm_target.") +
	       " AS openivm_match_id\n  FROM " + data_table + " openivm_target" + old_filter +
	       "\n), openivm_new AS (\n  SELECT " + new_columns + ", TRUE AS openivm_new_present,\n    " +
	       match_id("openivm_recompute.") + " AS openivm_match_id\n  FROM " + recompute_table +
	       " openivm_recompute\n)\nSELECT " + "openivm_old.openivm_old_rowid, openivm_new.openivm_new_present, " +
	       old_publication_columns + changed_new_columns + "\nFROM openivm_old\nFULL OUTER JOIN openivm_new ON " +
	       row_key_match + " AND openivm_old.openivm_match_id = openivm_new.openivm_match_id\nWHERE " +
	       "openivm_old.openivm_old_rowid IS NULL OR openivm_new.openivm_new_present IS NULL OR " + distinct_rows +
	       ";\n\n";
	sql += "DELETE FROM " + data_table + " WHERE rowid IN (SELECT openivm_old_rowid FROM " + changed_table +
	       " WHERE openivm_old_rowid IS NOT NULL);\n\n";
	sql += "INSERT INTO " + data_table + " (" + insert_columns + ")\nSELECT " +
	       SqlUtils::JoinQualifiedQuotedColumns(visible_columns, "openivm_changed") + "\nFROM " + changed_table +
	       " openivm_changed\nWHERE openivm_new_present;\n\n";
	if (!publication_scope) {
		sql += "DROP TABLE IF EXISTS " + changed_table + ";\n";
	}
	sql += "DROP TABLE IF EXISTS " + recompute_table + ";\n";
	if (!by_rank) {
		sql += "DROP TABLE IF EXISTS " + affected_table + ";\n";
	}
	OPENIVM_DEBUG_PRINT("[UPSERT] WINDOW_PARTITION DuckLake compact row diff for %s (%zu row keys)\n",
	                    view_name.c_str(), row_keys.size());
	return sql;
}

// Monthly rollups rank one event per entity and period, then sum integer
// measures. Revisit all contenders for changed entities in both snapshots.
// Subtract their old contributions from the stored groups and add their new
// ones. Reuse the ordinary ranked diff to handle gaps and moved group ids.
static string TryRankedSumRepair(Connection &con, const string &query, const string &data,
                                 const RefreshMetadata::WindowPartitionLineage &lineage, const WindowOutput &output,
                                 const DeltaActivityResult::Source &source,
                                 RefreshPublicationScope *publication_scope) {
	if (!lineage.global_rank) {
		return "";
	}
	auto &inputs = source.ranked_sum_inputs;
	auto &rank = *lineage.global_rank;
	auto &order = rank.group_order;
	auto visible = SqlUtils::WithoutMultiplicity(output.column_names);
	if (inputs.empty() || !source.ok || source.backfill_source_table_id || source.last_snapshot_id < 0 ||
	    lineage.ops.size() != 2 || lineage.ops.back().kind != WindowLineageKind::LOOKUP ||
	    !StringUtil::CIEquals(inputs.front(), lineage.ops.back().source_col) || !rank.try_cast || order.empty() ||
	    visible.size() <= 1 + order.size() || visible[0] != rank.rank_col ||
	    output.column_types.size() < visible.size() || output.column_types[0] != LogicalType::INTEGER ||
	    !std::equal(order.begin(), order.end(), visible.begin() + 1) || !output.default_collation.empty()) {
		return "";
	}
	// The output must expose the complete group key, followed by direct
	// TRY_CASTs of all the sums and the positive entity count.
	auto statement = SqlUtils::TryParseSelect(query);
	if (!statement || statement->node->type != QueryNodeType::SELECT_NODE) {
		return "";
	}
	auto &root = statement->node->Cast<SelectNode>();
	if (root.select_list.size() != visible.size() || !root.from_table ||
	    root.from_table->type != TableReferenceType::BASE_TABLE || !root.modifiers.empty() || root.qualify ||
	    root.sample || root.having || !root.where_clause ||
	    root.where_clause->GetExpressionType() != ExpressionType::COMPARE_GREATERTHAN) {
		return "";
	}
	auto &from = root.from_table->Cast<BaseTableRef>();
	auto it = root.cte_map.map.find(from.Table());
	if (!from.GetQualifiedName().Catalog().empty() || !from.GetQualifiedName().Schema().empty() ||
	    !from.column_name_alias.empty() || from.at_clause || from.sample || it == root.cte_map.map.end() ||
	    !it->second->aliases.empty() || !it->second->query_node ||
	    it->second->query_node->type != QueryNodeType::SELECT_NODE) {
		return "";
	}
	auto &agg = it->second->query_node->Cast<SelectNode>();
	if (!agg.modifiers.empty() || agg.having || agg.qualify || agg.sample ||
	    agg.select_list.size() + 1 != visible.size() || agg.groups.group_expressions.size() != order.size()) {
		return "";
	}
	auto direct = [](const ParsedExpression &e, const string &name) {
		return e.GetExpressionClass() == ExpressionClass::COLUMN_REF &&
		       e.Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName() == name;
	};
	string count;
	vector<string> null_measures, reverse, totals;
	for (idx_t i = 1; i < visible.size(); i++) {
		auto &name = visible[i];
		auto &column = *root.select_list[i];
		auto &input = *agg.select_list[i - 1];
		if (i <= order.size()) {
			if (!direct(column, name) || !direct(input, name) ||
			    (!input.GetAlias().empty() && input.GetAlias().GetIdentifierName() != name)) {
				return "";
			}
			continue;
		}
		if (column.GetExpressionClass() != ExpressionClass::CAST || !column.Cast<CastExpression>().IsTryCast() ||
		    !direct(column.Cast<CastExpression>().Child(), name) || output.column_types[i] != LogicalType::INTEGER ||
		    input.GetExpressionClass() != ExpressionClass::FUNCTION || input.GetAlias().GetIdentifierName() != name) {
			return "";
		}
		auto &fn = input.Cast<FunctionExpression>();
		if (fn.FunctionName().GetIdentifierName() == "count") {
			count = name;
		} else if (fn.FunctionName().GetIdentifierName() != "sum" || fn.Distinct()) {
			return "";
		}
		auto col = SqlUtils::QuoteIdentifier(name);
		null_measures.push_back(col + " IS NULL");
		reverse.push_back("-" + col);
		totals.push_back("TRY_CAST(sum(" + col + ") AS INTEGER) AS " + col);
	}
	auto &filter = root.where_clause->Cast<ComparisonExpression>();
	if (count.empty() || !direct(filter.Left(), count) ||
	    filter.Right().GetExpressionClass() != ExpressionClass::CONSTANT) {
		return "";
	}
	auto zero = filter.Right().Cast<ConstantExpression>().GetLiteral().ToValue();
	if (zero.IsNull() || !zero.type().IsIntegral() || zero != Value::INTEGER(0)) {
		return "";
	}
	// A NULL total can also mean the stored INT cast overflowed. Neither
	// that total nor a group suppressed by a nullable count is invertible.
	auto table = SqlUtils::FullName(source.catalog_name, source.schema_name, source.source_table_name);
	auto feed = [&](const string &name) {
		return SqlUtils::DuckLakeTableFunction(name, source.catalog_name, source.schema_name, source.source_table_name,
		                                       source.last_snapshot_id + 1, source.current_snapshot_id);
	};
	auto removed = feed("ducklake_table_deletions");
	auto now = table + " AT (VERSION => " + to_string(source.current_snapshot_id) + ")";
	vector<string> null_fields;
	for (auto &name : inputs) {
		null_fields.push_back(SqlUtils::QuoteIdentifier(name) + " IS NULL");
	}
	auto missing = " WHERE " + StringUtil::Join(null_fields, " OR ");
	auto guard = con.Query("SELECT 1 FROM " + removed + missing + " UNION ALL SELECT 1 FROM " + now + missing +
	                       " UNION ALL SELECT 1 FROM " + data + " WHERE " + StringUtil::Join(null_measures, " OR ") +
	                       " LIMIT 1");
	if (guard->HasError() || guard->RowCount() != 0) {
		return "";
	}
	// Compute partial sums before their final cast, even for the old groups.
	root.select_list.clear();
	root.select_list.push_back(make_uniq<StarExpression>());
	root.where_clause.reset();
	auto partial = statement->ToString();
	auto entity = SqlUtils::QuoteIdentifier(inputs.front());
	auto id = NewCompilationId(rank.rank_col);
	auto stage = [&](const string &prefix) {
		return SqlUtils::QuoteIdentifier("openivm_rank_" + prefix + "_" + id);
	};
	auto incoming = stage("incoming");
	auto outgoing = stage("outgoing");
	auto affected = stage("entities");
	auto added = feed("ducklake_table_insertions");
	string changed = incoming + " AS MATERIALIZED (SELECT * FROM " + added + "), " + outgoing +
	                 " AS MATERIALIZED (SELECT * FROM " + removed + "), " + affected +
	                 " AS MATERIALIZED (SELECT * FROM " + now + " WHERE " + entity + " IN (SELECT " + entity +
	                 " FROM " + incoming + " UNION ALL SELECT " + entity + " FROM " + outgoing + "))";
	// Reconstruct the prior bag for the affected entities only. Add all
	// retractions first, including those cancelling intervening insertions.
	auto prior = "((SELECT * FROM " + affected + " UNION ALL SELECT * FROM " + outgoing +
	             ") EXCEPT ALL SELECT * FROM " + incoming + ")";
	auto before = SqlUtils::ReplaceTableReferences(partial, table, prior);
	auto after = SqlUtils::ReplaceTableReferences(partial, table, affected);
	if (before == partial || after == partial) {
		return "";
	}
	auto groups = SqlUtils::JoinQuotedColumns(order);
	auto sort = StringUtil::Join(order, order.size(), ", ",
	                             [&](auto &col) { return SqlUtils::QuoteIdentifier(col) + " ASC NULLS FIRST"; });
	auto values = SqlUtils::JoinQuotedColumns(vector<string>(visible.begin() + 1, visible.end()));
	auto current = "WITH " + changed + " SELECT TRY_CAST(row_number() OVER (ORDER BY " + sort + ") AS INTEGER) AS " +
	               SqlUtils::QuoteIdentifier(rank.rank_col) + ", " + groups + ", " + StringUtil::Join(totals, ", ") +
	               " FROM (SELECT " + values + " FROM " + data + " UNION ALL SELECT " + groups + ", " +
	               StringUtil::Join(reverse, ", ") + " FROM (" + before + ") UNION ALL SELECT " + values + " FROM (" +
	               after + ")) adjusted GROUP BY " + groups + " HAVING sum(" + SqlUtils::QuoteIdentifier(count) +
	               ") > 0";
	return BuildDuckLakeWindowRowDiffRefreshSQL(id, data, current, "", {},
	                                            {RefreshMetadata::SerializeWindowColumn(rank.rank_col, rank.rank_col)},
	                                            output, true, publication_scope);
}

// A group contributes at most one row per input row. An INT cast must retain
// the local position even when a wider lookup scope includes other winners.
static bool CanRepairWindowGroups(Connection &con, const DuckLakeSourceSpec &source,
                                  const RefreshMetadata::WindowPartitionLineage &lineage) {
	// Two grouped arms of a self-join can emit at most N * N rows.
	string check = !lineage.global_rank    ? "true"
	               : lineage.keyed_sources ? "TRY_CAST(COUNT(*)::HUGEINT * COUNT(*) AS INTEGER) IS NOT NULL"
	                                       : "TRY_CAST(COUNT(*) AS INTEGER) IS NOT NULL";
	return CanRepairDuckLakeGroups(con, source, lineage.exact_sum_input, check);
}

static bool BuildLineageDuckLakeAffectedKeysSQL(RefreshMetadata &metadata, const RefreshTarget &target,
                                                const vector<string> &delta_table_names, const string &proof_col,
                                                const string &output_col, const string &key_collation,
                                                const RefreshMetadata::WindowPartitionLineage &lineage,
                                                string &affected_keys_sql,
                                                optional_ptr<const DeltaActivityResult> activity = nullptr,
                                                optional_ptr<Connection> group_probe = nullptr) {
	if ((lineage.proven_columns || delta_table_names.size() == 1) && !lineage.IsProven(proof_col)) {
		return false;
	}

	vector<DuckLakeSourceSpec> specs;
	if (!BuildDuckLakeSourceSpecs(metadata, target, delta_table_names, specs)) {
		return false;
	}
	if (((lineage.global_rank && !lineage.global_rank->group_order.empty()) || !lineage.exact_sum_input.empty()) &&
	    (!group_probe || specs.size() != 1 || !CanRepairWindowGroups(*group_probe, specs.front(), lineage))) {
		return false;
	}
	auto witnessed = [&](const DuckLakeSourceSpec &spec) {
		return lineage.keyed_sources ? DuckLakeSourceActivity(activity, spec) : nullptr;
	};
	vector<string> required_sources, feeds;
	for (auto &spec : specs) {
		auto source = DuckLakeSourceActivity(activity, spec);
		if (lineage.keyed_sources && source && (!source->has_changes || source->unchanged_projection)) {
			continue;
		}
		required_sources.push_back(spec.metadata_key);
		// When changed rows also identify affected peers, read both key columns
		// from one change feed. The lookup still uses the original base snapshots.
		vector<string> columns;
		idx_t references = 0;
		for (auto &op : lineage.ops) {
			if (!op.source_col.empty() && StringUtil::CIEquals(op.output_col, proof_col) &&
			    FindDuckLakeSourceSpec(specs, op.source) == &spec) {
				references++;
				if (!VectorContains(columns, op.source_col)) {
					columns.push_back(op.source_col);
				}
			}
		}
		// The lineage arms need the set of changed keys, not the signed rows.
		// A covered key occurs in the insertion feed for every removal. This
		// proof cannot be used for other payload or for append-only refresh.
		bool covered =
		    source && group_probe && source->has_deletes && !source->single_change.empty() && columns.size() == 1 &&
		    LookupDuckLakeProjection(*group_probe->context, source->single_change + ":paired:" + columns.front(), "")
		        .value_or(false);
		spec.key_feed = DuckLakeInsertions(activity, spec, covered);
		if (references > 1) {
			auto keys = SqlUtils::JoinQuotedColumns(columns);
			auto feed = spec.key_feed.empty()
			                ? SqlUtils::DuckLakeChangesSQL(keys, spec.loc.catalog_name, spec.loc.schema_name,
			                                               spec.loc.table_name, spec.old_snap, spec.current_snap)
			                : "SELECT " + keys + " FROM " + spec.key_feed;
			spec.key_feed = "openivm_key_feed_" + to_string(feeds.size());
			feeds.push_back(spec.key_feed + " AS MATERIALIZED (" + feed + ")");
		}
	}
	auto build_arm = [&](const RefreshMetadata::WindowPartitionLineageOp &op, string &arm, string &source) {
		auto *source_spec = FindDuckLakeSourceSpec(specs, op.source);
		if (!source_spec || !VectorContains(required_sources, source_spec->metadata_key)) {
			return LineageAffectedKeysResult::UNAVAILABLE;
		}
		// A linear arm with a source column passes this key through unchanged.
		if (op.kind == WindowLineageKind::DIRECT ||
		    (op.kind == WindowLineageKind::LINEAR && !op.source_col.empty() && op.source_cast.empty())) {
			arm = BuildDuckLakeChangedValuesSQL(*source_spec, op.source_col, op.source_cast, output_col);
		} else if (op.kind == WindowLineageKind::LOOKUP) {
			auto *lookup_spec = FindDuckLakeSourceSpec(specs, op.lookup);
			if (lookup_spec) {
				auto lookup = witnessed(*lookup_spec);
				// With a self-lookup, each old owner survives or its exact key is already
				// in the deletion feed. Only surviving peers need a lookup.
				bool removed_keys_covered =
				    source_spec == lookup_spec && op.lookup_out_cast.empty() &&
				    std::any_of(lineage.ops.begin(), lineage.ops.end(), [&](const auto &direct) {
					    return (direct.kind == WindowLineageKind::DIRECT || direct.kind == WindowLineageKind::LINEAR) &&
					           direct.source_cast.empty() && StringUtil::CIEquals(direct.output_col, proof_col) &&
					           StringUtil::CIEquals(direct.source_col, op.lookup_out) &&
					           StringUtil::CIEquals(direct.source, op.source);
				    });
				arm = BuildDuckLakeLookupChangedKeysSQL(*source_spec, *lookup_spec, op, output_col,
				                                        removed_keys_covered || (lookup && !lookup->has_deletes));
			}
		}
		if (arm.empty()) {
			return LineageAffectedKeysResult::UNAVAILABLE;
		}
		source = source_spec->metadata_key;
		return LineageAffectedKeysResult::AVAILABLE;
	};
	vector<string> arms;
	if (BuildLineageAffectedKeyArms(proof_col, lineage.ops, required_sources, build_arm, arms) !=
	    LineageAffectedKeysResult::AVAILABLE) {
		return false;
	}
	// Collate the output before deduplication so distinct binary keys survive the feed.
	auto key_column = SqlUtils::QuoteIdentifier(output_col);
	affected_keys_sql = ChangedPartitionKeysSQL(
	    key_collation.empty() ? key_column : ProjectWindowKey(key_column, output_col, key_collation), arms);
	if (!feeds.empty()) {
		affected_keys_sql = "(WITH " + StringUtil::Join(feeds, ", ") + " " + affected_keys_sql + ")";
	}
	return true;
}

static bool HasDirectDuckLakeWindowPartitionOps(const RefreshMetadata::WindowPartitionLineage &lineage,
                                                const string &partition_spec) {
	auto partition = RefreshMetadata::ParseWindowColumn(partition_spec);
	bool found = false;
	for (const auto &op : lineage.ops) {
		if (!StringUtil::CIEquals(op.output_col, partition.first)) {
			continue;
		}
		if (!StringUtil::CIEquals(op.source_col, partition.second) || !op.source_cast.empty() ||
		    (op.kind == WindowLineageKind::LOOKUP && (!StringUtil::CIEquals(op.lookup_col, op.lookup_out) ||
		                                              !op.lookup_cast.empty() || !op.lookup_out_cast.empty()))) {
			return false;
		}
		found = true;
	}
	return found;
}

// A derived-key window already proved a linear single-scan CTE chain. A
// literal equality on that scan also restricts both images of a changed
// row. Do not copy expressions that might bind a SELECT alias, a virtual
// column or an implicit cast differently on the change feed.
static string DuckLakeKeyFilter(Connection &con, const string &query, const QualifiedName &source,
                                bool *exact = nullptr) {
	auto statement = SqlUtils::TryParseSelect(query);
	if (!statement || statement->node->cte_map.map.size() != 1) {
		return "";
	}
	auto &scan = statement->node->cte_map.map.begin()->second->query_node->Cast<SelectNode>();
	if (!scan.where_clause || scan.from_table->Cast<BaseTableRef>().at_clause ||
	    !(scan.from_table->Cast<BaseTableRef>().GetQualifiedName() == source)) {
		return "";
	}
	vector<string> filters;
	con.context->RunFunctionInTransaction([&] {
		auto table = SqlUtils::TryGetTable(*con.context, source.Catalog().GetIdentifierName(),
		                                   source.Schema().GetIdentifierName(), source.Name().GetIdentifierName());
		if (!table) {
			return;
		}
		idx_t clauses = 0;
		auto add_filter = [&](ParsedExpression &expr) {
			clauses++;
			if (expr.GetExpressionType() != ExpressionType::COMPARE_EQUAL) {
				return;
			}
			auto &comp = expr.Cast<ComparisonExpression>();
			if (comp.Left().GetExpressionClass() != ExpressionClass::COLUMN_REF ||
			    comp.Right().GetExpressionClass() != ExpressionClass::CONSTANT) {
				return;
			}
			auto &col = comp.Left().Cast<ColumnRefExpression>();
			auto &name = col.GetColumnName();
			if (col.IsQualified() || !table->ColumnExists(name)) {
				return;
			}
			auto type = table->GetColumn(name).GetType();
			auto value = comp.Right().Cast<ConstantExpression>().GetLiteral().ToValue();
			if ((type == LogicalType::VARCHAR || type == LogicalType::BOOLEAN) && type == value.type() &&
			    !SqlUtils::IsCollatedString(type, "")) {
				filters.push_back(expr.ToString());
			}
		};
		if (scan.where_clause->GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
			for (auto &expr : scan.where_clause->Cast<ConjunctionExpression>().GetChildren()) {
				add_filter(*expr);
			}
		} else {
			add_filter(*scan.where_clause);
		}
		if (exact) {
			*exact = !filters.empty() && filters.size() == clauses;
		}
	});
	return filters.empty() ? "" : " WHERE " + StringUtil::Join(filters, " AND ");
}

// For lower(trim(path)), a raw key already equal to its output cannot
// collide with another such key. Once proved over the filtered source,
// only appends since the verified watermark need the same check.
static bool CanonicalWindowPaths(Connection &con, const DuckLakeSourceSpec &source, const string &table,
                                 const string &incoming, const string &filter, const string &key,
                                 const string &normalized, DuckLakeRefreshHints &hints) {
	if (normalized != "TRY(\"system\".main.lower(\"system\".main.\"trim\"(p." + key + ")))") {
		return false;
	}
	auto oid = Catalog::GetCatalog(*con.context, Identifier(source.loc.catalog_name)).GetOid();
	auto prefix = "normalized:" + to_string(oid) + ":" + table + ":" + normalized + filter + ":";
	auto prior = LookupDuckLakeProjection(*con.context, prefix + to_string(source.old_snap), "");
	bool canonical = false;
	if (!prior || *prior) {
		auto rows = prior ? incoming : table;
		// Only plain ASCII with no boundary space qualifies. Non-ASCII
		// input needs the original check, including Unicode trimming.
		auto check =
		    con.Query("SELECT 1 FROM (SELECT " + key + " AS k FROM " + rows + filter +
		              ") paths WHERE system.main.strlen(k) <> system.main.length(k) OR "
		              "system.main.starts_with(k, ' ') OR system.main.ends_with(k, ' ') OR "
		              "system.main.encode(k) IS DISTINCT FROM system.main.encode(system.main.lower(k)) LIMIT 1");
		if (check->HasError()) {
			return false;
		}
		canonical = check->RowCount() == 0;
	}
	hints.normalized_catalog = source.loc.catalog_name;
	hints.normalized_proof = std::move(prefix);
	hints.normalized = canonical;
	return canonical;
}

// For append-only histories ordered by a visible date, a strictly newer batch
// supplies the winning row of every incoming partition. Ties, NULLs and late
// arrivals still go through the ordinary affected-partition program.
static string AppendedWinners(Connection &con, const string &query, const string &table, const string &incoming,
                              const string &stored, const WindowOutput &output, const string &partition,
                              const string &transform, const string &result_key = "",
                              optional_ptr<const DuckLakeSourceSpec> source = nullptr) {
	if (incoming.empty() || !output.cascade_delta.empty() || output.dialect != SqlDialect::DUCKDB ||
	    !output.default_collation.empty() || query.find('*') != string::npos) {
		return "";
	}
	bool exact = false;
	auto filter = DuckLakeKeyFilter(con, query, QualifiedName::Parse(table), &exact);
	if (!exact) {
		return "";
	}
	string order;
	con.context->RunFunctionInTransaction(
	    [&] { order = WindowAppendColumn(*con.context, query, output.column_names, partition, true); });
	auto key = SqlUtils::QuoteIdentifier(partition);
	if (order.empty() || StringUtil::CIEquals(order, key)) {
		return "";
	}
	string sql = "WITH arrivals AS MATERIALIZED (SELECT " + key + ", " + order + " FROM " + incoming + filter +
	             ") SELECT count(*) = 0 OR (count(*) = count(" + order + ") AND min(" + order + ") > (SELECT max(" +
	             order + ") FROM " + stored + " HAVING count(*) = count(" + order + "))";
	if (!transform.empty()) {
		// Different raw partitions can share a normalized key. There was one
		// stored winner per raw partition. Match those winners as a bag against
		// incoming partitions with a prior row (current count > insert count).
		// Only normalize the changed keys, not every row in the history.
		if (output.KeyCollation(result_key) != "binary") {
			return "";
		}
		auto visible = SqlUtils::QuoteIdentifier(result_key);
		auto normalized = [&](const string &alias) {
			return BuildLineageColumnExpr(partition, transform, alias);
		};
		if (!source || !output.lake_hints ||
		    !CanonicalWindowPaths(con, *source, table, incoming, filter, key, normalized("p"), *output.lake_hints)) {
			sql += " AND NOT EXISTS (SELECT v." + visible + " FROM " + stored + " v SEMI JOIN arrivals a ON v." +
			       visible + " IS NOT DISTINCT FROM " + normalized("a") + " EXCEPT ALL SELECT " + normalized("p") +
			       " FROM (SELECT " + key + " FROM " + table + filter + ") p JOIN (SELECT " + key +
			       ", count(*) FROM arrivals GROUP BY 1) i(k,n) ON p." + key + " IS NOT DISTINCT FROM i.k GROUP BY p." +
			       key + " HAVING count(*) > max(i.n))";
		}
	}
	auto proof = con.Query(sql + ") FROM arrivals");
	if (proof->HasError() || proof->RowCount() != 1) {
		return "";
	}
	auto newer = proof->Collection().GetValue(0, 0);
	if (newer.IsNull() || !newer.GetValue<bool>()) {
		return "";
	}
	auto winners = SqlUtils::ReplaceTableReferences(query, table, "(SELECT * FROM " + incoming + ")");
	if (output.lake_hints && winners != query) {
		output.lake_hints->advanced_order = order;
	}
	return winners == query ? "" : winners;
}

// Scopes a refresh by outputs that are functions of the partition columns of one linear source: the
// affected values are those functions over the delta rows, and only source rows that map to an affected
// value of every key are read. Those are whole partitions, including untouched ones that share a value.
static bool BuildDerivedKeyScope(Connection &con, RefreshMetadata &metadata, const RefreshTarget &target,
                                 const string &view_query_sql, const vector<string> &delta_table_names,
                                 const string &data_table,
                                 const vector<RefreshMetadata::WindowPartitionLineageOp> &keys,
                                 const WindowOutput &output, const string &delta_ts_filter,
                                 vector<string> &partition_cols, string &affected_keys_sql,
                                 AffectedScopedQuery &scoped_query, optional_ptr<const DeltaActivityResult> activity) {
	string base_table, delta_table;
	bool inserted = false;
	auto &source_name = keys.front().source;
	vector<DuckLakeSourceSpec> specs;
	if (metadata.IsDuckLakeTable(target.view_name, delta_table_names.front())) {
		if (!BuildDuckLakeSourceSpecs(metadata, target, delta_table_names, specs) ||
		    !FindDuckLakeSourceSpec(specs, source_name)) {
			return false;
		}
		auto &spec = specs.front();
		auto &loc = spec.loc;
		base_table = SqlUtils::FullName(loc.catalog_name, loc.schema_name, loc.table_name);
		delta_table = DuckLakeInsertions(activity, spec);
		inserted = !delta_table.empty();
		if (delta_table.empty()) {
			delta_table = BuildDuckLakeSignedDeltaRelation(loc, spec.old_snap, spec.current_snap);
		}
	} else {
		TrackedSources sources {metadata, target.view_name, delta_table_names, target.SourceCatalog(),
		                        target.SourceSchema()};
		delta_table = sources.Resolve(source_name, /*delta_table=*/true);
		base_table = sources.Resolve(source_name, /*delta_table=*/false);
		if (!delta_table.empty() && !delta_ts_filter.empty()) {
			delta_table += " WHERE " + delta_ts_filter;
		}
	}
	vector<string> changed, key_aliases;
	// Per key: its function over a source alias, and its collation.
	vector<std::pair<std::function<string(const string &)>, string>> functions;
	for (auto &key : keys) {
		if (!ContainsCI(output.column_names, key.output_col) ||
		    !StringUtil::CIEquals(key.source, keys.front().source)) {
			return false;
		}
		auto collation = output.KeyCollation(key.output_col);
		changed.push_back(
		    ProjectWindowKey(BuildLineageColumnExpr(key.source_col, key.source_cast), key.output_col, collation));
		key_aliases.push_back("openivm_derived_key_" + to_string(key_aliases.size()));
		functions.emplace_back(
		    [key](const string &alias) { return BuildLineageColumnExpr(key.source_col, key.source_cast, alias); },
		    collation);
	}
	if (delta_table.empty() || base_table.empty()) {
		return false;
	}
	if (!keys.front().null_fallback_col.empty()) {
		if (keys.size() != 1 || !metadata.IsDuckLakeTable(target.view_name, delta_table_names.front())) {
			return false;
		}
		// Stored rows expose f(x), while candidates compete by COALESCE(x, y). For every null
		// row, include both its visible bucket f(NULL) and the bucket of any rival f(y).
		// Both change images cover lost rivals. Current null rows keep the entire bucket intact.
		auto x = SqlUtils::QuoteIdentifier(keys.front().source_col);
		auto y = SqlUtils::QuoteIdentifier(keys.front().null_fallback_col);
		auto values = "unnest([" + x + ", " + y + "])";
		delta_table = "(SELECT unnest(CASE WHEN " + x + " IS NULL THEN [" + x + ", " + y + "] ELSE [" + x +
		              "] END) AS " + x + " FROM " + delta_table + " UNION ALL SELECT " + values + " FROM " +
		              base_table + " WHERE " + x + " IS NULL) AS openivm_nullable_keys";
	}
	auto source = QualifiedName::Parse(base_table);
	auto public_source =
	    ResolvePublicRefreshSource(metadata, source.Name().GetIdentifierName(), source.Catalog().GetIdentifierName(),
	                               source.Schema().GetIdentifierName());
	auto restrict_source = [=](const string &affected_table) {
		auto affected = affected_table + " AS openivm_derived_keys(" + StringUtil::Join(key_aliases, ", ") + ")";
		return SqlUtils::TryAddSingleSourceFilter(view_query_sql, source, public_source, [&](const string &alias) {
			vector<string> members;
			for (idx_t i = 0; i < functions.size(); i++) {
				members.push_back(SqlUtils::BuildNullSafeKeyMembership(
				    ApplyWindowKeyCollation(functions[i].first(SqlUtils::QuoteIdentifier(alias)), functions[i].second),
				    affected, ApplyWindowKeyCollation(key_aliases[i], functions[i].second)));
			}
			return StringUtil::Join(members, " AND ");
		});
	};
	if (!restrict_source("openivm_derived_probe")) {
		return false;
	}
	for (auto &key : keys) {
		partition_cols.push_back(RefreshMetadata::SerializeWindowColumn(key.output_col, key.output_col));
	}
	affected_keys_sql = "SELECT DISTINCT " + StringUtil::Join(changed, ", ") + " FROM " + delta_table;
	if (keys.front().null_fallback_col.empty() &&
	    metadata.IsDuckLakeTable(target.view_name, delta_table_names.front())) {
		if (inserted && keys.size() == 1) {
			auto &key = keys.front();
			auto winners = AppendedWinners(con, view_query_sql, base_table, delta_table, data_table, output,
			                               key.source_col, key.source_cast, key.output_col, &specs.front());
			if (!winners.empty()) {
				affected_keys_sql = std::move(winners);
				scoped_query = [](const string &name) {
					return "SELECT * FROM " + name;
				};
				return true;
			}
		}
		affected_keys_sql += DuckLakeKeyFilter(con, view_query_sql, source);
	}
	scoped_query = [=](const string &affected_table) {
		return *restrict_source(affected_table);
	};
	return true;
}

struct ReboundWindowPartition {
	RefreshMetadata::WindowPartitionLineage lineage;
	bool requires_result_diff = true;
	// Whether planning the stored query succeeded, so the result can be stored.
	bool recovered = false;
};

static ReboundWindowPartition RebindWindowPartitionLineage(Connection &con, const string &view_query_sql,
                                                           const vector<string> &column_names,
                                                           vector<string> &partitions,
                                                           const RefreshMetadata::WindowPartitionLineage *old_delta) {
	ReboundWindowPartition rebound;
	try {
		con.context->RunFunctionInTransaction([&] {
			Parser parser(SqlUtils::BuiltinParserOptions(*con.context));
			parser.ParseQuery(view_query_sql);
			if (parser.statements.size() != 1) {
				OPENIVM_DEBUG_PRINT("[UPSERT] Legacy window query is not one statement; using the result diff\n");
				return;
			}
			Planner planner(*con.context);
			PlanWithSourceColumns(planner, std::move(parser.statements[0]));
			if (!planner.plan) {
				OPENIVM_DEBUG_PRINT("[UPSERT] Legacy window query has no plan; using the result diff\n");
				return;
			}
			InlineCtesIfPresent(*con.context, *planner.binder, planner.plan);
			auto facts =
			    BuildCreateMVPlanFacts(planner.plan.get(), SqlUtils::SessionDefaultLocation(*con.context).catalog);
			if (old_delta) {
				auto proven = TopKWindowPartitionColumns(*planner.plan, column_names);
				if (proven == PartitionOutputColumns(partitions) &&
				    HasObservableTopKOrder(*con.context, *planner.binder, *planner.plan)) {
					rebound.lineage = *old_delta;
					rebound.lineage.input_delta_proven = true;
					rebound.requires_result_diff = false;
				} else {
					rebound.lineage.ops.emplace_back().kind = WindowLineageKind::ALL_PARTITIONS;
				}
				rebound.recovered = true;
				return;
			}
			BuildWindowPartitionLineageOps(facts, partitions, column_names, rebound.lineage);
			if (!rebound.lineage.proven_columns || rebound.lineage.proven_columns->empty()) {
				BuildLinearWindowPartitionLineageOps(facts, partitions, column_names, rebound.lineage);
			}
			rebound.requires_result_diff =
			    WindowPlanRequiresResultDiff(facts, partitions, column_names, rebound.lineage);
			rebound.recovered = true;
		});
	} catch (const std::exception &error) {
		OPENIVM_DEBUG_PRINT("[UPSERT] Could not prove legacy window key, using the result diff: %s\n", error.what());
	}
	return rebound;
}

// If every visible value except ROW_NUMBER is constant per affected
// partition, inserting n rows just extends the bag of ranks by n. The
// order of old and new rows cannot affect the output in this case.
static string AppendConstantRanks(Connection &con, const string &query, const string &table, const string &incoming,
                                  const string &stored, const WindowOutput &output, const string &partition) {
	if (!output.default_collation.empty() || query.find('*') != string::npos) {
		return "";
	}
	string rank;
	con.context->RunFunctionInTransaction(
	    [&] { rank = WindowAppendColumn(*con.context, query, output.column_names, partition, false); });
	if (rank.empty()) {
		return "";
	}
	auto arrivals = SqlUtils::ReplaceTableReferences(query, table, "(SELECT * FROM " + incoming + ")");
	if (arrivals == query) {
		return "";
	}
	auto key = SqlUtils::QuoteIdentifier(partition);
	auto cte = "WITH arrivals AS MATERIALIZED (" + arrivals + ") ";
	auto current = stored + " s SEMI JOIN arrivals a ON s." + key + " IS NOT DISTINCT FROM a." + key;
	auto proof =
	    con.Query(cte + "SELECT NOT EXISTS (SELECT " + key + " FROM (SELECT * EXCLUDE (" + rank + ") FROM " + current +
	              " UNION SELECT * EXCLUDE (" + rank + ") FROM arrivals) GROUP BY " + key + " HAVING count(*) > 1)");
	if (proof->HasError() || proof->RowCount() != 1 || !proof->Collection().GetValue(0, 0).GetValue<bool>()) {
		return "";
	}
	return "INSERT INTO " + stored + " " + cte + "SELECT a.* REPLACE (a." + rank + " + coalesce(o.n, 0) AS " + rank +
	       ") FROM arrivals a LEFT JOIN (SELECT s." + key + ", count(*) FROM " + current + " GROUP BY 1) o(k,n) ON a." +
	       key + " IS NOT DISTINCT FROM o.k;\n";
}

static string BuildSingleSourceDuckLakeWindowRefresh(Connection &con, RefreshMetadata &metadata,
                                                     const RefreshTarget &target, const string &view_query_sql,
                                                     const vector<string> &partition_cols,
                                                     const vector<string> &order_cols, const string &data_table,
                                                     const string &base_name, const WindowOutput &output,
                                                     bool direct_key, RefreshPublicationScope *publication_scope,
                                                     optional_ptr<const DeltaActivityResult> activity) {
	const auto &view_name = target.view_name;
	int64_t old_snap = metadata.GetLastSnapshotId(view_name, base_name);
	auto loc = ResolveDuckLakeSourceLocation(metadata, target, base_name);
	auto snapshot_id = metadata.GetDuckLakeSourceSnapshot(loc.catalog_name);
	int64_t current_snap = snapshot_id >= 0 ? snapshot_id : old_snap;

	string affected_cols = SqlUtils::JoinQuotedColumns(PartitionOutputColumns(partition_cols));
	string affected_select = StringUtil::Join(partition_cols, partition_cols.size(), ", ", [&](const string &spec) {
		auto parsed = RefreshMetadata::ParseWindowColumn(spec);
		return ProjectWindowKey(SqlUtils::QuoteIdentifier(parsed.second), parsed.first,
		                        output.KeyCollation(parsed.first));
	});
	DuckLakeSourceSpec spec {base_name, loc, old_snap, current_snap};
	auto insertions = DuckLakeInsertions(activity, spec);
	auto parent = DuckLakeSourceActivity(activity, spec);
	// A parent replacement may only change a hidden sort column. The row diff
	// can pair duplicates by partition alone and compare every visible value.
	const bool paired_parent = direct_key && parent && parent->has_deletes && !parent->single_change.empty() &&
	                           output.dialect == SqlDialect::DUCKDB && partition_cols.size() == 1;
	auto changes = insertions.empty() ? SqlUtils::DuckLakeChangesSQL(affected_select, loc.catalog_name, loc.schema_name,
	                                                                 loc.table_name, old_snap, current_snap)
	                                  : "SELECT " + affected_select + " FROM " + insertions;
	string affected_keys = ChangedPartitionKeysSQL(affected_cols, {"(" + changes + ")"});
	// The compact row diff applies changes without a view delta, so cascading uses the partition snapshot.
	optional<string> filtered_query;
	if ((!order_cols.empty() || paired_parent) && output.cascade_delta.empty()) {
		if (direct_key && output.dialect == SqlDialect::DUCKDB && partition_cols.size() == 1) {
			auto key = RefreshMetadata::ParseWindowColumn(partition_cols.front());
			auto source =
			    QualifiedName(Identifier(loc.catalog_name), Identifier(loc.schema_name), Identifier(loc.table_name));
			auto affected = "temp.main." + AffectedPartitionsTempTable(view_name);
			// The key proof covers every window, so untouched keys contribute no
			// rows to any affected partition. Filter before running the windows.
			auto public_source =
			    ResolvePublicRefreshSource(metadata, loc.table_name, loc.catalog_name, loc.schema_name);
			filtered_query =
			    SqlUtils::TryAddSingleSourceFilter(view_query_sql, source, public_source, [&](const string &alias) {
				    return AffectedSourceKeyFilter(alias, affected, key.second, output.KeyCollation(key.first));
			    });
			// A parent's complete replacement contains every current row for every changed key.
			// Use all those keys for deletion even if this child's predicate now rejects them.
			if (paired_parent && output.lake_hints && output.KeyCollation(key.first) == "binary" &&
			    view_query_sql.find('*') == string::npos &&
			    !StringUtil::Contains(StringUtil::Lower(view_query_sql), "rowid") &&
			    LookupDuckLakeProjection(
			        *con.context, parent->single_change + ":partition:" + SqlUtils::QuoteIdentifier(key.second), "")
			        .value_or(false)) {
				auto statement = SqlUtils::TryParseSelect(view_query_sql);
				idx_t references = 0;
				bool direct = false;
				if (statement) {
					SqlUtils::VisitSourceReferences(*statement, [&](BaseTableRef &ref) {
						references++;
						direct = ref.GetQualifiedName() == source && !ref.at_clause && !ref.sample &&
						         ref.column_name_alias.empty();
					});
				}
				auto replaced = DuckLakeInsertions(activity, spec, true);
				if (direct && references == 1 && !replaced.empty()) {
					auto input = SqlUtils::ReplaceTableReferences(view_query_sql, source.ToString(),
					                                              "(SELECT * FROM " + replaced + ")");
					if (input != view_query_sql) {
						filtered_query = std::move(input);
						affected_keys = ChangedPartitionKeysSQL(
						    affected_cols, {"(SELECT " + affected_select + " FROM " + replaced + ")"});
					}
				}
			}
			if (filtered_query && !insertions.empty()) {
				if (!publication_scope && StringUtil::CIEquals(key.first, key.second)) {
					auto append = AppendConstantRanks(
					    con, view_query_sql, SqlUtils::FullName(loc.catalog_name, loc.schema_name, loc.table_name),
					    insertions, data_table, output, key.second);
					if (!append.empty()) {
						return append;
					}
				}
				auto winners = AppendedWinners(con, view_query_sql,
				                               SqlUtils::FullName(loc.catalog_name, loc.schema_name, loc.table_name),
				                               insertions, data_table, output, key.second, "");
				if (!winners.empty()) {
					filtered_query = "SELECT * FROM " + affected;
					// The staged winners supply both the deletion keys and the replacement rows.
					affected_keys = std::move(winners);
				}
			}
			OPENIVM_DEBUG_PRINT("[UPSERT] WINDOW_PARTITION %s source partition filter for '%s'\n",
			                    filtered_query ? "added" : "skipped", view_name.c_str());
		}
		auto diff = [&](const vector<string> &keys) {
			return BuildDuckLakeWindowRowDiffRefreshSQL(
			    view_name, data_table, filtered_query ? *filtered_query : view_query_sql, affected_keys, partition_cols,
			    keys, output, filtered_query.has_value(), publication_scope);
		};
		auto compact_diff = diff(order_cols);
		if (compact_diff.empty() && paired_parent && !order_cols.empty()) {
			compact_diff = diff({});
		}
		if (!compact_diff.empty()) {
			return compact_diff;
		}
	}
	string upsert_query =
	    BuildAffectedPartitionRefreshSQL(view_name, data_table, filtered_query ? *filtered_query : view_query_sql,
	                                     affected_keys, partition_cols, output, publication_scope);
	OPENIVM_DEBUG_PRINT("[UPSERT] Compiling upsert for type: WINDOW_PARTITION (DuckLake change-feed, %zu "
	                    "partition cols, old_snap=%ld, current_snap=%ld)\n",
	                    partition_cols.size(), (long)old_snap, (long)current_snap);
	return upsert_query;
}

static vector<string> ResultDiffScope(const vector<string> &partition_cols, const vector<string> &column_names) {
	vector<string> scope;
	optional<vector<string>> sanitized_names;
	for (const auto &partition : partition_cols) {
		auto output = RefreshMetadata::ParseWindowColumn(partition).first;
		if (ContainsCI(column_names, output)) {
			AddUniqueCI(scope, partition);
			continue;
		}
		// DuckLake may materialize the original SQL while metadata names were
		// prepared for LPTS. Recover the physical column at the same position.
		if (!sanitized_names) {
			sanitized_names = PrepareOutputNames(nullptr, column_names);
		}
		auto match = std::find_if(sanitized_names->begin(), sanitized_names->end(),
		                          [&](const string &name) { return StringUtil::CIEquals(name, output); });
		if (match != sanitized_names->end()) {
			const auto &physical_name = column_names[match - sanitized_names->begin()];
			AddUniqueCI(scope, RefreshMetadata::SerializeWindowColumn(physical_name, physical_name));
		}
	}
	if (scope.empty()) {
		// Full result comparison can group the changed rows by any output key.
		D_ASSERT(!column_names.empty());
		scope.push_back(RefreshMetadata::SerializeWindowColumn(column_names.front(), column_names.front()));
	}
	return scope;
}

static string BuildChangedWindowPartitionsSQL(const string &data_table, const string &view_query_sql,
                                              const vector<string> &partition_cols, const WindowOutput &output) {
	auto keys = PartitionOutputColumns(partition_cols);
	auto key_cols = StringUtil::Join(keys, keys.size(), ", ", [&](const string &key) {
		auto column = SqlUtils::QuoteIdentifier(key);
		auto collation = output.KeyCollation(key);
		return collation.empty() ? column : ProjectWindowKey(column, key, collation);
	});
	string current_rows = view_query_sql;
	string previous_rows = "SELECT * FROM " + data_table + " openivm_old_rows";
	auto identities = output.Identities();
	if (!identities.empty()) {
		auto projection = "SELECT *, " + StringUtil::Join(identities, ", ");
		current_rows = projection + " FROM (" + view_query_sql + ") openivm_current_rows";
		previous_rows = projection + " FROM " + data_table + " openivm_old_rows";
	}
	// Compare the two bags with witnesses for values that SQL equality merges.
	string bags = "WITH openivm_window_current AS (" + current_rows + "), openivm_window_previous AS (" +
	              previous_rows + ") SELECT DISTINCT " + key_cols + " FROM (";
	if (output.dialect == SqlDialect::DUCKDB) {
		// One grouping pass over both bags; EXCEPT ALL in each direction hashes them twice.
		return bags + "SELECT * EXCLUDE (openivm_bag_weight) FROM (SELECT *, 1 AS openivm_bag_weight FROM "
		              "openivm_window_current UNION ALL SELECT *, -1 FROM openivm_window_previous) GROUP BY ALL "
		              "HAVING SUM(openivm_bag_weight) <> 0) openivm_changed_rows";
	}
	return bags + "(SELECT * FROM openivm_window_current EXCEPT ALL SELECT * FROM openivm_window_previous) UNION ALL "
	              "(SELECT * FROM openivm_window_previous EXCEPT ALL SELECT * FROM openivm_window_current)) "
	              "openivm_changed_rows";
}

struct WindowResultDiff {
	string query;
	string affected_keys;
	string setup;
	string cleanup;
};

static WindowResultDiff BuildWindowResultDiff(const string &view_name, const string &data_table,
                                              const string &view_query_sql, const vector<string> &partition_cols,
                                              const WindowOutput &output) {
	WindowResultDiff diff;
	if (output.dialect == SqlDialect::DUCKDB) {
		// Both statements need the same current rows. In particular, a LIMIT can
		// prevent the affected-partition predicate from being pushed into the query.
		auto current_table =
		    SqlUtils::FullName(TEMP_CATALOG, DEFAULT_SCHEMA, "openivm_window_current_" + NewCompilationId(view_name));
		diff.setup = "CREATE TEMP TABLE " + current_table + " AS\n" + view_query_sql + ";\n";
		diff.query = "SELECT * FROM " + current_table;
		diff.cleanup = "DROP TABLE IF EXISTS " + current_table + ";\n";
		OPENIVM_DEBUG_PRINT("[UPSERT] Reusing materialized window results for '%s'\n", view_name.c_str());
	} else {
		diff.query = view_query_sql;
	}
	diff.affected_keys = BuildChangedWindowPartitionsSQL(data_table, diff.query, partition_cols, output);
	return diff;
}

static string BuildResultDiffPartitionRefreshSQL(const string &view_name, const string &data_table,
                                                 const string &view_query_sql, const vector<string> &partition_cols,
                                                 const WindowOutput &output,
                                                 RefreshPublicationScope *publication_scope) {
	auto diff = BuildWindowResultDiff(view_name, data_table, view_query_sql, partition_cols, output);
	return diff.setup +
	       BuildAffectedPartitionRefreshSQL(view_name, data_table, diff.query, diff.affected_keys, partition_cols,
	                                        output, publication_scope) +
	       diff.cleanup;
}

static string BuildDuckLakeWindowRefreshWithLineage(
    Connection &con, RefreshMetadata &metadata, const RefreshTarget &target, const string &view_query_sql,
    const vector<string> &delta_table_names, const vector<string> &partition_cols, const string &proof_col,
    const string &data_table, const RefreshMetadata::WindowPartitionLineage &lineage, const WindowOutput &output,
    RefreshPublicationScope *publication_scope, optional_ptr<const DeltaActivityResult> activity) {
	const auto &view_name = target.view_name;
	string affected_keys;
	D_ASSERT(partition_cols.size() == 1);
	auto output_col = RefreshMetadata::ParseWindowColumn(partition_cols[0]).first;
	if (!lineage.ops.empty() &&
	    BuildLineageDuckLakeAffectedKeysSQL(metadata, target, delta_table_names, proof_col, output_col,
	                                        output.KeyCollation(output_col), lineage, affected_keys, activity,
	                                        activity ? &con : nullptr)) {
		OPENIVM_DEBUG_PRINT("[UPSERT] Compiling upsert for type: WINDOW_PARTITION (DuckLake lineage change-feed, %zu "
		                    "sources)\n",
		                    delta_table_names.size());
		// Conservative lineage can over-include partitions, but must cover every changed source.
		// If lineage is incomplete, the full logical view diff below preserves correctness.
		AffectedScopedQuery scoped;
		if (lineage.IsProven(proof_col) &&
		    (lineage.keyed_sources || lineage.ops.front().kind == WindowLineageKind::LINEAR)) {
			TrackedSources sources {metadata, view_name, delta_table_names, target.SourceCatalog(),
			                        target.SourceSchema()};
			scoped = sources.KeyedWindowSourceQuery(view_query_sql, output.KeyCollation(output_col), lineage.ops,
			                                        output.lake_hints && output.dialect == SqlDialect::DUCKDB);
		}
		auto query = scoped ? scoped("temp.main." + AffectedPartitionsTempTable(view_name)) : view_query_sql;
		// Lookup changes can name many keys without changing any winners.
		// Avoid propagating these replacements to the next join.
		if (scoped && output.cascade_delta.empty() && output.dialect == SqlDialect::DUCKDB) {
			auto diff = BuildDuckLakeWindowRowDiffRefreshSQL(view_name, data_table, query, affected_keys,
			                                                 partition_cols, {}, output, false, publication_scope);
			if (!diff.empty()) {
				return diff;
			}
		}
		return BuildAffectedPartitionRefreshSQL(view_name, data_table, query, affected_keys, partition_cols, output,
		                                        publication_scope);
	}

	OPENIVM_DEBUG_PRINT("[UPSERT] Compiling upsert for type: WINDOW_PARTITION (DuckLake view-diff, %zu "
	                    "partition cols, %zu sources)\n",
	                    partition_cols.size(), delta_table_names.size());
	return BuildResultDiffPartitionRefreshSQL(view_name, data_table, view_query_sql, partition_cols, output,
	                                          publication_scope);
}

// Computes the new result once in a temp table and writes only the rows that differ, or rewrites the table
// when a quarter of it changed. With `skip`, a one-row boolean subquery, nothing is compared or written when
// it holds; `scope_sources` are FROM clauses of rows the caller changes itself in that case, the rows it adds
// and then the rows it removes.
static string BuildChangedRowsRefresh(const string &id, const string &data_table, const string &current_query,
                                      const vector<string> &column_names, const vector<LogicalType> &column_types,
                                      const RowIdentity &identity, RefreshPublicationScope *publication_scope,
                                      const string &skip = "", const vector<string> &scope_sources = {},
                                      bool delta_only = false) {
	auto temp_table = [&](const char *prefix) {
		return SqlUtils::FullName(TEMP_CATALOG, DEFAULT_SCHEMA, prefix + id);
	};
	auto current = temp_table("openivm_window_current_");
	auto net = temp_table("openivm_window_net_");
	auto rewrite = temp_table("openivm_window_rewrite_");
	auto columns = SqlUtils::JoinQuotedColumns(SqlUtils::WithoutMultiplicity(column_names));
	auto compared = skip.empty() ? "" : " WHERE NOT " + skip;
	auto bags = "(SELECT " + columns + ", 1::INTEGER AS " + string(openivm::MULTIPLICITY_COL) + " FROM " + current +
	            compared + " UNION ALL SELECT " + columns + ", -1::INTEGER FROM " + data_table + compared +
	            ") openivm_bags";
	auto create_current = "CREATE TEMP TABLE " + current + " AS\n" + current_query + ";\n";
	if (delta_only) {
		// In the DuckLake key repair even a shift of many positions must preserve untouched rows.
		D_ASSERT(!publication_scope);
		return create_current +
		       CompileProjectionDelta(data_table, bags, column_names, column_types, "", false, nullptr, identity, true,
		                              net) +
		       "DROP TABLE IF EXISTS " + net + ";\nDROP TABLE IF EXISTS " + current + ";\n";
	}
	auto rewriting = "(SELECT openivm_rewrite FROM " + rewrite + ")";
	// Stop collecting differences once there are too many to be worth applying one by one.
	auto limit = "((SELECT COUNT(*) FROM " + current + ") // 4 + 1)";
	auto choose = "CREATE TEMP TABLE " + rewrite + " AS SELECT (SELECT COUNT(*) FROM " + net + ") >= " + limit +
	              " AS openivm_rewrite;\n";
	auto visible = SqlUtils::WithoutMultiplicity(column_names);
	if (publication_scope && !visible.empty() && !IncrementalTableNames::IsInternalColumn(visible.front())) {
		// Publication compares only rows that share a first-column value with a changed row.
		auto key = SqlUtils::QuoteIdentifier(visible.front());
		auto scope = temp_table("openivm_window_scope_");
		choose += "CREATE TEMP TABLE " + scope + " AS SELECT DISTINCT " + key + " FROM (SELECT " + key + " FROM " +
		          net + " WHERE NOT " + rewriting + " UNION ALL SELECT " + key + " FROM " + current + " WHERE " +
		          rewriting + " UNION ALL SELECT " + key + " FROM " + data_table + " WHERE " + rewriting;
		for (auto &source : scope_sources) {
			choose += " UNION ALL SELECT " + key + " FROM " + source;
		}
		choose += ");\n";
		publication_scope->columns = {visible.front()};
		publication_scope->rows = scope;
		publication_scope->cleanup_sql = "DROP TABLE IF EXISTS " + scope + ";\n";
	}
	if (publication_scope && !publication_scope->stored_table.empty()) {
		// The stored rows are still as they were: a rewrite removes all of them and adds every new row.
		D_ASSERT(scope_sources.empty() || scope_sources.size() == 2);
		auto signed_rows = temp_table("openivm_window_signed_");
		auto mul = string(openivm::MULTIPLICITY_COL);
		choose += "CREATE TEMP TABLE " + signed_rows + " AS SELECT " + columns + ", CAST(_net AS INTEGER) AS " + mul +
		          " FROM " + net + " WHERE NOT " + rewriting + " UNION ALL SELECT " + columns + ", 1 FROM " + current +
		          " WHERE " + rewriting + " UNION ALL SELECT " + columns + ", -1 FROM " + data_table + " WHERE " +
		          rewriting;
		for (idx_t i = 0; i < scope_sources.size(); i++) {
			choose += " UNION ALL SELECT " + columns + (i == 0 ? ", 1 FROM " : ", -1 FROM ") + scope_sources[i];
		}
		choose += ";\n";
		publication_scope->signed_rows = signed_rows;
		publication_scope->cleanup_sql += "DROP TABLE IF EXISTS " + signed_rows + ";\n";
	}
	choose += "DELETE FROM " + net + " WHERE " + rewriting + ";\n";
	return create_current +
	       CompileProjectionDelta(data_table, bags, column_names, column_types, "", false, nullptr, identity, true, net,
	                              limit, choose) +
	       "DELETE FROM " + data_table + " WHERE " + rewriting + ";\nINSERT INTO " + data_table + " (" + columns +
	       ") SELECT " + columns + " FROM " + current + " WHERE " + rewriting + ";\nDROP TABLE IF EXISTS " + net +
	       ";\nDROP TABLE IF EXISTS " + rewrite + ";\nDROP TABLE IF EXISTS " + current + ";\n";
}

// Refreshes a view whose rows are numbered by their unique key. `scoped_query` yields the new rows of the
// affected keys with a rank that only holds within that scope. While the affected keys neither appear nor
// disappear, no rank changes: their rows are replaced and keep the stored rank. Otherwise the unaffected
// stored rows and the new rows are numbered again and only the rows that differ are written.
static string BuildGlobalRankRefresh(const string &id, const string &data_table,
                                     const RefreshMetadata::WindowGlobalRank &rank, const string &affected_keys_sql,
                                     const AffectedScopedQuery &scoped_query, const vector<string> &column_names,
                                     const vector<LogicalType> &column_types, const RowIdentity &identity,
                                     RefreshPublicationScope *publication_scope,
                                     const WindowOutput *lake_output = nullptr,
                                     StableRankWrite *stable_write = nullptr) {
	auto visible = SqlUtils::WithoutMultiplicity(column_names);
	string rank_type;
	bool has_key = false;
	bool integral_key = false;
	for (idx_t i = 0; i < visible.size() && i < column_types.size(); i++) {
		if (StringUtil::CIEquals(visible[i], rank.rank_col)) {
			rank_type = column_types[i].ToString();
		}
		if (StringUtil::CIEquals(visible[i], rank.key_col)) {
			has_key = true;
			integral_key = column_types[i].IsIntegral() && !column_types[i].HasAlias();
		}
	}
	if (rank_type.empty() || !has_key) {
		return "";
	}
	auto temp_table = [&](const char *prefix) {
		return SqlUtils::FullName(TEMP_CATALOG, DEFAULT_SCHEMA, prefix + id);
	};
	auto affected = temp_table("openivm_window_affected_");
	auto scoped = temp_table("openivm_window_scoped_");
	auto stable = temp_table("openivm_window_stable_");
	auto replaced = temp_table("openivm_window_replaced_");
	auto columns = SqlUtils::JoinQuotedColumns(visible);
	auto key = SqlUtils::QuoteIdentifier(rank.key_col);
	auto rank_col = SqlUtils::QuoteIdentifier(rank.rank_col);
	auto keyed_by = [&](const string &keys) {
		return SqlUtils::BuildNullSafeKeyMembership(key, keys + " AS openivm_rank_keys(openivm_rank_key)",
		                                            "openivm_rank_key");
	};
	auto is_affected = keyed_by(affected);
	auto is_replaced = keyed_by("(SELECT " + key + " FROM " + replaced + ")");
	auto is_stable = "(SELECT openivm_stable FROM " + stable + ")";
	auto stored_affected = data_table + " WHERE " + is_affected;
	auto keys = affected_keys_sql;
	if (!rank.group_order.empty() && rank.try_cast) {
		// If a previous cast overflowed, the old NULL positions carry no tie order.
		keys += " UNION SELECT " + key + " FROM " + data_table + " WHERE " + rank_col + " IS NULL";
	}
	auto sql = "CREATE TEMP TABLE " + affected + " AS\n" + keys + ";\nCREATE TEMP TABLE " + scoped + " AS SELECT " +
	           columns + " FROM (\n" + scoped_query(affected) + "\n) openivm_scoped WHERE " + is_affected + ";\n";
	if (!rank.group_order.empty()) {
		// Every prefix belongs entirely to one side. The original rank on that
		// side breaks ties on hidden group columns without rereading their input.
		string order;
		for (auto &column : rank.group_order) {
			order += SqlUtils::QuoteIdentifier(column) + " ASC NULLS FIRST, ";
		}
		auto numbered = string(rank.try_cast ? "TRY_CAST" : "CAST") + "(ROW_NUMBER() OVER (ORDER BY " + order +
		                rank_col + " ASC) AS " + rank_type + ")";
		auto current = "SELECT * REPLACE (" + numbered + " AS " + rank_col + ") FROM (SELECT " + columns + " FROM " +
		               data_table + " WHERE " + is_affected + " IS NOT TRUE UNION ALL SELECT " + columns + " FROM " +
		               scoped + ") openivm_ranked_groups";
		auto diff = lake_output ? BuildDuckLakeWindowRowDiffRefreshSQL(
		                              id, data_table, current, "", {},
		                              {RefreshMetadata::SerializeWindowColumn(rank.rank_col, rank.rank_col)},
		                              *lake_output, true, publication_scope)
		                        : "";
		if (diff.empty()) {
			return "";
		}
		return sql + diff + "DROP TABLE IF EXISTS " + scoped + ";\nDROP TABLE IF EXISTS " + affected + ";\n";
	}
	// Ranks are positions in the ordered key set, so they stand while that set does: every affected key
	// has one stored row and one new row.
	sql += "CREATE TEMP TABLE " + stable + " AS SELECT COUNT(*) = 0 AS openivm_stable FROM (SELECT openivm_rank_key" +
	       " FROM (SELECT " + key + " AS openivm_rank_key, 1 AS openivm_new, 0 AS openivm_old FROM " + scoped +
	       " UNION ALL SELECT " + key + ", 0, 1 FROM " + stored_affected +
	       ") GROUP BY openivm_rank_key HAVING SUM(openivm_new) <> 1 OR SUM(openivm_old) <> 1);\n";
	// The scoped rank is local to the changed keys. While positions are stable, compare only
	// the payload and keep the original position to avoid spurious DuckLake changes.
	auto stored_columns = key + ", " + rank_col;
	string changed, flags;
	if (lake_output) {
		stored_columns = columns;
		vector<string> payload;
		for (auto &column : visible) {
			if (!StringUtil::CIEquals(column, rank.rank_col)) {
				payload.push_back(column);
			}
		}
		changed = " AND (" + lake_output->DistinctRows(payload) + ")";
		// When each key retains its rank, the matched rows also tell us
		// which text payloads stayed identical. Check only replacements.
		if (stable_write && integral_key && !publication_scope && lake_output->lake_hints &&
		    lake_output->default_collation.empty()) {
			auto &proof = lake_output->lake_hints->rank_check;
			vector<string> checks;
			for (auto &name : payload) {
				auto flag = "openivm_rank_equal_" + to_string(checks.size());
				if (lake_output->KeyCollation(name) != "binary" || ContainsCI(visible, flag)) {
					continue;
				}
				auto col = SqlUtils::QuoteIdentifier(name);
				flags += ", (system.main.encode(openivm_old." + col +
				         ") IS NOT DISTINCT FROM "
				         "system.main.encode(openivm_new." +
				         col + ")) AS " + flag;
				proof.columns.push_back("system.main.encode(" + col + ")");
				checks.push_back("system.main.bool_and(" + flag + ")");
			}
			if (!checks.empty()) {
				proof.query = "SELECT " + StringUtil::Join(checks, ", ") + " FROM " + replaced;
			}
		}
	}
	sql += "CREATE TEMP TABLE " + replaced + " AS SELECT openivm_new.* REPLACE (openivm_old." + rank_col + " AS " +
	       rank_col + ")" + flags + " FROM " + scoped + " openivm_new JOIN (SELECT " + stored_columns + " FROM " +
	       stored_affected + ") openivm_old ON openivm_new." + key + " IS NOT DISTINCT FROM openivm_old." + key +
	       " WHERE " + is_stable + changed + ";\n";

	auto numbered = string(rank.try_cast ? "TRY_CAST" : "CAST") + "(ROW_NUMBER() OVER (ORDER BY " + key +
	                (rank.descending ? " DESC" : " ASC") + (rank.nulls_first ? " NULLS FIRST" : " NULLS LAST") +
	                ") AS " + rank_type + ")";
	auto current = "SELECT * REPLACE (" + numbered + " AS " + rank_col + ") FROM (SELECT " + columns + " FROM " +
	               data_table + " WHERE " + is_affected + " IS NOT TRUE AND NOT " + is_stable + " UNION ALL SELECT " +
	               columns + " FROM " + scoped + " WHERE NOT " + is_stable + ") openivm_ranked";
	sql += BuildChangedRowsRefresh(id, data_table, current, column_names, column_types, identity, publication_scope,
	                               is_stable, {replaced, data_table + " WHERE " + is_replaced},
	                               lake_output && integral_key && !publication_scope);
	// A nonempty replacement proves every affected key still occurs once and
	// retains its old rank. Limit the proof to keys whose equality is exact.
	auto insert = "INSERT INTO " + data_table + " (" + columns + ") SELECT " + columns + " FROM " + replaced;
	if (stable_write && integral_key) {
		*stable_write = {insert, key, rank_col};
	}
	sql += "DELETE FROM " + data_table + " WHERE " + is_replaced + ";\n" + insert + ";\n";
	for (auto &table : {replaced, stable, scoped, affected}) {
		sql += "DROP TABLE IF EXISTS " + table + ";\n";
	}
	return sql;
}

string BuildWindowPartitionRefresh(RefreshMetadata &metadata, Connection &con, const RefreshTarget &target,
                                   const string &view_query_sql, const vector<string> &delta_table_names,
                                   const vector<string> &column_names, const vector<LogicalType> &column_types,
                                   const string &data_table, const string &delta_ts_filter,
                                   const string &internal_catalog_prefix, bool has_join,
                                   optional_ptr<const DeltaActivityResult> activity, bool caller_transaction,
                                   bool emit_cascade_delta, bool running_window_incremental, bool *uses_running_suffix,
                                   RefreshPublicationScope *publication_scope, const string &views_metadata_table,
                                   const RowIdentity &identity, const std::function<string()> &window_input_delta_keys,
                                   DuckLakeRefreshHints *lake_hints) {
	const auto &view_name = target.view_name;
	// Metadata recovered for a legacy view commits with this refresh.
	string recovered_metadata_sql;
	auto program = [&]() -> string {
		if (uses_running_suffix) {
			*uses_running_suffix = false;
		}
		auto dialect = identity.dialect;
		auto *key_scope = publication_scope && publication_scope->keys_replace_delta && dialect == SqlDialect::DUCKDB &&
		                          !target.cross_system
		                      ? publication_scope
		                      : nullptr;
		const WindowOutput output {column_names,
		                           column_types,
		                           dialect,
		                           identity.collation,
		                           emit_cascade_delta ? internal_catalog_prefix +
		                                                    SqlUtils::QuoteIdentifier(SqlUtils::DeltaName(view_name))
		                                              : "",
		                           lake_hints,
		                           delta_table_names.size() > 1};
		optional<bool> saved_result_diff;
		auto partition_cols = metadata.GetWindowPartitionColumns(view_name, &saved_result_diff);
		auto order_cols = metadata.GetWindowOrderColumns(view_name);
		bool any_ducklake = std::any_of(delta_table_names.begin(), delta_table_names.end(),
		                                [&](const string &dt) { return metadata.IsDuckLakeTable(view_name, dt); });
		auto use_data_modifying_ctes = [&]() {
			bool use_data_modifying_ctes = false;
			// DuckDB's data-modifying CTEs cannot be replayed by Spark. The compile bridge
			// can target Spark even when its temporary catalog is native DuckDB.
			if (!target.cross_system && dialect == SqlDialect::DUCKDB) {
				con.context->RunFunctionInTransaction([&]() {
					use_data_modifying_ctes = Catalog::GetCatalog(*con.context, Identifier(target.view_catalog_name))
					                              .SupportsMultipleDMLCTEs();
				});
			}
			return use_data_modifying_ctes;
		};
		RefreshMetadata::WindowPartitionLineage stored_lineage;
		metadata.GetWindowPartitionLineage(view_name, stored_lineage);
		auto top_k_scope = WindowTopKScope(stored_lineage);
		const bool recover_input_delta = top_k_scope == WindowLineageKind::DELTA && !stored_lineage.input_delta_proven;
		bool require_lineage = has_join || delta_table_names.size() > 1;
		string ducklake_proof_spec;
		auto ducklake_scope =
		    any_ducklake ? DuckLakeWindowScope(partition_cols, column_names, &ducklake_proof_spec) : vector<string>();
		optional<ReboundWindowPartition> rebound;
		auto get_rebound = [&]() -> ReboundWindowPartition & {
			if (!rebound) {
				auto &scope = recover_input_delta || ducklake_scope.empty() ? partition_cols : ducklake_scope;
				rebound = RebindWindowPartitionLineage(con, view_query_sql, column_names, scope,
				                                       recover_input_delta ? &stored_lineage : nullptr);
				if (any_ducklake && ducklake_scope.empty()) {
					ducklake_scope = DuckLakeWindowScope(partition_cols, column_names, &ducklake_proof_spec);
				}
				if (rebound->recovered && !views_metadata_table.empty()) {
					// Store what CREATE now records, so later refreshes skip planning the view.
					auto columns = RefreshMetadata::SerializeWindowColumns(
					    partition_cols,
					    recover_input_delta ? rebound->requires_result_diff
					                        : saved_result_diff.value_or(rebound->requires_result_diff),
					    true, metadata.GetWindowCreationCollation(view_name));
					auto lineage =
					    BuildRefreshLineageJson({RefreshMetadata::WindowPartitionLineageToJson(rebound->lineage)});
					recovered_metadata_sql = "UPDATE " + views_metadata_table +
					                         " SET group_columns = " + Value(columns).ToSQLString() +
					                         ", lineage_json = " + Value(lineage).ToSQLString() + " WHERE " +
					                         RefreshMetadata::ViewKeyPredicate(view_name) + ";\n";
					OPENIVM_DEBUG_PRINT("[UPSERT] Storing recovered window metadata for '%s'\n", view_name.c_str());
				}
			}
			return *rebound;
		};
		if (recover_input_delta && !get_rebound().lineage.input_delta_proven) {
			top_k_scope = WindowLineageKind::ALL_PARTITIONS;
		}
		if (top_k_scope == WindowLineageKind::ALL_PARTITIONS && partition_cols.empty()) {
			OPENIVM_DEBUG_PRINT("[UPSERT] WINDOW_PARTITION recomputing all partitions for stored top-k\n");
			return CompileFullRecompute(view_name, view_query_sql, internal_catalog_prefix, emit_cascade_delta);
		}
		if (!partition_cols.empty() && top_k_scope == WindowLineageKind::DELTA) {
			// A nested top-k admits and evicts rows no source delta row names. Recompute the partitions
			// of the rows the window input gained or lost.
			auto key_columns = SqlUtils::JoinQuotedColumns(PartitionOutputColumns(partition_cols));
			auto changed_keys = window_input_delta_keys();
			if (changed_keys.empty()) {
				changed_keys = "SELECT " + key_columns + " FROM " + data_table + " WHERE false";
			}
			auto affected_keys = ChangedPartitionKeysSQL(key_columns, {"(" + changed_keys + ")"});
			OPENIVM_DEBUG_PRINT("[UPSERT] WINDOW_PARTITION from window input delta keys\n");
			if (!emit_cascade_delta && any_ducklake) {
				return BuildAffectedPartitionRefreshSQL(view_name, data_table, view_query_sql, affected_keys,
				                                        partition_cols, output, publication_scope);
			}
			// The running-window suffix path reads source deltas, which cannot discover these partitions.
			return CompileWindowRecompute(view_name, view_query_sql, delta_ts_filter, internal_catalog_prefix,
			                              partition_cols, {}, emit_cascade_delta, affected_keys, column_names, false,
			                              uses_running_suffix, use_data_modifying_ctes(),
			                              caller_transaction && dialect == SqlDialect::DUCKDB, nullptr, key_scope);
		}
		if (top_k_scope == WindowLineageKind::DIRECT && saved_result_diff && !*saved_result_diff &&
		    HasLegacyWindowTopK(con, view_query_sql)) {
			throw InvalidInputException(
			    "Window over a stored LIMIT has stale partition lineage; use CREATE OR REPLACE MATERIALIZED VIEW");
		}
		auto read_lineage = [&](bool require_proof) {
			// Current views store their proof, even an empty one. Only legacy views are planned again to recover it.
			if (!stored_lineage.proven_columns && (require_proof || rebound)) {
				auto &bound = get_rebound();
				return bound.requires_result_diff ? RefreshMetadata::WindowPartitionLineage()
				                                  : std::move(bound.lineage);
			}
			return std::move(stored_lineage);
		};
		// Legacy metadata never recorded whether a LIMIT or DISTINCT ON could
		// evict a row in an unchanged source partition.
		bool requires_result_diff =
		    top_k_scope == WindowLineageKind::ALL_PARTITIONS || saved_result_diff.value_or(false);
		if (!saved_result_diff && top_k_scope == WindowLineageKind::DIRECT && !partition_cols.empty()) {
			requires_result_diff = get_rebound().requires_result_diff;
		}
		if (any_ducklake && requires_result_diff && !partition_cols.empty()) {
			auto scope = ResultDiffScope(partition_cols, column_names);
			return BuildResultDiffPartitionRefreshSQL(view_name, data_table, view_query_sql, scope, output,
			                                          publication_scope);
		}
		if (!ducklake_scope.empty()) {
			// Narrowing a composite scope needs the same proof as a join:
			// the selected output must represent the source key at every window.
			bool require_proof = require_lineage || partition_cols.size() > 1;
			auto lineage = read_lineage(require_proof);
			// The proof uses the saved alias, while DuckLake predicates use the physical name.
			auto proof_col = RefreshMetadata::ParseWindowColumn(ducklake_proof_spec).first;
			bool direct_key = lineage.exact_sum_input.empty() && lineage.IsProven(proof_col) &&
			                  HasDirectDuckLakeWindowPartitionOps(lineage, ducklake_proof_spec);
			if (delta_table_names.size() == 1 && (direct_key || (!require_proof && !lineage.proven_columns))) {
				return BuildSingleSourceDuckLakeWindowRefresh(con, metadata, target, view_query_sql, ducklake_scope,
				                                              order_cols, data_table, delta_table_names[0], output,
				                                              direct_key, publication_scope, activity);
			}
			return BuildDuckLakeWindowRefreshWithLineage(con, metadata, target, view_query_sql, delta_table_names,
			                                             ducklake_scope, proof_col, data_table, lineage, output,
			                                             publication_scope, activity);
		}
		// A global row number over a unique key has no partition column. For a single
		// keyed input, both images of its DuckLake changes identify the affected keys.
		// The same rank repair as for native tables can keep all other stored rows.
		if (any_ducklake && stored_lineage.global_rank && partition_cols.empty() &&
		    (!require_lineage || (stored_lineage.keyed_sources && !stored_lineage.global_rank->group_order.empty())) &&
		    top_k_scope == WindowLineageKind::DIRECT && !stored_lineage.ops.empty() &&
		    (stored_lineage.ops.size() == 1 || !stored_lineage.global_rank->group_order.empty()) &&
		    !emit_cascade_delta && !running_window_incremental && dialect == SqlDialect::DUCKDB) {
			auto &rank = *stored_lineage.global_rank;
			string keys;
			auto collation = output.KeyCollation(rank.key_col);
			if (stored_lineage.ops.front().kind == WindowLineageKind::LINEAR &&
			    BuildLineageDuckLakeAffectedKeysSQL(metadata, target, delta_table_names, rank.key_col, rank.key_col,
			                                        collation, stored_lineage, keys, nullptr,
			                                        activity ? &con : nullptr)) {
				if (activity && activity->sources.size() == 1 && !activity->current_source_query.empty()) {
					auto delta = TryRankedSumRepair(con, view_query_sql, data_table, stored_lineage, output,
					                                activity->sources.front(), publication_scope);
					if (!delta.empty()) {
						return delta;
					}
				}
				TrackedSources sources {metadata, view_name, delta_table_names, target.SourceCatalog(),
				                        target.SourceSchema()};
				auto scoped = sources.KeyedWindowSourceQuery(view_query_sql, collation, stored_lineage.ops);
				auto sql = scoped ? BuildGlobalRankRefresh(NewCompilationId(view_name), data_table, rank, keys, scoped,
				                                           column_names, column_types, identity, publication_scope,
				                                           &output, lake_hints ? &lake_hints->stable_rank : nullptr)
				                  : "";
				if (!sql.empty()) {
					return sql;
				}
			}
		}
		string affected_keys_sql;
		AffectedScopedQuery scoped_query;
		// A refresh that writes single rows addresses them in the table that stores them.
		auto row_table = [&]() -> const string & {
			return publication_scope && !publication_scope->stored_table.empty() ? publication_scope->stored_table
			                                                                     : data_table;
		};
		vector<string> derived_cols;
		if (!stored_lineage.derived_keys.empty() && delta_table_names.size() == 1 && !has_join &&
		    dialect == SqlDialect::DUCKDB && (any_ducklake || !target.cross_system) && !running_window_incremental &&
		    top_k_scope == WindowLineageKind::DIRECT && saved_result_diff && !*saved_result_diff &&
		    BuildDerivedKeyScope(con, metadata, target, view_query_sql, delta_table_names, data_table,
		                         stored_lineage.derived_keys, output, delta_ts_filter, derived_cols, affected_keys_sql,
		                         scoped_query, activity)) {
			OPENIVM_DEBUG_PRINT("[UPSERT] WINDOW_PARTITION scoped by derived keys of '%s'\n", view_name.c_str());
			if (emit_cascade_delta && !any_ducklake) {
				return CompileWindowRecompute(view_name, view_query_sql, delta_ts_filter, internal_catalog_prefix,
				                              derived_cols, {}, true, affected_keys_sql, column_names, false,
				                              uses_running_suffix, use_data_modifying_ctes(), caller_transaction,
				                              scoped_query, key_scope);
			}
			// Publication compares only the rows of the affected values.
			return BuildAffectedPartitionRefreshSQL(view_name, data_table,
			                                        scoped_query("temp.main." + AffectedPartitionsTempTable(view_name)),
			                                        affected_keys_sql, derived_cols, output, publication_scope);
		}
		if (any_ducklake) {
			OPENIVM_DEBUG_PRINT(
			    "[UPSERT] Compiling upsert for type: WINDOW_PARTITION (DuckLake, full recompute fallback)\n");
			return CompileFullRecompute(view_name, view_query_sql, internal_catalog_prefix, emit_cascade_delta);
		}
		const bool changed_rows_refresh =
		    !emit_cascade_delta && !running_window_incremental && dialect == SqlDialect::DUCKDB && !target.cross_system;
		if (stored_lineage.global_rank && partition_cols.empty() && changed_rows_refresh &&
		    top_k_scope == WindowLineageKind::DIRECT) {
			auto &rank = *stored_lineage.global_rank;
			auto result = BuildLineageStandardAffectedKeysSQL(metadata, con, target, view_query_sql, delta_table_names,
			                                                  rank.key_col, output.KeyCollation(rank.key_col),
			                                                  delta_ts_filter, data_table, true, activity,
			                                                  stored_lineage, affected_keys_sql, scoped_query);
			auto sql =
			    result == LineageAffectedKeysResult::AVAILABLE && scoped_query
			        ? BuildGlobalRankRefresh(NewCompilationId(view_name), row_table(), rank, affected_keys_sql,
			                                 scoped_query, column_names, column_types, identity, publication_scope)
			        : "";
			if (!sql.empty()) {
				OPENIVM_DEBUG_PRINT("[UPSERT] WINDOW_PARTITION renumbers the global rank of '%s'\n", view_name.c_str());
				return sql;
			}
			// Without partition columns the view is refreshed as an unscoped window.
			affected_keys_sql.clear();
			scoped_query = nullptr;
		}
		auto lineage_result = LineageAffectedKeysResult::UNAVAILABLE;
		string composite_scope;
		bool composite = partition_cols.size() > 1;
		bool needs_proven_scope = require_lineage;
		if (!requires_result_diff && !partition_cols.empty()) {
			auto lineage = read_lineage(require_lineage);
			if (lineage.proven_columns && !needs_proven_scope) {
				needs_proven_scope = std::any_of(partition_cols.begin(), partition_cols.end(), [&](const string &spec) {
					return !lineage.IsProven(RefreshMetadata::ParseWindowColumn(spec).first);
				});
			}
			if (!composite || needs_proven_scope) {
				for (const auto &partition : partition_cols) {
					auto output_col = RefreshMetadata::ParseWindowColumn(partition).first;
					// A proven common key covers every affected partition under that key.
					if (composite && !lineage.IsProven(output_col)) {
						continue;
					}
					auto result = BuildLineageStandardAffectedKeysSQL(
					    metadata, con, target, view_query_sql, delta_table_names, output_col,
					    output.KeyCollation(output_col), delta_ts_filter, data_table, require_lineage, activity,
					    lineage, affected_keys_sql, scoped_query);
					if (!composite || result == LineageAffectedKeysResult::AVAILABLE) {
						lineage_result = result;
						if (composite) {
							composite_scope = partition;
						}
						break;
					}
				}
			}
		}
		if (lineage_result == LineageAffectedKeysResult::UNSAFE) {
			OPENIVM_DEBUG_PRINT("[UPSERT] WINDOW_PARTITION lineage is unsafe for '%s' — full recompute fallback\n",
			                    view_name.c_str());
			return CompileFullRecompute(view_name, view_query_sql, internal_catalog_prefix, emit_cascade_delta);
		}
		bool use_result_diff = (needs_proven_scope || requires_result_diff) &&
		                       lineage_result != LineageAffectedKeysResult::AVAILABLE && !partition_cols.empty();
		WindowResultDiff result_diff;
		if (use_result_diff) {
			// Matching column names in delta tables do not prove a partition relationship.
			partition_cols = ResultDiffScope(partition_cols, column_names);
			result_diff = BuildWindowResultDiff(view_name, data_table, view_query_sql, partition_cols, output);
			affected_keys_sql = std::move(result_diff.affected_keys);
			OPENIVM_DEBUG_PRINT("[UPSERT] WINDOW_PARTITION uses result-diff keys for '%s'\n", view_name.c_str());
		}
		vector<WindowPartitionDeltaSpec> partition_delta_specs;
		if (!composite_scope.empty()) {
			partition_cols = {std::move(composite_scope)};
		} else if (!use_result_diff) {
			partition_delta_specs =
			    BuildWindowPartitionDeltaSpecs(metadata, con, view_name, delta_table_names, partition_cols);
		}
		OPENIVM_DEBUG_PRINT(
		    "[UPSERT] Compiling upsert for type: WINDOW_PARTITION (%zu partition cols, lineage keys: %s)\n",
		    partition_cols.size(), lineage_result == LineageAffectedKeysResult::AVAILABLE ? "yes" : "no");
		vector<string> running_window_column_names = column_names;
		if (running_window_incremental) {
			auto internal_location =
			    metadata.GetInternalLocation(view_name, target.view_catalog_name, target.view_schema_name);
			auto data_cols = metadata.GetTableColumns(internal_location.catalog_name, internal_location.schema_name,
			                                          IncrementalTableNames::DataTableName(view_name));
			if (!data_cols.empty()) {
				running_window_column_names = std::move(data_cols);
			}
		}
		if (affected_keys_sql.empty() && (partition_cols.empty() || partition_delta_specs.empty()) &&
		    changed_rows_refresh) {
			// Nothing scopes the recompute, but most rows usually survive it.
			OPENIVM_DEBUG_PRINT("[UPSERT] WINDOW_PARTITION writes the changed rows of '%s'\n", view_name.c_str());
			return BuildChangedRowsRefresh(NewCompilationId(view_name), row_table(), view_query_sql, column_names,
			                               column_types, identity, publication_scope);
		}
		// result_diff stays empty unless use_result_diff.
		return result_diff.setup +
		       CompileWindowRecompute(view_name, use_result_diff ? result_diff.query : view_query_sql, delta_ts_filter,
		                              internal_catalog_prefix, partition_cols, partition_delta_specs,
		                              emit_cascade_delta, affected_keys_sql, running_window_column_names,
		                              running_window_incremental, uses_running_suffix, use_data_modifying_ctes(),
		                              caller_transaction && dialect == SqlDialect::DUCKDB,
		                              dialect == SqlDialect::DUCKDB ? scoped_query : nullptr, key_scope) +
		       result_diff.cleanup;
	};
	return program() + recovered_metadata_sql;
}

} // namespace duckdb
