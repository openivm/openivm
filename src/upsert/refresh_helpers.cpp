#include "upsert/refresh_internal.hpp"
#include "duckdb/main/database_manager.hpp"

#include "core/openivm_constants.hpp"
#include "core/compiled_sql_archive.hpp"
#include "core/metadata_json.hpp"
#include "core/published_view.hpp"
#include "core/openivm_debug.hpp"
#include "core/sql_utils.hpp"
#include "sql_dialect.hpp"
#include "rules/column_hider.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry.hpp"
#include "duckdb/common/enums/catalog_type.hpp"
#include "duckdb/common/encryption_state.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/parser/tableref/column_data_ref.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/storage/storage_info.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/comparison_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/operator_expression.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_join.hpp"

#include <cctype>
#include <cstring>
#include <set>

namespace duckdb {

static vector<string> ParseLineageSourceName(const string &table_name, const string &physical_table) {
	// Single-source lineage can carry a raw catalog name, including embedded
	// dots. Resolve that spelling before interpreting SQL qualification.
	if (StringUtil::CIEquals(table_name, physical_table)) {
		return {physical_table};
	}
	try {
		return SqlUtils::ParseQualifiedIdentifier(table_name);
	} catch (const ParserException &) {
		// Other candidates may still match this raw name. Only metadata-backed
		// identities are used to generate table references below.
		return {table_name};
	}
}

static bool MatchesSourceLocation(const vector<string> &parts, const string &catalog, const string &schema,
                                  bool allow_catalog_shorthand) {
	if (parts.size() == 3) {
		return StringUtil::CIEquals(parts[0], catalog) && StringUtil::CIEquals(parts[1], schema);
	}
	return parts.size() != 2 || StringUtil::CIEquals(parts[0], schema) ||
	       (allow_catalog_shorthand && schema == DEFAULT_SCHEMA && StringUtil::CIEquals(parts[0], catalog));
}

string ResolveDeltaMetadataKey(RefreshMetadata &metadata, const string &view_name, const string &table_name,
                               const vector<string> &delta_table_names) {
	auto name = SqlUtils::LastIdentifierPart(table_name);
	auto published = PublishedViewName(name);
	// DuckLake can also record a chained MV under its physical backing table.
	case_insensitive_set_t candidates {published,
	                                   SqlUtils::DeltaName(published),
	                                   table_name,
	                                   name,
	                                   IncrementalTableNames::DataTableName(name),
	                                   SqlUtils::DeltaName(table_name),
	                                   SqlUtils::DeltaName(name)};
	// Prefer a direct name match before reading the public names of chained sources.
	for (bool by_public_name : {false, true}) {
		for (auto &dt : delta_table_names) {
			auto loc = metadata.GetSourceLocation(view_name, dt);
			if (bool(candidates.count(loc.table_name)) == by_public_name) {
				continue;
			}
			auto parts = ParseLineageSourceName(table_name, BaseTableNameFromDeltaKey(loc.table_name));
			if (by_public_name) {
				auto owner = PublishedSourceViewName(loc.table_name);
				if (!StringUtil::CIEquals(metadata.GetViewSQLName(owner), parts.back())) {
					continue;
				}
				// Qualify the public name by the MV schema, even when storage lives elsewhere.
				auto location = metadata.GetStoredViewLocation(owner, loc.catalog_name, loc.schema_name);
				loc.catalog_name = location.catalog_name;
				loc.schema_name = location.schema_name;
			}
			if (MatchesSourceLocation(parts, loc.catalog_name, loc.schema_name, true)) {
				OPENIVM_DEBUG_PRINT("[UPSERT] Source '%s' resolves to delta metadata '%s'\n", table_name.c_str(),
				                    dt.c_str());
				return dt;
			}
		}
	}
	return SqlUtils::DeltaName(name);
}

static string FindSourceDeltaName(RefreshMetadata &metadata, const string &view_name,
                                  const vector<string> &delta_table_names, const string &source_table) {
	for (auto &dt_name : delta_table_names) {
		auto loc = metadata.GetSourceLocation(view_name, dt_name);
		string base = BaseTableNameFromDeltaKey(loc.table_name);
		if (dt_name != loc.table_name) {
			base = SqlUtils::FullName(loc.catalog_name, loc.schema_name, base);
		}
		if (StringUtil::CIEquals(base, source_table)) {
			return dt_name;
		}
	}
	return "";
}

struct FojJoinInfo {
	string left_table, left_col, right_table, right_col;
	string dt_left_name, dt_right_name; // delta table names

	// The first complete FULL OUTER JOIN edge, with its sources resolved to their delta metadata.
	static FojJoinInfo Parse(RefreshMetadata &metadata, const string &view_name,
	                         const vector<string> &delta_table_names) {
		auto resolve_source = [&](string &table, string &delta_name) {
			if (table.empty()) {
				return;
			}
			auto key = ResolveDeltaMetadataKey(metadata, view_name, table, delta_table_names);
			if (std::find(delta_table_names.begin(), delta_table_names.end(), key) != delta_table_names.end()) {
				auto loc = metadata.GetSourceLocation(view_name, key);
				table =
				    SqlUtils::FullName(loc.catalog_name, loc.schema_name, BaseTableNameFromDeltaKey(loc.table_name));
				delta_name = key;
			}
		};
		auto raw = metadata.GetFullOuterJoinCols(view_name);
		for (const auto &object : MetadataJson::ExtractJsonObjectsFromArray(raw, "edges")) {
			FojJoinInfo info;
			if (MetadataJson::ExtractJsonString(object, "left_table", info.left_table) &&
			    MetadataJson::ExtractJsonString(object, "left_column", info.left_col) &&
			    MetadataJson::ExtractJsonString(object, "right_table", info.right_table) &&
			    MetadataJson::ExtractJsonString(object, "right_column", info.right_col)) {
				resolve_source(info.left_table, info.dt_left_name);
				resolve_source(info.right_table, info.dt_right_name);
				return info;
			}
		}
		return FojJoinInfo();
	}

	// A DuckLake change feed already covers exactly the refreshed snapshot range.
	string DeltaWhere(RefreshMetadata &metadata, const string &view_name, const string &delta_name,
	                  const string &delta_where) const {
		return !delta_name.empty() && metadata.IsDuckLakeTable(view_name, delta_name) ? "" : delta_where;
	}
};

static string NormalizeColumnNameForMatch(const string &name) {
	string normalized;
	for (auto c : name) {
		if (std::isalnum(static_cast<unsigned char>(c))) {
			normalized += static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
		}
	}
	return normalized;
}

string BaseTableNameFromDeltaKey(const string &delta_key) {
	static const string prefix(openivm::DELTA_PREFIX);
	if (delta_key.size() > prefix.size() && delta_key.rfind(prefix, 0) == 0) {
		return delta_key.substr(prefix.size());
	}
	return delta_key;
}

string BuildDuckLakeSignedDeltaRelation(const DuckLakeSourceLocation &loc, int64_t last_snapshot_id,
                                        int64_t current_snapshot_id) {
	auto signed_rows = [](const string &weight, const string &relation) {
		return "SELECT *, " + weight + "::INTEGER AS " + string(openivm::MULTIPLICITY_COL) +
		       ", TIMESTAMP '1970-01-02 00:00:00' AS " + string(openivm::TIMESTAMP_COL) + " FROM " + relation;
	};
	if (last_snapshot_id == current_snapshot_id) {
		// The next snapshot does not exist yet. Retain the source's column types
		// without binding a change scan with an invalid snapshot range.
		return "(" + signed_rows("1", SqlUtils::FullName(loc.catalog_name, loc.schema_name, loc.table_name)) +
		       " WHERE false)";
	}
	// Change scans include the lower bound; the stored snapshot was already consumed.
	auto changes = [&](const char *function) {
		return SqlUtils::DuckLakeTableFunction(function, loc.catalog_name, loc.schema_name, loc.table_name,
		                                       last_snapshot_id + 1, current_snapshot_id);
	};
	return "(" + signed_rows("1", changes("ducklake_table_insertions")) + "\nUNION ALL\n" +
	       signed_rows("-1", changes("ducklake_table_deletions")) + ")";
}

RefreshMetadata::DeltaChangeStats GetDuckLakeDeltaChangeStats(RefreshMetadata &metadata,
                                                              const DuckLakeSourceLocation &loc,
                                                              int64_t last_snapshot_id, int64_t current_snapshot_id) {
	return metadata.GetStandardDeltaChangeStats(
	    BuildDuckLakeSignedDeltaRelation(loc, last_snapshot_id, current_snapshot_id), DUCKLAKE_SYNTHETIC_LAST_UPDATE);
}

static string ResolveFullOuterDeltaSource(RefreshMetadata &metadata, const string &view_name, const string &delta_key) {
	if (!metadata.IsDuckLakeTable(view_name, delta_key)) {
		return metadata.ResolveDeltaQualifiedName(view_name, delta_key);
	}
	auto source = metadata.GetSourceLocation(view_name, delta_key);
	auto last_snapshot = metadata.GetLastSnapshotId(view_name, delta_key);
	auto current_snapshot = metadata.GetDuckLakeSourceSnapshot(source.catalog_name);
	if (last_snapshot < 0 || current_snapshot < last_snapshot) {
		throw CatalogException("OpenIVM missing DuckLake snapshot metadata for view '%s', source '%s'", view_name,
		                       delta_key);
	}
	OPENIVM_DEBUG_PRINT("[UPSERT] FULL OUTER source %s uses snapshots %lld -> %lld\n", delta_key.c_str(),
	                    static_cast<long long>(last_snapshot), static_cast<long long>(current_snapshot));
	return BuildDuckLakeSignedDeltaRelation(
	    {source.catalog_name, source.schema_name, BaseTableNameFromDeltaKey(source.table_name)}, last_snapshot,
	    current_snapshot);
}

static string BuildGuardedDeltaWhere(const string &delta_ts_filter, const string &extra_predicate) {
	string predicate = delta_ts_filter;
	if (!extra_predicate.empty()) {
		if (!predicate.empty()) {
			predicate += " AND ";
		}
		predicate += extra_predicate;
	}
	return predicate.empty() ? "" : " WHERE " + predicate;
}

string BuildStandardDeltaRowsSQL(const string &delta_table_sql, const string &last_update,
                                 const string &extra_predicate) {
	string predicate;
	if (!last_update.empty()) {
		predicate = SqlUtils::DeltaSinceWatermarkSQL(last_update);
	}
	string where_clause = BuildGuardedDeltaWhere(predicate, extra_predicate);
	return "(SELECT * EXCLUDE (" + string(openivm::MULTIPLICITY_COL) + ", " + string(openivm::TIMESTAMP_COL) +
	       ") FROM " + delta_table_sql + where_clause + ")";
}

// Only a proof for this physical source and exact pending range can exclude before images.
const DeltaActivityResult::Source *DuckLakeSourceActivity(optional_ptr<const DeltaActivityResult> activity,
                                                          const DuckLakeSourceSpec &spec) {
	if (activity && !activity->requires_full_refresh) {
		for (auto &source : activity->sources) {
			if (source.delta_table_name == spec.metadata_key && source.ducklake && source.ok &&
			    !source.backfill_source_table_id && source.last_snapshot_id == spec.old_snap &&
			    source.current_snapshot_id == spec.current_snap) {
				return &source;
			}
		}
	}
	return nullptr;
}

string DuckLakeInsertions(optional_ptr<const DeltaActivityResult> activity, const DuckLakeSourceSpec &spec,
                          bool keys_covered) {
	auto source = DuckLakeSourceActivity(activity, spec);
	if (!source || !source->has_changes || (source->has_deletes && !keys_covered) || spec.old_snap < 0 ||
	    spec.old_snap >= spec.current_snap) {
		return "";
	}
	return SqlUtils::DuckLakeTableFunction("ducklake_table_insertions", spec.loc.catalog_name, spec.loc.schema_name,
	                                       spec.loc.table_name, spec.old_snap + 1, spec.current_snap);
}

string BuildGroupRecomputeDeltaRowsSQL(const GroupRecomputeDeltaSpec &spec, bool deleted_only) {
	string predicate = deleted_only ? string(openivm::MULTIPLICITY_COL) + " < 0" : "";
	if (!spec.is_ducklake) {
		return BuildStandardDeltaRowsSQL(spec.delta_table_sql, spec.last_update, predicate);
	}
	string rows;
	if (!spec.ducklake_insertions.empty()) {
		rows = "(SELECT * FROM " + spec.ducklake_insertions + (deleted_only ? " WHERE false)" : ")");
	} else {
		rows = BuildStandardDeltaRowsSQL(
		    BuildDuckLakeSignedDeltaRelation({spec.ducklake_catalog, spec.ducklake_schema, spec.base_table},
		                                     spec.last_snapshot_id, spec.current_snapshot_id),
		    "", predicate);
	}
	if (spec.published_query.empty()) {
		return rows;
	}
	// Changes to the maintenance table, in the shape its publication exposes to the view.
	auto data_table = SqlUtils::FullName(spec.ducklake_catalog, spec.ducklake_schema, spec.base_table);
	auto published = SqlUtils::ReplaceTableReferences(spec.published_query, data_table, rows);
	if (published == spec.published_query) {
		throw InternalException("Snapshot publication query does not reference its maintenance table");
	}
	return "(" + published + ")";
}

static string BuildDeleteInsertRefreshSQL(const string &data_table, const string &view_query_sql,
                                          const string &recompute_alias, const string &delete_where,
                                          const string &insert_where, const string &statement_prefix = "") {
	return statement_prefix + "DELETE FROM " + data_table + " WHERE " + delete_where + ";\n" + statement_prefix +
	       "INSERT INTO " + data_table + "\nSELECT * FROM (" + view_query_sql + ") " + recompute_alias + "\nWHERE " +
	       insert_where + ";\n";
}

static bool GroupColumnMatchesJoinColumn(const string &group_col, const string &join_col) {
	auto group_norm = NormalizeColumnNameForMatch(group_col);
	if (group_norm == NormalizeColumnNameForMatch(join_col)) {
		return true;
	}
	auto underscore = join_col.find('_');
	if (underscore != string::npos && underscore + 1 < join_col.size()) {
		return group_norm == NormalizeColumnNameForMatch(join_col.substr(underscore + 1));
	}
	return false;
}

static string FindFullOuterJoinKeyGroupColumn(const vector<string> &group_cols, const FojJoinInfo &foj) {
	for (auto &group_col : group_cols) {
		if ((!foj.left_col.empty() && GroupColumnMatchesJoinColumn(group_col, foj.left_col)) ||
		    (!foj.right_col.empty() && GroupColumnMatchesJoinColumn(group_col, foj.right_col))) {
			return group_col;
		}
	}
	return "";
}

static string BuildFullOuterAffectedGroupsSubquery(RefreshMetadata &metadata, const string &view_name,
                                                   const vector<string> &delta_table_names,
                                                   const vector<string> &group_cols, const string &view_query_sql,
                                                   const string &delta_ts_filter, const string &catalog_prefix) {
	auto foj = FojJoinInfo::Parse(metadata, view_name, delta_table_names);
	string delta_where = delta_ts_filter.empty() ? "" : " WHERE " + delta_ts_filter;
	string delta_where_left = foj.DeltaWhere(metadata, view_name, foj.dt_left_name, delta_where);
	string delta_where_right = foj.DeltaWhere(metadata, view_name, foj.dt_right_name, delta_where);

	string keys_tuple = SqlUtils::JoinQuotedColumns(group_cols);
	string qdv = catalog_prefix + SqlUtils::QuoteIdentifier(SqlUtils::DeltaName(view_name));
	string affected = "SELECT DISTINCT " + keys_tuple + " FROM " + qdv + delta_where;

	auto key_group_col = FindFullOuterJoinKeyGroupColumn(group_cols, foj);
	if (!key_group_col.empty()) {
		string key_col = SqlUtils::QuoteIdentifier(key_group_col);
		string changed_keys;
		auto append_changed_keys = [&](const string &delta_table, const string &join_col, const string &where_clause) {
			if (delta_table.empty() || join_col.empty()) {
				return;
			}
			if (!changed_keys.empty()) {
				changed_keys += "\n  UNION\n  ";
			}
			string q_delta = ResolveFullOuterDeltaSource(metadata, view_name, delta_table);
			changed_keys += "SELECT DISTINCT " + SqlUtils::QuoteIdentifier(join_col) + " AS openivm_foj_key FROM " +
			                q_delta + where_clause;
		};
		append_changed_keys(foj.dt_left_name, foj.left_col, delta_where_left);
		append_changed_keys(foj.dt_right_name, foj.right_col, delta_where_right);
		if (!changed_keys.empty()) {
			affected += "\n  UNION\n  SELECT DISTINCT " + keys_tuple + " FROM (" + view_query_sql +
			            ") openivm_foj_groups WHERE openivm_foj_groups." + key_col +
			            " IN (SELECT openivm_foj_key FROM (\n  " + changed_keys + "\n  ) openivm_changed_foj_keys)";
		}
	}

	if (group_cols.size() == 1) {
		if (!foj.dt_left_name.empty()) {
			string q_dt_left = ResolveFullOuterDeltaSource(metadata, view_name, foj.dt_left_name);
			affected += "\n  UNION\n  SELECT DISTINCT " + keys_tuple + " FROM " + q_dt_left + delta_where_left;
		}
		if (!foj.dt_right_name.empty() && !foj.left_table.empty()) {
			string q_dt_right = ResolveFullOuterDeltaSource(metadata, view_name, foj.dt_right_name);
			auto left_source = metadata.GetSourceLocation(view_name, foj.dt_left_name);
			string q_left_base = SqlUtils::FullName(left_source.catalog_name, left_source.schema_name,
			                                        BaseTableNameFromDeltaKey(left_source.table_name));
			affected += "\n  UNION\n  SELECT DISTINCT " + keys_tuple + " FROM " + q_left_base + " WHERE " +
			            SqlUtils::QuoteIdentifier(foj.left_col) + " IN (SELECT DISTINCT " +
			            SqlUtils::QuoteIdentifier(foj.right_col) + " FROM " + q_dt_right + delta_where_right + ")";
		}
	}
	return affected;
}

string BuildFullOuterAffectedGroupRefresh(RefreshMetadata &metadata, const string &view_name,
                                          const vector<string> &delta_table_names, const vector<string> &group_cols,
                                          const string &data_table, const string &view_query_sql,
                                          const string &delta_ts_filter, const string &catalog_prefix,
                                          const string &recompute_alias) {
	string affected = BuildFullOuterAffectedGroupsSubquery(metadata, view_name, delta_table_names, group_cols,
	                                                       view_query_sql, delta_ts_filter, catalog_prefix);
	string null_check = SqlUtils::BuildAllNullPredicate(group_cols);
	auto affected_where = [&](const string &target) {
		return "EXISTS (SELECT 1 FROM (" + affected + "\n) _a WHERE " +
		       SqlUtils::BuildNullSafeKeyPredicate(group_cols, "_a.", target + ".") + ") OR (" + null_check + ")";
	};
	return BuildDeleteInsertRefreshSQL(data_table, view_query_sql, recompute_alias, affected_where(data_table),
	                                   affected_where(recompute_alias));
}

string BuildDeltaTimestampFilter(Connection &con, const string &view_name, bool has_ts_col,
                                 const RefreshMetadata::ViewRecord *record) {
	if (!has_ts_col) {
		return "";
	}
	// Reuse the locked attempt's watermarks only when LIMIT 1 cannot pick
	// a different timestamp. Old metadata and differing clocks use the query.
	optional<Value> common;
	if (record && !record->invalidated && record->view_name == view_name) {
		for (auto &row : record->deltas) {
			auto last = row.find("last_refresh_ts");
			if (last != row.end() && last->second.IsNull()) {
				last = row.find("last_update");
			}
			if (last == row.end() || last->second.IsNull() || last->second.type().id() != LogicalTypeId::TIMESTAMP ||
			    (common && *common != last->second)) {
				common.reset();
				break;
			}
			common = last->second;
		}
	}
	if (!common) {
		auto last_refresh_result =
		    con.Query("SELECT COALESCE(last_refresh_ts, last_update) FROM " + string(openivm::DELTA_TABLES_TABLE) +
		              " WHERE " + RefreshMetadata::ViewKeyPredicate(view_name) + " LIMIT 1");
		if (last_refresh_result->HasError() || last_refresh_result->RowCount() == 0) {
			return "";
		}
		common = last_refresh_result->Collection().GetValue(0, 0);
	}
	const auto &ts = *common;
	if (ts.IsNull()) {
		return "";
	}
	return string(openivm::TIMESTAMP_COL) + " > '" + ts.ToString() + "'::TIMESTAMP";
}

string BuildSignedMultisetDeltaInsertSQL(const string &delta_table, const string &old_source, const string &new_source,
                                         const string &statement_prefix) {
	return statement_prefix + "INSERT INTO " + delta_table + "\nSELECT *, CAST(-1 AS INTEGER), " +
	       string(openivm::UTC_NOW_SQL) + " FROM " + old_source + "\nUNION ALL\nSELECT *, CAST(1 AS INTEGER), " +
	       string(openivm::UTC_NOW_SQL) + " FROM " + new_source + ";\n";
}

SignedRowLists BuildSignedRowLists(const vector<string> &columns, const string &old_alias, const string &new_alias,
                                   SqlDialect dialect) {
	SignedRowLists lists;
	for (auto &column : columns) {
		if (!lists.columns.empty()) {
			lists.columns += ", ";
			lists.old_rows += ", ";
			lists.new_rows += ", ";
		}
		auto quoted = DialectQuoteIdent(column, dialect);
		lists.columns += quoted;
		if (column == openivm::MULTIPLICITY_COL) {
			lists.old_rows += "-1";
			lists.new_rows += '1';
		} else {
			lists.old_rows += old_alias + quoted;
			lists.new_rows += new_alias + quoted;
		}
	}
	return lists;
}

string BuildDeltaResetSQL(const string &delta_table, const string &delta_ts_filter) {
	return "DELETE FROM " + delta_table + " WHERE 1=1" + (delta_ts_filter.empty() ? "" : " AND " + delta_ts_filter) +
	       ";\n";
}

AffectedGroupSignedDelta BuildAffectedGroupSignedDelta(const string &data_table, const string &delta_table,
                                                       const vector<string> &keys, const vector<string> &columns,
                                                       const string &delta_ts_filter, const string &scratch_name,
                                                       bool persistent_scratch, SqlDialect dialect) {
	string affected_temp = SqlUtils::QuoteIdentifier(string(openivm::TEMP_TABLE_PREFIX) + "affected_" + scratch_name);
	string old_temp = SqlUtils::QuoteIdentifier(string(openivm::TEMP_TABLE_PREFIX) + "snapshot_" + scratch_name);
	auto create_scratch = [&](const string &table, const string &query) {
		string create =
		    persistent_scratch ? "DROP TABLE IF EXISTS " + table + ";\nCREATE TABLE " : "CREATE TEMP TABLE ";
		return create + table + " AS " + query + ";\n";
	};
	auto rows = BuildSignedRowLists(columns, "openivm_old.", "openivm_new.", dialect);
	string delta_where = delta_ts_filter.empty() ? "" : " WHERE " + delta_ts_filter;
	string insert_into = "INSERT INTO " + delta_table + " (" + rows.columns + ") SELECT ";
	AffectedGroupSignedDelta result;
	result.snapshot =
	    create_scratch(affected_temp, "SELECT DISTINCT " + SqlUtils::JoinQuotedColumns(keys, dialect) + " FROM " +
	                                      delta_table + delta_where) +
	    create_scratch(old_temp,
	                   "SELECT openivm_data.* FROM " + data_table + " openivm_data WHERE EXISTS (SELECT 1 FROM " +
	                       affected_temp + " openivm_aff WHERE " +
	                       SqlUtils::BuildNullSafeKeyPredicate(keys, "openivm_aff.", "openivm_data.", dialect) + ")");
	result.publish = BuildDeltaResetSQL(delta_table, delta_ts_filter) + insert_into + rows.old_rows + " FROM " +
	                 old_temp + " openivm_old;\n" + insert_into + rows.new_rows + " FROM " + data_table +
	                 " openivm_new WHERE EXISTS (SELECT 1 FROM " + affected_temp + " openivm_aff WHERE " +
	                 SqlUtils::BuildNullSafeKeyPredicate(keys, "openivm_aff.", "openivm_new.", dialect) +
	                 ");\nDROP TABLE " + old_temp + ";\nDROP TABLE " + affected_temp + ";\n";
	return result;
}

// The same affected-row predicate applies to the old snapshot, recomputed rows,
// and deletion target. Use one alias so callers cannot accidentally scope them differently.
string BuildSnapshotDeltaRefreshSQL(const string &data_table, const string &query, const string &delta_table,
                                    const string &old_table, const string &new_table, const string &filter,
                                    bool use_data_modifying_ctes, SqlDialect dialect) {
	string predicate = " openivm_target\nWHERE " + filter;
	if (use_data_modifying_ctes) {
		auto deleted = SqlUtils::QuoteIdentifier("openivm_deleted_" + SqlUtils::LastIdentifierPart(old_table));
		auto inserted = SqlUtils::QuoteIdentifier("openivm_inserted_" + SqlUtils::LastIdentifierPart(new_table));
		// Snapshot both row sets before deletion. DML CTEs expose their one-row Count result,
		// so dependencies also execute when a modification affects no rows.
		string prefix = "WITH " + old_table + " AS MATERIALIZED (SELECT * FROM " + data_table + predicate + "),\n" +
		                new_table + " AS MATERIALIZED (SELECT * FROM (" + query + ")" + predicate + "),\n" + deleted +
		                " AS MATERIALIZED (DELETE FROM " + data_table +
		                " AS openivm_target USING (SELECT count(*) FROM " + old_table +
		                ") openivm_old_ready, (SELECT count(*) FROM " + new_table + ") openivm_new_ready WHERE " +
		                filter + "),\n" + inserted + " AS MATERIALIZED (INSERT INTO " + data_table +
		                " SELECT openivm_new.* FROM " + new_table + " openivm_new CROSS JOIN " + deleted + ")\n";
		auto after_insert = [&](const string &rows) {
			return "(SELECT openivm_rows.* FROM " + rows + " openivm_rows CROSS JOIN " + inserted + ") openivm_rows";
		};
		OPENIVM_DEBUG_PRINT("[SNAPSHOT REFRESH] Using data-modifying CTEs for %s\n", data_table.c_str());
		return BuildSignedMultisetDeltaInsertSQL(delta_table, after_insert(old_table), after_insert(new_table), prefix);
	}
	const string create = dialect == SqlDialect::SPARK ? "CREATE TABLE " : "CREATE OR REPLACE TEMP TABLE ";
	return create + old_table + " AS\nSELECT * FROM " + data_table + predicate + ";\n" + create + new_table +
	       " AS\nSELECT * FROM (" + query + ")" + predicate + ";\n" + "DELETE FROM " + data_table + " AS" + predicate +
	       ";\n" + "INSERT INTO " + data_table + "\nSELECT * FROM " + new_table + ";\n" +
	       BuildSignedMultisetDeltaInsertSQL(delta_table, old_table, new_table) + "DROP TABLE IF EXISTS " + old_table +
	       ";\nDROP TABLE IF EXISTS " + new_table + ";\n";
}

string QualifySparkRefreshStage(const string &stage, const string &data_table, SqlDialect dialect) {
	if (stage.empty() || dialect != SqlDialect::SPARK) {
		return stage;
	}
	// Split statements need a persistent relation in the backing table's namespace.
	auto parts = SqlUtils::ParseQualifiedIdentifier(data_table);
	parts.back() = NewCompilationId(SqlUtils::LastIdentifierPart(stage));
	return StringUtil::Join(parts, parts.size(), ".",
	                        [&](const string &name) { return DialectQuoteIdent(name, dialect); });
}

string BuildRefreshStageSQL(const string &table, const string &query, SqlDialect dialect) {
	// Create can fail on a collision without deleting the existing relation.
	string create = dialect == SqlDialect::SPARK ? "CREATE TABLE " : "CREATE OR REPLACE TEMP TABLE ";
	return create + table + " AS\n" + query + ";\n\n";
}

string BuildAffectedKeyRefreshSQL(const string &data_table, const string &view_query_sql,
                                  const string &affected_subquery, const string &target_alias,
                                  const string &recompute_alias, const string &affected_alias,
                                  const string &target_match, const string &recompute_match,
                                  const string &affected_temp_table, const vector<string> &upsert_keys,
                                  const string &recompute_stage, RefreshPublicationScope *publication_scope,
                                  const vector<string> &upsert_columns, SqlDialect dialect, bool replace_affected_table,
                                  const vector<LogicalType> &upsert_column_types) {
	auto recompute_temp_table = QualifySparkRefreshStage(recompute_stage, data_table, dialect);
	string affected_block = "(\n" + affected_subquery + "\n)";
	string affected_source = affected_temp_table.empty() ? affected_block : affected_temp_table;
	string delete_where =
	    "EXISTS (\n  SELECT 1 FROM " + affected_source + " AS " + affected_alias + " WHERE " + target_match + "\n)";
	string insert_where =
	    "EXISTS (\n  SELECT 1 FROM " + affected_source + " AS " + affected_alias + " WHERE " + recompute_match + "\n)";

	string result;
	if (!affected_temp_table.empty()) {
		result = replace_affected_table || dialect == SqlDialect::SPARK
		             ? BuildRefreshStageSQL(affected_temp_table, affected_subquery, dialect)
		             : "CREATE TEMP TABLE " + affected_temp_table + " AS\n" + affected_subquery + ";\n\n";
	}
	if (!upsert_keys.empty() && !recompute_temp_table.empty()) {
		// Upsert form, for data tables carrying a UNIQUE index. Materialize the recomputed rows for
		// the affected groups ONCE (the recompute is the expensive part), then:
		//   1. delete only the affected groups that no longer produce a row (a group can disappear
		//      entirely, e.g. when every preserved-side row for it is deleted), and
		//   2. upsert the survivors.
		// The two key sets are disjoint for non-NULL keys, so those are not deleted and re-inserted
		// in the same transaction. NULL-containing keys do not conflict in the UNIQUE index and must
		// be removed explicitly before the upsert to avoid duplicate groups.
		string keep_match =
		    SqlUtils::BuildNullSafeKeyPredicate(upsert_keys, "openivm_keep.", target_alias + ".", dialect);
		string nullable_key = SqlUtils::BuildAnyNullPredicate(upsert_keys, target_alias + ".", dialect);
		result += BuildRefreshStageSQL(
		    recompute_temp_table,
		    "SELECT * FROM (" + view_query_sql + ") " + recompute_alias + "\nWHERE " + insert_where, dialect);
		result += "DELETE FROM " + data_table + " AS " + target_alias + "\nWHERE " + delete_where + "\n  AND ((" +
		          nullable_key + ")\n    OR NOT EXISTS (\n  SELECT 1 FROM " + recompute_temp_table +
		          " AS openivm_keep WHERE " + keep_match + "\n));\n\n";
		result += SqlUtils::BuildKeyedUpsertSQL(data_table, recompute_temp_table, upsert_keys, upsert_columns, dialect);
		result += SqlUtils::BuildRecomputedKeySignFixupSQL(data_table, recompute_temp_table, upsert_keys,
		                                                   upsert_columns, upsert_column_types);
		result += "\nDROP TABLE IF EXISTS " + recompute_temp_table + ";\n";
	} else if (dialect == SqlDialect::DUCKDB) {
		// Joins, not EXISTS: refreshes run without the deliminator, which a correlated subquery needs.
		auto affected = affected_source + " AS " + affected_alias;
		result += "DELETE FROM " + data_table + " AS " + target_alias + "\nUSING " + affected + "\nWHERE " +
		          target_match + ";\n\nINSERT INTO " + data_table + "\n";
		if (recompute_match.empty()) {
			if (affected_temp_table.empty() || view_query_sql != "SELECT * FROM temp.main." + affected_temp_table) {
				throw InternalException("An unfiltered replacement must read the affected stage itself");
			}
			result += view_query_sql + ";\n";
		} else {
			result += "SELECT * FROM (" + view_query_sql + ") " + recompute_alias + "\nSEMI JOIN " + affected + " ON " +
			          recompute_match + ";\n";
		}
	} else {
		result += "DELETE FROM " + data_table + " AS " + target_alias + "\nWHERE " + delete_where + ";\n\n" +
		          "INSERT INTO " + data_table + "\nSELECT * FROM (" + view_query_sql + ") " + recompute_alias +
		          "\nWHERE " + insert_where + ";\n";
	}
	if (!affected_temp_table.empty()) {
		auto cleanup = "\nDROP TABLE IF EXISTS " + affected_temp_table + ";\n";
		if (publication_scope) {
			publication_scope->rows = affected_temp_table;
			publication_scope->cleanup_sql = cleanup;
		} else {
			result += cleanup;
		}
	}
	return result;
}

string StripOpenIVMDataPrefix(const string &name) {
	static const string data_prefix(openivm::DATA_TABLE_PREFIX);
	string last = SqlUtils::LastIdentifierPart(name);
	if (last.size() > data_prefix.size() && last.rfind(data_prefix, 0) == 0) {
		return last.substr(data_prefix.size());
	}
	return last;
}

static bool ProjectionSourceNameMatches(const DuckLakeSourceSpec &spec, const string &table_name) {
	auto parts = ParseLineageSourceName(table_name, spec.loc.table_name);
	if (!MatchesSourceLocation(parts, spec.loc.catalog_name, spec.loc.schema_name, false)) {
		return false;
	}
	return StringUtil::CIEquals(StripOpenIVMDataPrefix(spec.metadata_key), StripOpenIVMDataPrefix(table_name)) ||
	       StringUtil::CIEquals(StripOpenIVMDataPrefix(spec.loc.table_name), StripOpenIVMDataPrefix(table_name));
}

const DuckLakeSourceSpec *FindDuckLakeSourceSpec(const vector<DuckLakeSourceSpec> &specs, const string &table_name) {
	for (auto &spec : specs) {
		if (ProjectionSourceNameMatches(spec, table_name)) {
			return &spec;
		}
	}
	return nullptr;
}

bool BuildDuckLakeSourceSpecs(RefreshMetadata &metadata, const RefreshTarget &target,
                              const vector<string> &delta_table_names, vector<DuckLakeSourceSpec> &specs) {
	const auto &view_name = target.view_name;
	for (auto &dt : delta_table_names) {
		if (!metadata.IsDuckLakeTable(view_name, dt)) {
			return false;
		}
		DuckLakeSourceSpec spec;
		spec.metadata_key = dt;
		spec.loc = ResolveDuckLakeSourceLocation(metadata, target, dt);
		spec.old_snap = metadata.GetLastSnapshotId(view_name, dt);
		spec.current_snap = metadata.GetDuckLakeSourceSnapshot(spec.loc.catalog_name);
		if (spec.loc.catalog_name.empty() || spec.loc.schema_name.empty() || spec.loc.table_name.empty() ||
		    spec.old_snap < 0 || spec.current_snap < 0) {
			return false;
		}
		specs.push_back(std::move(spec));
	}
	return !specs.empty();
}

// A DOUBLE SUM is order independent only under a separate exactness proof:
// integer terms with total absolute mass <= 2^53 have exact partial sums.
bool CanRepairDuckLakeGroups(Connection &con, const DuckLakeSourceSpec &source, const string &exact_sum_input,
                             string check) {
	auto table = SqlUtils::FullName(source.loc.catalog_name, source.loc.schema_name, source.loc.table_name);
	if (!exact_sum_input.empty()) {
		auto value = SqlUtils::QuoteIdentifier(exact_sum_input);
		check += " AND COUNT(*) FILTER (WHERE " + value + " IS NOT NULL AND (NOT isfinite(" + value + ") OR trunc(" +
		         value + ") <> " + value + " OR abs(" + value +
		         ") > 9007199254740992)) = 0"
		         " AND COALESCE(SUM(ABS(TRY_CAST(" +
		         value + " AS BIGINT)::HUGEINT)), 0) <= 9007199254740992";
	}
	auto result =
	    con.Query("SELECT " + check + " FROM " + table + " AT (VERSION => " + to_string(source.current_snap) + ")");
	return !result->HasError() && result->RowCount() == 1 && result->Collection().GetValue(0, 0).GetValue<bool>();
}

string BuildDuckLakeChangedValuesSQL(const DuckLakeSourceSpec &spec, const string &source_col,
                                     const string &source_cast, const string &output_col) {
	string source_expr = SqlUtils::ApplyCastSpec(SqlUtils::QuoteIdentifier(source_col), source_cast);
	auto projection = source_expr + " AS " + SqlUtils::QuoteIdentifier(output_col);
	if (!spec.key_feed.empty()) {
		return "(SELECT " + projection + " FROM " + spec.key_feed + ")";
	}
	return "(" +
	       SqlUtils::DuckLakeChangesSQL(projection, spec.loc.catalog_name, spec.loc.schema_name, spec.loc.table_name,
	                                    spec.old_snap, spec.current_snap) +
	       ")";
}

static string BuildProjectionLineageArmSQL(const RefreshMetadata::ProjectionKeyLineageArm &arm,
                                           const vector<DuckLakeSourceSpec> &specs, const string &output_col,
                                           bool current_snapshot) {
	auto *source_spec = FindDuckLakeSourceSpec(specs, arm.source);
	if (!source_spec) {
		return "";
	}
	string sql = BuildDuckLakeChangedValuesSQL(*source_spec, arm.source_col, "", "openivm_lineage_key");
	for (auto &step : arm.steps) {
		auto *lookup_spec = FindDuckLakeSourceSpec(specs, step.table);
		if (!lookup_spec) {
			return "";
		}
		string lookup_table = SqlUtils::FullName(lookup_spec->loc.catalog_name, lookup_spec->loc.schema_name,
		                                         lookup_spec->loc.table_name);
		int64_t snapshot = current_snapshot ? lookup_spec->current_snap : lookup_spec->old_snap;
		sql = "SELECT l." + SqlUtils::QuoteIdentifier(step.lookup_out) + " AS openivm_lineage_key FROM (" + sql +
		      ") c JOIN (SELECT * FROM " + lookup_table + " AT (VERSION => " + to_string(snapshot) + ")) l ON l." +
		      SqlUtils::QuoteIdentifier(step.lookup_col) + " IS NOT DISTINCT FROM c.openivm_lineage_key";
	}
	return "SELECT openivm_lineage_key AS " + SqlUtils::QuoteIdentifier(output_col) + " FROM (" + sql + ") openivm_k";
}

bool TryBuildDuckLakeProjectionKeyRefresh(RefreshMetadata &metadata, const RefreshTarget &target,
                                          const vector<string> &delta_table_names, const string &data_table,
                                          const string &view_query_sql, string &upsert_query,
                                          optional_ptr<const DeltaActivityResult> activity,
                                          RefreshPublicationScope *publication_scope) {
	const auto &view_name = target.view_name;
	RefreshMetadata::ProjectionKeyLineage lineage;
	if (!metadata.GetProjectionKeyLineage(view_name, lineage)) {
		return false;
	}

	vector<DuckLakeSourceSpec> specs;
	if (!BuildDuckLakeSourceSpecs(metadata, target, delta_table_names, specs)) {
		return false;
	}
	auto *key_spec = FindDuckLakeSourceSpec(specs, lineage.key_source);
	if (!key_spec) {
		return false;
	}
	// Binding a current publication exposes the physical key table. Keep the
	// signed join delta that the original published scan would have used.
	auto key_source = DuckLakeSourceActivity(activity, *key_spec);
	if (key_source && !key_source->current_publication.empty()) {
		return false;
	}

	vector<string> arms;
	for (auto &arm : lineage.arms) {
		// A lookup arm also reads the keys its lookups mapped to at the old snapshot.
		arms.push_back(BuildProjectionLineageArmSQL(arm, specs, lineage.output_col, true));
		if (!arm.steps.empty()) {
			arms.push_back(BuildProjectionLineageArmSQL(arm, specs, lineage.output_col, false));
		}
	}
	if (arms.empty() || std::any_of(arms.begin(), arms.end(), [](const string &arm) { return arm.empty(); })) {
		return false;
	}

	string union_sql = StringUtil::Join(arms, " UNION ALL ");
	string qkey = SqlUtils::QuoteIdentifier(lineage.output_col);
	string affected_sql = "SELECT DISTINCT " + qkey + " FROM (" + union_sql + ") openivm_projection_keys";
	string temp_affected = SqlUtils::QuoteIdentifier(string(openivm::TEMP_TABLE_PREFIX) + "affected_" + view_name);
	string key_table =
	    SqlUtils::FullName(key_spec->loc.catalog_name, key_spec->loc.schema_name, key_spec->loc.table_name);
	string replacement = "(SELECT * FROM " + key_table + " openivm_key_source WHERE EXISTS (SELECT 1 FROM " +
	                     temp_affected + " openivm_aff WHERE openivm_aff." + qkey +
	                     " IS NOT DISTINCT FROM openivm_key_source." + SqlUtils::QuoteIdentifier(lineage.key_col) +
	                     "))";
	bool replaced = false;
	string pushed_query = SqlUtils::ReplaceTableReferenceOccurrence(view_query_sql, key_table, lineage.key_occurrence,
	                                                                replacement, replaced);
	if (!replaced || pushed_query == view_query_sql) {
		return false;
	}

	string target_alias = "openivm_delete_target";
	string target_match = "openivm_aff." + qkey + " IS NOT DISTINCT FROM " + target_alias + "." + qkey;
	upsert_query = "CREATE OR REPLACE TEMP TABLE " + temp_affected + " AS\n" + affected_sql + ";\n\n";
	upsert_query += "DELETE FROM " + data_table + " AS " + target_alias + "\nWHERE EXISTS (SELECT 1 FROM " +
	                temp_affected + " openivm_aff WHERE " + target_match + ");\n\n";
	upsert_query += "INSERT INTO " + data_table + "\n" + pushed_query + ";\n\n";
	if (publication_scope) {
		publication_scope->columns = {lineage.output_col};
		publication_scope->rows = temp_affected;
		publication_scope->cleanup_sql = "DROP TABLE IF EXISTS " + temp_affected + ";\n";
	} else {
		upsert_query += "DROP TABLE IF EXISTS " + temp_affected + ";\n";
	}
	OPENIVM_DEBUG_PRINT("[UPSERT] Compiling SIMPLE_PROJECTION DuckLake affected-key refresh (%s via %s[%llu])\n",
	                    lineage.output_col.c_str(), lineage.key_source.c_str(),
	                    static_cast<unsigned long long>(lineage.key_occurrence));
	return true;
}

bool IsEmptyDeltaPlan(LogicalOperator *op) {
	if (!op) {
		return false;
	}
	switch (op->type) {
	case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
		return true;
	case LogicalOperatorType::LOGICAL_INSERT:
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_LIMIT:
	case LogicalOperatorType::LOGICAL_ORDER_BY:
	case LogicalOperatorType::LOGICAL_DISTINCT:
		return op->children.size() == 1 && IsEmptyDeltaPlan(op->children[0].get());
	case LogicalOperatorType::LOGICAL_UNION:
		return !op->children.empty() &&
		       std::all_of(op->children.begin(), op->children.end(),
		                   [](const unique_ptr<LogicalOperator> &child) { return IsEmptyDeltaPlan(child.get()); });
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
		auto &agg = op->Cast<LogicalAggregate>();
		return !agg.groups.empty() && op->children.size() == 1 && IsEmptyDeltaPlan(op->children[0].get());
	}
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_JOIN:
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
	case LogicalOperatorType::LOGICAL_ANY_JOIN: {
		if (op->children.size() != 2) {
			return false;
		}
		auto *join = dynamic_cast<LogicalJoin *>(op);
		if (!join || join->join_type == JoinType::INNER || op->type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
			return IsEmptyDeltaPlan(op->children[0].get()) || IsEmptyDeltaPlan(op->children[1].get());
		}
		if (join->join_type == JoinType::LEFT) {
			return IsEmptyDeltaPlan(op->children[0].get());
		}
		if (join->join_type == JoinType::RIGHT) {
			return IsEmptyDeltaPlan(op->children[1].get());
		}
		if (join->join_type == JoinType::OUTER) {
			return IsEmptyDeltaPlan(op->children[0].get()) && IsEmptyDeltaPlan(op->children[1].get());
		}
		return false;
	}
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE: {
		return !op->children.empty() && IsEmptyDeltaPlan(op->children[0].get());
	}
	default:
		return false;
	}
}

static string NullLiteralForDialect(const LogicalType &type, SqlDialect dialect) {
	if (dialect != SqlDialect::SPARK) {
		return "NULL::" + type.ToString();
	}
	switch (type.id()) {
	case LogicalTypeId::DECIMAL:
		return "CAST(NULL AS " + type.ToString() + ")";
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::VARCHAR:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIMESTAMP:
		return "CAST(NULL AS " + LogicalTypeIdToString(type.id()) + ")";
	default:
		return "CAST(NULL AS STRING)";
	}
}

string BuildEmptyDeltaInsert(const string &insert_target, const vector<string> &column_names,
                             const vector<LogicalType> &column_types, SqlDialect dialect) {
	string sql = "INSERT INTO " + insert_target + " SELECT ";
	for (size_t i = 0; i < column_names.size(); i++) {
		if (i > 0) {
			sql += ", ";
		}
		auto type = i < column_types.size() ? column_types[i] : LogicalType::VARCHAR;
		sql += NullLiteralForDialect(type, dialect);
	}
	sql += " WHERE false;\n";
	return sql;
}

string BuildCompactDeltaViewSQL(const string &view_name, const string &delta_view_name,
                                const vector<string> &column_names, const string &delta_ts_filter,
                                const RowIdentity &identity) {
	auto data_columns = SqlUtils::WithoutMultiplicity(column_names);
	if (data_columns.empty()) {
		return "";
	}

	auto quote = [&](const string &name) {
		return SqlUtils::QuoteIdentifier(name, identity.dialect);
	};
	string col_list = SqlUtils::JoinQuotedColumns(column_names, identity.dialect);
	// Collation-equal strings group by their bytes instead (RowIdentity).
	auto types = identity.TypesOf(column_names);
	string data_select = identity.GroupedSelect(column_names, types, "", quote);
	string group_by = identity.KeyList(column_names, types, "", quote);

	string where_clause = delta_ts_filter.empty() ? "" : " WHERE " + delta_ts_filter;
	string temp_name = string(openivm::TEMP_TABLE_PREFIX) + "compact_" + view_name;
	string qtemp = SqlUtils::QuoteIdentifier(temp_name);
	string qmul = SqlUtils::QuoteIdentifier(string(openivm::MULTIPLICITY_COL));

	string sql;
	sql += "CREATE TEMP TABLE " + qtemp + " AS SELECT " + data_select + ", SUM(" + qmul + ")::INTEGER AS " + qmul +
	       " FROM " + delta_view_name + where_clause + " GROUP BY " + group_by + " HAVING SUM(" + qmul + ") <> 0;\n";
	sql += "DELETE FROM " + delta_view_name + where_clause + ";\n";
	sql += "INSERT INTO " + delta_view_name + " (" + col_list + ") SELECT " + col_list + " FROM " + qtemp + ";\n";
	sql += "DROP TABLE " + qtemp + ";\n";
	return sql;
}

static string ResolveDuckLakeCatalogName(Connection &con, const string &view_catalog_name,
                                         const string &attached_db_catalog_name) {
	if (!attached_db_catalog_name.empty()) {
		return attached_db_catalog_name;
	}
	RefreshMetadata metadata(con);
	if (!view_catalog_name.empty() && view_catalog_name != "memory" && metadata.IsDuckLakeCatalog(view_catalog_name)) {
		return view_catalog_name;
	}
	auto ducklake_catalogs = MetadataLocator::AttachedCatalogs(*con.context->db, "ducklake");
	if (ducklake_catalogs.size() == 1) {
		return ducklake_catalogs[0].name;
	}
	if (ducklake_catalogs.size() > 1) {
		throw Exception(ExceptionType::CATALOG,
		                "Could not resolve DuckLake catalog unambiguously; pass the materialized view catalog "
		                "explicitly or use PRAGMA refresh_options");
	}
	throw Exception(ExceptionType::CATALOG, "Could not resolve attached DuckLake catalog");
}

string SnapshotDeltaWatermarkSQL(const string &delta_table_sql) {
	// A caller snapshot can miss newer commits; an empty scan must leave the cursor in place.
	return "GREATEST(last_update, (SELECT MAX(" + string(openivm::TIMESTAMP_COL) +
	       ") + INTERVAL '1 microsecond' FROM " + delta_table_sql + "))";
}

string BuildRecomputeQuery(RefreshMetadata &metadata, const string &view_name, const string &view_query_sql,
                           const string &ducklake_checkpoints, const vector<string> &upsert_columns,
                           const vector<LogicalType> &upsert_types, bool cross_system, bool caller_transaction,
                           SqlDialect dialect, const string &attached_catalog, const string &attached_schema,
                           const string &catalog_prefix, const string &metadata_prefix, string *out_post_meta,
                           vector<string> *deferred_cleanup, const vector<string> &delta_metadata_tables,
                           const string &data_catalog, const string &shared_data_table) {
	// Indexed keys cannot be deleted and reinserted in the same on-disk transaction.
	// Non-indexable group keys use the ordinary DELETE/INSERT full-refresh form.
	string query =
	    (shared_data_table.empty()
	         ? CompileFullRecompute(view_name, view_query_sql, catalog_prefix, false,
	                                upsert_columns.empty() ? vector<string>() : metadata.GetGroupColumns(view_name),
	                                upsert_columns, upsert_types)
	         : SqlUtils::BuildFullRecomputeSQL(shared_data_table, view_query_sql, {}, "", upsert_columns, {}, true)) +
	    "\n";
	auto delta_metadata_table = metadata_prefix + SqlUtils::QuoteIdentifier(openivm::DELTA_TABLES_TABLE);
	const auto update_prefix = "UPDATE " + delta_metadata_table + " SET last_update = ";
	const bool duckdb = dialect == SqlDialect::DUCKDB;
	// A full refresh that can attest its binding needs a new data generation even when
	// an explicit transaction cannot advance the source watermark.
	const auto refresh_time_sql = duckdb && !metadata.GetFullRefreshPlan(view_name).IsNull()
	                                  ? ", last_refresh_ts = " + string(openivm::UTC_NOW_SQL)
	                                  : "";
	string update_ts_sql;
	if (!caller_transaction) {
		update_ts_sql = update_prefix + openivm::UTC_NOW_SQL + refresh_time_sql + " WHERE " +
		                RefreshMetadata::ViewKeyPredicate(view_name, "view_name", dialect) + ";\n";
	}

	string delta_cleanup;
	for (auto &dt : metadata.GetDeltaTables(view_name)) {
		if (metadata.IsDuckLakeTable(view_name, dt)) {
			continue;
		}
		string resolved = metadata.ResolveDeltaQualifiedName(view_name, dt, attached_catalog, attached_schema);
		if (caller_transaction) {
			update_ts_sql += update_prefix + SnapshotDeltaWatermarkSQL(resolved) + refresh_time_sql + " WHERE " +
			                 RefreshMetadata::DeltaSourceKeyPredicate(view_name, dt, dialect) + ";\n";
		}
		// Consumers are keyed by the source; the physical delta may sit in an internal schema.
		auto source = metadata.GetSourceLocation(view_name, dt, attached_catalog, attached_schema);
		auto source_schema = source.schema_name.empty() ? string(DEFAULT_SCHEMA) : source.schema_name;
		delta_cleanup += RefreshMetadata::BuildDeltaCleanupSQL(
		    resolved, dt, delta_metadata_table, deferred_cleanup, delta_metadata_tables, source.catalog_name,
		    source.catalog_name.empty() ? string() : source_schema, data_catalog, duckdb, dialect);
	}

	update_ts_sql += ducklake_checkpoints;
	if (!cross_system) {
		query += update_ts_sql;
	} else if (out_post_meta) {
		*out_post_meta += update_ts_sql;
	}
	return query + "\n" + delta_cleanup;
}

struct FullOuterScopeRelation {
	string reference;
	string query;
	vector<string> columns;
	bool has_aggregate;
};

static unique_ptr<SelectStatement> ParseScopeQuery(const string &sql) {
	auto parser = Parser::GetBuiltinParser();
	parser.ParseQuery(sql);
	D_ASSERT(parser.statements.size() == 1 && parser.statements[0]->type == StatementType::SELECT_STATEMENT);
	return unique_ptr_cast<SQLStatement, SelectStatement>(std::move(parser.statements[0]));
}

static FullOuterScopeRelation ReadScopeRelation(const SelectNode &view,
                                                const RefreshMetadata::FullOuterScopeSource &source) {
	auto input = make_uniq<SelectNode>();
	input->select_list.push_back(make_uniq<StarExpression>());
	bool has_aggregate = false;
	for (auto &entry : view.cte_map.map) {
		input->cte_map.map[entry.first] = entry.second->Copy();
		auto &info = *entry.second;
		if (info.query_node->type == QueryNodeType::SELECT_NODE) {
			has_aggregate |= !info.query_node->Cast<SelectNode>().groups.group_expressions.empty();
		}
		auto key = std::find(info.aliases.begin(), info.aliases.end(), Identifier(source.key_column));
		if (key == info.aliases.end() || key == info.aliases.begin() ||
		    info.query_node->type != QueryNodeType::SELECT_NODE) {
			continue;
		}
		auto &select = info.query_node->Cast<SelectNode>();
		// AddScopePresence appends the marker immediately before its key.
		// The local key is not propagated through ancestor UNIONs, so its
		// alias stays unique even when LPTS renames the propagated marker.
		auto position = idx_t(key - info.aliases.begin()) - 1;
		if (position >= select.select_list.size()) {
			continue;
		}
		const ParsedExpression *marker_expression = select.select_list[position].get();
		// DuckDB parses the SQL literal TRUE as CAST('t' AS BOOLEAN).
		while (marker_expression->GetExpressionClass() == ExpressionClass::CAST) {
			marker_expression = &marker_expression->Cast<CastExpression>().Child();
		}
		if (marker_expression->GetExpressionClass() != ExpressionClass::CONSTANT) {
			continue;
		}
		auto ref = make_uniq<BaseTableRef>();
		ref->SetTable(Identifier(entry.first));
		input->from_table = std::move(ref);
		return {entry.first.GetIdentifierName(), input->ToString(), IdentifiersToStrings(info.aliases), has_aggregate};
	}
	throw InternalException("Missing FULL JOIN input for presence column '%s'", source.presence_column);
}

static string ReplaceScopeInputs(string query, const vector<RefreshMetadata::FullOuterScopeInput> &inputs,
                                 const vector<string> &rows) {
	vector<idx_t> order;
	for (idx_t i = 0; i < inputs.size(); i++) {
		order.push_back(i);
	}
	// Substitutions may contain the same base table (e.g. an old-state scan).
	// Replace later occurrences first so self-join indices remain stable.
	std::sort(order.begin(), order.end(), [&](idx_t left, idx_t right) {
		if (StringUtil::CIEquals(inputs[left].table, inputs[right].table)) {
			return inputs[left].occurrence > inputs[right].occurrence;
		}
		return StringUtil::Lower(inputs[left].table) < StringUtil::Lower(inputs[right].table);
	});
	for (auto index : order) {
		bool replaced = false;
		query = SqlUtils::ReplaceTableReferenceOccurrence(query, inputs[index].table, inputs[index].occurrence,
		                                                  rows[index], replaced);
		if (!replaced) {
			throw InternalException("Missing FULL JOIN source occurrence for '%s'", inputs[index].table);
		}
	}
	return query;
}

struct FullOuterScopeRows {
	string current;
	string previous;
	string delta;
};

static FullOuterScopeRows ReadScopeRows(RefreshMetadata &metadata, const string &view_name,
                                        const vector<string> &delta_table_names, const string &query,
                                        const RefreshMetadata::FullOuterScopeInput &input,
                                        const string &delta_ts_filter) {
	auto name = FindSourceDeltaName(metadata, view_name, delta_table_names, input.table);
	if (name.empty()) {
		throw InternalException("Missing FULL JOIN delta source for '%s'", input.table);
	}
	auto current = SqlUtils::FindTableReferenceOccurrence(query, input.table, input.occurrence);
	if (metadata.IsDuckLakeTable(view_name, name)) {
		auto snapshot = metadata.GetLastSnapshotId(view_name, name);
		if (snapshot < 0) {
			throw InternalException("Missing FULL JOIN snapshot for '%s'", input.table);
		}
		return {current, current + " AT (VERSION => " + to_string(snapshot) + ")",
		        ResolveFullOuterDeltaSource(metadata, view_name, name)};
	}
	auto delta = metadata.ResolveDeltaQualifiedName(view_name, name);
	return {current, SqlUtils::BuildPreviousSourceRowsSQL(current, delta, delta_ts_filter),
	        BuildStandardDeltaRowsSQL(delta, "", delta_ts_filter)};
}

static string BuildScopeChanges(const FullOuterScopeRelation &relation,
                                const RefreshMetadata::FullOuterScopeSource &source,
                                const vector<FullOuterScopeRows> &rows, const string (&endpoints)[2]) {
	if (relation.has_aggregate) {
		// DISTINCT is non-linear: aggregating raw delta rows invents support
		// counts and drops groups when intersected with an actual endpoint.
		auto current = "SELECT * FROM (" + endpoints[0] + ") openivm_scope_current";
		auto previous = "SELECT * FROM (" + endpoints[1] + ") openivm_scope_previous";
		return "((" + current + " EXCEPT ALL " + previous + ") UNION ALL (" + previous + " EXCEPT ALL " + current +
		       "))";
	}
	vector<string> terms;
	// A term reads one changed occurrence. Other inputs use each real endpoint,
	// preserving both old and new match/NULL-padding states without inventing a
	// union state in which a deleted row can hide a newly unmatched row.
	for (idx_t changed = 0; changed < rows.size(); changed++) {
		for (idx_t endpoint = 0; endpoint < (rows.size() == 1 ? 1 : 2); endpoint++) {
			vector<string> replacements;
			for (idx_t i = 0; i < rows.size(); i++) {
				replacements.push_back(i == changed    ? rows[i].delta
				                       : endpoint == 0 ? rows[i].current
				                                       : rows[i].previous);
			}
			auto query = ReplaceScopeInputs(relation.query, source.inputs, replacements);
			terms.push_back("SELECT * FROM (" + query + ") openivm_scope_changed WHERE " +
			                SqlUtils::QuoteIdentifier(relation.columns[source.inputs[changed].presence_index]) +
			                " IS TRUE");
		}
	}
	return "(" + StringUtil::Join(terms, " UNION ALL ") + ")";
}

static string ReadScopePredicate(const SelectNode &view, const FullOuterScopeRelation (&relations)[2]) {
	for (auto &entry : view.cte_map.map) {
		if (entry.second->query_node->type != QueryNodeType::SELECT_NODE) {
			continue;
		}
		auto &select = entry.second->query_node->Cast<SelectNode>();
		if (select.from_table->type != TableReferenceType::JOIN) {
			continue;
		}
		auto &join = select.from_table->Cast<JoinRef>();
		if (join.left->type == TableReferenceType::BASE_TABLE && join.right->type == TableReferenceType::BASE_TABLE &&
		    join.left->Cast<BaseTableRef>().Table().GetIdentifierName() == relations[0].reference &&
		    join.right->Cast<BaseTableRef>().Table().GetIdentifierName() == relations[1].reference) {
			D_ASSERT(join.condition);
			return join.condition->ToString();
		}
	}
	throw InternalException("Missing relational FULL JOIN scope predicate");
}

static string BuildNestedFullOuterKeys(RefreshMetadata &metadata, const string &view_name,
                                       const vector<string> &delta_table_names, const string &view_query_sql,
                                       const string &delta_ts_filter) {
	auto scopes = metadata.GetFullOuterScopes(view_name);
	if (scopes.empty()) {
		return "";
	}
	auto statement = ParseScopeQuery(view_query_sql);
	auto &view = statement->node->Cast<SelectNode>();
	vector<string> terms;
	for (auto &scope : scopes) {
		FullOuterScopeRelation relations[2] {ReadScopeRelation(view, scope.left), ReadScopeRelation(view, scope.right)};
		auto predicate = ReadScopePredicate(view, relations);
		vector<FullOuterScopeRows> rows[2];
		string endpoints[2][2];
		for (idx_t side = 0; side < 2; side++) {
			auto &source = side == 0 ? scope.left : scope.right;
			vector<string> previous_inputs;
			for (auto &input : source.inputs) {
				rows[side].push_back(ReadScopeRows(metadata, view_name, delta_table_names, relations[side].query, input,
				                                   delta_ts_filter));
				previous_inputs.push_back(rows[side].back().previous);
			}
			endpoints[side][0] = relations[side].query;
			endpoints[side][1] = ReplaceScopeInputs(relations[side].query, source.inputs, previous_inputs);
		}
		for (idx_t side = 0; side < 2; side++) {
			auto &source = side == 0 ? scope.left : scope.right;
			auto changed = BuildScopeChanges(relations[side], source, rows[side], endpoints[side]);
			for (idx_t padded_side = 0; padded_side < 2; padded_side++) {
				auto candidate = SqlUtils::QuoteIdentifier(relations[padded_side].reference);
				auto opposite = SqlUtils::QuoteIdentifier(relations[1 - padded_side].reference);
				vector<string> unmatched;
				for (idx_t endpoint = 0; endpoint < 2; endpoint++) {
					auto candidate_rows = endpoints[padded_side][endpoint];
					string affected;
					if (padded_side == side) {
						// Retain changed rows that actually exist at this endpoint,
						// rather than widening to every row sharing an inner key.
						candidate_rows = "SELECT * FROM " + changed + " INTERSECT ALL SELECT * FROM (" +
						                 candidate_rows + ") openivm_scope_endpoint";
					} else {
						affected = "EXISTS (SELECT 1 FROM (" + endpoints[1 - padded_side][1 - endpoint] + ") " +
						           opposite + " WHERE " + predicate + ") AND ";
					}
					// Padding is real only when the complete join predicate has no
					// match at that endpoint. Opposite-side padding also needs a real
					// match at the other endpoint; transient delta rows are insufficient.
					// Matched-to-matched updates must not manufacture a default key
					// shared by unrelated unmatched rows.
					unmatched.push_back("SELECT " + candidate + ".* FROM (" + candidate_rows + ") " + candidate +
					                    " WHERE " + affected + "NOT EXISTS (SELECT 1 FROM (" +
					                    endpoints[1 - padded_side][endpoint] + ") " + opposite + " WHERE " + predicate +
					                    ")");
				}
				auto padded = view.Copy();
				auto replace = [&](idx_t input_side, const string &replacement) {
					auto parsed = ParseScopeQuery("SELECT * FROM " + replacement);
					padded->cte_map.map.at(Identifier(relations[input_side].reference))->query_node =
					    std::move(parsed->node);
				};
				replace(padded_side, "(" + StringUtil::Join(unmatched, " UNION ALL ") + ")");
				replace(1 - padded_side,
				        "(SELECT * FROM (" + relations[1 - padded_side].query + ") openivm_empty WHERE false)");
				auto &padded_source = padded_side == 0 ? scope.left : scope.right;
				auto query = padded->ToString();
				for (auto &key : {string("openivm_left_key"), string("openivm_right_key")}) {
					auto opposite_key = key == "openivm_left_key" ? "openivm_right_key" : "openivm_left_key";
					terms.push_back("SELECT " + key + " AS _k FROM (" + query + ") openivm_padding WHERE " +
					                SqlUtils::QuoteIdentifier(padded_source.presence_column) + " IS TRUE AND (" + key +
					                " IS NOT NULL OR " + opposite_key + " IS NULL)");
				}
			}
		}
	}
	OPENIVM_DEBUG_PRINT("[UPSERT] Discovering replacement keys through %zu relational FULL JOIN scopes\n",
	                    scopes.size());
	return StringUtil::Join(terms, " UNION ");
}

static string BuildFullOuterProjectionRefresh(RefreshMetadata &metadata, const string &view_name,
                                              const vector<string> &delta_table_names, const string &data_table,
                                              const string &view_query_sql, const string &delta_ts_filter,
                                              const string &catalog_prefix) {
	string delta_where = delta_ts_filter.empty() ? "" : " WHERE " + delta_ts_filter;
	string lk = SqlUtils::QuoteIdentifier(string(openivm::LEFT_KEY_COL));
	string rk = SqlUtils::QuoteIdentifier(string(openivm::RIGHT_KEY_COL));

	auto foj = FojJoinInfo::Parse(metadata, view_name, delta_table_names);
	string delta_where_left = foj.DeltaWhere(metadata, view_name, foj.dt_left_name, delta_where);
	string delta_where_right = foj.DeltaWhere(metadata, view_name, foj.dt_right_name, delta_where);

	string union_parts;
	if (!foj.dt_left_name.empty() && !foj.left_col.empty()) {
		string dt = ResolveFullOuterDeltaSource(metadata, view_name, foj.dt_left_name);
		union_parts +=
		    "SELECT DISTINCT " + SqlUtils::QuoteIdentifier(foj.left_col) + " AS _k FROM " + dt + delta_where_left;
	}
	if (!foj.dt_right_name.empty() && !foj.right_col.empty()) {
		if (!union_parts.empty()) {
			union_parts += "\n  UNION\n  ";
		}
		string dt = ResolveFullOuterDeltaSource(metadata, view_name, foj.dt_right_name);
		union_parts +=
		    "SELECT DISTINCT " + SqlUtils::QuoteIdentifier(foj.right_col) + " AS _k FROM " + dt + delta_where_right;
	}

	string padding_keys =
	    BuildNestedFullOuterKeys(metadata, view_name, delta_table_names, view_query_sql, delta_ts_filter);
	if (!padding_keys.empty()) {
		if (!union_parts.empty()) {
			union_parts += "\nUNION\n";
		}
		union_parts += padding_keys;
	}
	string where_clause;
	string affected_ctes;
	{
		// Base keys cover NULL-padding transitions at the FULL JOIN. The view delta
		// also carries keys affected by other inputs, such as a downstream lookup.
		string qdv = catalog_prefix + SqlUtils::QuoteIdentifier(SqlUtils::DeltaName(view_name));
		// A non-NULL key already scopes its row. Adding the other, NULL slot would
		// refresh unrelated unmatched rows too. Retain the all-NULL key pairs.
		string left_where = BuildGuardedDeltaWhere(delta_ts_filter, "(" + lk + " IS NOT NULL OR " + rk + " IS NULL)");
		string right_where = BuildGuardedDeltaWhere(delta_ts_filter, "(" + rk + " IS NOT NULL OR " + lk + " IS NULL)");
		if (!union_parts.empty()) {
			union_parts += "\n  UNION\n  ";
		}
		union_parts += "SELECT " + lk + " AS _k FROM " + qdv + left_where + "\n  UNION\n  SELECT " + rk +
		               " AS _k FROM " + qdv + right_where;
		affected_ctes = "WITH openivm_affected AS (\n  " + union_parts + "\n)\n";
		where_clause = "EXISTS (SELECT 1 FROM openivm_affected WHERE _k IS NOT DISTINCT FROM " + lk +
		               " OR _k IS NOT DISTINCT FROM " + rk + ")";
	}

	return BuildDeleteInsertRefreshSQL(data_table, view_query_sql, "openivm_foj", where_clause, where_clause,
	                                   affected_ctes);
}

static string BuildLeftJoinLineagePushedQuery(RefreshMetadata &metadata, const string &view_name,
                                              const vector<string> &delta_table_names, const string &view_query_sql,
                                              const string &affected_source, const string &affected_alias,
                                              const string &lk, const RefreshMetadata::LeftJoinKeySource &key_source,
                                              bool require_complete_scope, const string &scoped_source = "",
                                              string *scoped_source_query = nullptr) {
	// Filtering a source below a global limit can promote rows the view never selected.
	bool has_set_operation = false;
	if (SqlUtils::HasRowLimit(view_query_sql, require_complete_scope ? &has_set_operation : nullptr)) {
		return "";
	}
	// Lineage stores either a raw table name or a qualified SQL identity. Use
	// source metadata to disambiguate embedded dots/quotes, then quote only raw names.
	auto delta_key = ResolveDeltaMetadataKey(metadata, view_name, key_source.table, delta_table_names);
	auto source = metadata.GetSourceLocation(view_name, delta_key);
	auto source_parts = ParseLineageSourceName(key_source.table, BaseTableNameFromDeltaKey(source.table_name));
	auto source_table = source_parts.size() == 1 ? SqlUtils::QuoteIdentifier(source_parts[0]) : key_source.table;
	string source_ref = SqlUtils::FindTableReferenceOccurrence(view_query_sql, source_table, key_source.occurrence);
	// A DuckLake parent records changes against its backing table, but the
	// compiled SELECT reads the snapshot-pinned publication. Keep that pin
	// and restrict the published rows before joining the other inputs.
	if (source_ref.empty() && require_complete_scope && key_source.occurrence == 0 &&
	    !key_source.identity_columns.empty() && StringUtil::StartsWith(source.table_name, openivm::DATA_TABLE_PREFIX)) {
		auto parent = PublishedSourceViewName(source.table_name);
		auto loc = metadata.GetInternalLocation(parent, source.catalog_name, source.schema_name);
		auto published = SqlUtils::FullName(loc.catalog_name, loc.schema_name, PublishedViewName(parent));
		if (!metadata.GetPublishedQuery(parent).IsNull() &&
		    SqlUtils::FindTableReferenceOccurrence(view_query_sql, published, 1).empty() &&
		    std::none_of(key_source.identity_columns.begin(), key_source.identity_columns.end(),
		                 [](const string &column) { return IncrementalTableNames::IsInternalColumn(column); })) {
			source_table = published;
			source_ref = SqlUtils::FindTableReferenceOccurrence(view_query_sql, source_table, 0);
		}
	}
	if (source_ref.empty()) {
		return "";
	}

	string key_col = SqlUtils::QuoteIdentifier(key_source.column);
	string source_key = SqlUtils::ApplyCastSpec("openivm_lj_src." + key_col, key_source.cast_type);
	if (!key_source.identity_columns.empty()) {
		source_key = "hash(" +
		             StringUtil::Join(
		                 key_source.identity_columns, key_source.identity_columns.size(), ", ",
		                 [](const string &column) { return "openivm_lj_src." + SqlUtils::QuoteIdentifier(column); }) +
		             ")";
	}
	string replacement = "SELECT openivm_lj_src.* FROM " + source_ref + " openivm_lj_src INNER JOIN " +
	                     affected_source + " " + affected_alias + " ON " + source_key + " IS NOT DISTINCT FROM " +
	                     affected_alias + "." + lk;
	if (scoped_source_query) {
		// The caller stores the scoped rows first, so the view query is planned with their real count.
		*scoped_source_query = replacement;
		replacement = scoped_source;
	} else {
		replacement = "(" + replacement + ")";
	}
	bool replaced = false;
	string pushed_query = SqlUtils::ReplaceTableReferenceOccurrence(view_query_sql, source_table, key_source.occurrence,
	                                                                replacement, replaced);
	if (!replaced || pushed_query == view_query_sql) {
		return "";
	}
	if (has_set_operation) {
		// An arm can bypass the filtered scan. Keep the pushdown and scope its output as well.
		return "SELECT openivm_lj_scoped.* FROM (" + pushed_query + ") openivm_lj_scoped WHERE EXISTS (SELECT 1 FROM " +
		       affected_source + " " + affected_alias + " WHERE " + affected_alias + "." + lk +
		       " IS NOT DISTINCT FROM openivm_lj_scoped." + lk + ")";
	}
	return pushed_query;
}

static string LookupKeyMatch(const RefreshMetadata::LeftJoinKeySource::LookupPatch &patch, const string &left,
                             const vector<string> &left_columns, const string &right,
                             const vector<string> &right_columns) {
	vector<string> terms;
	for (idx_t i = 0; i < patch.lookup_keys.size(); i++) {
		terms.push_back(left + "." + SqlUtils::QuoteIdentifier(left_columns[i]) + " = " + right + "." +
		                SqlUtils::QuoteIdentifier(right_columns[i]));
	}
	return StringUtil::Join(terms, " AND ");
}

// A lookup's changed keys: its pending delta rows whose key can match.
static string ChangedLookupKeys(const LeftJoinLookupPatch &lookup, const string &select) {
	string sql = "SELECT " + select + " FROM " + lookup.changes;
	for (auto &key : lookup.patch.lookup_keys) {
		sql += " AND " + SqlUtils::QuoteIdentifier(key) + " IS NOT NULL";
	}
	return sql;
}

vector<LeftJoinLookupPatch> VerifiedLeftJoinLookupPatches(RefreshMetadata &metadata, Connection &con,
                                                          const string &view_name,
                                                          const vector<string> &delta_table_names,
                                                          const DeltaActivityResult &activity) {
	vector<LeftJoinLookupPatch> verified;
	RefreshMetadata::LeftJoinKeySource key_source;
	if (!metadata.GetLeftJoinKeySource(view_name, key_source)) {
		return verified;
	}
	auto mul = SqlUtils::QuoteIdentifier(string(openivm::MULTIPLICITY_COL));
	for (auto &patch : key_source.patches) {
		auto delta_key = ResolveDeltaMetadataKey(metadata, view_name, patch.table, delta_table_names);
		for (auto &source : activity.sources) {
			if (source.delta_table_name != delta_key || source.ducklake || !source.ok || source.pending_rows <= 0 ||
			    source.delta_table_sql.empty() || source.last_update.IsNull() || source.catalog_name.empty() ||
			    source.schema_name.empty()) {
				continue;
			}
			LeftJoinLookupPatch lookup;
			lookup.patch = patch;
			lookup.source = SqlUtils::FullName(source.catalog_name, source.schema_name, source.source_table_name);
			lookup.changes =
			    source.delta_table_sql + " WHERE " + SqlUtils::DeltaSinceWatermarkSQL(source.last_update.ToString());
			// One current row per changed key, and one before the changes: current rows less the delta's net.
			auto keys = SqlUtils::JoinQuotedColumns(patch.lookup_keys);
			auto first_key = "openivm_lj_lookup." + SqlUtils::QuoteIdentifier(patch.lookup_keys[0]);
			auto result = con.Query(
			    "SELECT 1 FROM (" + ChangedLookupKeys(lookup, keys + ", SUM(" + mul + ") AS openivm_net") +
			    " GROUP BY " + keys + ") openivm_changed LEFT JOIN " + lookup.source + " openivm_lj_lookup ON " +
			    LookupKeyMatch(patch, "openivm_lj_lookup", patch.lookup_keys, "openivm_changed", patch.lookup_keys) +
			    " GROUP BY " +
			    StringUtil::Join(
			        patch.lookup_keys, patch.lookup_keys.size(), ", ",
			        [](const string &key) { return "openivm_changed." + SqlUtils::QuoteIdentifier(key); }) +
			    ", openivm_changed.openivm_net HAVING COUNT(" + first_key + ") > 1 OR COUNT(" + first_key +
			    ") - openivm_changed.openivm_net > 1 LIMIT 1");
			if (!result->HasError() && result->RowCount() == 0) {
				verified.push_back(std::move(lookup));
			}
		}
	}
	return verified;
}

static string LookupPatchKeysTable(const string &view_name, idx_t lookup) {
	return SqlUtils::QuoteIdentifier("openivm_lj_patch_" + to_string(lookup) + "_" + view_name);
}

static vector<string> LookupPatchKeyNames(const RefreshMetadata::LeftJoinKeySource::LookupPatch &patch) {
	vector<string> names;
	for (idx_t key = 0; key < patch.lookup_keys.size(); key++) {
		names.push_back("openivm_key_" + to_string(key));
	}
	return names;
}

string BuildLookupPatchUpdateSQL(const vector<LeftJoinLookupPatch> &lookups, const string &view_name,
                                 const string &table, const std::function<string(const string &)> &column) {
	string sql;
	for (idx_t i = 0; i < lookups.size(); i++) {
		auto &patch = lookups[i].patch;
		vector<string> view_keys;
		for (auto &key : patch.view_keys) {
			view_keys.push_back(column(key));
		}
		vector<string> assignments;
		for (idx_t value = 0; value < patch.columns.size(); value++) {
			assignments.push_back(SqlUtils::QuoteIdentifier(column(patch.columns[value])) +
			                      " = openivm_patch.openivm_value_" + to_string(value));
		}
		sql += "UPDATE " + table + " AS openivm_patch_target SET " + StringUtil::Join(assignments, ", ") + " FROM " +
		       LookupPatchKeysTable(view_name, i) + " openivm_patch WHERE " +
		       LookupKeyMatch(patch, "openivm_patch_target", view_keys, "openivm_patch", LookupPatchKeyNames(patch)) +
		       ";\n";
	}
	return sql;
}

// Statements that store each patched lookup's changed keys with its current outputs, record the stored rows they
// change as `signed_rows`, and give the data table those outputs.
static string BuildLookupPatchSQL(const vector<LeftJoinLookupPatch> &lookups, const string &view_name,
                                  const string &data_table, const vector<string> &visible_columns,
                                  const RowIdentity &identity, string &signed_rows, string &cleanup_sql) {
	auto patched = SqlUtils::QuoteIdentifier("openivm_lj_patch_" + view_name);
	string sql;
	string joins;
	vector<string> reached;
	vector<string> changed;
	case_insensitive_map_t<string> current;
	for (idx_t i = 0; i < lookups.size(); i++) {
		auto &patch = lookups[i].patch;
		auto keys = LookupPatchKeysTable(view_name, i);
		auto alias = "openivm_patch_" + to_string(i);
		auto key_names = LookupPatchKeyNames(patch);
		string key_select;
		for (idx_t key = 0; key < key_names.size(); key++) {
			key_select +=
			    (key ? ", " : "") + SqlUtils::QuoteIdentifier(patch.lookup_keys[key]) + " AS " + key_names[key];
		}
		string values;
		auto types = identity.TypesOf(patch.columns);
		for (idx_t column = 0; column < patch.columns.size(); column++) {
			auto value = "openivm_value_" + to_string(column);
			values += ", " + patch.expressions[column] + " AS " + value;
			auto stored = "openivm_patch_target." + SqlUtils::QuoteIdentifier(patch.columns[column]);
			auto next = "CASE WHEN " + alias + ".openivm_key_0 IS NOT NULL THEN " + alias + "." + value + " ELSE " +
			            stored + " END";
			current[patch.columns[column]] = next;
			changed.push_back(stored + " IS DISTINCT FROM " + next);
			// Values that compare equal but differ, such as the sign of a zero, are a change.
			auto exact = SqlUtils::ComparisonIdentitySQL(stored, types[column], SqlDialect::DUCKDB, identity.collation);
			if (!exact.empty()) {
				changed.push_back(exact + " IS DISTINCT FROM " +
				                  SqlUtils::ComparisonIdentitySQL("(" + next + ")", types[column], SqlDialect::DUCKDB,
				                                                  identity.collation));
			}
		}
		sql += "CREATE OR REPLACE TEMP TABLE " + keys + " AS\nSELECT openivm_changed.*" + values + " FROM (" +
		       ChangedLookupKeys(lookups[i], "DISTINCT " + key_select) + ") openivm_changed LEFT JOIN " +
		       lookups[i].source + " " + RefreshMetadata::LeftJoinKeySource::LOOKUP_ALIAS + " ON " +
		       LookupKeyMatch(patch, RefreshMetadata::LeftJoinKeySource::LOOKUP_ALIAS, patch.lookup_keys,
		                      "openivm_changed", key_names) +
		       ";\n";
		reached.push_back(alias + ".openivm_key_0 IS NOT NULL");
		joins += " LEFT JOIN " + keys + " " + alias + " ON " +
		         LookupKeyMatch(patch, "openivm_patch_target", patch.view_keys, alias, key_names);
		cleanup_sql += "DROP TABLE IF EXISTS " + keys + ";\n";
	}
	vector<string> before;
	vector<string> after;
	for (idx_t i = 0; i < visible_columns.size(); i++) {
		auto column = SqlUtils::QuoteIdentifier(visible_columns[i]);
		auto entry = current.find(visible_columns[i]);
		before.push_back("openivm_patch_target." + column);
		after.push_back(entry == current.end() ? "" : entry->second + " AS openivm_patched_" + to_string(i));
	}
	string select;
	string old_select;
	string new_select;
	for (idx_t i = 0; i < before.size(); i++) {
		auto column = SqlUtils::QuoteIdentifier(visible_columns[i]);
		select += (i ? ", " : "") + before[i] + (after[i].empty() ? "" : ", " + after[i]);
		old_select += (i ? ", " : "") + column;
		new_select += (i ? ", " : "") + (after[i].empty() ? column : "openivm_patched_" + to_string(i));
	}
	auto mul = SqlUtils::QuoteIdentifier(string(openivm::MULTIPLICITY_COL));
	sql += "CREATE OR REPLACE TEMP TABLE " + patched + " AS\nSELECT " + select + " FROM " + data_table +
	       " AS openivm_patch_target" + joins + "\nWHERE (" + StringUtil::Join(reached, " OR ") + ") AND (" +
	       StringUtil::Join(changed, " OR ") + ");\n";
	sql += BuildLookupPatchUpdateSQL(lookups, view_name, data_table, [](const string &column) { return column; });
	signed_rows = "(SELECT " + old_select + ", -1::INTEGER AS " + mul + " FROM " + patched + " UNION ALL SELECT " +
	              new_select + ", 1::INTEGER FROM " + patched + ")";
	cleanup_sql += "DROP TABLE IF EXISTS " + patched + ";\n";
	return sql;
}

static bool AllDuckLakeSources(RefreshMetadata &metadata, const string &view_name,
                               const vector<string> &delta_table_names) {
	return !delta_table_names.empty() &&
	       std::all_of(delta_table_names.begin(), delta_table_names.end(),
	                   [&](const string &delta_table) { return metadata.IsDuckLakeTable(view_name, delta_table); });
}

struct SharedKeyPair {
	optional_ptr<JoinRef> first, second;
	Identifier driver, key;
};

// LPTS emits a named column list at every step. Follow only direct references
// to those names, without guessing through casts, aliases or nested scopes.
struct JoinScopeCTEs {
	explicit JoinScopeCTEs(QueryNode &node) : ctes(node.cte_map.map) {
	}
	decltype(CommonTableExpressionMap::map) &ctes;
	Identifier Relation(TableRef &ref, const Identifier &alias = Identifier()) {
		if (ref.type != TableReferenceType::BASE_TABLE || ref.alias != alias || !ref.column_name_alias.empty() ||
		    ref.sample) {
			return Identifier();
		}
		auto &table = ref.Cast<BaseTableRef>();
		auto &name = table.GetQualifiedName();
		if (table.at_clause || !name.Catalog().GetIdentifierName().empty() ||
		    !name.Schema().GetIdentifierName().empty() || ctes.find(table.Table()) == ctes.end()) {
			return Identifier();
		}
		return table.Table();
	}
	Identifier Column(const ParsedExpression &expr, const Identifier &table) {
		if (expr.GetExpressionClass() != ExpressionClass::COLUMN_REF || ctes.find(table) == ctes.end()) {
			return Identifier();
		}
		auto &ref = expr.Cast<ColumnRefExpression>();
		auto &names = ref.ColumnNames();
		auto &aliases = ctes.at(table)->aliases;
		if ((names.size() != 1 && (names.size() != 2 || names.front() != table)) ||
		    std::count(aliases.begin(), aliases.end(), ref.GetColumnName()) != 1) {
			return Identifier();
		}
		return ref.GetColumnName();
	}
	optional_ptr<SelectNode> Select(QueryNode &node, bool filtered = false) {
		if (node.type != QueryNodeType::SELECT_NODE || !node.cte_map.map.empty() || !node.modifiers.empty()) {
			return nullptr;
		}
		auto &s = node.Cast<SelectNode>();
		if (!s.from_table || (!filtered && s.where_clause) || s.having || s.qualify || s.sample ||
		    !s.groups.group_expressions.empty() || !s.groups.grouping_sets.empty()) {
			return nullptr;
		}
		return &s;
	}
	optional_ptr<SelectNode> Select(const Identifier &name, bool filtered = false) {
		return ctes.find(name) == ctes.end() ? nullptr : Select(*ctes.at(name)->query_node, filtered);
	}
	optional_ptr<JoinRef> Join(const Identifier &name, JoinType type) {
		auto select = Select(name);
		if (!select || select->from_table->type != TableReferenceType::JOIN) {
			return nullptr;
		}
		auto &join = select->from_table->Cast<JoinRef>();
		if (join.type != type || join.ref_type != JoinRefType::REGULAR || !join.condition ||
		    join.condition->GetExpressionType() != ExpressionType::COMPARE_EQUAL) {
			return nullptr;
		}
		return &join;
	}
	Identifier InputColumn(const Identifier &step, const Identifier &alias, const Identifier &input) {
		auto select = Select(step);
		if (!select || alias.empty()) {
			return Identifier();
		}
		auto &names = ctes.at(step)->aliases;
		auto pos = idx_t(std::find(names.begin(), names.end(), alias) - names.begin());
		return names.size() == select->select_list.size() && pos < names.size()
		           ? Column(*select->select_list[pos], input)
		           : Identifier();
	}
	bool SiblingLookups(const Identifier &step, SharedKeyPair &pair) {
		pair.second = Join(step, JoinType::LEFT);
		if (!pair.second) {
			return false;
		}
		auto middle = Relation(*pair.second->left);
		pair.first = Join(middle, JoinType::LEFT);
		if (!pair.first) {
			return false;
		}
		pair.driver = Relation(*pair.first->left);
		auto &a = pair.first->condition->Cast<ComparisonExpression>();
		auto &b = pair.second->condition->Cast<ComparisonExpression>();
		pair.key = Column(a.Left(), pair.driver);
		// The driver key must reach the second join unchanged, even if a CTE
		// assigned a computed column the same name.
		return !pair.key.empty() && Column(b.Left(), middle) == pair.key &&
		       InputColumn(middle, pair.key, pair.driver) == pair.key;
	}
};

// A chain of projections and joins cannot invent new non-null values for
// a column passed through unchanged. Follow that column to a published scan.
// Its complete key domain is a superset for every scoped repair using it.
static Identifier LookupDomain(JoinScopeCTEs &scope, Identifier step, const Identifier &key) {
	for (idx_t depth = 0; depth < scope.ctes.size(); depth++) {
		auto s = scope.Select(step, true);
		if (!s) {
			break;
		}
		auto &aliases = scope.ctes.at(step)->aliases;
		auto pos = idx_t(std::find(aliases.begin(), aliases.end(), key) - aliases.begin());
		if (pos == aliases.size() || s->select_list.size() != aliases.size() ||
		    s->select_list[pos]->GetExpressionClass() != ExpressionClass::COLUMN_REF) {
			break;
		}
		if (s->from_table->type == TableReferenceType::SUBQUERY) {
			return step;
		}
		auto &ref = s->select_list[pos]->Cast<ColumnRefExpression>();
		if (ref.GetColumnName() != key) {
			break;
		}
		if (s->from_table->type == TableReferenceType::JOIN) {
			auto &join = s->from_table->Cast<JoinRef>();
			if (ref.ColumnNames().size() != 2 || join.ref_type != JoinRefType::REGULAR ||
			    (join.type != JoinType::INNER && join.type != JoinType::LEFT)) {
				break;
			}
			auto &name = ref.ColumnNames().front();
			if (name != scope.Relation(*join.left) && name != scope.Relation(*join.right)) {
				break;
			}
			step = name;
		} else {
			step = scope.Relation(*s->from_table);
			if (scope.Column(ref, step) != key) {
				break;
			}
		}
	}
	return Identifier();
}

struct PublishedLookup {
	string table;
	string key;
	string projection;
	unique_ptr<TableRef> *input = nullptr;
	optional_ptr<const DeltaActivityResult::Source> source;

	bool Bind(JoinScopeCTEs &scope, const Identifier &name, const Identifier &alias,
	          const DeltaActivityResult &activity) {
		auto s = scope.Select(name);
		if (!s || alias.empty() || s->from_table->type != TableReferenceType::SUBQUERY ||
		    !s->from_table->column_name_alias.empty() || s->from_table->sample) {
			return false;
		}
		auto &aliases = scope.ctes.at(name)->aliases;
		if (aliases.size() != s->select_list.size() || std::count(aliases.begin(), aliases.end(), alias) != 1) {
			return false;
		}
		vector<string> columns;
		for (idx_t i = 0; i < aliases.size(); i++) {
			auto &item = *s->select_list[i];
			if (item.GetExpressionClass() != ExpressionClass::COLUMN_REF ||
			    item.Cast<ColumnRefExpression>().ColumnNames().size() != 1) {
				return false;
			}
			auto &col = item.Cast<ColumnRefExpression>().GetColumnName();
			if (col == Identifier("openivm_ordinal")) {
				return false;
			}
			columns.push_back(col.GetIdentifierName());
			if (aliases[i] == alias) {
				key = col.GetIdentifierName();
			}
		}
		projection = SqlUtils::JoinQuotedColumns(columns);
		auto body = s->from_table->Cast<SubqueryRef>().subquery->node->ToString();
		for (auto &candidate : activity.sources) {
			if (candidate.current_publication.empty()) {
				continue;
			}
			table = SqlUtils::FullName(candidate.catalog_name, candidate.schema_name, candidate.source_table_name);
			if (body == "SELECT *, CAST(0 AS BIGINT) AS openivm_ordinal FROM " + table) {
				source = &candidate;
				return true;
			}
		}
		return false;
	}

	bool BindRight(JoinScopeCTEs &scope, JoinRef &join, const DeltaActivityResult &activity) {
		// Replace only this reference. Keep the optional semi join from
		// RestrictSiblingLookups, and leave all other uses of the lookup alone.
		input = &join.right;
		auto name = scope.Relation(*join.right);
		if (join.right->type == TableReferenceType::SUBQUERY && join.right->column_name_alias.empty()) {
			auto s = scope.Select(*join.right->Cast<SubqueryRef>().subquery->node);
			if (!s || s->from_table->type != TableReferenceType::JOIN || s->select_list.size() != 1 ||
			    s->select_list.front()->ToString() != "openivm_lookup.*") {
				return false;
			}
			auto &semi = s->from_table->Cast<JoinRef>();
			if (semi.type != JoinType::SEMI ||
			    scope.Relation(*semi.left, Identifier("openivm_lookup")) != join.right->alias) {
				return false;
			}
			input = &semi.left;
			name = join.right->alias;
		}
		auto right = scope.Column(join.condition->Cast<ComparisonExpression>().Right(), name);
		return Bind(scope, name, right, activity);
	}
};

// Retain just the last pair on this client. Both the domain and each result
// must fit a single vector and block. Never truncate a set or deduplicate matches.
struct SharedLookupRows : public ClientContextState {
	mutex guard;
	vector<string> identity;
	vector<shared_ptr<ColumnDataCollection>> rows;

	static unique_ptr<ColumnDataCollection> SmallRows(QueryResult &rows) {
		if (rows.HasError()) {
			rows.ThrowError();
		}
		if (rows.RowCount() > STANDARD_VECTOR_SIZE) {
			return nullptr;
		}
		auto data = rows.TakeCollection();
		auto bytes = data->SizeInBytes();
		if (bytes <= DEFAULT_BLOCK_ALLOC_SIZE) {
			return data;
		}
		// A parallel scan may allocate one nearly empty vector per worker.
		// Allow one block per input chunk during compaction, but keep only
		// one packed vector, including its string heap.
		if (bytes > data->ChunkCount() * DEFAULT_BLOCK_ALLOC_SIZE) {
			return nullptr;
		}
		auto packed = make_uniq<ColumnDataCollection>(data->GetAllocator(), data->Types());
		packed->Append(*data);
		if (packed->SizeInBytes() > DEFAULT_BLOCK_ALLOC_SIZE) {
			return nullptr;
		}
		return packed;
	}

	bool Load(Connection &con, const PublishedLookup &domain, const PublishedLookup (&lookups)[2],
	          MVProfiler &profiler) {
		vector<string> requested;
		for (auto p : {&domain, &lookups[0], &lookups[1]}) {
			auto &src = *p->source;
			if (domain.source->catalog_name != src.catalog_name ||
			    domain.source->current_snapshot_id != src.current_snapshot_id) {
				return false;
			}
			auto entry = SqlUtils::TryGetTable(*con.context, src.catalog_name, src.schema_name, src.source_table_name);
			if (!entry || !entry->ColumnExists(Identifier(p->key))) {
				return false;
			}
			auto type = entry->GetColumn(Identifier(p->key)).GetType();
			if (type != LogicalType::VARCHAR || !StringType::GetCollation(type).empty()) {
				return false;
			}
			requested.push_back(src.current_publication);
			requested.push_back(p->key);
			requested.push_back(p == &domain ? "" : p->projection);
		}
		// The planning probe and the write can use different transactions.
		if (ReadDuckLakeRefreshSnapshot(con, domain.source->catalog_name) != domain.source->current_snapshot_id) {
			return false;
		}
		if (identity == requested) {
			profiler.AddMeasuredStep("ducklake_lookup_rows_reuse", 0);
			return true;
		}
		auto limit = " LIMIT " + to_string(STANDARD_VECTOR_SIZE + 1);
		auto key = SqlUtils::QuoteIdentifier(domain.key);
		auto keys = SmallRows(
		    *con.Query("SELECT DISTINCT " + key + " FROM " + domain.table + " WHERE " + key + " IS NOT NULL" + limit));
		if (!keys) {
			return false;
		}
		vector<Value> values;
		for (idx_t row = 0; row < keys->Count(); row++) {
			values.push_back(keys->GetValue(0, row));
		}
		auto list = Value::LIST(LogicalType::VARCHAR, std::move(values));
		vector<shared_ptr<ColumnDataCollection>> replacement;
		for (auto &lookup : lookups) {
			auto data = con.Query("SELECT " + lookup.projection + " FROM " + lookup.table + " WHERE " +
			                          SqlUtils::QuoteIdentifier(lookup.key) + " IN (SELECT unnest($1))" + limit,
			                      list);
			auto small = SmallRows(*data);
			if (!small) {
				return false;
			}
			replacement.emplace_back(std::move(small));
		}
		rows = std::move(replacement);
		identity = std::move(requested);
		profiler.AddMeasuredStep("ducklake_lookup_rows_build", 0);
		return true;
	}
};

unique_ptr<SQLStatement> BindSharedDuckLakeLookups(ClientContext &caller, Connection &con, const string &statement,
                                                   const DeltaActivityResult &activity, MVProfiler &profiler) {
	if (!StringUtil::StartsWith(statement, "WITH openivm_affected AS") ||
	    !Settings::Get<DefaultCollationSetting>(*con.context).empty()) {
		return nullptr;
	}
	Parser parser(SqlUtils::BuiltinParserOptions(*con.context));
	parser.ParseQuery(statement);
	if (parser.statements.size() != 1 || parser.statements.front()->type != StatementType::INSERT_STATEMENT) {
		return nullptr;
	}
	auto &insert = parser.statements.front()->Cast<InsertStatement>().node->select_statement;
	if (!insert || insert->node->type != QueryNodeType::SELECT_NODE) {
		return nullptr;
	}
	auto &from = insert->node->Cast<SelectNode>().from_table;
	if (!from || from->type != TableReferenceType::SUBQUERY) {
		return nullptr;
	}
	JoinScopeCTEs scope(*from->Cast<SubqueryRef>().subquery->node);
	for (auto &entry : scope.ctes) {
		SharedKeyPair pair;
		if (!scope.SiblingLookups(entry.first, pair)) {
			continue;
		}
		auto parent = scope.Select(pair.driver);
		if (!parent || parent->from_table->type != TableReferenceType::JOIN ||
		    parent->from_table->Cast<JoinRef>().type != JoinType::LEFT) {
			continue;
		}
		PublishedLookup domain, lookups[2];
		if (!domain.Bind(scope, LookupDomain(scope, pair.driver, pair.key), pair.key, activity) ||
		    !lookups[0].BindRight(scope, *pair.first, activity) ||
		    !lookups[1].BindRight(scope, *pair.second, activity)) {
			continue;
		}
		auto cache = caller.registered_state->GetOrCreate<SharedLookupRows>("openivm_shared_lookup_rows");
		lock_guard<mutex> lock(cache->guard);
		if (!cache->Load(con, domain, lookups, profiler)) {
			break;
		}
		for (idx_t i = 0; i < 2; i++) {
			auto &ref = *lookups[i].input;
			auto &name = ref->Cast<BaseTableRef>().Table();
			auto bound = make_uniq<ColumnDataRef>(cache->rows[i], scope.ctes.at(name)->aliases);
			bound->alias = ref->alias.empty() ? name : ref->alias;
			ref = std::move(bound);
		}
		return std::move(parser.statements.front());
	}
	return nullptr;
}

// A scoped driver can be tiny even when DuckDB estimates that each LEFT JOIN
// multiplies its cardinality. If two lookups consume exactly the same driver
// column, reduce both with the same set of keys before building their hash tables.
// A SEMI JOIN keeps every duplicate of a matching lookup row.
static string RestrictSiblingLookups(const string &query) {
	auto first_join = query.find(" LEFT JOIN ");
	if (first_join == string::npos || query.find(" LEFT JOIN ", first_join + 1) == string::npos) {
		return query;
	}
	auto statement = ParseScopeQuery(query);
	auto &ctes = statement->node->cte_map.map;
	JoinScopeCTEs scope(*statement->node);
	// Prefer the latest pair. Estimates have accumulated the fan-out of all earlier joins there.
	for (auto entry = ctes.rbegin(); entry != ctes.rend(); ++entry) {
		SharedKeyPair pair;
		if (!scope.SiblingLookups(entry->first, pair) || !scope.Join(pair.driver, JoinType::LEFT) ||
		    ctes.at(pair.driver)->materialized == CTEMaterialize::CTE_MATERIALIZE_NEVER) {
			continue;
		}
		auto &driver = pair.driver;
		auto &key = pair.key;
		auto right_a = scope.Column(pair.first->condition->Cast<ComparisonExpression>().Right(),
		                            scope.Relation(*pair.first->right));
		auto right_b = scope.Column(pair.second->condition->Cast<ComparisonExpression>().Right(),
		                            scope.Relation(*pair.second->right));
		if (right_a.GetIdentifierName().empty() || right_b.GetIdentifierName().empty()) {
			continue;
		}
		auto quote = [](const Identifier &id) {
			return SqlUtils::QuoteIdentifier(id.GetIdentifierName());
		};
		auto restrict_lookup = [&](JoinRef &join, const Identifier &lookup_key) {
			auto lookup = scope.Relation(*join.right);
			auto sql = "SELECT openivm_lookup.* FROM " + quote(lookup) + " openivm_lookup SEMI JOIN " + quote(driver) +
			           " openivm_keys ON openivm_keys." + quote(key) + " = openivm_lookup." + quote(lookup_key);
			join.right = make_uniq<SubqueryRef>(ParseScopeQuery(sql), lookup);
		};
		ctes.at(driver)->materialized = CTEMaterialize::CTE_MATERIALIZE_ALWAYS;
		restrict_lookup(*pair.first, right_a);
		restrict_lookup(*pair.second, right_b);
		return statement->node->ToString();
	}
	return query;
}

// Keep the generated LOWER(COALESCE(column, constant)) expression and its
// binding intact when changing the input from the joined row to the lookup.
static string LookupOnlyComparison(JoinScopeCTEs &scope, const ParsedExpression &value, const Identifier &joined,
                                   const Identifier &lookup) {
	if (value.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return {};
	}
	auto copy = value.Copy();
	auto &fn = copy->Cast<FunctionExpression>();
	auto &name = fn.GetQualifiedName();
	if (name.Catalog() != Identifier("system") || name.Schema() != Identifier("main") ||
	    fn.FunctionName() != Identifier("lower") || fn.Distinct() || fn.Filter() ||
	    (fn.OrderBy() && !fn.OrderBy()->orders.empty()) || fn.GetArguments().size() != 1) {
		return {};
	}
	auto &arg = *fn.GetArgumentsMutable().front().GetExpressionMutable();
	if (arg.GetExpressionType() != ExpressionType::OPERATOR_COALESCE) {
		return {};
	}
	auto &children = arg.Cast<OperatorExpression>().GetChildrenMutable();
	if (children.size() != 2 || children[1]->GetExpressionClass() != ExpressionClass::CONSTANT) {
		return {};
	}
	auto col = scope.Column(*children[0], joined);
	if (col.empty() || scope.Column(*children[0], lookup) != col || scope.InputColumn(joined, col, lookup) != col) {
		return {};
	}
	children.front() = make_uniq<ColumnRefExpression>(col, lookup);
	return copy->ToString();
}

// A key-only UNION of semi joins against different fields of the same
// lookup can test both fields in one scan. This preserves membership,
// not multiplicity. Only the set of affected keys can consume this SQL.
string CombineDuckLakeLookupScans(const string &query) {
	if (query.find(" SEMI JOIN ") == string::npos || query.find(" UNION ALL ") == string::npos) {
		return query;
	}
	auto statement = ParseScopeQuery(query);
	JoinScopeCTEs scope(*statement->node);
	auto &ctes = scope.ctes;
	struct Probe {
		Identifier scan;
		idx_t key;
		idx_t result;
		Identifier delta;
		Identifier match;
		Identifier lookup;
		Identifier lookup_key;
		string expression;
	};
	auto direct_scan = [&](const Identifier &name) {
		auto scan = scope.Select(name, true);
		if (!scan || scan->from_table->type != TableReferenceType::BASE_TABLE || scan->from_table->sample ||
		    scan->from_table->Cast<BaseTableRef>().GetQualifiedName().Catalog().empty() ||
		    scan->select_list.size() != ctes.at(name)->aliases.size() ||
		    !std::all_of(scan->select_list.begin(), scan->select_list.end(),
		                 [](const auto &col) { return col->GetExpressionClass() == ExpressionClass::COLUMN_REF; })) {
			return false;
		}
		if (scan->where_clause) {
			if (scan->where_clause->GetExpressionType() != ExpressionType::COMPARE_EQUAL) {
				return false;
			}
			auto &filter = scan->where_clause->Cast<ComparisonExpression>();
			if (filter.Left().GetExpressionClass() != ExpressionClass::COLUMN_REF ||
			    filter.Right().GetExpressionClass() != ExpressionClass::CONSTANT) {
				return false;
			}
		}
		return true;
	};
	auto read = [&](QueryNode &node, Probe &out) {
		auto arm = scope.Select(node);
		if (!arm || arm->select_list.size() != 1 || arm->select_list.front()->ToString() != "*") {
			return false;
		}
		auto project = scope.Select(scope.Relation(*arm->from_table));
		if (!project || project->select_list.size() != 1) {
			return false;
		}
		auto name = scope.Relation(*project->from_table);
		auto join = scope.Join(name, JoinType::SEMI);
		if (!join) {
			return false;
		}
		auto driver = scope.Relation(*join->left);
		auto input = scope.Select(driver, true);
		out.delta = scope.Relation(*join->right);
		if (!input || out.delta.empty()) {
			return false;
		}
		auto &condition = join->condition->Cast<ComparisonExpression>();
		auto value = &condition.Left();
		out.match = scope.Column(condition.Right(), out.delta);
		if (out.match.empty()) {
			value = &condition.Right();
			out.match = scope.Column(condition.Left(), out.delta);
		}
		if (out.match.empty()) {
			return false;
		}
		auto result = scope.InputColumn(name, scope.Column(*project->select_list.front(), name), driver);
		auto key = scope.Column(*value, driver);
		if (auto outer = scope.Join(driver, JoinType::LEFT)) {
			// A LEFT JOIN before this probe can contribute a match either
			// through its lookup row or through the padded NULL row. Only
			// move the comparison if it reads the lookup alone.
			out.lookup = scope.Relation(*outer->right);
			auto left = scope.Relation(*outer->left);
			auto &on = outer->condition->Cast<ComparisonExpression>();
			key = scope.Column(on.Left(), left);
			out.lookup_key = scope.Column(on.Right(), out.lookup);
			if (key.empty() || out.lookup_key.empty()) {
				key = scope.Column(on.Right(), left);
				out.lookup_key = scope.Column(on.Left(), out.lookup);
			}
			out.expression = LookupOnlyComparison(scope, *value, driver, out.lookup);
			if (out.lookup_key.empty() || out.expression.empty() || !direct_scan(out.lookup)) {
				return false;
			}
			result = scope.InputColumn(driver, result, left);
			driver = left;
			input = scope.Select(driver, true);
			if (!input) {
				return false;
			}
		}
		// Optimizer pruning can leave an intervening projection of
		// direct columns and typed NULL placeholders.
		auto projected = scope.Relation(*input->from_table);
		out.scan = projected.empty() ? driver : projected;
		if (!direct_scan(out.scan)) {
			return false;
		}
		auto &columns = ctes.at(out.scan)->aliases;
		auto index = [&](const Identifier &id) {
			auto col = projected.empty() ? id : scope.InputColumn(driver, id, out.scan);
			return idx_t(std::find(columns.begin(), columns.end(), col) - columns.begin());
		};
		out.key = index(key);
		out.result = index(result);
		return out.key < columns.size() && out.result < columns.size();
	};
	for (auto &entry : ctes) {
		auto join = scope.Join(entry.first, JoinType::SEMI);
		if (!join) {
			continue;
		}
		auto name = scope.Relation(*join->right);
		if (name.empty()) {
			continue;
		}
		auto &info = *ctes.at(name);
		auto &node = *info.query_node;
		if (node.type != QueryNodeType::SET_OPERATION_NODE || info.aliases.size() != 1 || !node.modifiers.empty() ||
		    !node.cte_map.map.empty()) {
			continue;
		}
		auto &op = node.Cast<SetOperationNode>();
		if (!op.setop_all || op.setop_type != SetOperationType::UNION || op.children.size() < 2) {
			continue;
		}
		for (idx_t i = 0; i + 1 < op.children.size(); i++) {
			Probe a;
			if (!read(*op.children[i], a)) {
				continue;
			}
			auto &cols = ctes.at(a.scan)->aliases;
			auto quote = [](const Identifier &id) {
				return SqlUtils::QuoteIdentifier(id.GetIdentifierName());
			};
			auto prefix = "SELECT " + quote(cols[a.result]) + " FROM ";
			string unmatched;
			auto predicate = [&](Probe &p) {
				auto col = quote(cols[p.key]);
				if (p.lookup.empty()) {
					return col + " IN (SELECT " + quote(p.match) + " FROM " + quote(p.delta) + ")";
				}
				auto lookup = quote(p.lookup);
				auto right = quote(p.lookup_key);
				auto delta = quote(p.delta);
				auto test = " SEMI JOIN " + delta + " ON " + p.expression + " = " + delta + "." + quote(p.match);
				// Evaluate the default once on a typed NULL from an empty
				// LEFT JOIN. Only search for missing rows if it matched.
				auto padded = "(VALUES (0)) v(openivm_probe_pad) LEFT JOIN " + lookup + " ON FALSE";
				unmatched = " UNION ALL " + prefix + "(SELECT * FROM " + quote(a.scan) +
				            " WHERE EXISTS (SELECT 1 FROM " + padded + test + ")) driver ANTI JOIN " + lookup +
				            " ON driver." + col + " = " + lookup + "." + right;
				return col + " IN (SELECT " + right + " FROM " + lookup + test + ")";
			};
			vector<string> tests {predicate(a)};
			for (idx_t j = i + 1; j < op.children.size(); j++) {
				Probe b;
				if (!read(*op.children[j], b) || a.result != b.result ||
				    (a.key == b.key && a.lookup.empty() == b.lookup.empty()) ||
				    (!b.lookup.empty() && !unmatched.empty()) || cols.size() != ctes.at(b.scan)->aliases.size() ||
				    !ctes.at(a.scan)->query_node->Equals(ctes.at(b.scan)->query_node.get())) {
					break;
				}
				tests.push_back(predicate(b));
			}
			if (tests.size() < 2) {
				continue;
			}
			auto merged =
			    ParseScopeQuery(prefix + quote(a.scan) + " WHERE " + StringUtil::Join(tests, " OR ") + unmatched);
			// Change only the semi join's input. A second consumer of the
			// same UNION might observe duplicates when both probes match.
			if (op.children.size() > tests.size()) {
				auto copy = node.Copy();
				auto &legs = copy->Cast<SetOperationNode>().children;
				legs[i] = std::move(merged->node);
				for (idx_t j = 1; j < tests.size(); j++) {
					legs.erase_at(i + 1);
				}
				merged->node = std::move(copy);
			}
			join->right = make_uniq<SubqueryRef>(std::move(merged), name);
			join->right->column_name_alias = info.aliases;
			return statement->node->ToString();
		}
	}
	return query;
}

static string TryBuildLeftJoinLineagePushdown(RefreshMetadata &metadata, const string &view_name,
                                              const vector<string> &delta_table_names, const string &data_table,
                                              const string &view_query_sql, const string &qdv,
                                              const string &delta_ts_filter, const string &lk,
                                              const string &negative_delta_guard, const vector<string> &column_names,
                                              RefreshPublicationScope *signed_scope, const RowIdentity &identity) {
	bool all_ducklake = AllDuckLakeSources(metadata, view_name, delta_table_names);
	string affected_where = BuildGuardedDeltaWhere(delta_ts_filter, negative_delta_guard);
	string affected_cte =
	    "WITH openivm_affected AS (\n  SELECT DISTINCT " + lk + " FROM " + qdv + affected_where + "\n)\n";
	RefreshMetadata::LeftJoinKeySource key_source;
	if (!metadata.GetLeftJoinKeySource(view_name, key_source)) {
		return "";
	}
	const bool retain_scope = signed_scope && negative_delta_guard.empty();
	auto scoped_source = SqlUtils::QuoteIdentifier("openivm_lj_src_" + view_name);
	string scoped_source_query;
	string pushed_query = BuildLeftJoinLineagePushedQuery(
	    metadata, view_name, delta_table_names, view_query_sql, "openivm_affected", "openivm_lj_aff", lk, key_source,
	    all_ducklake, scoped_source, retain_scope ? &scoped_source_query : nullptr);
	if (pushed_query.empty()) {
		return "";
	}

	if (all_ducklake && !retain_scope && identity.dialect == SqlDialect::DUCKDB &&
	    !key_source.identity_columns.empty()) {
		pushed_query = RestrictSiblingLookups(pushed_query);
	}
	string affected = "EXISTS (SELECT 1 FROM openivm_affected _d WHERE _d." + lk + " IS NOT DISTINCT FROM ";
	string delete_match = "_d." + lk + " IS NOT DISTINCT FROM openivm_delete_target." + lk;
	OPENIVM_DEBUG_PRINT("[UPSERT] LEFT JOIN affected-key pushdown for %s via %s[%llu].%s\n", view_name.c_str(),
	                    key_source.table.c_str(), static_cast<unsigned long long>(key_source.occurrence),
	                    key_source.column.c_str());
	string insert_where = all_ducklake ? "TRUE" : affected + "openivm_lj." + lk + ")";
	if (retain_scope) {
		// Keep the rows the scope keys lose and gain: publication applies their net difference instead of
		// diffing the whole view.
		auto old_rows = SqlUtils::QuoteIdentifier("openivm_lj_old_" + view_name);
		auto new_rows = SqlUtils::QuoteIdentifier("openivm_lj_new_" + view_name);
		vector<string> visible_columns;
		for (auto &column : column_names) {
			if (!IncrementalTableNames::IsInternalColumn(column)) {
				visible_columns.push_back(column);
			}
		}
		auto visible = SqlUtils::JoinQuotedColumns(visible_columns);
		auto mul = SqlUtils::QuoteIdentifier(string(openivm::MULTIPLICITY_COL));
		signed_scope->signed_rows = "(SELECT " + visible + ", -1::INTEGER AS " + mul + " FROM " + old_rows +
		                            " UNION ALL SELECT " + visible + ", 1::INTEGER FROM " + new_rows + ")";
		signed_scope->cleanup_sql = "DROP TABLE IF EXISTS " + old_rows + ";\nDROP TABLE IF EXISTS " + new_rows +
		                            ";\nDROP TABLE IF EXISTS " + scoped_source + ";\n";
		OPENIVM_DEBUG_PRINT("[UPSERT] LEFT JOIN scope rows retained for publication of %s\n", view_name.c_str());
		string patch_sql;
		if (!signed_scope->lookup_patches.empty()) {
			// The patch runs first: the scope keys then lose and gain rows that already hold it.
			patch_sql = BuildLookupPatchSQL(signed_scope->lookup_patches, view_name, data_table, visible_columns,
			                                identity, signed_scope->patched_signed_rows, signed_scope->cleanup_sql);
		}
		return patch_sql + "CREATE OR REPLACE TEMP TABLE " + old_rows + " AS\n" + affected_cte +
		       "SELECT openivm_delete_target.* FROM " + data_table +
		       " AS openivm_delete_target\nWHERE EXISTS (SELECT 1 FROM openivm_affected _d WHERE " + delete_match +
		       ");\n" + "CREATE OR REPLACE TEMP TABLE " + scoped_source + " AS\n" + affected_cte + scoped_source_query +
		       ";\n" + "CREATE OR REPLACE TEMP TABLE " + new_rows + " AS\n" + affected_cte + "SELECT * FROM (" +
		       pushed_query + ") openivm_lj\nWHERE " + insert_where + ";\n" + affected_cte + "DELETE FROM " +
		       data_table + " AS openivm_delete_target\nWHERE EXISTS (SELECT 1 FROM openivm_affected _d WHERE " +
		       delete_match + ");\nINSERT INTO " + data_table + " SELECT * FROM " + new_rows + ";\n";
	}
	return affected_cte + "DELETE FROM " + data_table +
	       " AS openivm_delete_target\nWHERE EXISTS (SELECT 1 FROM openivm_affected _d WHERE " + delete_match + ");\n" +
	       affected_cte + "INSERT INTO " + data_table + "\nSELECT * FROM (" + pushed_query + ") openivm_lj\nWHERE " +
	       insert_where + ";\n";
}

static string BuildLeftJoinHybridProjectionRefresh(
    RefreshMetadata &metadata, const string &view_name, const vector<string> &column_names,
    const vector<string> &delta_table_names, const string &data_table, const string &view_query_sql, const string &qdv,
    const string &delta_ts_filter, const string &lk, bool can_use_runtime_delta_shape, bool nullable_side_quiet,
    ProjectionDeleteRetryPlan *delete_retry_plan, const RowIdentity &identity) {
	// The primary LEFT JOIN delta omits NULL-padding transition corrections. For a single outer join,
	// those corrections change the output cardinality of their preserved-side key, so compare the
	// primary cardinality prediction with the current query. Exact tuple deltas are safe for matching
	// keys; only transition keys need the existing delete/recompute path. Multiple outer joins are not
	// eligible because cardinality corrections at different levels or join predicates can cancel.
	if (!can_use_runtime_delta_shape || !AllDuckLakeSources(metadata, view_name, delta_table_names)) {
		return "";
	}
	RefreshMetadata::LeftJoinKeySource key_source;
	string affected_table = SqlUtils::QuoteIdentifier("openivm_lj_affected_" + view_name);
	string stats_table = SqlUtils::QuoteIdentifier("openivm_lj_key_stats_" + view_name);
	string net_table = SqlUtils::QuoteIdentifier("openivm_lj_safe_net_" + view_name);
	string partial_delete_table = SqlUtils::QuoteIdentifier("openivm_lj_partial_deletes_" + view_name);
	string delete_matches_table = SqlUtils::QuoteIdentifier("openivm_lj_delete_matches_" + view_name);
	string pushed_query;
	if (!nullable_side_quiet) {
		if (!metadata.GetLeftJoinKeySource(view_name, key_source)) {
			return "";
		}
		pushed_query = BuildLeftJoinLineagePushedQuery(metadata, view_name, delta_table_names, view_query_sql,
		                                               affected_table, "openivm_lj_aff", lk, key_source, false);
		if (pushed_query.empty() || !key_source.cardinality_transition_check_safe) {
			return "";
		}
	}

	string mul = SqlUtils::QuoteIdentifier(string(openivm::MULTIPLICITY_COL));
	string delta_source = "(SELECT * FROM " + qdv + BuildGuardedDeltaWhere(delta_ts_filter, "") + ")";

	auto data_columns = SqlUtils::WithoutMultiplicity(column_names);
	if (data_columns.empty()) {
		return "";
	}
	string select_columns = SqlUtils::JoinQuotedColumns(data_columns);
	string delete_candidate_columns = SqlUtils::JoinQualifiedAliasedColumns(data_columns, "openivm_target");
	// Collation-equal values are different rows here too: group, match and rank them by their bytes instead.
	auto types = identity.TypesOf(column_names);
	string match_conditions = identity.Match(column_names, types, "openivm_target", "openivm_net");

	string transition_query;
	if (!nullable_side_quiet) {
		string transition_source = "(SELECT " + lk + " FROM " + stats_table + " WHERE NOT openivm_safe)";
		transition_query =
		    BuildLeftJoinLineagePushedQuery(metadata, view_name, delta_table_names, view_query_sql, transition_source,
		                                    "openivm_lj_transition", lk, key_source, true);
		if (transition_query.empty()) {
			return "";
		}
	}

	string sql;
	if (!nullable_side_quiet) {
		sql += "CREATE OR REPLACE TEMP TABLE " + affected_table + " AS\nSELECT DISTINCT " + lk + " FROM " +
		       delta_source + ";\n\n";
		sql += "CREATE OR REPLACE TEMP TABLE " + stats_table +
		       " AS\nWITH openivm_old_counts AS (\n  SELECT openivm_old." + lk +
		       ", COUNT(*)::BIGINT AS openivm_old_count\n  FROM " + data_table + " openivm_old\n  JOIN " +
		       affected_table + " openivm_affected ON openivm_old." + lk + " IS NOT DISTINCT FROM openivm_affected." +
		       lk + "\n  GROUP BY openivm_old." + lk + "\n), openivm_delta_counts AS (\n  SELECT openivm_delta." + lk +
		       ", SUM(openivm_delta." + mul + ")::BIGINT AS openivm_delta_count FROM " + delta_source +
		       " openivm_delta\n  GROUP BY openivm_delta." + lk +
		       "\n), openivm_expected_counts AS (\n  SELECT openivm_current." + lk +
		       ", COUNT(*)::BIGINT AS openivm_expected_count FROM (" + pushed_query +
		       ") openivm_current\n  GROUP BY openivm_current." + lk + "\n)\nSELECT openivm_affected." + lk +
		       ", COALESCE(openivm_old_count, 0) + COALESCE(openivm_delta_count, 0) = "
		       "COALESCE(openivm_expected_count, 0) AS openivm_safe\nFROM " +
		       affected_table + " openivm_affected\nLEFT JOIN openivm_old_counts ON openivm_old_counts." + lk +
		       " IS NOT DISTINCT FROM openivm_affected." + lk +
		       "\nLEFT JOIN openivm_delta_counts ON openivm_delta_counts." + lk +
		       " IS NOT DISTINCT FROM openivm_affected." + lk +
		       "\nLEFT JOIN openivm_expected_counts ON openivm_expected_counts." + lk +
		       " IS NOT DISTINCT FROM openivm_affected." + lk + ";\n\n";
	}
	string safe_join;
	string safe_where;
	if (!nullable_side_quiet) {
		safe_join = "\nJOIN " + stats_table + " openivm_stats ON openivm_stats." + lk +
		            " IS NOT DISTINCT FROM openivm_delta." + lk;
		safe_where = "\nWHERE openivm_stats.openivm_safe";
	}
	bool try_exhaustive_delete = nullable_side_quiet && delete_retry_plan;
	string net_projection = nullable_side_quiet && !try_exhaustive_delete
	                            ? "openivm_grouped.*, ROW_NUMBER() OVER () AS openivm_net_id"
	                            : "openivm_grouped.*";
	sql += "CREATE OR REPLACE TEMP TABLE " + net_table + " AS\nSELECT " + net_projection + " FROM (\nSELECT " +
	       identity.GroupedSelect(column_names, types, "openivm_delta.") + ", SUM(openivm_delta." + mul +
	       ")::BIGINT AS openivm_net\nFROM " + delta_source + " openivm_delta" + safe_join + safe_where +
	       "\nGROUP BY " + identity.KeyList(column_names, types, "openivm_delta.") + "\nHAVING SUM(openivm_delta." +
	       mul + ") <> 0\n) openivm_grouped;\n\n";
	if (nullable_side_quiet) {
		if (try_exhaustive_delete) {
			delete_retry_plan->expected_count_statement =
			    "SELECT COALESCE(SUM(-openivm_net), 0)::BIGINT AS openivm_expected_delete_rows FROM " + net_table +
			    " WHERE openivm_net < 0";
			delete_retry_plan->delete_statement = "DELETE FROM " + data_table + " openivm_target USING " + net_table +
			                                      " openivm_net\nWHERE openivm_net.openivm_net < 0 AND " +
			                                      match_conditions;
			sql += delete_retry_plan->expected_count_statement + ";\n\n";
			sql += delete_retry_plan->delete_statement + ";\n\n";
			OPENIVM_DEBUG_PRINT("[UPSERT] LEFT JOIN attempting exhaustive tuple delete for %s\n", view_name.c_str());
		} else {
			sql += "CREATE OR REPLACE TEMP TABLE " + delete_matches_table +
			       " AS\nSELECT openivm_target.rowid, openivm_net.openivm_net_id, openivm_net.openivm_net\nFROM " +
			       data_table + " openivm_target JOIN " + net_table + " openivm_net ON " + match_conditions +
			       "\nWHERE openivm_net.openivm_net < 0;\n\n";
			sql += "CREATE OR REPLACE TEMP TABLE " + partial_delete_table +
			       " AS\nSELECT openivm_net_id, openivm_net\nFROM " + delete_matches_table +
			       "\nGROUP BY openivm_net_id, openivm_net\nHAVING COUNT(*) <> -openivm_net;\n\n";
			sql += "DELETE FROM " + data_table + " WHERE rowid IN (\n  SELECT openivm_match.rowid\n  FROM " +
			       delete_matches_table + " openivm_match\n  WHERE NOT EXISTS (SELECT 1 FROM " + partial_delete_table +
			       " openivm_partial WHERE openivm_partial.openivm_net_id = openivm_match.openivm_net_id)\n);\n\n";
			sql +=
			    "WITH openivm_ranked_deletes AS (\n  SELECT openivm_match.rowid, openivm_match.openivm_net, "
			    "ROW_NUMBER() OVER (PARTITION BY openivm_match.openivm_net_id ORDER BY openivm_match.rowid) AS "
			    "openivm_rn\n  FROM " +
			    delete_matches_table + " openivm_match JOIN " + partial_delete_table +
			    " openivm_partial ON openivm_partial.openivm_net_id = openivm_match.openivm_net_id\n)\nDELETE FROM " +
			    data_table +
			    " WHERE rowid IN (SELECT rowid FROM openivm_ranked_deletes WHERE openivm_rn <= -openivm_net);\n\n";
		}
	} else {
		sql += "WITH openivm_delete_net AS (\n  SELECT * FROM " + net_table +
		       " WHERE openivm_net < 0\n), openivm_delete_candidates AS (\n  SELECT openivm_target.rowid, " +
		       delete_candidate_columns + ", openivm_net.openivm_net\n  FROM " + data_table +
		       " openivm_target JOIN openivm_delete_net openivm_net ON " + match_conditions +
		       "\n), openivm_ranked_deletes AS (\n  SELECT rowid, openivm_net, ROW_NUMBER() OVER (PARTITION BY " +
		       identity.KeyList(column_names, types) +
		       " ORDER BY rowid) AS openivm_rn\n  FROM openivm_delete_candidates\n)\nDELETE FROM " + data_table +
		       " WHERE rowid IN (SELECT rowid FROM openivm_ranked_deletes WHERE openivm_rn <= -openivm_net);\n\n";
	}
	sql += "INSERT INTO " + data_table + " SELECT " + select_columns + " FROM " + net_table +
	       ", generate_series(1, openivm_net::BIGINT) WHERE openivm_net > 0;\n\n";
	if (!nullable_side_quiet) {
		string target_stats_match = "openivm_stats." + lk + " IS NOT DISTINCT FROM openivm_target." + lk;
		sql += "DELETE FROM " + data_table + " openivm_target USING " + stats_table +
		       " openivm_stats\nWHERE NOT openivm_stats.openivm_safe AND " + target_stats_match + ";\n\n";
		sql += "INSERT INTO " + data_table + " SELECT * FROM (" + transition_query + ") openivm_transition;\n\n";
	}
	if (nullable_side_quiet && !try_exhaustive_delete) {
		sql += "DROP TABLE IF EXISTS " + partial_delete_table + ";\n";
		sql += "DROP TABLE IF EXISTS " + delete_matches_table + ";\n";
	}
	sql += "DROP TABLE IF EXISTS " + net_table + ";\n";
	if (!nullable_side_quiet) {
		sql += "DROP TABLE IF EXISTS " + stats_table + ";\nDROP TABLE IF EXISTS " + affected_table + ";\n";
	}

	if (nullable_side_quiet) {
		OPENIVM_DEBUG_PRINT("[UPSERT] LEFT JOIN exact mixed hybrid for %s (nullable side quiet)\n", view_name.c_str());
	} else {
		OPENIVM_DEBUG_PRINT("[UPSERT] LEFT JOIN mixed hybrid for %s via %s[%llu].%s\n", view_name.c_str(),
		                    key_source.table.c_str(), static_cast<unsigned long long>(key_source.occurrence),
		                    key_source.column.c_str());
	}
	return sql;
}

static string BuildLeftJoinProjectionRefresh(RefreshMetadata &metadata, const string &view_name,
                                             const vector<string> &column_names,
                                             const vector<string> &delta_table_names, const string &data_table,
                                             const string &view_query_sql, const string &delta_ts_filter,
                                             const string &catalog_prefix, bool can_use_runtime_delta_shape,
                                             bool nullable_side_quiet, ProjectionDeleteRetryPlan *delete_retry_plan,
                                             const RowIdentity &identity, RefreshPublicationScope *signed_scope,
                                             bool *scratch_keys_only) {
	string qdv = catalog_prefix + SqlUtils::QuoteIdentifier(SqlUtils::DeltaName(view_name));
	string lk = SqlUtils::QuoteIdentifier(string(openivm::LEFT_KEY_COL));
	string mul = SqlUtils::QuoteIdentifier(string(openivm::MULTIPLICITY_COL));
	string negative_delta_guard;
	string guarded_where = delta_ts_filter.empty() ? " WHERE " : " WHERE " + delta_ts_filter + " AND ";
	// Primary deltas omit NULL-padding retractions when nullable-side inserts
	// create a first match. Positive weights alone do not prove an append.
	if (can_use_runtime_delta_shape && nullable_side_quiet) {
		negative_delta_guard = "EXISTS (SELECT 1 FROM " + qdv + " openivm_delta_shape" + guarded_where +
		                       "openivm_delta_shape." + mul + " < 0 LIMIT 1)";
	}
	string hybrid_refresh = BuildLeftJoinHybridProjectionRefresh(
	    metadata, view_name, column_names, delta_table_names, data_table, view_query_sql, qdv, delta_ts_filter, lk,
	    can_use_runtime_delta_shape, nullable_side_quiet, delete_retry_plan, identity);
	if (!hybrid_refresh.empty()) {
		return hybrid_refresh;
	}
	string delta_where = delta_ts_filter.empty() ? "" : " AND " + delta_ts_filter;
	if (!negative_delta_guard.empty()) {
		delta_where += " AND " + negative_delta_guard;
	}
	string affected = "EXISTS (SELECT 1 FROM " + qdv + " _d WHERE _d." + lk + " IS NOT DISTINCT FROM ";
	auto pushed_refresh = TryBuildLeftJoinLineagePushdown(metadata, view_name, delta_table_names, data_table,
	                                                      view_query_sql, qdv, delta_ts_filter, lk,
	                                                      negative_delta_guard, column_names, signed_scope, identity);
	if (pushed_refresh.empty()) {
		pushed_refresh = BuildDeleteInsertRefreshSQL(data_table, view_query_sql, "openivm_lj",
		                                             affected + data_table + "." + lk + delta_where + ")",
		                                             affected + "openivm_lj." + lk + delta_where + ")");
	}
	if (negative_delta_guard.empty()) {
		// Only the key-replacement path can discard row images. The hybrid above and
		// the guarded append below also consume payloads and signed multiplicities.
		if (scratch_keys_only) {
			*scratch_keys_only = true;
		}
		return pushed_refresh;
	}

	string select_columns = SqlUtils::JoinQuotedColumns(SqlUtils::WithoutMultiplicity(column_names));
	string append_sql = "INSERT INTO " + data_table + " SELECT " + select_columns + "\nFROM " + qdv +
	                    "\nCROSS JOIN generate_series(1, " + mul + "::BIGINT)\n" + guarded_where + mul +
	                    " > 0 AND NOT (" + negative_delta_guard + ");\n";
	OPENIVM_DEBUG_PRINT("[UPSERT] LEFT JOIN runtime output-delta append guard for %s\n", view_name.c_str());
	return pushed_refresh + append_sql;
}

static string NormalizeTableToken(string token) {
	while (!token.empty() && (token.front() == '"' || token.front() == '`' || token.front() == '\'')) {
		token.erase(token.begin());
	}
	while (!token.empty() && (token.back() == '"' || token.back() == '`' || token.back() == '\'')) {
		token.pop_back();
	}
	return StringUtil::Lower(BaseTableNameFromDeltaKey(StripOpenIVMDataPrefix(token)));
}

bool LeftJoinDeltaNullableQuiet(RefreshMetadata &metadata, const string &view_name,
                                const vector<string> &active_delta_table_names) {
	if (active_delta_table_names.empty()) {
		return false;
	}
	RefreshMetadata::LeftJoinNullableSources nullable_sources;
	if (!metadata.GetLeftJoinNullableSources(view_name, nullable_sources) || !nullable_sources.complete ||
	    nullable_sources.tables.empty()) {
		return false;
	}
	std::set<string> nullable_tables(nullable_sources.tables.begin(), nullable_sources.tables.end());
	for (auto &delta_name : active_delta_table_names) {
		if (nullable_tables.count(NormalizeTableToken(
		        BaseTableNameFromDeltaKey(metadata.GetSourceLocation(view_name, delta_name).table_name)))) {
			return false;
		}
	}
	return true;
}

string CompileProjectionRefresh(RefreshMetadata &metadata, const string &view_name,
                                const vector<string> &delta_table_names, const string &data_table,
                                const string &view_query_sql, const string &delta_ts_filter,
                                const string &catalog_prefix, bool has_full_outer, bool has_left_join,
                                bool skip_proj_delete, bool insert_only, const vector<string> &active_delta_table_names,
                                bool can_use_runtime_delta_shape, ProjectionDeleteRetryPlan *delete_retry_plan,
                                string *appended_rows, const RowIdentity &identity,
                                RefreshPublicationScope *left_join_signed_scope, bool *scratch_keys_only) {
	if (has_full_outer) {
		return BuildFullOuterProjectionRefresh(metadata, view_name, delta_table_names, data_table, view_query_sql,
		                                       delta_ts_filter, catalog_prefix);
	}
	if (has_left_join) {
		bool nullable_side_quiet = LeftJoinDeltaNullableQuiet(metadata, view_name, active_delta_table_names);
		if (!insert_only || !nullable_side_quiet) {
			return BuildLeftJoinProjectionRefresh(metadata, view_name, identity.columns, delta_table_names, data_table,
			                                      view_query_sql, delta_ts_filter, catalog_prefix,
			                                      can_use_runtime_delta_shape, nullable_side_quiet, delete_retry_plan,
			                                      identity, left_join_signed_scope, scratch_keys_only);
		}
		OPENIVM_DEBUG_PRINT("[UPSERT] LEFT JOIN insert-only append for %s (nullable side quiet)\n", view_name.c_str());
		skip_proj_delete = true;
	}
	auto delta_view = catalog_prefix + SqlUtils::QuoteIdentifier(SqlUtils::DeltaName(view_name));
	return CompileProjectionDelta(data_table, delta_view, identity.columns, identity.types, delta_ts_filter,
	                              skip_proj_delete, appended_rows, identity);
}

RefreshTarget ResolveViewCatalogFromContext(ClientContext &context, Connection &con, const string &view_name) {
	RefreshTarget resolved;
	auto parts = SqlUtils::ParseQualifiedIdentifier(view_name);
	if (parts.empty() || parts.size() > 3) {
		throw InvalidInputException("Invalid materialized view name '%s'; use [catalog.][schema.]view", view_name);
	}
	auto session = SqlUtils::SessionDefaultLocation(context);
	resolved.view_catalog_name = session.catalog;
	resolved.view_schema_name = session.schema;
	const auto &name = parts.back();
	if (parts.size() == 3) {
		resolved.view_catalog_name = parts[0];
		resolved.view_schema_name = parts[1];
	} else if (parts.size() == 2) {
		if (DatabaseManager::Get(context).GetDatabase(context, Identifier(parts[0]))) {
			resolved.view_catalog_name = parts[0];
			resolved.view_schema_name = DEFAULT_SCHEMA;
		} else {
			resolved.view_schema_name = parts[0];
		}
	}
	auto metadata_location = RefreshMetadata::UseCatalog(context, con, resolved.view_catalog_name);
	RefreshMetadata metadata(con);
	// The successful registry lookup also gives the exact spelling of the
	// catalog and schema. Only fallback resolution needs another lookup.
	RefreshMetadata::StoredViewLocation location;
	auto key = metadata.FindViewKey(resolved.view_catalog_name, resolved.view_schema_name, name, false, &location);
	// Before the first materialized view there is no metadata to search or to point the user at. A missing
	// view registry next to existing source metadata is damage, and keeps the detailed error below.
	auto table_exists = [&](const char *table) {
		return !con.Query("SELECT 1 FROM " + string(table) + " LIMIT 0")->HasError();
	};
	const bool has_metadata =
	    !key.empty() || table_exists(openivm::VIEWS_TABLE) || table_exists(openivm::DELTA_TABLES_TABLE);
	if (key.empty() && parts.size() == 1 && has_metadata) {
		key = metadata.ResolveViewName(name, resolved.view_catalog_name, resolved.view_schema_name);
		if (metadata.GetViewQuery(key).empty()) {
			key.clear();
		}
	}
	if (key.empty() && parts.size() == 1) {
		auto candidates = con.Query("SELECT table_catalog, table_schema FROM information_schema.tables "
		                            "WHERE table_type = 'VIEW' AND " +
		                            SqlUtils::IdentifierEqualsSQL("table_name", Value(name).ToSQLString()));
		if (!candidates->HasError()) {
			for (idx_t row = 0; row < candidates->RowCount(); row++) {
				auto catalog = candidates->Collection().GetValue(0, row).ToString();
				auto schema = candidates->Collection().GetValue(1, row).ToString();
				RefreshMetadata::UseCatalog(context, con, catalog);
				auto candidate = metadata.FindViewKey(catalog, schema, name);
				if (candidate.empty()) {
					continue;
				}
				if (!key.empty()) {
					throw CatalogException("Ambiguous materialized view '%s'; use catalog.schema.view", view_name);
				}
				key = candidate;
				resolved.view_catalog_name = catalog;
				resolved.view_schema_name = schema;
			}
		}
		RefreshMetadata::UseCatalog(context, con, resolved.view_catalog_name);
	}

	if (key.empty()) {
		// Views registered in another metadata location (openivm_metadata_catalog changed after they were
		// created) get the same explanation as CREATE gives.
		MetadataLocator::ValidateExclusive(con, metadata_location);
	}
	if (key.empty() && !has_metadata) {
		throw CatalogException("Materialized view '%s' does not exist", view_name);
	}
	if (key.empty()) {
		throw CatalogException("Materialized view '%s' does not exist in IVM metadata; check view_sql_name, "
		                       "view_catalog and view_schema in %s",
		                       view_name, RefreshMetadata::MetadataTable(con, openivm::VIEWS_TABLE));
	}
	if (location.catalog_name.empty() || location.schema_name.empty()) {
		location = metadata.GetStoredViewLocation(key, resolved.view_catalog_name, resolved.view_schema_name);
	}
	resolved.view_catalog_name = location.catalog_name;
	resolved.view_schema_name = location.schema_name;
	resolved.view_name = key;
	resolved.cross_system = !StringUtil::CIEquals(resolved.view_catalog_name, SqlUtils::CurrentDatabase(con));
	return resolved;
}

RefreshTarget RefreshTarget::ForView(Connection &con, const string &node) const {
	auto location = RefreshMetadata(con).GetStoredViewLocation(node, view_catalog_name, view_schema_name);
	auto current = SqlUtils::CurrentDatabase(con);
	auto result = *this;
	result.view_name = node;
	result.view_catalog_name = location.catalog_name;
	result.view_schema_name = location.schema_name;
	result.cross_system =
	    !location.catalog_name.empty() && !current.empty() && !StringUtil::CIEquals(location.catalog_name, current);
	return result;
}

DuckLakeSourceLocation ResolveDuckLakeSourceLocation(RefreshMetadata &metadata, const RefreshTarget &target,
                                                     const string &table_name) {
	auto source_location =
	    metadata.GetSourceLocation(target.view_name, table_name, target.SourceCatalog(), target.SourceSchema());
	DuckLakeSourceLocation loc {source_location.catalog_name, source_location.schema_name, source_location.table_name};

	if (StringUtil::StartsWith(table_name, openivm::DATA_TABLE_PREFIX)) {
		// A parent MV's backing table lives in its internal location.
		string source_view = table_name.substr(strlen(openivm::DATA_TABLE_PREFIX));
		auto source_view_location = metadata.GetInternalLocation(source_view, loc.catalog_name, loc.schema_name);
		loc.catalog_name = source_view_location.catalog_name;
		loc.schema_name = source_view_location.schema_name;
	}

	if (loc.catalog_name.empty()) {
		loc.catalog_name = target.view_catalog_name.empty() ? "memory" : target.view_catalog_name;
	}
	if (loc.schema_name.empty()) {
		loc.schema_name = target.view_schema_name.empty() ? "main" : target.view_schema_name;
	}
	return loc;
}

vector<GroupRecomputeDeltaSpec> BuildGroupRecomputeDeltaSpecs(RefreshMetadata &metadata, const RefreshTarget &target,
                                                              Connection &con, const vector<string> &delta_table_names,
                                                              optional_ptr<const DeltaActivityResult> activity) {
	const auto &view_name = target.view_name;
	vector<GroupRecomputeDeltaSpec> delta_specs;
	string ducklake_catalog;
	const auto &ducklake_schema = target.SourceSchema();
	for (auto &dt : delta_table_names) {
		GroupRecomputeDeltaSpec spec;
		auto source = metadata.GetSourceLocation(view_name, dt);
		spec.base_table = BaseTableNameFromDeltaKey(source.table_name);
		spec.source_sql = SqlUtils::FullName(source.catalog_name, source.schema_name, spec.base_table);
		spec.last_update = metadata.GetLastUpdate(view_name, dt);
		spec.is_ducklake = metadata.IsDuckLakeTable(view_name, dt);
		if (spec.is_ducklake) {
			if (ducklake_catalog.empty()) {
				ducklake_catalog =
				    ResolveDuckLakeCatalogName(con, target.view_catalog_name, target.attached_db_catalog_name);
			}
			auto loc = ResolveDuckLakeSourceLocation(metadata, {view_name, ducklake_catalog, ducklake_schema}, dt);
			spec.ducklake_catalog = loc.catalog_name;
			spec.ducklake_schema = loc.schema_name;
			spec.last_snapshot_id = metadata.GetLastSnapshotId(view_name, dt);
			spec.current_snapshot_id = metadata.GetDuckLakeSourceSnapshot(loc.catalog_name);
			spec.ducklake_insertions =
			    DuckLakeInsertions(activity, {dt, loc, spec.last_snapshot_id, spec.current_snapshot_id});
			// A view over a snapshot-published parent names the publication, while the parent's changes are
			// tracked on its maintenance table.
			auto parent = PublishedSourceViewName(spec.base_table);
			if (StringUtil::StartsWith(spec.base_table, openivm::DATA_TABLE_PREFIX) &&
			    IsSnapshotPublication(*con.context, loc.catalog_name, loc.schema_name, parent)) {
				auto published_query = metadata.GetPublishedQuery(parent);
				if (!published_query.IsNull()) {
					spec.source_sql =
					    SqlUtils::FullName(source.catalog_name, source.schema_name, PublishedViewName(parent));
					spec.published_query = published_query.ToString();
				}
			}
		} else {
			spec.delta_table_sql = metadata.ResolveDeltaQualifiedName(view_name, dt);
		}
		delta_specs.push_back(std::move(spec));
	}
	return delta_specs;
}

static QualifiedName WithSourceLocation(const QualifiedName &name, const string &catalog, const string &schema) {
	return QualifiedName(name.Catalog().GetIdentifierName().empty() ? Identifier(catalog) : name.Catalog(),
	                     name.Schema().GetIdentifierName().empty() ? Identifier(schema) : name.Schema(), name.Name());
}

optional<QualifiedName> ResolvePublicRefreshSource(RefreshMetadata &metadata, const string &source_name,
                                                   const string &catalog_name, const string &schema_name) {
	auto owner = PublishedSourceViewName(source_name);
	if (owner == source_name) {
		return {};
	}
	auto names = metadata.GetPublicViewNames({owner});
	auto name = names.find(owner);
	if (name == names.end()) {
		return {};
	}
	return WithSourceLocation(name->second, catalog_name, schema_name);
}

openivm::TimeTravelPins PrepareViewQuerySources(Connection &con, const RefreshTarget &target, string &view_query_sql,
                                                const vector<RefreshMetadata::DeltaSource> &delta_sources) {
	const auto &view_name = target.view_name;
	Parser parser(*con.context);
	parser.ParseQuery(view_query_sql);
	auto &statement = *parser.statements.at(0);
	auto unqualified = [](const BaseTableRef &ref) {
		return ref.GetQualifiedName().Catalog().GetIdentifierName().empty() &&
		       ref.GetQualifiedName().Schema().GetIdentifierName().empty();
	};
	bool needs_qualification = false;
	SqlUtils::VisitSourceReferences(
	    statement, [&](BaseTableRef &ref) { needs_qualification = needs_qualification || unqualified(ref); });
	case_insensitive_map_t<RefreshMetadata::SourceLocation> locations;
	case_insensitive_set_t ambiguous_names;
	RefreshMetadata metadata(con);
	auto add_location = [&](const string &name, const RefreshMetadata::SourceLocation &location) {
		auto existing = locations.find(name);
		if (existing != locations.end() &&
		    (!StringUtil::CIEquals(existing->second.catalog_name, location.catalog_name) ||
		     !StringUtil::CIEquals(existing->second.schema_name, location.schema_name))) {
			ambiguous_names.insert(name);
		} else {
			locations[name] = location;
		}
	};
	if (needs_qualification) {
		vector<string> parent_keys;
		vector<pair<string, RefreshMetadata::SourceLocation>> publications;
		for (auto &source : delta_sources) {
			string catalog_name = source.catalog_name;
			string schema_name = source.schema_name;
			if (catalog_name.empty() || schema_name.empty()) {
				auto loc = ResolveDuckLakeSourceLocation(metadata, target, source.table_name);
				catalog_name = loc.catalog_name;
				schema_name = loc.schema_name;
			}
			if (catalog_name.empty() || schema_name.empty()) {
				continue;
			}
			auto base_name = BaseTableNameFromDeltaKey(
			    RefreshMetadata::SourceTableName(source.table_name, catalog_name, schema_name));
			add_location(base_name, {catalog_name, schema_name});
			auto owner = PublishedSourceViewName(base_name);
			if (owner != base_name) {
				parent_keys.push_back(owner);
				publications.emplace_back(std::move(owner),
				                          RefreshMetadata::SourceLocation {catalog_name, schema_name});
			}
		}
		// Legacy SQL can name a public parent while its delta metadata names the internal publication.
		auto public_names = metadata.GetPublicViewNames(parent_keys);
		for (auto &publication : publications) {
			auto name = public_names.find(publication.first);
			if (name != public_names.end()) {
				auto location =
				    WithSourceLocation(name->second, publication.second.catalog_name, publication.second.schema_name);
				add_location(location.Name().GetIdentifierName(),
				             {location.Catalog().GetIdentifierName(), location.Schema().GetIdentifierName()});
			}
		}
		OPENIVM_DEBUG_PRINT("[UPSERT] Qualified %zu source locations for %s (%zu public parents)\n", locations.size(),
		                    view_name.c_str(), public_names.size());
	}
	bool qualified = false;
	openivm::TimeTravelPins pins;
	con.context->RunFunctionInTransaction([&]() {
		pins = openivm::TimeTravelPins::Peel(*con.context, statement, [&](BaseTableRef &ref) {
			auto location = locations.find(ref.Table().GetIdentifierName());
			if (location != locations.end() && unqualified(ref)) {
				if (ambiguous_names.find(ref.Table().GetIdentifierName()) != ambiguous_names.end()) {
					throw BinderException(
					    "OpenIVM cannot recover the schema of legacy unqualified source '%s' in '%s'; "
					    "CREATE OR REPLACE the materialized view with qualified source names",
					    ref.Table().GetIdentifierName(), view_name);
				}
				ref.SetQualifiedName(Identifier(location->second.catalog_name),
				                     Identifier(location->second.schema_name), ref.Table());
				qualified = true;
			}
		});
		if (qualified || !pins.Empty()) {
			view_query_sql = parser.statements[0]->ToString();
		}
	});
	return pins;
}

string DuckLakeSnapshotPlaceholder(const string &catalog_name) {
	string hex(catalog_name.size() * 2, '\0');
	CryptoHash::ToHex(const_data_ptr_cast(catalog_name.data()), catalog_name.size(), hex.data());
	return string(DUCKLAKE_SNAPSHOT_PLACEHOLDER) + StringUtil::Upper(hex) + "__";
}

} // namespace duckdb
