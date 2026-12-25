#include "core/published_view.hpp"
#include "core/openivm_constants.hpp"
#include "core/openivm_debug.hpp"
#include "core/refresh_metadata.hpp"
#include "core/sql_utils.hpp"
#include "rules/column_hider.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/common/printer.hpp"
#include "duckdb/planner/operator/logical_get.hpp"

namespace duckdb {

static constexpr const char *PUBLISH_ROW_ID = "openivm_publish_rowid";

string PublishedViewName(const string &view_name) {
	return string(openivm::VISIBLE_TABLE_PREFIX) + view_name;
}

static bool IsPublicationView(ClientContext &context, const string &catalog, const string &schema, const string &name) {
	bool is_view = false;
	auto lookup = [&]() {
		auto entry = SqlUtils::TryGetEntry(context, CatalogType::VIEW_ENTRY, catalog, schema, name);
		is_view = entry && entry->type == CatalogType::VIEW_ENTRY;
	};
	if (context.transaction.HasActiveTransaction()) {
		lookup();
	} else {
		context.RunFunctionInTransaction(lookup);
	}
	return is_view;
}

bool IsSnapshotPublication(ClientContext &context, const string &catalog, const string &schema,
                           const string &view_name) {
	return IsPublicationView(context, catalog, schema, PublishedViewName(view_name));
}

bool SharesNativePublicationStorage(ClientContext &context, const string &catalog, const string &schema,
                                    const string &view_name) {
	return IsPublicationView(context, catalog, schema, IncrementalTableNames::DataTableName(view_name));
}

void WarnSnapshotHistoryDeletion(ClientContext &context, LogicalOperator &plan) {
	for (auto &child : plan.children) {
		WarnSnapshotHistoryDeletion(context, *child);
	}
	if (plan.type != LogicalOperatorType::LOGICAL_GET) {
		return;
	}
	auto &get = plan.Cast<LogicalGet>();
	if (get.function.GetName().GetIdentifierName() != "ducklake_expire_snapshots" &&
	    get.function.GetName().GetIdentifierName() != "ducklake_cleanup_old_files") {
		return;
	}
	auto dry_run = get.named_parameters.find("dry_run");
	if (dry_run != get.named_parameters.end() && !dry_run->second.IsNull() && dry_run->second.GetValue<bool>()) {
		return;
	}
	D_ASSERT(!get.parameters.empty());
	auto catalog = get.parameters[0].ToString();
	Connection con(*context.db);
	vector<string> affected;
	for (auto &views_table : RefreshMetadata::MetadataTables(con, openivm::VIEWS_TABLE)) {
		// Publications live in the MV's internal location; report the user-facing name.
		auto views = SqlUtils::QueryOrThrow(
		    con,
		    "SELECT view_name, view_schema, COALESCE(view_sql_name, view_name), COALESCE(internal_schema, "
		    "view_schema) FROM " +
		        views_table + " WHERE " + SqlUtils::IdentifierEqualsSQL("view_catalog", Value(catalog).ToSQLString()),
		    "Could not check snapshot publication before history deletion: %s");
		for (idx_t row = 0; row < views->RowCount(); row++) {
			auto schema = views->Collection().GetValue(1, row).ToString();
			auto internal_schema = views->Collection().GetValue(3, row).ToString();
			if (IsSnapshotPublication(context, catalog, internal_schema,
			                          views->Collection().GetValue(0, row).ToString())) {
				affected.push_back(
				    SqlUtils::FullName(catalog, schema, views->Collection().GetValue(2, row).ToString()));
			}
		}
	}
	if (!affected.empty()) {
		Printer::Print(
		    "Warning: " + get.function.GetName().GetIdentifierName() + " on " + SqlUtils::QuoteIdentifier(catalog) +
		    " may delete snapshot history required by OpenIVM materialized views: " + StringUtil::Join(affected, ", ") +
		    ". Retain their pinned snapshots; deleting them can break reads. This operation is not blocked.");
	}
}

string BuildSnapshotPublicationSQL(Connection &con, const string &catalog, const string &published,
                                   const string &data_table, const string &query) {
	// Use this writer's commit, not a newer commit from another catalog writer.
	// An empty refresh can have no commit of its own; its maintenance is
	// unchanged.
	auto quoted_catalog = SqlUtils::QuoteIdentifier(catalog);
	auto snapshot =
	    con.Query("SELECT COALESCE((SELECT id FROM " + quoted_catalog +
	              ".last_committed_snapshot()), (SELECT id FROM " + quoted_catalog + ".current_snapshot()))");
	if (snapshot->HasError() || snapshot->RowCount() != 1 || snapshot->Collection().GetValue(0, 0).IsNull()) {
		throw CatalogException("Could not resolve committed snapshot for publication '%s'", published);
	}
	auto pinned = SqlUtils::ReplaceTableReferences(
	    query, data_table, data_table + " AT (VERSION => " + snapshot->Collection().GetValue(0, 0).ToString() + ")");
	if (pinned == query) {
		throw InternalException("Snapshot publication query does not reference its maintenance table");
	}
	OPENIVM_DEBUG_PRINT("[PUBLISH] Pinning %s to committed maintenance snapshot\n", published.c_str());
	return "CREATE OR REPLACE VIEW " + published + " AS " + pinned;
}

string PublishedSourceViewName(string source_name) {
	if (StringUtil::StartsWith(source_name, openivm::DELTA_PREFIX)) {
		source_name = source_name.substr(strlen(openivm::DELTA_PREFIX));
	}
	for (auto prefix : {openivm::DATA_TABLE_PREFIX, openivm::VISIBLE_TABLE_PREFIX}) {
		if (StringUtil::StartsWith(source_name, prefix)) {
			return source_name.substr(strlen(prefix));
		}
	}
	return source_name;
}

bool PublishedDeltaHasConsumers(Connection &con, const string &view_name, const string &prefix,
                                const string &metadata_table, const vector<string> &delta_metadata_tables) {
	auto delta_name = SqlUtils::DeltaName(PublishedViewName(view_name));
	auto consumers = RefreshMetadata::BuildDeltaConsumersSQL(prefix + SqlUtils::QuoteIdentifier(delta_name), delta_name,
	                                                         metadata_table, delta_metadata_tables);
	auto probe = SqlUtils::QueryOrThrow(con, "SELECT EXISTS (" + consumers + ")",
	                                    "Could not read consumers of published view '%s': %s", view_name);
	return probe->Collection().GetValue(0, 0).GetValue<bool>();
}

string BuildPublishViewSQL(const string &view_name, const string &prefix, const string &query,
                           const vector<string> &columns, const vector<LogicalType> &column_types, bool ducklake,
                           const string &metadata_table, const vector<string> &scope_columns,
                           const string &timestamp_sql, SqlDialect dialect, const string &appended_rows,
                           const string &scope_rows, const vector<string> &delta_metadata_tables, bool consumers_absent,
                           bool direct_native_refresh, const RowIdentity &identity, const string &previous_rows,
                           bool visible_has_row_ids) {
	auto quote = [&](const string &name) {
		return DialectQuoteIdent(name, dialect);
	};
	auto visible = prefix + quote(PublishedViewName(view_name));
	auto delta_name = SqlUtils::DeltaName(PublishedViewName(view_name));
	auto delta = prefix + quote(delta_name);
	// A direct native refresh already checked for consumers under the mutation gate.
	// Reusable programs must still check when they execute.
	string consumer_filter;
	if (!ducklake && !direct_native_refresh) {
		consumer_filter = " WHERE EXISTS (" +
		                  RefreshMetadata::BuildDeltaConsumersSQL(delta, delta_name, metadata_table,
		                                                          delta_metadata_tables, "", "", dialect) +
		                  ")";
	}
	const bool shared_storage = !previous_rows.empty();
	D_ASSERT(!shared_storage || (scope_columns.empty() && appended_rows.empty()));
	auto next = shared_storage
	                ? visible
	                : (dialect == SqlDialect::SPARK ? prefix : "") + quote("openivm_publish_next_" + view_name);
	auto changes = (dialect == SqlDialect::SPARK ? prefix : "") + quote("openivm_publish_changes_" + view_name);
	// Without consumers the guarded delta INSERT writes nothing and the cleanup deletes every
	// row, which a plain DELETE does without either statement's work.
	string clear_delta = consumers_absent && !ducklake ? "DELETE FROM " + delta + ";\n" : "";
	bool write_delta = !ducklake && clear_delta.empty();
	vector<string> quoted_columns;
	for (auto &column : columns) {
		quoted_columns.push_back(quote(column));
	}
	auto column_list = StringUtil::Join(quoted_columns, ", ");
	if (!appended_rows.empty()) {
		// The projection compiler supplies the exact rows appended to maintenance
		// state, including bag expansion and the refresh timestamp filter. Reuse
		// them instead of scanning and diffing the entire published relation.
		auto projection = StringUtil::Join(columns, ", ", [&](const string &column) {
			return column == openivm::PUBLISHED_ORDINAL_COL ? "CAST(0 AS BIGINT) AS " + quote(column) : quote(column);
		});
		auto rows = "SELECT " + projection + " FROM (" + appended_rows + ") appended_rows";
		string sql = "INSERT INTO " + visible + " " + rows + ";\n";
		if (write_delta) {
			auto timestamp = timestamp_sql.empty() ? openivm::UTC_NOW_SQL : timestamp_sql;
			sql += "INSERT INTO " + delta + " (" + column_list +
			       ", openivm_multiplicity, openivm_timestamp) SELECT *, 1::INTEGER, " + timestamp + " FROM (" + rows +
			       ") published_rows" + consumer_filter + ";\n";
			sql +=
			    RefreshMetadata::BuildDeltaCleanupSQL(delta, delta_name, metadata_table, nullptr, delta_metadata_tables,
			                                          "", "", "", dialect == SqlDialect::DUCKDB, dialect);
		}
		OPENIVM_DEBUG_PRINT("[PUBLISH] Appending visible projection delta for %s\n", view_name.c_str());
		return sql + clear_delta;
	}
	D_ASSERT(columns.size() == column_types.size());
	case_insensitive_map_t<string> output_collations;
	if (ducklake && dialect == SqlDialect::DUCKDB) {
		for (idx_t i = 0; i < columns.size(); i++) {
			if (SqlUtils::IsCollatedString(column_types[i], "")) {
				output_collations.emplace(columns[i], StringType::GetCollation(column_types[i]));
			}
		}
	}
	auto null_safe_match = [&](const vector<string> &match_columns, bool scope_keys) {
		return StringUtil::Join(match_columns, match_columns.size(), " AND ", [&](const string &column) {
			auto quoted = quote(column);
			auto left = "v." + quoted;
			auto right = "d." + quoted;
			auto match = output_collations.find(column);
			if (match != output_collations.end()) {
				// Scope by the logical partition collation, then replace the exact physical spelling.
				auto collate = " COLLATE " + quote(scope_keys ? match->second : "binary");
				left += collate;
				right += collate;
			}
			return left + " IS NOT DISTINCT FROM " + right;
		});
	};
	string equality = shared_storage ? string() : null_safe_match(columns, false);
	string scope = null_safe_match(scope_columns, true);
	string scoped_query = query;
	const auto &old_relation = previous_rows.empty() ? visible : previous_rows;
	string old_query = "SELECT * FROM " + old_relation;
	string old_with_row_ids;
	if (!scope.empty()) {
		OPENIVM_DEBUG_PRINT("[PUBLISH] Scoping %s by %zu affected columns\n", view_name.c_str(), scope_columns.size());
		auto raw_delta = scope_rows.empty() ? prefix + quote(SqlUtils::DeltaName(view_name)) : scope_rows;
		// The native executor disables deliminator for deeply nested maintenance
		// SQL. Express the semijoin directly to avoid grouping all target rows
		// merely to decorrelate an EXISTS predicate.
		auto predicate = dialect == SqlDialect::DUCKDB
		                     ? " SEMI JOIN " + raw_delta + " d ON " + scope
		                     : " WHERE EXISTS (SELECT 1 FROM " + raw_delta + " d WHERE " + scope + ")";
		scoped_query = "SELECT v.* FROM (" + query + ") v" + predicate;
		old_query = "SELECT v.* FROM " + old_relation + " v" + predicate;
		old_with_row_ids =
		    "SELECT v.rowid AS " + string(PUBLISH_ROW_ID) + ", v.* FROM " + old_relation + " v" + predicate;
	}
	// A scoped native publication reads the old rows once, with their row ids, and deletes by row id.
	// Joining the visible table to the changes on every column reads all of it a second time.
	const bool delete_by_row_id =
	    visible_has_row_ids && !shared_storage && !scope.empty() && dialect == SqlDialect::DUCKDB && !ducklake &&
	    std::none_of(columns.begin(), columns.end(), [](const string &column) {
		    return StringUtil::CIEquals(column, "rowid") || StringUtil::CIEquals(column, PUBLISH_ROW_ID);
	    });
	auto old_rows = quote("openivm_publish_old_" + view_name);
	// Diff the visible output, not the base query. In particular LIMIT refill and
	// HAVING threshold crossings must retract the previously published rows.
	string create = dialect == SqlDialect::SPARK ? "CREATE TABLE " : "CREATE TEMP TABLE ";
	string sql;
	if (!shared_storage) {
		sql = create + next + " AS " + scoped_query + ";\n";
	}
	if (delete_by_row_id) {
		OPENIVM_DEBUG_PRINT("[PUBLISH] Deleting replaced rows of %s by row id\n", view_name.c_str());
		sql += create + old_rows + " AS " + old_with_row_ids + ";\n";
		old_query = "SELECT * EXCLUDE (" + string(PUBLISH_ROW_ID) + ") FROM " + old_rows;
	}
	auto weight = quote("openivm_publish_weight");
	// Keep sign-only and spelling-only changes when computing the published delta.
	vector<string> encoded_columns;
	vector<string> encoded_keys;
	vector<string> decoded_columns;
	string witnesses;
	idx_t representation_keys = 0;
	for (idx_t index = 0; index < columns.size(); index++) {
		const auto &column = quoted_columns[index];
		const auto &type = column_types[index];
		if (dialect == SqlDialect::SPARK && !type.IsFloating()) {
			auto encoded = SqlUtils::SparkFloatingValueSQL(column, type);
			if (encoded != column) {
				// Spark normalizes nested floating values in GROUP BY keys and in the returned rows.
				if (encoded_columns.empty()) {
					encoded_columns = encoded_keys = decoded_columns = quoted_columns;
				}
				encoded_columns[index] = encoded + " AS " + column;
				encoded_keys[index] = std::move(encoded);
				decoded_columns[index] = SqlUtils::SparkFloatingValueSQL(column, type, true) + " AS " + column;
			}
		}
		if (identity.KeySQL(column, type).empty()) {
			auto key = SqlUtils::ComparisonIdentitySQL(column, type, dialect, identity.collation);
			if (!key.empty()) {
				witnesses += ", " + key;
				representation_keys++;
			}
		}
	}
	OPENIVM_DEBUG_PRINT("[PUBLISH] Retained %zu representation grouping keys (collation '%s') for %s\n",
	                    representation_keys, identity.collation.c_str(), view_name.c_str());
	const bool encode = !encoded_columns.empty();
	auto group_list =
	    (encode ? StringUtil::Join(encoded_keys, ", ") : identity.KeyList(columns, column_types, "", quote)) +
	    witnesses;
	auto group_columns =
	    encode ? StringUtil::Join(encoded_columns, ", ") : identity.GroupedSelect(columns, column_types, "", quote);
	auto grouped = "SELECT " + group_columns + ", SUM(" + weight + ") AS " + weight +
	               " FROM (SELECT *, CAST(-1 AS BIGINT) AS " + weight + " FROM (" + old_query +
	               ") old_rows UNION ALL SELECT *, CAST(1 AS BIGINT) FROM " + next + ") signed_rows GROUP BY " +
	               group_list + " HAVING SUM(" + weight + ") <> 0";
	if (encode) {
		grouped = "SELECT " + StringUtil::Join(decoded_columns, ", ") + ", " + weight + " FROM (" + grouped +
		          ") openivm_encoded_rows";
	}
	if (!shared_storage) {
		sql += create + changes + " AS " + grouped + ";\n";
	}
	if (write_delta) {
		string timestamp = timestamp_sql.empty() ? openivm::UTC_NOW_SQL : timestamp_sql;
		auto delta_columns = StringUtil::Join(quoted_columns, ", ", [](const string &column) { return "c." + column; });
		auto expansion = SqlUtils::BuildRowRepetitionSQL("abs(c." + weight + ")", "repetitions", dialect);
		sql += "INSERT INTO " + delta + " (" + column_list + ", openivm_multiplicity, openivm_timestamp) SELECT " +
		       delta_columns + ", CAST(sign(c." + weight + ") AS INTEGER), " + timestamp + " FROM " +
		       (shared_storage ? "(" + grouped + ")" : changes) + " c" + expansion + consumer_filter + ";\n";
	}
	// Shared storage already contains the new rows. A separate publication
	// replaces only affected bags, preserving its physical relation identity.
	if (!shared_storage) {
		if (delete_by_row_id) {
			sql += "DELETE FROM " + visible + " WHERE rowid IN (SELECT v." + PUBLISH_ROW_ID + " FROM " + old_rows +
			       " v SEMI JOIN " + changes + " d ON " + equality + ");\n";
			sql += "INSERT INTO " + visible + " SELECT v.* FROM " + next + " v SEMI JOIN " + changes + " d ON " +
			       equality + ";\n";
		} else if (dialect == SqlDialect::DUCKDB) {
			sql += "DELETE FROM " + visible + " AS v USING " + changes + " d WHERE " + equality + ";\n";
			sql += "INSERT INTO " + visible + " SELECT v.* FROM " + next + " v SEMI JOIN " + changes + " d ON " +
			       equality + ";\n";
		} else {
			sql += "DELETE FROM " + visible + " AS v WHERE EXISTS (SELECT 1 FROM " + changes + " d WHERE " + equality +
			       ");\n";
			sql += "INSERT INTO " + visible + " SELECT v.* FROM " + next + " v WHERE EXISTS (SELECT 1 FROM " + changes +
			       " d WHERE " + equality + ");\n";
		}
	}
	if (!shared_storage && !direct_native_refresh) {
		// A private refresh connection discards its temporary stages when it closes.
		sql += "DROP TABLE " + changes + ";\nDROP TABLE " + next + ";\n";
		if (delete_by_row_id) {
			sql += "DROP TABLE " + old_rows + ";\n";
		}
	}
	if (write_delta) {
		sql += RefreshMetadata::BuildDeltaCleanupSQL(delta, delta_name, metadata_table, nullptr, delta_metadata_tables,
		                                             "", "", "", dialect == SqlDialect::DUCKDB, dialect);
	}
	OPENIVM_DEBUG_PRINT("[PUBLISH] Compiled visible-row publication for %s\n", view_name.c_str());
	return sql + clear_delta;
}

string BuildSharedProjectionDeltaSQL(const string &view_name, const string &prefix, const string &appended_rows,
                                     const vector<string> &publication_columns, const string &metadata_table,
                                     const vector<string> &delta_metadata_tables, const string &net_table,
                                     bool consumers_absent, bool net_has_ordinal) {
	auto name = SqlUtils::DeltaName(PublishedViewName(view_name));
	auto target = prefix + SqlUtils::QuoteIdentifier(name);
	if (consumers_absent) {
		return "DELETE FROM " + target + ";\n";
	}
	auto columns = SqlUtils::JoinQuotedColumns(publication_columns);
	auto consumers = RefreshMetadata::BuildDeltaConsumersSQL(target, name, metadata_table, delta_metadata_tables);
	string source;
	if (net_table.empty()) {
		D_ASSERT(!appended_rows.empty());
		// Downstream row-based consumers need one signed record per appended copy.
		source = "SELECT *, CAST(1 AS INTEGER) AS openivm_multiplicity FROM (" + appended_rows + ") openivm_appended";
	} else {
		auto repeats = SqlUtils::BuildRowRepetitionSQL("abs(n._net)", "repetitions", SqlDialect::DUCKDB);
		source = "SELECT n.*, CAST(sign(n._net) AS INTEGER) AS openivm_multiplicity FROM " + net_table + " n" + repeats;
	}
	auto sql = "INSERT INTO " + target + " (" + columns + ", openivm_multiplicity, openivm_timestamp) SELECT " +
	           columns + ", openivm_multiplicity, " + openivm::UTC_NOW_SQL + " FROM (SELECT *" +
	           (net_has_ordinal ? string() : ", CAST(0 AS BIGINT) AS " + string(openivm::PUBLISHED_ORDINAL_COL)) +
	           " FROM (" + source + ") signed_rows) openivm_pending WHERE EXISTS (" + consumers + ");\n";
	if (!net_table.empty()) {
		sql += "DROP TABLE " + net_table + ";\n";
	}
	return sql + RefreshMetadata::BuildDeltaCleanupSQL(target, name, metadata_table, nullptr, delta_metadata_tables, "",
	                                                   "", "", true);
}

} // namespace duckdb
