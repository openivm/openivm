#pragma once

// Helpers for benchmarks that read openivm_views. view_name holds an encoded internal key; the
// SQL-facing name lives in view_sql_name, so a SQL name must be resolved to its key first.

#include "duckdb.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/parser/keyword_helper.hpp"
#include "core/refresh_metadata.hpp"

#include <string>
#include <vector>

namespace openivm_bench {

struct ViewTypeLookup {
	bool found = false;
	int64_t type = 0;
	std::string key;
	std::string error;
};

// Resolves the MV named `sql_name` in the connection's current catalog/schema to its metadata key
// via RefreshMetadata::FindViewKey, then reads its refresh type from the metadata location of that catalog.
// `con` may point at a DuckLake catalog (USE dl.main).
inline ViewTypeLookup LookupViewType(duckdb::DuckDB &db, duckdb::Connection &con, const std::string &sql_name) {
	ViewTypeLookup out;
	duckdb::Connection meta_con(db);
	std::string views;
	try {
		auto loc = con.Query("SELECT current_database(), current_schema()");
		if (!loc || loc->HasError() || loc->RowCount() == 0) {
			out.error = loc ? loc->GetError() : "no result";
			return out;
		}
		auto catalog = loc->Collection().GetValue(0, 0).ToString();
		auto location = duckdb::RefreshMetadata::ResolveLocation(*meta_con.context, catalog);
		views = location.Table("openivm_views");
		duckdb::RefreshMetadata metadata(*meta_con.context, location);
		out.key = metadata.FindViewKey(catalog, loc->Collection().GetValue(1, 0).ToString(), sql_name);
	} catch (std::exception &e) {
		out.error = e.what();
		return out;
	}
	if (out.key.empty()) {
		return out;
	}
	auto result =
	    meta_con.Query("SELECT type FROM " + views + " WHERE view_name = " + duckdb::Value(out.key).ToSQLString());
	if (!result || result->HasError()) {
		out.error = result ? result->GetError() : "no result";
		return out;
	}
	if (result->RowCount() > 0) {
		out.type = result->Collection().GetValue(0, 0).GetValue<int64_t>();
		out.found = true;
	}
	return out;
}

struct LeftoverView {
	std::string key;
	std::string catalog;
	std::string schema;
};

// Lists metadata rows of every attached database whose SQL-facing name matches `sql_like` (a LIKE pattern), with the
// catalog/schema that hold their data table. Must run before DROP VIEW removes the rows.
inline std::vector<LeftoverView> ListLeftoverViews(duckdb::Connection &con, const std::string &sql_like) {
	std::vector<LeftoverView> out;
	for (auto &views_table : duckdb::RefreshMetadata::MetadataTables(*con.context, "openivm_views")) {
		auto meta =
		    con.Query("SELECT view_name, view_catalog, COALESCE(view_schema, 'main') FROM " + views_table +
		              " WHERE COALESCE(view_sql_name, view_name) LIKE " + duckdb::Value(sql_like).ToSQLString());
		if (meta && !meta->HasError()) {
			for (auto &row : meta->Collection().Rows()) {
				out.push_back({row.GetValue(0).ToString(), row.GetValue(1).ToString(), row.GetValue(2).ToString()});
			}
		}
	}
	return out;
}

} // namespace openivm_bench
