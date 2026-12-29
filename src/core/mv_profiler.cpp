#include "core/mv_profiler.hpp"
#include "core/compiled_sql_archive.hpp"
#include "core/sql_utils.hpp"
#include <algorithm>

namespace duckdb {

MVProfiler::MVProfiler(ClientContext &context, string total_step, string view_name)
    : enabled(SqlUtils::GetBoolSetting(context, "openivm_profile_refresh", false)), total_step(std::move(total_step)),
      view_name(std::move(view_name)), refresh_id(enabled ? NewCompilationId(this->view_name) : string()),
      total_start(std::chrono::steady_clock::now()) {
	Value retention;
	if (enabled && context.TryGetCurrentSetting(Identifier("openivm_profile_retention_days"), retention) &&
	    !retention.IsNull()) {
		retention_days = std::max<int64_t>(0, retention.GetValue<int64_t>());
	}
}

void MVProfiler::AddStep(const string &name, std::chrono::steady_clock::time_point start, const string &detail) {
	if (enabled) {
		AddMeasuredStep(
		    name,
		    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start).count(),
		    detail);
	}
}

void MVProfiler::AddMeasuredStep(const string &name, int64_t duration_ms, const string &detail) {
	if (enabled) {
		steps.push_back({name, duration_ms, detail});
	}
}

void MVProfiler::AddTotal() {
	AddStep(total_step, total_start);
}

string MVProfiler::TakeStatements(const string &table) {
	if (!enabled || taken || steps.empty()) {
		return string();
	}
	taken = true;
	string values;
	AppendValues(values);
	return RetentionSQL(table, retention_days) + ";\n" + InsertSQL(table, values) + ";\n";
}

void MVProfiler::AppendValues(string &values) const {
	for (idx_t i = 0; i < steps.size(); i++) {
		auto &step = steps[i];
		if (!values.empty()) {
			values += ", ";
		}
		values += "('" + SqlUtils::EscapeValue(refresh_id) + "', '" + SqlUtils::EscapeValue(view_name) +
		          "', CAST(current_timestamp AS TIMESTAMP), " + to_string(i) + ", '" +
		          SqlUtils::EscapeValue(step.step_name) + "', " + to_string(step.duration_ms) + ", '" +
		          SqlUtils::EscapeValue(step.detail) + "')";
	}
}

string MVProfiler::RetentionSQL(const string &profile_table, int64_t retention_days) {
	return "DELETE FROM " + profile_table + " WHERE profile_timestamp < current_timestamp::TIMESTAMP - INTERVAL '" +
	       to_string(retention_days) + " days'";
}

string MVProfiler::InsertSQL(const string &profile_table, const string &values) {
	// refresh_id is unique per statement; remote catalogs support neither INSERT OR
	// REPLACE nor DuckDB column defaults.
	return "INSERT INTO " + profile_table +
	       " (refresh_id, view_name, profile_timestamp, step_order, step_name, duration_ms, detail) VALUES " + values;
}

} // namespace duckdb
