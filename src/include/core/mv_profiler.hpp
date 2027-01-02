#pragma once

#include "duckdb.hpp"
#include <chrono>

namespace duckdb {

struct MVProfileStep {
	string step_name;
	int64_t duration_ms;
	string detail;
};

class MVProfiler {
public:
	MVProfiler(ClientContext &context, string total_step, string view_name);
	bool Enabled() const {
		return enabled;
	}
	void AddStep(const string &name, std::chrono::steady_clock::time_point start, const string &detail = "");
	void AddMeasuredStep(const string &name, int64_t duration_ms, const string &detail = "");
	void AddTotal();
	// The statements that record the profile. The caller runs them in its own transaction.
	string TakeStatements(const string &table);

private:
	const bool enabled;
	int64_t retention_days = 31;
	string total_step;
	string view_name;
	string refresh_id;
	bool taken = false;
	std::chrono::steady_clock::time_point total_start;
	vector<MVProfileStep> steps;
};

} // namespace duckdb
