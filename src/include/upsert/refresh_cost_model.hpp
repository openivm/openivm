#ifndef REFRESH_COST_MODEL_HPP
#define REFRESH_COST_MODEL_HPP

#include "core/refresh_metadata.hpp"

namespace duckdb {

struct DeltaActivityResult;

struct RefreshCostEstimate {
	// Static model components
	double incremental_compute;
	double incremental_upsert;
	double recompute_compute;
	double recompute_replace;

	// Totals (static model)
	double incremental_cost; // = incremental_compute + incremental_upsert
	double recompute_cost;   // = recompute_compute + recompute_replace

	// Calibrated predictions (from regression, or == static totals if uncalibrated)
	double incremental_predicted_ms;
	double recompute_predicted_ms;

	// Whether regression was used (true) or static fallback (false)
	bool calibrated;

	// Strategy this view uses on refresh — drives both the history label and the
	// meaning of `incremental_compute` / `incremental_upsert`. For "incremental"
	// views the fields hold delta-driven IVM cost. For fixed strategy views they
	// hold that strategy's affected-domain cost. Known labels: "incremental",
	// "group_recompute", "window_partition",
	// "distinct_incremental", "semi_anti_recompute", and "full".
	string strategy_label;

	bool ShouldRecompute() const {
		return recompute_predicted_ms < incremental_predicted_ms;
	}
};

/// Estimate costs of incremental refresh vs full recompute for the stored view query.
/// Plans the query, walks the plan tree to collect base table and pending delta
/// cardinalities, and computes a cost estimate for both strategies. If sufficient
/// execution history exists, applies learned regression to calibrate predictions.
/// Runs inside the caller's transaction on `context`.
RefreshCostEstimate EstimateViewRefreshCost(ClientContext &context, const string &view_query_sql,
                                            const string &view_name, const DeltaActivityResult &delta_activity,
                                            const Value &creation_search_path,
                                            shared_ptr<const RefreshMetadata::ViewRecord> record = nullptr);

/// Pragma function: returns the refresh cost estimate for a view as a string.
string RefreshCostQuery(ClientContext &context, const FunctionParameters &parameters);

/// Pragma function: returns refresh history for a view.
string RefreshCostHistoryQuery(ClientContext &context, const FunctionParameters &parameters);

} // namespace duckdb

#endif // REFRESH_COST_MODEL_HPP
