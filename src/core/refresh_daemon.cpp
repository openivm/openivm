#include "core/refresh_daemon.hpp"

#include "core/client_stack.hpp"
#include "core/openivm_constants.hpp"
#include "core/openivm_debug.hpp"
#include "core/refresh_metadata.hpp"
#include "core/sql_utils.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/printer.hpp"
#include "duckdb/main/connection.hpp"

#include <algorithm>
#include <chrono>
#include <unordered_map>
#include <unordered_set>

namespace duckdb {

// The daemon whose cycle this thread runs. A cycle runs on a thread of its own, not the daemon thread.
static const void *&CycleState() {
	static thread_local const void *state = nullptr;
	return state;
}

shared_ptr<RefreshDaemon> RefreshDaemon::Get(DatabaseInstance &db) {
	return db.GetObjectCache().Get<RefreshDaemon>(ObjectType());
}

void RefreshDaemon::Start(DatabaseInstance &db, bool restart) {
	auto daemon = db.GetObjectCache().GetOrCreate<RefreshDaemon>(ObjectType());
	if (!daemon) {
		throw InternalException("OpenIVM refresh daemon cache key is used by another object");
	}
	daemon->StartThread(db, restart);
}

static int64_t WakeSeconds(DatabaseInstance &db) {
	Value value;
	if (db.TryGetCurrentSetting(Identifier(RefreshDaemon::WAKE_SECONDS_SETTING), value) && !value.IsNull()) {
		return value.GetValue<int64_t>();
	}
	return RefreshDaemon::DEFAULT_WAKE_SECONDS;
}

void RefreshDaemon::StartThread(DatabaseInstance &db, bool restart) {
	std::lock_guard<std::mutex> lifecycle(lifecycle_mutex_);
	if (restart) {
		StopThread();
	}
	if (!state_) {
		auto state =
		    make_shared_ptr<State>(weak_ptr<DatabaseInstance>(db.shared_from_this()), restart, WakeSeconds(db));
		thread_ = std::thread(&RefreshDaemon::Run, state);
		std::lock_guard<std::mutex> guard(state_mutex_);
		state_ = std::move(state);
	}
	if (restart) {
		state_->Signal(false);
	}
}

void RefreshDaemon::StopThread() {
	if (!state_) {
		return;
	}
	state_->Signal(true);
	if (thread_.joinable()) {
		if (thread_.get_id() == std::this_thread::get_id() || CycleState() == state_.get()) {
			// We are on the daemon thread: either it dropped the last reference to its database, which
			// is now being destroyed (with this handle), or a refresh hook its cycle runs restarted the daemon.
			// A thread cannot join itself, so detach it. It finishes its current cycle, sees the shutdown
			// flag and exits, touching only the State it co-owns, never this handle or a closed database.
			thread_.detach();
		} else {
			thread_.join();
		}
	}
	std::lock_guard<std::mutex> guard(state_mutex_);
	state_.reset();
}

void RefreshDaemon::SetWakeSeconds(int64_t seconds) {
	auto state = CurrentState();
	if (!state) {
		return;
	}
	{
		std::lock_guard<std::mutex> guard(state->cv_mutex);
		state->wake_seconds = seconds;
	}
	state->Signal(false);
}

RefreshDaemon::~RefreshDaemon() {
	OPENIVM_DEBUG_PRINT("[REFRESH DAEMON] Database shutting down; stopping its daemon\n");
	std::lock_guard<std::mutex> lifecycle(lifecycle_mutex_);
	StopThread();
}

void RefreshDaemon::State::Signal(bool stop) {
	{
		// Set under the wait mutex so the thread cannot miss the notification and sleep a full wake interval.
		std::lock_guard<std::mutex> guard(cv_mutex);
		(stop ? shutdown : wake_requested) = true;
	}
	cv.notify_all();
}

bool RefreshDaemon::State::ShuttingDown() {
	std::lock_guard<std::mutex> guard(cv_mutex);
	return shutdown;
}

int64_t RefreshDaemon::State::GetEffectiveInterval(const string &view_name) const {
	std::lock_guard<std::mutex> guard(backoff_mutex);
	auto it = effective_intervals.find(view_name);
	return it == effective_intervals.end() ? -1 : it->second; // -1: not backed off, use configured interval
}

shared_ptr<RefreshDaemon::State> RefreshDaemon::CurrentState() const {
	std::lock_guard<std::mutex> guard(state_mutex_);
	return state_;
}

RefreshDaemon::ViewStatus RefreshDaemon::GetViewStatus(const string &view_name, const Value &last_refresh) const {
	ViewStatus status;
	auto state = CurrentState();
	if (!state) {
		return status;
	}
	status.effective_interval = state->GetEffectiveInterval(view_name);
	{
		std::lock_guard<std::mutex> guard(state->backoff_mutex);
		auto it = state->last_scheduled_refresh.find(view_name);
		if (it != state->last_scheduled_refresh.end() && !last_refresh.IsNull() &&
		    it->second.watermark == last_refresh.ToString()) {
			status.last_scheduled_refresh = Value::TIMESTAMP(it->second.started_at);
		}
	}
	std::lock_guard<std::mutex> guard(state->status_mutex);
	status.refreshing = state->currently_refreshing == view_name;
	auto error = state->failures.find(view_name);
	// A later successful refresh or a replacement of the view advances its watermark.
	if (error != state->failures.end() &&
	    (last_refresh.IsNull() || last_refresh.GetValue<timestamp_t>() <= error->second.reported_at)) {
		status.last_error = error->second.message;
	}
	return status;
}

void RefreshDaemon::Run(shared_ptr<State> state) {
	OPENIVM_DEBUG_PRINT("[REFRESH DAEMON] Started\n");
	while (true) {
		{
			std::unique_lock<std::mutex> lock(state->cv_mutex);
			state->cv.wait_for(lock, std::chrono::seconds(state->wake_seconds),
			                   [&] { return state->shutdown || state->wake_requested; });
			if (state->shutdown) {
				break;
			}
			state->wake_requested = false;
		}
		// Hold the database only for one cycle. If its owner closed it meanwhile, this thread drops the
		// last reference at the end of the iteration and destroys it here; that stops this daemon.
		auto db = state->db.lock();
		if (!db) {
			OPENIVM_DEBUG_PRINT("[REFRESH DAEMON] Database closed; stopping\n");
			break;
		}
		// Refreshes bind each view's SQL, as deep as the view's. RunCycle reports its own failures;
		// a cycle that cannot get a thread is skipped and retried on the next wake.
		try {
			RunWithClientStack([&]() {
				CycleState() = state.get();
				RunCycle(*state, *db);
			});
		} catch (std::exception &e) {
			Printer::Print("Warning: OpenIVM skipped a scheduled refresh cycle: " + ErrorData(e).Message());
		}
	}
	OPENIVM_DEBUG_PRINT("[REFRESH DAEMON] Stopped\n");
}

struct DueView {
	const RefreshMetadata::ScheduledView *schedule;
	int64_t interval;
};

static void OrderDueViews(Connection &con, RefreshMetadata &metadata, vector<DueView> &due,
                          const string &cascade_mode) {
	// Scheduled views arrive grouped by metadata location, where view keys are unique.
	for (auto first = due.begin(); first != due.end();) {
		auto &view = *first->schedule;
		auto last = std::find_if(first + 1, due.end(), [&](const DueView &entry) {
			return entry.schedule->metadata_catalog != view.metadata_catalog ||
			       entry.schedule->metadata_schema != view.metadata_schema;
		});
		if (last - first > 1) {
			vector<string> targets;
			for (auto it = first; it != last; ++it) {
				targets.push_back(it->schedule->view_name);
			}
			RefreshMetadata::UseLocation(con, MetadataLocation(view.metadata_catalog, view.metadata_schema));
			auto order = metadata.GetPipelineRefreshOrder(targets, cascade_mode);
			if (cascade_mode == "upstream") {
				// Start at the leaves so their ancestors are handled in the same cascade.
				std::reverse(order.begin(), order.end());
			}
			std::unordered_map<string, idx_t> rank;
			for (idx_t i = 0; i < order.size(); ++i) {
				rank.emplace(std::move(order[i]), i);
			}
			std::sort(first, last, [&](const DueView &left, const DueView &right) {
				return rank.at(left.schedule->view_name) < rank.at(right.schedule->view_name);
			});
		}
		first = last;
	}
}

void RefreshDaemon::RunCycle(State &state, DatabaseInstance &db) {
	try {
		Connection con(db);
		OPENIVM_DEBUG_PRINT("[REFRESH DAEMON] Woke up\n");
		// Read on every cycle, so SET openivm_disable_daemon after LOAD also stops scheduled refresh.
		if (!state.explicit_start && SqlUtils::GetBoolSetting(*con.context, "openivm_disable_daemon", false)) {
			OPENIVM_DEBUG_PRINT("[REFRESH DAEMON] Disabled by openivm_disable_daemon; skipping cycle\n");
			return;
		}

		// Read cascade setting from the DB config
		auto cascade_mode =
		    StringUtil::Lower(SqlUtils::GetStringSetting(*con.context, "openivm_cascade_refresh", "downstream"));
		// Read adaptive backoff setting
		state.adaptive_backoff =
		    SqlUtils::GetBoolSetting(*con.context, "openivm_adaptive_backoff", state.adaptive_backoff);
		if (!state.adaptive_backoff) {
			// Turning backoff off returns every view to its configured interval.
			std::lock_guard<std::mutex> guard(state.backoff_mutex);
			state.effective_intervals.clear();
		}

		RefreshMetadata metadata(con);
		auto scheduled = metadata.GetScheduledViews();
		OPENIVM_DEBUG_PRINT("[REFRESH DAEMON] Scheduled views: %lu\n", (unsigned long)scheduled.size());
		{
			std::lock_guard<std::mutex> guard(state.status_mutex);
			if (!state.failures.empty()) {
				std::unordered_set<string> scheduled_keys;
				for (auto &view : scheduled) {
					scheduled_keys.insert(SqlUtils::FullName(view.catalog_name, view.schema_name, view.view_name));
				}
				for (auto it = state.failures.begin(); it != state.failures.end();) {
					it = scheduled_keys.count(it->first) ? std::next(it) : state.failures.erase(it);
				}
			}
		}

		vector<DueView> due;
		for (auto &sv : scheduled) {
			if (state.ShuttingDown()) {
				return;
			}
			auto view_key = SqlUtils::FullName(sv.catalog_name, sv.schema_name, sv.view_name);
			auto backed_off = state.GetEffectiveInterval(view_key);
			int64_t interval = backed_off < 0 ? sv.interval_seconds : backed_off;
			// Due once the interval has passed since both the source watermark and this daemon's last
			// refresh of the view: a refresh without source changes does not advance the watermark.
			{
				std::lock_guard<std::mutex> guard(state.backoff_mutex);
				auto last = state.last_scheduled_refresh.find(view_key);
				if (last != state.last_scheduled_refresh.end() && last->second.watermark == sv.last_update &&
				    std::chrono::steady_clock::now() - last->second.started < std::chrono::seconds(interval)) {
					continue; // not due yet
				}
			}
			if (!sv.last_update.empty()) {
				auto elapsed_result = con.Query("SELECT EXTRACT(EPOCH FROM (" + string(openivm::UTC_NOW_SQL) + " - '" +
				                                sv.last_update + "'::TIMESTAMP))");
				if (!elapsed_result->HasError() && elapsed_result->RowCount() > 0 &&
				    !elapsed_result->Collection().GetValue(0, 0).IsNull()) {
					auto elapsed_seconds = elapsed_result->Collection().GetValue(0, 0).GetValue<double>();
					// A watermark in the future means that the clock was set back: do not wait for it to catch up.
					if (elapsed_seconds >= 0 && elapsed_seconds < static_cast<double>(interval)) {
						continue; // not due yet
					}
				}
			}

			due.push_back({&sv, interval});
		}
		if (due.size() > 1 && (cascade_mode == "downstream" || cascade_mode == "upstream" || cascade_mode == "both")) {
			OrderDueViews(con, metadata, due, cascade_mode);
		}

		// CascadeOrder returns view keys scoped to their metadata location.
		std::unordered_set<string> refreshed_this_cycle;
		std::unordered_map<string, const RefreshMetadata::ScheduledView *> scheduled_by_key;
		for (auto &view : scheduled) {
			MetadataLocation view_location(view.metadata_catalog, view.metadata_schema);
			scheduled_by_key.emplace(SqlUtils::FullName(view_location.catalog, view_location.schema, view.view_name),
			                         &view);
		}
		for (auto &entry : due) {
			if (state.ShuttingDown()) {
				break;
			}
			auto &sv = *entry.schedule;
			auto interval = entry.interval;
			MetadataLocation location(sv.metadata_catalog, sv.metadata_schema);
			if (refreshed_this_cycle.count(SqlUtils::FullName(location.catalog, location.schema, sv.view_name))) {
				continue;
			}
			RefreshMetadata::UseLocation(con, location);
			auto view_key = SqlUtils::FullName(sv.catalog_name, sv.schema_name, sv.view_name);

			{
				std::lock_guard<std::mutex> guard(state.status_mutex);
				state.currently_refreshing = view_key;
			}

			OPENIVM_DEBUG_PRINT("[REFRESH DAEMON] Refreshing '%s'\n", sv.view_name.c_str());
			auto started_at = Timestamp::GetCurrentTimestamp();
			auto before = std::chrono::steady_clock::now();

			string error;
			try {
				Connection refresh_con(db);
				auto result = refresh_con.Query("PRAGMA refresh_options('" + SqlUtils::EscapeValue(sv.catalog_name) +
				                                "', '" + SqlUtils::EscapeValue(sv.schema_name) + "', '" +
				                                SqlUtils::EscapeValue(sv.view_name) + "')");
				if (result->HasError()) {
					error = result->GetError();
				}
			} catch (std::exception &e) {
				error = e.what();
			}

			{
				std::lock_guard<std::mutex> guard(state.status_mutex);
				state.currently_refreshing.clear();
				if (error.empty()) {
					state.failures.erase(view_key);
				} else {
					state.failures[view_key] = {Timestamp::GetCurrentTimestamp(), error};
				}
			}
			if (!error.empty()) {
				Printer::Print("Warning: auto-refresh of '" + sv.display_name + "' failed: " + error);
				continue;
			}
			// Mark this view and any cascaded views as done for this cycle. Each scheduled one also starts its
			// cooldown: a cascaded view without changes keeps its watermark and would otherwise refresh again alone.
			{
				std::lock_guard<std::mutex> guard(state.backoff_mutex);
				state.last_scheduled_refresh[view_key] = {started_at, before, sv.last_update};
				for (auto &node : metadata.CascadeOrder(sv.view_name, cascade_mode)) {
					auto node_key = SqlUtils::FullName(location.catalog, location.schema, node);
					refreshed_this_cycle.insert(node_key);
					auto cascaded = scheduled_by_key.find(node_key);
					if (cascaded != scheduled_by_key.end()) {
						auto &node_view = *cascaded->second;
						state.last_scheduled_refresh[SqlUtils::FullName(node_view.catalog_name, node_view.schema_name,
						                                                node_view.view_name)] = {started_at, before,
						                                                                         node_view.last_update};
					}
				}
			}
			auto duration_seconds =
			    std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now() - before).count();
			// Adaptive backoff
			if (state.adaptive_backoff && duration_seconds > sv.interval_seconds) {
				// The cap limits growth; it never shortens a configured interval above it.
				int64_t new_interval = std::max(sv.interval_seconds, std::min(interval * 2, MAX_BACKOFF_SECONDS));
				{
					std::lock_guard<std::mutex> guard(state.backoff_mutex);
					state.effective_intervals[view_key] = new_interval;
				}
				Printer::Print("Warning: refresh of '" + sv.display_name + "' took " + to_string(duration_seconds) +
				               "s (interval: " + to_string(sv.interval_seconds) +
				               "s). Increasing effective interval to " + to_string(new_interval) +
				               "s. Set openivm_adaptive_backoff = false to disable.");
			} else if (state.adaptive_backoff) {
				std::lock_guard<std::mutex> guard(state.backoff_mutex);
				state.effective_intervals.erase(view_key);
			}
		}
	} catch (std::exception &e) {
		OPENIVM_DEBUG_PRINT("[REFRESH DAEMON] Error: %s\n", e.what());
	}
}

} // namespace duckdb
