#include "upsert/refresh_internal.hpp"

#include "core/openivm_constants.hpp"
#include "core/openivm_debug.hpp"
#include "core/sql_utils.hpp"
#include "duckdb/main/connection.hpp"

namespace duckdb {

static string SnapshotChecks(const string &ids, bool single, const string &watermark, const string &current) {
	auto contains = [&](const string &key) {
		auto function = single ? "list_contains" : "list_has_any";
		return "COALESCE(system.main." + string(function) + "(changes['" + key + "'], " + ids + "), false)";
	};
	auto insert_expr = contains("tables_inserted_into") + " OR " + contains("inlined_insert");
	auto delete_expr = contains("tables_deleted_from") + " OR " + contains("inlined_delete");
	auto structural_expr = contains("tables_altered") + " OR " + contains("tables_dropped");
	// An expired watermark or intermediate snapshot invalidates row deltas.
	auto pending = " FILTER (WHERE snapshot_id > " + watermark + "), false)";
	return "COALESCE(bool_or(" + insert_expr + ")" + pending + ", COALESCE(bool_or(" + delete_expr + ")" + pending +
	       ", COALESCE(bool_or(" + structural_expr + ")" + pending + ", COUNT(snapshot_id) - 1 = " + current + " - " +
	       watermark;
}

static string BuildDuckLakeSnapshotActivitySQL(const string &catalog_name, const vector<int64_t> &table_ids,
                                               int64_t last_snapshot_id, int64_t current_snapshot_id) {
	D_ASSERT(!table_ids.empty());
	vector<string> ids;
	for (auto id : table_ids) {
		ids.push_back("'" + to_string(id) + "'");
	}
	const bool single = ids.size() == 1;
	auto values = single ? ids.front() : "[" + StringUtil::Join(ids, ",") + "]";
	auto first = to_string(last_snapshot_id);
	auto last = to_string(current_snapshot_id);
	return "SELECT " + SnapshotChecks(values, single, first, last) + " FROM ducklake_snapshots('" +
	       SqlUtils::EscapeValue(catalog_name) + "') WHERE snapshot_id BETWEEN " + first + " AND " + last;
}

// A wide join can read the same DuckLake manifest many times. Resolve each table
// at its own watermark, then check all outstanding ranges in one scan per catalog.
static vector<DuckLakeTableActivity> ProbeDuckLakeSources(RefreshMetadata &metadata, Connection &con,
                                                          const string &view_name,
                                                          const vector<DuckLakeSourceSpec> &sources) {
	vector<DuckLakeTableActivity> results(sources.size());
	struct Pending {
		idx_t index;
		int64_t table;
	};
	unordered_map<string, vector<Pending>> probes;
	for (idx_t i = 0; i < sources.size(); i++) {
		auto &source = sources[i];
		auto &activity = results[i];
		if (source.old_snap < 0 || source.current_snap < 0) {
			continue;
		}
		auto identity =
		    metadata.ResolveDuckLakeSourceIdentity(view_name, source.metadata_key, source.loc.catalog_name,
		                                           source.loc.schema_name, source.old_snap, source.current_snap);
		if (!identity.resolved || identity.current_table_id < 0) {
			continue;
		}
		if (identity.changed || source.current_snap < source.old_snap) {
			activity.ok = activity.has_changes = activity.has_deletes = activity.requires_full_refresh = true;
			continue;
		}
		// An old transactional refresh may have left an obsolete id even when the watermark matches.
		if (source.old_snap == source.current_snap) {
			activity.ok = true;
			continue;
		}
		if (identity.stored_table_id < 0) {
			activity.source_table_id_to_backfill = identity.current_table_id;
		}
		probes[source.loc.catalog_name].push_back({i, identity.current_table_id});
	}
	for (auto &entry : probes) {
		auto &pending = entry.second;
		string sql;
		if (pending.size() == 1) {
			auto &source = sources[pending.front().index];
			sql = BuildDuckLakeSnapshotActivitySQL(entry.first, {pending.front().table}, source.old_snap,
			                                       source.current_snap);
		} else {
			vector<string> rows;
			for (auto &probe : pending) {
				auto &source = sources[probe.index];
				rows.push_back("(" + to_string(probe.index) + ", '" + to_string(probe.table) + "', " +
				               to_string(source.old_snap) + "::BIGINT, " + to_string(source.current_snap) +
				               "::BIGINT)");
			}
			// A LEFT JOIN preserves a probe with no manifest records. COUNT(snapshot_id)
			// then reports missing history rather than an unchanged source.
			sql = "SELECT " + SnapshotChecks("p.tid", true, "p.lo", "p.hi") + " FROM (VALUES " +
			      StringUtil::Join(rows, ",") + ") p(idx,tid,lo,hi) LEFT JOIN ducklake_snapshots('" +
			      SqlUtils::EscapeValue(entry.first) +
			      "') ON snapshot_id BETWEEN p.lo AND p.hi"
			      " GROUP BY p.idx, p.lo, p.hi ORDER BY p.idx ASC";
		}
		auto result = con.Query(sql);
		if (result->HasError() || result->RowCount() != pending.size()) {
			continue; // Caller falls back to the row-level probes for these sources.
		}
		auto rows = result->Collection().GetRows();
		for (idx_t i = 0; i < pending.size(); i++) {
			auto flag = [&](idx_t col) {
				auto value = rows[i].GetValue(col);
				return !value.IsNull() && value.GetValue<bool>();
			};
			auto &activity = results[pending[i].index];
			activity.ok = true;
			activity.requires_full_refresh = flag(2) || !flag(3);
			activity.has_deletes = flag(1) || activity.requires_full_refresh;
			activity.has_changes = flag(0) || activity.has_deletes;
		}
	}
	return results;
}

DuckLakeTableActivity ProbeDuckLakeSnapshotActivity(RefreshMetadata &metadata, Connection &con, const string &view_name,
                                                    const string &table_name, const string &catalog_name,
                                                    const string &schema_name, int64_t last_snapshot_id,
                                                    int64_t current_snapshot_id) {
	DuckLakeSourceSpec source {
	    table_name, {catalog_name, schema_name, table_name}, last_snapshot_id, current_snapshot_id};
	return ProbeDuckLakeSources(metadata, con, view_name, {source}).front();
}

DuckLakeTableActivity ProbeDuckLakeTableChanges(Connection &con, const DuckLakeSourceLocation &loc,
                                                const vector<int64_t> &table_ids, int64_t after_snapshot_id,
                                                int64_t through_snapshot_id) {
	DuckLakeTableActivity activity;
	if (after_snapshot_id < 0 || through_snapshot_id < after_snapshot_id) {
		return activity;
	}
	if (after_snapshot_id == through_snapshot_id) {
		activity.ok = true;
		return activity;
	}
	if (!table_ids.empty() && std::all_of(table_ids.begin(), table_ids.end(), [](int64_t id) { return id >= 0; })) {
		// The manifest also reports ALTER and DROP, and a recreated table drops the old id.
		auto sql =
		    BuildDuckLakeSnapshotActivitySQL(loc.catalog_name, table_ids, after_snapshot_id, through_snapshot_id);
		auto result = con.Query(sql);
		if (!result->HasError() && result->RowCount() == 1) {
			activity.ok = result->Collection().GetValue(3, 0).GetValue<bool>();
			for (idx_t col = 0; col < 3; col++) {
				auto changed = result->Collection().GetValue(col, 0);
				activity.has_changes = activity.has_changes || (!changed.IsNull() && changed.GetValue<bool>());
			}
			return activity;
		}
	}
	// A batch probe can only certify an unchanged catalog. Fall back to the
	// individual checks for diagnostics or a missing manifest.
	if (table_ids.size() != 1) {
		return activity;
	}
	RefreshMetadata metadata(con);
	auto stats = GetDuckLakeDeltaChangeStats(metadata, loc, after_snapshot_id, through_snapshot_id);
	activity.ok = stats.ok;
	activity.has_changes = stats.total > 0;
	return activity;
}

// Records a source. One whose changes could not be verified (`!ok`) counts as changed with deletes.
static void AddDeltaSource(DeltaActivityResult &summary, DeltaActivityResult::Source source) {
	if (!source.ok) {
		source.has_changes = true;
		source.has_deletes = true;
	}
	if (source.has_changes) {
		summary.tables_with_changes++;
		summary.active_delta_table_names.push_back(source.delta_table_name);
		summary.any_has_deletes = summary.any_has_deletes || source.has_deletes;
		summary.requires_full_refresh = summary.requires_full_refresh || source.requires_full_refresh;
	}
	summary.sources.push_back(std::move(source));
}

static void ApplyChangeStats(DeltaActivityResult::Source &source, const RefreshMetadata::DeltaChangeStats &stats) {
	source.ok = stats.ok;
	if (stats.ok) {
		source.pending_rows = stats.total;
		source.delete_rows = stats.deletes;
		source.has_changes = stats.total > 0;
		source.has_deletes = stats.deletes > 0;
	}
}

static void AccumulateDuckLakeDeltaSummary(DeltaActivityResult &summary, RefreshMetadata &metadata,
                                           const DuckLakeSourceSpec &spec,
                                           const DuckLakeTableActivity &metadata_activity) {
	const auto &loc = spec.loc;
	const auto &delta_table = spec.metadata_key;
	auto last_snap = spec.old_snap;
	auto cur_snap = spec.current_snap;
	DeltaActivityResult::Source source;
	source.delta_table_name = delta_table;
	source.source_table_name = loc.table_name.empty() ? delta_table : loc.table_name;
	source.catalog_name = loc.catalog_name;
	source.schema_name = loc.schema_name;
	source.ducklake = true;
	source.last_snapshot_id = last_snap;
	source.current_snapshot_id = cur_snap;
	if (cur_snap < 0 || last_snap < 0) {
		AddDeltaSource(summary, std::move(source));
		return;
	}
	source.backfill_source_table_id = metadata_activity.source_table_id_to_backfill >= 0;
	if (metadata_activity.ok) {
		source.ok = true;
		source.has_changes = metadata_activity.has_changes;
		source.has_deletes = metadata_activity.has_deletes;
		source.requires_full_refresh = metadata_activity.requires_full_refresh;
	} else {
		ApplyChangeStats(source, GetDuckLakeDeltaChangeStats(metadata, loc, last_snap, cur_snap));
	}
	if (source.ok && !source.has_changes && last_snap != cur_snap) {
		// Nothing in the range touched this table; consume the unrelated snapshots.
		summary.ducklake_snapshot_advances.emplace_back(delta_table, cur_snap,
		                                                metadata_activity.source_table_id_to_backfill);
	}
	AddDeltaSource(summary, std::move(source));
}

// A native source, with the physical delta and watermark its change stats are read from.
static DeltaActivityResult::Source DescribeStandardDeltaSource(RefreshMetadata &metadata, const string &view_name,
                                                               const string &delta_table,
                                                               const string &view_catalog_name,
                                                               const string &view_schema_name) {
	DeltaActivityResult::Source source;
	source.delta_table_name = delta_table;
	auto loc = metadata.GetSourceLocation(view_name, delta_table, view_catalog_name, view_schema_name);
	// A qualified key (sources with colliding names) still names the unqualified base table.
	source.source_table_name = BaseTableNameFromDeltaKey(loc.table_name);
	source.catalog_name = loc.catalog_name;
	source.schema_name = loc.schema_name;
	source.delta_table_sql =
	    metadata.ResolveDeltaQualifiedName(view_name, delta_table, view_catalog_name, view_schema_name);
	source.last_update = metadata.GetLastUpdateValue(view_name, delta_table);
	return source;
}

static bool IsInsertOnlyDeltaSummary(const DeltaActivityResult &summary, const vector<string> &delta_table_names) {
	if (summary.requires_full_refresh || summary.any_has_deletes) {
		return false;
	}
	return (!summary.has_join && delta_table_names.size() <= 1) || summary.all_ducklake ||
	       (summary.tables_with_changes <= 1 && delta_table_names.size() > 1);
}

DeltaActivityResult BuildDeltaActivityResult(RefreshMetadata &metadata, Connection &con, const RefreshTarget &target,
                                             const vector<string> &delta_table_names) {
	const auto &view_name = target.view_name;
	DeltaActivityResult summary;
	summary.has_join = metadata.HasJoin(view_name);
	// Native deltas are counted together. DuckLake manifests are shared within each catalog.
	vector<DuckLakeSourceSpec> lake_sources;
	vector<DeltaActivityResult::Source> standard_sources;
	vector<pair<string, string>> standard_deltas;
	for (auto &dt : delta_table_names) {
		if (metadata.IsDuckLakeTable(view_name, dt)) {
			auto loc = ResolveDuckLakeSourceLocation(metadata, target, dt);
			lake_sources.push_back({dt, loc, metadata.GetLastSnapshotId(view_name, dt),
			                        metadata.GetDuckLakeSourceSnapshot(loc.catalog_name)});
		} else {
			standard_sources.push_back(DescribeStandardDeltaSource(metadata, view_name, dt, target.view_catalog_name,
			                                                       target.view_schema_name));
			auto &last_update = standard_sources.back().last_update;
			// An empty watermark yields unverified stats.
			standard_deltas.emplace_back(standard_sources.back().delta_table_sql,
			                             last_update.IsNull() ? "" : last_update.ToString());
		}
	}
	auto standard_stats = metadata.GetStandardDeltaChangeStats(standard_deltas);
	auto lake_stats = ProbeDuckLakeSources(metadata, con, view_name, lake_sources);
	idx_t standard_index = 0, lake_index = 0;
	for (auto &dt : delta_table_names) {
		if (lake_index < lake_sources.size() && lake_sources[lake_index].metadata_key == dt) {
			AccumulateDuckLakeDeltaSummary(summary, metadata, lake_sources[lake_index], lake_stats[lake_index]);
			lake_index++;
			continue;
		}
		summary.all_ducklake = false;
		auto &source = standard_sources[standard_index];
		ApplyChangeStats(source, standard_stats[standard_index++]);
		AddDeltaSource(summary, std::move(source));
	}
	OPENIVM_DEBUG_PRINT("[UPSERT] Delta activity of %s: %zu of %zu sources changed\n", view_name.c_str(),
	                    summary.active_delta_table_names.size(), delta_table_names.size());
	return summary;
}

DeltaFastPathFlags ResolveDeltaFastPathFlags(ClientContext &context, RefreshMetadata &metadata, Connection &con,
                                             const RefreshTarget &target, RefreshType view_type,
                                             const vector<string> &delta_table_names,
                                             const DeltaActivityResult *precomputed_delta_activity,
                                             const openivm::CompileFacts *facts) {
	const auto &view_name = target.view_name;
	DeltaFastPathFlags flags;
	if (facts && facts->compile_only) {
		// compile_only sees empty tables and cannot detect insert-only itself, so the insert-only fast paths
		// run only when an external classifier has PROVEN this batch is append-only. Without that flag we keep
		// the conservative all-delta SQL.
		flags.active_delta_table_names = delta_table_names;
		flags.insert_only = facts->assume_insert_only;
	} else {
		auto summary = precomputed_delta_activity ? *precomputed_delta_activity
		                                          : BuildDeltaActivityResult(metadata, con, target, delta_table_names);
		flags.insert_only = IsInsertOnlyDeltaSummary(summary, delta_table_names);
		flags.active_delta_table_names = summary.active_delta_table_names;
	}
	if (flags.insert_only || (facts && facts->assume_insert_only)) {
		flags.retracts_on_insert =
		    SqlUtils::CanRetractOnInsert(metadata.GetViewQuery(view_name), view_type == RefreshType::SIMPLE_PROJECTION);
		if (flags.retracts_on_insert) {
			OPENIVM_DEBUG_PRINT("[UPSERT] Stored query of %s can retract on insert: insert-only fast paths disabled\n",
			                    view_name.c_str());
			flags.insert_only = false;
		}
	}
	// Each insert-only fast path has its own kill switch.
	flags.skip_agg_delete =
	    flags.insert_only && SqlUtils::GetBoolSetting(context, "openivm_skip_aggregate_delete", true);
	flags.skip_proj_delete =
	    flags.insert_only && SqlUtils::GetBoolSetting(context, "openivm_skip_projection_delete", true);
	flags.minmax_incremental =
	    flags.insert_only && SqlUtils::GetBoolSetting(context, "openivm_minmax_incremental", true);
	OPENIVM_DEBUG_PRINT("[UPSERT] insert_only=%d, skip_agg_delete=%d, skip_proj_delete=%d, minmax_incremental=%d "
	                    "active_sources=%zu\n",
	                    flags.insert_only, flags.skip_agg_delete, flags.skip_proj_delete, flags.minmax_incremental,
	                    flags.active_delta_table_names.size());
	return flags;
}

} // namespace duckdb
