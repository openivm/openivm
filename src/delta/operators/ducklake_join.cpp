#include "delta/operators/ducklake_join.hpp"
#include "delta/operators/join.hpp"
#include "core/openivm_constants.hpp"
#include "core/openivm_debug.hpp"
#include "core/refresh_metadata.hpp"
#include "core/sql_utils.hpp"
#include "core/mv_profiler.hpp"
#include "core/transaction_program.hpp"
#include "upsert/refresh_index_regen.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/planner/binder.hpp"
#include "storage/ducklake_scan.hpp"
#include "upsert/refresh_internal.hpp"

#include <algorithm>
#include <map>

namespace duckdb {

static string DuckLakeQualifiedTable(const string &catalog, const string &schema, const string &table_name,
                                     int64_t snapshot_id) {
	auto result = SqlUtils::FullName(catalog, schema, table_name);
	// -1 is the only sentinel; snapshot zero, if supplied by DuckLake, is valid.
	if (snapshot_id >= 0) { // mull-ignore: cxx_ge_to_gt,cxx_ge_to_lt
		result += " AT (VERSION => " + to_string(snapshot_id) + ")";
	}
	return result;
}

// ============================================================================
// BuildDuckLakeJoinTerms: N-term telescoping delta product
// ============================================================================

vector<unique_ptr<LogicalOperator>> BuildDuckLakeJoinTerms(DeltaOperatorInput input, ClientContext &context,
                                                           Binder &binder, const vector<JoinLeafInfo> &leaves,
                                                           bool has_left_join, bool flattened_leaves,
                                                           const vector<vector<DeltaJoinKeyProbe>> &key_probes,
                                                           DeltaSourceCache &source_cache,
                                                           const DuckLakeNullPaddingGuard &guard) {
	size_t N = leaves.size();
	vector<unique_ptr<LogicalOperator>> terms;

	// Collect last_snapshot_id for all leaves upfront in one metadata query.
	auto &con = input.context.metadata_con;
	vector<int64_t> old_snapshots(N);
	vector<int64_t> current_snapshots(N, -1);
	vector<string> table_catalogs(N);
	vector<string> table_schemas(N);
	vector<string> table_names(N);
	unordered_map<string, int64_t> stored_snapshots;
	auto sources =
	    ReadMetadata(con, MetadataRead {openivm::DELTA_TABLES_TABLE,
	                                    {"table_name", "last_snapshot_id", "source_catalog", "source_schema"},
	                                    {{"view_name", input.context.view}}});
	if (sources.error.HasError()) {
		throw Exception(ExceptionType::CATALOG, "IVM: could not read DuckLake snapshot metadata for view '" +
		                                            input.context.view + "': " + sources.error.Message());
	}
	for (auto &source : sources.rows) {
		if (source[0].IsNull() || source[1].IsNull()) {
			continue;
		}
		auto catalog = source[2].ToString();
		auto schema = source[3].ToString();
		auto name = RefreshMetadata::SourceTableName(source[0].ToString(), catalog, schema);
		stored_snapshots[StringUtil::Lower(SqlUtils::FullName(catalog, schema, name))] = source[1].GetValue<int64_t>();
	}
	for (size_t i = 0; i < N; i++) {
		auto *get = GetLeafScan(leaves[i]);
		D_ASSERT(get);
		auto table_ref = get->GetTable();
		table_catalogs[i] = table_ref->ParentCatalog().GetName().GetIdentifierName();
		table_schemas[i] = table_ref->schema.name.GetIdentifierName();
		table_names[i] = table_ref->name.GetIdentifierName();
		auto stored_snapshot = stored_snapshots.find(
		    StringUtil::Lower(SqlUtils::FullName(table_catalogs[i], table_schemas[i], table_names[i])));
		if (stored_snapshot == stored_snapshots.end()) {
			throw Exception(ExceptionType::CATALOG, "IVM: no snapshot ID recorded for DuckLake table '" +
			                                            table_names[i] + "' in view '" + input.context.view + "'");
		}
		old_snapshots[i] = stored_snapshot->second;
		// CreateDeltaGetNode reuses this snapshot instead of re-reading it for every term.
		auto &source_state = source_cache[table_ref.get()];
		source_state.last_snapshot = old_snapshots[i];
		source_state.has_last_snapshot = true;
		if (get->function.GetName().GetIdentifierName() == "ducklake_scan" && get->function.function_info) {
			auto &func_info = get->function.function_info->Cast<DuckLakeFunctionInfo>();
			current_snapshots[i] = static_cast<int64_t>(func_info.snapshot.snapshot_id);
		}
	}

	// Check if empty-delta term skipping is enabled.
	bool skip_empty_enabled = SqlUtils::GetBoolSetting(context, "openivm_skip_empty_deltas", true);

	// DuckLake snapshot ids are catalog-wide, not global across attached catalogs. A table can have
	// last_snapshot_id != current_snapshot because another table changed. Probe table-level changes before
	// building the term so unchanged tables do not force a full plan copy/rewrite.
	vector<bool> empty_table_delta(N, false);
	vector<bool> activity_known(N, false);
	vector<bool> covered(N, false);
	if (skip_empty_enabled) {
		auto compile_facts = openivm::CompileFactsContextSlot::Get(context);
		struct Probe {
			vector<idx_t> leaves;
			string proof;
		};
		std::map<string, Probe> net_probes;
		// Compile facts are an optimization cache; skipping this scan falls back to authoritative metadata probes.
		for (size_t i = 0; i < N; i++) { // mull-ignore: cxx_lt_to_ge
			auto &get = *GetLeafScan(leaves[i]);
			auto shape = FactDeltaShape(compile_facts, *get.GetTable());
			empty_table_delta[i] = StringUtil::CIEquals(shape, "UNCHANGED");
			// A quiet lookup has the same rows at both pins. Prefer the
			// bound snapshot for key probes and telescoping inner joins.
			if (!compile_facts.compile_only && !has_left_join && empty_table_delta[i] && old_snapshots[i] >= 0 &&
			    current_snapshots[i] > old_snapshots[i]) {
				old_snapshots[i] = current_snapshots[i];
			}
			if (!compile_facts.compile_only &&
			    (compile_facts.left_join_scope_keys_only ||
			     (!has_left_join && compile_facts.append_projection_delta)) &&
			    StringUtil::CIEquals(shape, "INSERT_ONLY")) {
				source_cache[get.GetTable().get()].insert_only_through = current_snapshots[i];
			}
			// A published lookup can rewrite a row while the join keys and
			// payload it exposes to this leaf stay identical. Only a net change
			// on those columns can affect the set of keys to repair.
			if (compile_facts.left_join_scope_keys_only && !compile_facts.compile_only &&
			    StringUtil::CIEquals(shape, "MIXED") && old_snapshots[i] >= 0 &&
			    current_snapshots[i] > old_snapshots[i] &&
			    std::none_of(get.names.begin(), get.names.end(), [](const auto &name) {
				    return StringUtil::CIEquals(name.GetIdentifierName(), openivm::MULTIPLICITY_COL);
			    })) {
				auto delta = BuildDuckLakeSignedDeltaRelation({table_catalogs[i], table_schemas[i], table_names[i]},
				                                              old_snapshots[i], current_snapshots[i]);
				vector<string> columns;
				if (NetDeltaProbeColumns(con, get, columns)) {
					string proof;
					bool partial = false;
					auto change = compile_facts.ducklake_single_changes.find(delta);
					if (change != compile_facts.ducklake_single_changes.end()) {
						auto column = DuckLakeScopeLookupColumn(input, leaves, i);
						covered[i] =
						    !column.empty() &&
						    LookupDuckLakeProjection(context, change->second + ":paired:" + column, "").value_or(false);
						bool complete = get.GetColumnIds().size() == get.GetTable()->GetColumns().LogicalColumnCount();
						partial = covered[i] && !complete;
						proof = change->second + (partial ? ":join_groups:" : ":join:") + NetDeltaProbeSQL(columns, "");
						auto cached = LookupDuckLakeProjection(context, proof, partial ? "" : change->second);
						// The same partial projection can feed several joins.
						// A mix of changed and cancelled groups is nonempty,
						// but must keep both signs in every consumer.
						if (partial && !cached &&
						    LookupDuckLakeProjection(context, proof + ":signed", "").value_or(false)) {
							covered[i] = false;
							cached = false;
						}
						// No projection can hide the changed field if the leaf
						// reads every column. Keep the term for a compact write.
						if (!cached && complete) {
							cached = LookupDuckLakeProjection(context, change->second + ":compact", change->second);
						}
						if (cached) {
							empty_table_delta[i] = *cached;
							activity_known[i] = true;
							continue;
						}
					}
					// An entire parent row can change without changing this join's
					// projection. For a partially cancelled feed, retain the signed
					// grouping so those keys cannot trigger a downstream rewrite.
					string probe;
					if (partial && !columns.empty()) {
						probe = "(SELECT CASE WHEN count(*) FILTER (WHERE n <> 0) = 0 THEN TRUE "
						        "WHEN bool_and(n <> 0) THEN FALSE END FROM (SELECT sum(" +
						        string(openivm::MULTIPLICITY_COL) + ") AS n FROM " + delta + " GROUP BY " +
						        StringUtil::Join(columns, ", ") + ") groups_)";
					} else {
						probe = "NOT EXISTS (" + NetDeltaProbeSQL(columns, delta) + ")";
					}
					auto &check = net_probes[probe];
					check.leaves.push_back(i);
					check.proof = std::move(proof);
				}
			}
			activity_known[i] = empty_table_delta[i] || StringUtil::CIEquals(shape, "INSERT_ONLY") ||
			                    StringUtil::CIEquals(shape, "MIXED");
		}
		// Run independent probes together so DuckLake resolves one catalog snapshot.
		// A failed probe must keep all its terms. Repeated scans can share a verdict
		// only if the range and the projected columns agree.
		if (!net_probes.empty()) {
			vector<string> checks;
			for (auto &probe : net_probes) {
				checks.push_back(probe.first);
			}
			auto start = std::chrono::steady_clock::now();
			auto result = QueryRefreshTransaction(context, con, "SELECT " + StringUtil::Join(checks, ", "));
			if (compile_facts.profiler) {
				compile_facts.profiler->AddStep("join_input_probe", start);
			}
			if (result && result->Count() == 1) {
				idx_t column = 0;
				for (auto &probe : net_probes) {
					auto empty = result->GetValue(column++, 0);
					if (empty.IsNull()) {
						if (!probe.second.proof.empty()) {
							RememberDuckLakeProjection(context, probe.second.proof + ":signed", true);
						}
						for (auto leaf : probe.second.leaves) {
							covered[leaf] = false;
						}
					} else {
						auto verdict = empty.GetValue<bool>();
						RememberDuckLakeProjection(context, probe.second.proof, verdict);
						for (auto leaf : probe.second.leaves) {
							empty_table_delta[leaf] = verdict;
						}
					}
				}
			}
		}
		OPENIVM_DEBUG_PRINT("[DuckLakeJoin] Reused source activity for %zu/%zu leaves\n",
		                    (size_t)std::count(activity_known.begin(), activity_known.end(), true), N);
		RefreshMetadata metadata(con);
		// Skipping table-activity probes only retains extra terms; it cannot omit a required delta term.
		for (size_t i = 0; i < N; i++) { // mull-ignore: cxx_lt_to_ge
			if (activity_known[i]) {
				continue;
			}
			// Negative means unavailable; fail open by retaining the term.
			if (current_snapshots[i] < 0) { // mull-ignore: cxx_lt_to_ge,cxx_lt_to_le
				continue;
			}
			// Equal snapshots prove emptiness; treating a changed snapshot as unknown only retains an extra term.
			if (old_snapshots[i] == current_snapshots[i]) { // mull-ignore: cxx_eq_to_ne
				empty_table_delta[i] = true;
				continue;
			}
			auto metadata_activity =
			    ProbeDuckLakeSnapshotActivity(metadata, con, input.context.view, table_names[i], table_catalogs[i],
			                                  table_schemas[i], old_snapshots[i], current_snapshots[i]);
			if (metadata_activity.ok) {
				if (!metadata_activity.has_changes) {
					empty_table_delta[i] = true;
				}
				continue;
			}
			auto changes = SqlUtils::DuckLakeChangesSQL("1", table_catalogs[i], table_schemas[i], table_names[i],
			                                            old_snapshots[i], current_snapshots[i]);
			// Failed probes fail open; the metadata path normally handles this before the SQL fallback.
			if (!DeltaJoinProbeExists(con, "(" + changes + ") openivm_delta_probe", "DuckLakeJoin")) {
				empty_table_delta[i] = true;
			}
		}
	}

	OPENIVM_DEBUG_PRINT("[DuckLakeJoin] Building N-term telescoping delta terms (%zu leaves, flattened=%s)\n", N,
	                    flattened_leaves ? "true" : "false");

	uint64_t active_mask = 0;
	for (size_t leaf = 0; leaf < N; leaf++) {
		if (!empty_table_delta[leaf]) {
			active_mask |= 1ULL << leaf;
		}
	}
	for (size_t i = 0; i < N; i++) {
		// Skip term if this table has no changes since last refresh.
		if (skip_empty_enabled && empty_table_delta[i]) {
			OPENIVM_DEBUG_PRINT("[DuckLakeJoin] Skipping term %zu: no changes in %s.%s.%s (%ld -> %ld)\n", i,
			                    table_catalogs[i].c_str(), table_schemas[i].c_str(), table_names[i].c_str(),
			                    (long)old_snapshots[i], (long)current_snapshots[i]);
			continue;
		}
		bool key_domain_empty = false;
		// Snapshot zero is valid; excluding it only disables this optional key-domain pruning.
		if (skip_empty_enabled && !has_left_join && current_snapshots[i] >= 0 && // mull-ignore: cxx_ge_to_gt
		    !key_probes[i].empty()) {
			for (auto &probe : key_probes[i]) {
				size_t other = probe.other_leaf;
				// Skipping a term is only safe on the snapshots the term itself reads, not on a later commit.
				// A probe always targets another leaf, so > and >= differ only for an impossible self-probe.
				// mull-ignore-next: cxx_gt_to_ge
				int64_t other_snapshot = other > i ? old_snapshots[other] : current_snapshots[other];
				auto changes = SqlUtils::DuckLakeChangesSQL(
				    SqlUtils::QuoteIdentifier(probe.delta_column) + " AS openivm_key", table_catalogs[i],
				    table_schemas[i], table_names[i], old_snapshots[i], current_snapshots[i]);
				auto other_relation = DuckLakeQualifiedTable(table_catalogs[other], table_schemas[other],
				                                             table_names[other], other_snapshot);
				auto relation = "(" + changes + ") openivm_delta_keys JOIN (SELECT * FROM " + other_relation +
				                ") openivm_other ON openivm_delta_keys.openivm_key = openivm_other." +
				                SqlUtils::QuoteIdentifier(probe.other_column);
				// UNION arms can probe the same join even when their filters differ.
				// Reuse a result within this compilation only when the SQL pins
				// both the delta interval and the other table's snapshot.
				auto &known = input.context.empty_changes;
				auto previous = known.find(relation);
				bool empty =
				    previous == known.end() ? !DeltaJoinProbeExists(con, relation, "DuckLakeJoin") : previous->second;
				if (other_snapshot >= 0 && previous == known.end()) {
					known.emplace(std::move(relation), empty);
				}
				if (empty) {
					key_domain_empty = true;
					OPENIVM_DEBUG_PRINT("[DuckLakeJoin] Skipping term %zu: delta key %s.%s has no match in %s.%s\n", i,
					                    table_names[i].c_str(), probe.delta_column.c_str(), table_names[other].c_str(),
					                    probe.other_column.c_str());
					break;
				}
			}
		}
		if (key_domain_empty) {
			continue;
		}

		auto renumbered = renumber_and_rebind_subtree(input.plan->Copy(context), binder);
		auto term = std::move(renumbered.op);

		LogicalOperator *term_root = term.get();

		// Demote only the outer joins whose NULL-supplying subtree contains this
		// term's delta. Preserved joins elsewhere in a left-deep star must remain
		// outer joins so unmatched rows continue to flow to later dimensions.
		if (has_left_join) {
			DemoteOuterJoinsForMask(term.get(), leaves, (1ULL << i), input.context.model.type);
		}

		// Replace leaf[i] with its delta: a bare GET directly, a GET wrapped in projections/filters by rewriting the
		// entire subtree. Flattened leaves are always bare GETs under pass-through wrappers.
		auto kind = flattened_leaves ? JoinLeafPath::FLATTENED : JoinLeafPath::REGULAR;
		// When every deletion has an insertion with the same lookup key,
		// the insertions cover this term's probe. Never transfer that proof
		// to another alias of the same table.
		DeltaSourceCache local;
		if (covered[i]) {
			auto table = leaves[i].get->GetTable().get();
			local[table] = source_cache.at(table);
			local[table].insert_only_through = current_snapshots[i];
		}
		auto mul_binding = ReplaceLeafWithDelta(input, context, binder, term, term_root, leaves[i],
		                                        covered[i] ? local : source_cache, kind);

		// Telescoping: pin leaves j > i to old snapshot (AT VERSION).
		// Leaves j < i stay at current state (already the default).
		for (size_t j = i + 1; j < N; j++) {
			auto &leaf_node = GetNodeAtPath(term, leaves[j].path);
			auto *old_get = FindGetInSubtree(leaf_node.get());
			if (old_get && old_get->function.GetName().GetIdentifierName() == "ducklake_scan" &&
			    old_get->function.function_info) {
				auto &func_info = old_get->function.function_info->Cast<DuckLakeFunctionInfo>();
				func_info.snapshot.snapshot_id = static_cast<idx_t>(old_snapshots[j]);
				func_info.include_local_changes = false;
				OPENIVM_DEBUG_PRINT("[DuckLakeJoin] Pinned leaf %zu (table_index=%lu) to old snapshot %ld\n", j,
				                    (unsigned long)old_get->table_index.index, (long)old_snapshots[j]);
			}
		}

		if (guard) {
			guard(term, active_mask, ((1ULL << N) - 1) & ~((1ULL << (i + 1)) - 1));
		}

		terms.push_back(FinalizeJoinTerm(binder, std::move(term), {}, {mul_binding}, input.mul_type, false));

		OPENIVM_DEBUG_PRINT("[DuckLakeJoin] Term %zu: delta on leaf %zu, %zu leaves pinned to old\n", i, i, N - i - 1);
	}

	OPENIVM_DEBUG_PRINT("[DuckLakeJoin] Active N-term count: %zu/%zu\n", terms.size(), N);
	return terms;
}

} // namespace duckdb
