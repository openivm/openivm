#include "upsert/refresh_internal.hpp"

#include "core/openivm_constants.hpp"
#include "core/openivm_debug.hpp"
#include "core/published_view.hpp"
#include "core/sql_utils.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/storage/object_cache.hpp"

namespace duckdb {

// Different consumers can have different watermarks but see the same one
// table change. The key includes the attachment, table, immutable publication
// and projection. An evicted or unproven entry simply runs the usual scan.
class DuckLakeProjectionVerdict : public ObjectCacheEntry {
public:
	DuckLakeProjectionVerdict(bool empty, idx_t key_size) : empty(empty), key_size(key_size) {
	}
	static string ObjectType() {
		return "openivm_ducklake_projection";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		return sizeof(*this) + key_size;
	}
	const bool empty;
	const idx_t key_size;
};

string DuckLakePublicationKey(idx_t catalog_id, const string &table, int64_t snapshot) {
	return to_string(catalog_id) + ":" + to_string(snapshot) + ":" + to_string(table.size()) + ":" + table;
}

optional<bool> LookupDuckLakeProjection(ClientContext &context, const string &key, const string &change) {
	// A bag projection cannot hide a change in row count. The publisher's
	// hint can only keep work, never suppress it. DISTINCT uses a separate
	// support check and must not consult this hint.
	if (!change.empty() && context.db->GetObjectCache().Get<DuckLakeProjectionVerdict>(
	                           DuckLakeProjectionVerdict::ObjectType() + ":" + change)) {
		return false;
	}
	auto verdict = context.db->GetObjectCache().Get<DuckLakeProjectionVerdict>(DuckLakeProjectionVerdict::ObjectType() +
	                                                                           ":" + key);
	if (!verdict) {
		return {};
	}
	return verdict->empty;
}

void RememberDuckLakeProjection(ClientContext &context, const string &key, bool empty) {
	if (!key.empty()) {
		auto name = DuckLakeProjectionVerdict::ObjectType() + ":" + key;
		context.db->GetObjectCache().Put(name, make_shared_ptr<DuckLakeProjectionVerdict>(empty, name.capacity()));
	}
}

// ducklake_snapshots() binds and decodes the whole catalog history before applying a
// snapshot filter. Read just the pinned interval for ordinary table writes. Use the
// public manifest reader below for structural changes, gaps and unfamiliar record formats.
struct DuckLakeWriteRange {
	struct Writes {
		int64_t latest = -1;
		int64_t previous = -1;
		int64_t deletion = -1;
	};
	unordered_map<string, Writes> tables;

	bool Read(Connection &con, const string &catalog, int64_t lo, int64_t hi) {
		if (lo < 0 || hi <= lo) {
			return false;
		}
		// SQLite's scan doesn't push down the interval. Use the same SQLite transaction
		// as the attached catalog, keeping the join and the history-gap checks below.
		auto sqlite = RefreshMetadata::DuckLakeSQLiteCatalog(con, catalog);
		auto prefix = sqlite.empty() ? SqlUtils::QuoteIdentifier("__ducklake_metadata_" + catalog) + "." : "main.";
		auto sql = "SELECT snapshot_id, changes_made FROM " + prefix + "ducklake_snapshot JOIN " + prefix +
		           "ducklake_snapshot_changes USING (snapshot_id) WHERE snapshot_id BETWEEN " + to_string(lo) +
		           " AND " + to_string(hi) + " ORDER BY snapshot_id";
		if (!sqlite.empty()) {
			sql = "SELECT snapshot_id::BIGINT, changes_made FROM system.main.sqlite_query(" +
			      Value(sqlite).ToSQLString() + ", " + Value(sql).ToSQLString() + ")";
		}
		auto result = con.Query(sql);
		if (result->HasError() || result->RowCount() != static_cast<idx_t>(hi - lo) + 1) {
			return false;
		}
		auto rows = result->Collection().GetRows();
		for (idx_t i = 0; i < result->RowCount(); i++) {
			auto snapshot = rows[i].GetValue(0);
			auto expected = lo + static_cast<int64_t>(i);
			if (snapshot.IsNull() || snapshot.GetValue<int64_t>() != expected) {
				return false;
			}
			if (i == 0) {
				continue; // Only the presence of the starting snapshot matters.
			}
			auto changes = rows[i].GetValue(1);
			if (changes.IsNull() || !Record(expected, changes.GetValue<string>())) {
				return false;
			}
		}
		return true;
	}

	bool Record(int64_t snapshot, const string &changes) {
		if (changes.empty()) {
			return false;
		}
		for (auto &item : StringUtil::Split(changes, ',')) {
			auto split = item.find(':');
			if (split == string::npos || split + 1 == item.size()) {
				return false;
			}
			auto type = item.substr(0, split);
			auto value = item.substr(split + 1);
			if (type == "created_view" || type == "created_table") {
				// A new object cannot write an existing table id. Reject quoted
				// names containing separators instead of interpreting any fragments.
				if (value.front() != '"' || value.back() != '"' || std::count(value.begin(), value.end(), '"') % 2) {
					return false;
				}
				continue;
			}
			if (value.front() == '0' || !std::all_of(value.begin(), value.end(), StringUtil::CharacterIsDigit)) {
				return false;
			}
			if (type == "dropped_view") {
				continue;
			}
			bool removed = type == "deleted_from_table" || type == "inlined_delete";
			if (!removed && type != "inserted_into_table" && type != "inlined_insert") {
				return false;
			}
			auto &write = tables[value];
			if (removed) {
				write.deletion = snapshot;
			}
			if (write.latest != snapshot) {
				write.previous = write.latest;
				write.latest = snapshot;
			}
		}
		return true;
	}
};

static string SnapshotChecks(const string &ids, bool single, const string &watermark, const string &current,
                             const string &pin = "") {
	auto contains = [&](const string &key) {
		auto function = single ? "list_contains" : "list_has_any";
		return "COALESCE(system.main." + string(function) + "(changes['" + key + "'], " + ids + "), false)";
	};
	auto insert_expr = contains("tables_inserted_into") + " OR " + contains("inlined_insert");
	auto delete_expr = contains("tables_deleted_from") + " OR " + contains("inlined_delete");
	auto structural_expr = contains("tables_altered") + " OR " + contains("tables_dropped");
	// An expired watermark or intermediate snapshot invalidates row deltas.
	auto pending = " FILTER (WHERE snapshot_id > " + watermark + "), false)";
	auto counts = [&](const string &lower) {
		return "COUNT(snapshot_id) FILTER (WHERE snapshot_id >= " + lower + ") - 1 = " + current + " - " + lower;
	};
	auto checks = "COALESCE(bool_or(" + insert_expr + ")" + pending + ", COALESCE(bool_or(" + delete_expr + ")" +
	              pending + ", COALESCE(bool_or(" + structural_expr + ")" + pending + ", " + counts(watermark);
	if (!pin.empty()) {
		checks += ", " + counts(pin) + " AND NOT COALESCE(bool_or(" + insert_expr + " OR " + delete_expr + " OR " +
		          structural_expr + ") FILTER (WHERE snapshot_id > " + pin + "), false)";
		checks += ", COUNT(*) FILTER (WHERE snapshot_id > " + watermark + " AND (" + insert_expr + " OR " +
		          delete_expr + ")) = 1";
	}
	return checks;
}

static string BuildDuckLakeSnapshotActivitySQL(const string &catalog_name, const vector<int64_t> &table_ids,
                                               int64_t last_snapshot_id, int64_t current_snapshot_id,
                                               int64_t publication = -1) {
	D_ASSERT(!table_ids.empty());
	vector<string> ids;
	for (auto id : table_ids) {
		ids.push_back("'" + to_string(id) + "'");
	}
	const bool single = ids.size() == 1;
	auto values = single ? ids.front() : "[" + StringUtil::Join(ids, ",") + "]";
	auto first = to_string(last_snapshot_id);
	auto last = to_string(current_snapshot_id);
	auto pin = publication < 0 ? "" : to_string(publication);
	auto lower = publication < 0 || publication >= last_snapshot_id ? first : pin;
	return "SELECT " + SnapshotChecks(values, single, first, last, pin) + " FROM ducklake_snapshots('" +
	       SqlUtils::EscapeValue(catalog_name) + "') WHERE snapshot_id BETWEEN " + lower + " AND " + last;
}

// A published parent is pinned to the snapshot in which its maintenance
// committed. Loading the schema of each historical snapshot can cost more
// than reading the changed rows. A child may bind the current table instead
// only after checking BOTH the publication and the intervening history.
struct PublicationScan {
	idx_t catalog_id = 0;
	int64_t snapshot = -1;
	bool current = false;
	string projection;
	vector<pair<BaseTableRef *, bool>> refs;
};

static optional_ptr<SelectNode> PublicationSelect(ClientContext &context, const DuckLakeSourceLocation &loc,
                                                  const string &view) {
	auto entry = SqlUtils::TryGetEntry(context, CatalogType::VIEW_ENTRY, loc.catalog_name, loc.schema_name, view);
	if (!entry || entry->type != CatalogType::VIEW_ENTRY) {
		return nullptr;
	}
	auto &catalog_view = entry->Cast<ViewCatalogEntry>();
	auto &node = *catalog_view.GetQuery().node;
	if (!catalog_view.aliases.empty() || catalog_view.security_type != ViewSecurityType::REGULAR_VIEW ||
	    node.type != QueryNodeType::SELECT_NODE) {
		return nullptr;
	}
	auto &select = node.Cast<SelectNode>();
	return select.from_table && select.from_table->type == TableReferenceType::BASE_TABLE ? &select : nullptr;
}

// Check the catalog definitions, not just the names. In particular a public
// view can be replaced, and published aggregates can have a HAVING filter.
static void FindPublicationScans(ClientContext &context, SelectStatement &query,
                                 const vector<DuckLakeSourceSpec> &sources, vector<PublicationScan> &publications) {
	const string ordinal = openivm::PUBLISHED_ORDINAL_COL;
	SqlUtils::VisitSourceReferences(query, [&](BaseTableRef &ref) {
		auto &name = ref.GetQualifiedName();
		if (ref.at_clause || ref.sample || !ref.column_name_alias.empty() || name.Catalog().empty() ||
		    name.Schema().empty()) {
			return;
		}
		auto &table = name.Name().GetIdentifierName();
		for (idx_t i = 0; i < sources.size(); i++) {
			auto &loc = sources[i].loc;
			if (!StringUtil::StartsWith(loc.table_name, openivm::DATA_TABLE_PREFIX) ||
			    name.Catalog().GetIdentifierName() != loc.catalog_name ||
			    name.Schema().GetIdentifierName() != loc.schema_name) {
				continue;
			}
			auto hidden = PublishedViewName(PublishedSourceViewName(loc.table_name));
			auto schema = SqlUtils::QuoteIdentifier(loc.schema_name) + ".";
			bool public_view = table != hidden;
			if (public_view) {
				auto view = PublicationSelect(context, loc, table);
				if (!view || view->ToString() != "SELECT * EXCLUDE (" + ordinal + ") FROM " + schema +
				                                     SqlUtils::QuoteIdentifier(hidden)) {
					continue;
				}
			}
			auto &pub = publications[i];
			if (pub.snapshot < 0) {
				auto view = PublicationSelect(context, loc, hidden);
				if (!view || view->select_list.size() != 2 ||
				    view->select_list[0]->GetExpressionClass() != ExpressionClass::STAR) {
					return;
				}
				auto &star = view->select_list[0]->Cast<StarExpression>();
				auto &base = view->from_table->Cast<BaseTableRef>();
				if (!base.at_clause || !StringUtil::CIEquals(base.at_clause->Unit().GetIdentifierName(), "version") ||
				    base.at_clause->Expression()->GetExpressionClass() != ExpressionClass::CONSTANT ||
				    !star.ReplaceList().empty() || !star.RenameList().empty() || star.Expression() ||
				    star.IsColumns()) {
					return;
				}
				auto value = base.at_clause->Expression()->Cast<ConstantExpression>().GetLiteral().ToValue();
				if (value.IsNull() ||
				    (value.type().id() != LogicalTypeId::INTEGER && value.type().id() != LogicalTypeId::BIGINT)) {
					return;
				}
				auto snapshot = value.GetValue<int64_t>();
				auto expected = "SELECT " + star.ToString() + ", CAST(0 AS BIGINT) AS " + ordinal + " FROM " + schema +
				                SqlUtils::QuoteIdentifier(loc.table_name) + " AT (VERSION => " + to_string(snapshot) +
				                ")";
				if (snapshot < 0 || snapshot > sources[i].current_snap || view->ToString() != expected) {
					return;
				}
				pub.projection = star.ToString();
				pub.snapshot = snapshot;
				pub.catalog_id = Catalog::GetCatalog(context, Identifier(loc.catalog_name)).GetOid();
			}
			pub.refs.emplace_back(&ref, public_view);
			return;
		}
	});
}

static string BindCurrentPublications(SelectStatement &query, const vector<DuckLakeSourceSpec> &sources,
                                      const vector<PublicationScan> &publications) {
	bool changed = false;
	auto lower = StringUtil::Lower(query.ToString());
	SqlUtils::RewriteSourceReferences(query, [&](unique_ptr<TableRef> &ref) {
		for (idx_t i = 0; i < publications.size(); i++) {
			auto &pub = publications[i];
			if (!pub.current) {
				continue;
			}
			for (auto &entry : pub.refs) {
				if (ref.get() != entry.first) {
					continue;
				}
				auto &loc = sources[i].loc;
				auto &base = ref->Cast<BaseTableRef>();
				// Keep the original table qualifier. A schema-qualified column
				// cannot bind through a table alias.
				if (base.alias.empty()) {
					if (StringUtil::Contains(
					        lower, "." +
					                   StringUtil::Lower(SqlUtils::QuoteIdentifier(base.Table().GetIdentifierName())) +
					                   ".")) {
						return;
					}
					base.alias = base.Table();
				}
				if (entry.second && pub.projection == "*") {
					base.SetTable(Identifier(loc.table_name));
				} else {
					auto columns = pub.projection;
					if (!entry.second) {
						columns += ", CAST(0 AS BIGINT) AS " + string(openivm::PUBLISHED_ORDINAL_COL);
					}
					auto projection =
					    SqlUtils::TryParseSelect("SELECT " + columns + " FROM " +
					                             SqlUtils::FullName(loc.catalog_name, loc.schema_name, loc.table_name));
					if (!projection) {
						return;
					}
					ref = make_uniq<SubqueryRef>(std::move(projection), base.alias);
				}
				changed = true;
				return;
			}
		}
	});
	return changed ? query.ToString() : "";
}

// A wide join can read the same DuckLake manifest many times. Resolve each table
// at its own watermark, then check all outstanding ranges in one scan per catalog.
static vector<DuckLakeTableActivity> ProbeDuckLakeSources(RefreshMetadata &metadata, Connection &con,
                                                          const string &view_name,
                                                          const vector<DuckLakeSourceSpec> &sources,
                                                          vector<PublicationScan> &publications) {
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
		if (identity.begin_snapshot < 0 || identity.begin_snapshot > publications[i].snapshot) {
			publications[i].snapshot = -1;
		}
		probes[source.loc.catalog_name].push_back({i, identity.current_table_id});
	}
	for (auto &entry : probes) {
		auto &pending = entry.second;
		auto set_publication = [&](const Pending &probe, bool current, bool single) {
			auto &activity = results[probe.index];
			auto &pub = publications[probe.index];
			pub.current = pub.snapshot >= 0 && !activity.requires_full_refresh && current;
			// Watermarks can differ across siblings. If each range touches this table
			// exactly once and the pinned publication is current, both must contain
			// the same (last) table change through that publication.
			if (pub.current && single && activity.source_table_id_to_backfill < 0) {
				auto &loc = sources[probe.index].loc;
				activity.single_change = DuckLakePublicationKey(
				    pub.catalog_id, SqlUtils::FullName(loc.catalog_name, loc.schema_name, loc.table_name),
				    pub.snapshot);
			}
		};
		auto hi = sources[pending.front().index].current_snap;
		auto lo = hi;
		for (auto &probe : pending) {
			auto &source = sources[probe.index];
			auto pin = publications[probe.index].snapshot;
			if (source.current_snap != hi || pin > hi) {
				lo = -1;
				break;
			}
			lo = MinValue(lo, pin < 0 ? source.old_snap : MinValue(pin, source.old_snap));
		}
		DuckLakeWriteRange writes;
		if (writes.Read(con, entry.first, lo, hi)) {
			for (auto &probe : pending) {
				const auto &table = writes.tables[to_string(probe.table)];
				auto watermark = sources[probe.index].old_snap;
				auto &activity = results[probe.index];
				activity.ok = true;
				activity.has_deletes = table.deletion > watermark;
				activity.has_changes = table.latest > watermark;
				set_publication(probe, table.latest <= publications[probe.index].snapshot,
				                activity.has_changes && table.previous <= watermark);
			}
			continue;
		}
		string sql;
		bool check_pins = std::any_of(pending.begin(), pending.end(),
		                              [&](const Pending &p) { return publications[p.index].snapshot >= 0; });
		if (pending.size() == 1) {
			auto &probe = pending.front();
			auto &source = sources[probe.index];
			sql = BuildDuckLakeSnapshotActivitySQL(entry.first, {probe.table}, source.old_snap, source.current_snap,
			                                       publications[probe.index].snapshot);
		} else {
			vector<string> rows;
			for (auto &probe : pending) {
				auto &source = sources[probe.index];
				auto pin = publications[probe.index].snapshot;
				rows.push_back("(" + to_string(probe.index) + ", '" + to_string(probe.table) + "', " +
				               to_string(source.old_snap) + "::BIGINT, " + to_string(source.current_snap) +
				               "::BIGINT, " + to_string(pin < 0 ? source.old_snap : pin) + "::BIGINT)");
			}
			// A LEFT JOIN preserves a probe with no manifest records. COUNT(snapshot_id)
			// then reports missing history rather than an unchanged source.
			sql = "SELECT " + SnapshotChecks("p.tid", true, "p.lo", "p.hi", check_pins ? "p.published" : "") +
			      " FROM (VALUES " + StringUtil::Join(rows, ",") +
			      ") p(idx,tid,lo,hi,published) LEFT JOIN ducklake_snapshots('" + SqlUtils::EscapeValue(entry.first) +
			      "') ON snapshot_id BETWEEN least(p.lo,p.published) AND p.hi"
			      " GROUP BY p.idx, p.lo, p.hi, p.published ORDER BY p.idx ASC";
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
			if (check_pins) {
				set_publication(pending[i], flag(4), flag(5));
			}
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
	vector<PublicationScan> publications(1);
	return ProbeDuckLakeSources(metadata, con, view_name, {source}, publications).front();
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
		DuckLakeWriteRange writes;
		if (writes.Read(con, loc.catalog_name, after_snapshot_id, through_snapshot_id)) {
			activity.ok = true;
			activity.has_changes = std::any_of(table_ids.begin(), table_ids.end(),
			                                   [&](int64_t id) { return writes.tables.count(to_string(id)); });
			return activity;
		}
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
		source.single_change = metadata_activity.single_change;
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
                                             const vector<string> &delta_table_names, bool resolve_publications) {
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
	vector<PublicationScan> publications(lake_sources.size());
	unique_ptr<SelectStatement> query;
	if (resolve_publications && summary.all_ducklake &&
	    std::any_of(lake_sources.begin(), lake_sources.end(), [](const DuckLakeSourceSpec &s) {
		    return StringUtil::StartsWith(s.loc.table_name, openivm::DATA_TABLE_PREFIX);
	    })) {
		query = SqlUtils::TryParseSelect(metadata.GetViewQuery(view_name));
		if (query) {
			con.context->RunFunctionInTransaction(
			    [&]() { FindPublicationScans(*con.context, *query, lake_sources, publications); });
		}
	}
	auto lake_stats = ProbeDuckLakeSources(metadata, con, view_name, lake_sources, publications);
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
	if (query && summary.all_ducklake && summary.tables_with_changes && !summary.requires_full_refresh) {
		// Resolving a published preserved input can make a single LEFT JOIN
		// look eligible for cardinality probes. Keep its original key repair.
		if (summary.has_join && metadata.GetViewType(view_name) == RefreshType::SIMPLE_PROJECTION &&
		    metadata.HasLeftJoin(view_name) &&
		    !LeftJoinDeltaNullableQuiet(metadata, view_name, summary.active_delta_table_names)) {
			RefreshMetadata::LeftJoinKeySource key;
			if (!metadata.GetLeftJoinKeySource(view_name, key)) {
				return summary;
			}
			if (key.cardinality_transition_check_safe) {
				auto source = ResolveDeltaMetadataKey(metadata, view_name, key.table, delta_table_names);
				for (idx_t i = 0; i < lake_sources.size(); i++) {
					if (lake_sources[i].metadata_key == source) {
						auto &pub = publications[i];
						summary.published_preserved_input = pub.current && !pub.refs.empty();
					}
				}
			}
		}
		summary.current_source_query = BindCurrentPublications(*query, lake_sources, publications);
		if (summary.has_join && metadata.HasLeftJoin(view_name)) {
			for (idx_t i = 0; i < publications.size(); i++) {
				auto &pub = publications[i];
				auto &source = summary.sources[i];
				if (pub.current && !pub.refs.empty() && !source.backfill_source_table_id) {
					auto &loc = lake_sources[i].loc;
					source.current_publication = DuckLakePublicationKey(
					    pub.catalog_id, SqlUtils::FullName(loc.catalog_name, loc.schema_name, loc.table_name),
					    pub.snapshot);
				}
			}
		}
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
