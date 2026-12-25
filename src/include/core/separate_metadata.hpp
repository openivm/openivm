#ifndef OPENIVM_SEPARATE_METADATA_HPP
#define OPENIVM_SEPARATE_METADATA_HPP

#include "core/metadata_location.hpp"
#include "core/refresh_locks.hpp"

namespace duckdb {

// The metadata of one refresh whose view is in another database than its metadata, so that no single transaction can
// commit both. The refresh runs like any other. Its metadata statements are held back and commit in a transaction of
// their own, right after the data. A marker in the metadata, committed before the data, covers the gap: while it is
// set, the next refresh recomputes the view.
//
// The connection that runs the refresh holds this state. The connection's owner attaches it, and ends it with Commit
// or Abort once the refresh transaction ended.
class SeparateMetadata : public ClientContextState {
public:
	static shared_ptr<SeparateMetadata> Attach(ClientContext &refresh, const string &view_catalog,
	                                           const string &view_name);
	static shared_ptr<SeparateMetadata> TryGet(ClientContext &refresh);

	SeparateMetadata(ClientContext &refresh, const string &view_catalog, const string &view_name);

	// Whether a statement on this table is one to hold back.
	bool Contains(const QualifiedName &table) const;
	void Defer(unique_ptr<SQLStatement> statement);
	// Deletes source rows that every view has consumed, once the new watermarks committed.
	void DeferDeltaCleanup(vector<string> statements);
	// Commits the marker. Called when the refresh is compiled and nothing is written yet.
	void Announce(ClientContext &refresh);
	// Called between two statements of the refresh. Throws when another client may have taken over the view.
	void RequireLease(ClientContext &refresh, const string &test_point = "lease_lost_mid_data");
	// Runs the held back statements, as the last step before the data commits: an error still undoes everything.
	void Prepare(ClientContext &refresh);
	void Commit();
	// The data did not commit, so the marker is not needed.
	void Abort();
	// Test-only: this client crashed. Nothing is undone.
	void Abandon();

private:
	void Begin();

	HelperConnection con;
	MetadataLocation location;
	string view_name;
	RefreshLease lease;
	// This client's own lease renewal would conflict with an open metadata transaction.
	std::unique_lock<std::timed_mutex> renewal_pause;
	vector<unique_ptr<SQLStatement>> statements;
	// Another client that overran its lease raises this number.
	int64_t epoch = 0;
	// Whether the marker is this refresh's own, and the data did not start to commit.
	bool retractable = false;
};

} // namespace duckdb

#endif // OPENIVM_SEPARATE_METADATA_HPP
