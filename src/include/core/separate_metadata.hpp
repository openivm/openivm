#ifndef OPENIVM_SEPARATE_METADATA_HPP
#define OPENIVM_SEPARATE_METADATA_HPP

#include "core/metadata_location.hpp"
#include "core/session_connection.hpp"

namespace duckdb {

struct ProgramStep;
struct TransactionProgram;

// The metadata of a view that is in another database than the view, so that no single transaction can commit both. A
// refresh, CREATE or DROP of such a view is the same program as for any other view, in a transaction of its own. Its
// metadata statements are held back and commit in a second transaction, right before or after the first one.
//
// The connection that runs the program holds this state. Whoever opened the connection attaches it and calls Run.
class SeparateMetadata : public ClientContextState {
public:
	// What covers a crash between the two commits.
	enum class Commit : uint8_t {
		NONE,
		// Refresh and replacement: a marker, committed before the data, makes the next refresh recompute the view.
		MARKED,
		// CREATE: a retry discards the metadata of a view that does not exist.
		METADATA_FIRST,
		// DROP: a repeated DROP finds the metadata.
		METADATA_LAST
	};
	static shared_ptr<SeparateMetadata> Attach(ClientContext &refresh, const string &view_catalog,
	                                           const string &view_name, Commit order = Commit::MARKED);
	static shared_ptr<SeparateMetadata> TryGet(ClientContext &refresh);
	// Runs a program in a transaction of its own on `con`. `separate` can be null.
	static void Run(SessionConnection &con, const shared_ptr<SeparateMetadata> &separate, const string &program);

	SeparateMetadata(ClientContext &refresh, const string &view_catalog, const string &view_name, Commit order);

	// Whether a statement on this table is one to hold back.
	bool Contains(const QualifiedName &table) const;
	void Defer(unique_ptr<SQLStatement> statement);
	// Deletes source rows that every view has consumed, once the new watermarks committed.
	void DeferDeltaCleanup(vector<string> statements);
	// Adds what this state has to do before and after the steps of a lifecycle program.
	void Wrap(ClientContext &refresh, TransactionProgram &program);
	// Commits the marker. Called when the refresh is compiled and nothing is written yet.
	void Announce(ClientContext &refresh);
	// Called between two statements of the refresh. Throws when another client may have taken over the view.
	void RequireLease(ClientContext &refresh, const string &test_point = "lease_lost_mid_data");
	// Runs the held back statements, as the last step before the data commits: an error still undoes everything.
	ProgramStep PrepareStep();
	// Test-only: this client crashed. Nothing is undone.
	void Abandon();

private:
	void Prepare(ClientContext &refresh);
	Value ReadView(const string &column);
	int64_t ReadEpoch();
	void Begin();
	void CommitMetadata();
	// The data did not commit, so what committed before it is not needed.
	void Abort();

	HelperConnection con;
	MetadataLocation location;
	string view_name;
	Commit order;
	RefreshLease lease;
	// This client's own lease renewal would conflict with an open metadata transaction.
	std::unique_lock<std::timed_mutex> renewal_pause;
	vector<unique_ptr<SQLStatement>> statements;
	// The refresh_epoch of the view since this client has the lease. Another client that overran its lease raises it.
	int64_t epoch = 0;
	// Whether Abort has something of this program to undo, and the data did not start to commit.
	bool retractable = false;
};

} // namespace duckdb

#endif // OPENIVM_SEPARATE_METADATA_HPP
