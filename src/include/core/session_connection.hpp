#ifndef OPENIVM_SESSION_CONNECTION_HPP
#define OPENIVM_SESSION_CONNECTION_HPP

#include "core/refresh_locks.hpp"
#include "duckdb/common/identifier.hpp"
#include "duckdb/planner/planner_extension.hpp"

namespace duckdb {

class PreparedStatementData;

// Gives `to` the settings, variables and search path of `from`, but not how that one reports to its client.
void CopySession(ClientContext &from, ClientContext &to);

// A helper connection that goes on with the session of its caller, so that SQL of the user means the same on it: it
// also has the caller's temporary objects and prepared statements. What the SQL changes about the session ends with the
// connection, except for those two.
class SessionConnection : public HelperConnection {
public:
	explicit SessionConnection(ClientContext &caller);
	// Prepares for the caller what was prepared here, and forgets what was deallocated.
	void ReturnPrepared();
	// Remembers under which search path a PREPARE binds its statement, for the copies.
	static void PostBind(PlannerExtensionInput &input, BoundStatement &statement);

private:
	ClientContext &caller;
	// The caller's prepared statements as they were copied.
	identifier_map_t<shared_ptr<PreparedStatementData>> copied;
};

} // namespace duckdb

#endif // OPENIVM_SESSION_CONNECTION_HPP
