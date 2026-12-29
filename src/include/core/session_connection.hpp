#ifndef OPENIVM_SESSION_CONNECTION_HPP
#define OPENIVM_SESSION_CONNECTION_HPP

#include "core/refresh_locks.hpp"

namespace duckdb {

// Gives `to` the settings, variables and search path of `from`, but not how that one reports to its client.
void CopySession(ClientContext &from, ClientContext &to);

// Runs generated programs for separately committed views. User hooks stay on the caller.
class SessionConnection : public HelperConnection {
public:
	explicit SessionConnection(ClientContext &caller);
};

} // namespace duckdb

#endif // OPENIVM_SESSION_CONNECTION_HPP
