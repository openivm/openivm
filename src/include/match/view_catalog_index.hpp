#pragma once

#include "match/plan_canonical.hpp"
#include "duckdb/common/optional.hpp"

namespace duckdb {
namespace openivm {

struct ViewCandidate {
	string view_name;
	string view_sql_name;
};

// Probe the native registry in this transaction. A cached decision could outlive its snapshot.
class ViewCatalogIndex {
public:
	static optional<ViewCandidate> FindExact(ClientContext &context, const CanonicalPlanResult &key);
};

} // namespace openivm
} // namespace duckdb
