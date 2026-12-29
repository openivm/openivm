#include "core/session_connection.hpp"

#include "core/lake_transaction.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/client_data.hpp"

namespace duckdb {

void CopySession(ClientContext &from, ClientContext &to) {
	to.config = from.config;
	to.config.enable_profiler = false;
	to.config.enable_progress_bar = false;
	to.config.get_result_collector = nullptr;
	LakeTransaction::Identify(to);
	ClientData::Get(to).catalog_search_path =
	    make_uniq<CatalogSearchPath>(to, ClientData::Get(from).catalog_search_path->GetSetPaths());
}

SessionConnection::SessionConnection(ClientContext &caller) : HelperConnection(caller) {
	CopySession(caller, *context);
	auto &from = ClientData::Get(caller);
	auto &to = ClientData::Get(*context);
	to.default_database = from.default_database;
	to.temporary_objects = from.temporary_objects;
}

} // namespace duckdb
