#include "core/session_connection.hpp"

#include "core/lake_transaction.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/prepared_statement_data.hpp"
#include "duckdb/parser/sql_statement.hpp"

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

// A plan belongs to the connection that made it, so the copy is planned again when it runs.
static shared_ptr<PreparedStatementData> CopyPrepared(const PreparedStatementData &prepared) {
	auto copy = make_shared_ptr<PreparedStatementData>(prepared.statement_type);
	copy->unbound_statement = prepared.unbound_statement->Copy();
	copy->properties = prepared.properties;
	copy->properties.always_require_rebind = true;
	return copy;
}

SessionConnection::SessionConnection(ClientContext &caller) : HelperConnection(caller), caller(caller) {
	CopySession(caller, *context);
	auto &from = ClientData::Get(caller);
	auto &to = ClientData::Get(*context);
	to.default_database = from.default_database;
	to.temporary_objects = from.temporary_objects;
	for (auto &prepared : from.prepared_statements) {
		copied[prepared.first] = CopyPrepared(*prepared.second);
	}
	to.prepared_statements = copied;
}

void SessionConnection::ReturnPrepared() {
	auto &own = ClientData::Get(*context).prepared_statements;
	auto &callers = ClientData::Get(caller).prepared_statements;
	for (auto &prepared : copied) {
		if (!own.count(prepared.first)) {
			callers.erase(prepared.first);
		}
	}
	for (auto &prepared : own) {
		auto before = copied.find(prepared.first);
		if (before == copied.end() || before->second != prepared.second) {
			callers[prepared.first] = CopyPrepared(*prepared.second);
		}
	}
}

} // namespace duckdb
