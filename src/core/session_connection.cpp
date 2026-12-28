#include "core/session_connection.hpp"

#include "core/lake_transaction.hpp"
#include "core/sql_utils.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/prepared_statement_data.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parser/statement/prepare_statement.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_prepare.hpp"
#include "duckdb/planner/planner.hpp"
#include "rules/refresh_insert_rule.hpp"

namespace duckdb {

namespace {

using SearchPath = vector<CatalogSearchEntry>;

unique_ptr<CatalogSearchPath> MakeSearchPath(ClientContext &context, const SearchPath &path) {
	return make_uniq<CatalogSearchPath>(context, path);
}

// Adds the tables and table functions that the names in a statement were bound to.
void FindBoundTables(LogicalOperator &op, vector<string> &tables) {
	auto table = RefreshInsertRule::GetDMLTarget(op);
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		table = get.GetTable();
		if (!table) {
			tables.push_back(get.function.GetName().GetIdentifierName());
		}
	}
	if (table) {
		tables.push_back(SqlUtils::FullName(table->catalog.GetName(), table->schema.name, table->name));
	}
	for (auto &child : op.children) {
		FindBoundTables(*child, tables);
	}
}

// EXECUTE runs the plan that PREPARE made, whatever the search path is by then, until DuckDB finds that it must bind
// the statement again. A plan belongs to its connection. So a copy on another connection keeps what DuckDB bases that
// decision on, and where DuckDB would run the plan, it is made again under the search path of the PREPARE. A table
// created since then can hide the original one all the same. The copy then refuses to run.
class PreparedBindings : public ClientContextState {
public:
	static PreparedBindings &Get(ClientContext &context) {
		return *context.registered_state->GetOrCreate<PreparedBindings>("openivm_prepared_bindings");
	}

	void Record(LogicalPrepare &prepare, SearchPath path) {
		vector<string> tables;
		FindBoundTables(prepare, tables);
		bindings[prepare.name] = {prepare.prepared, std::move(path), std::move(tables), false};
	}

	// A copy of `prepared` for the connection of `to`.
	shared_ptr<PreparedStatementData> Copy(const Identifier &name, const shared_ptr<PreparedStatementData> &prepared,
	                                       PreparedBindings &to) const {
		auto copy = make_shared_ptr<PreparedStatementData>(prepared->statement_type);
		copy->unbound_statement = prepared->unbound_statement->Copy();
		copy->properties = prepared->properties;
		copy->names = prepared->names;
		copy->types = prepared->types;
		for (auto &parameter : prepared->value_map) {
			copy->value_map[parameter.first] = make_shared_ptr<BoundParameterData>(*parameter.second);
		}
		auto binding = bindings.find(name);
		const bool known = binding != bindings.end() && binding->second.prepared.lock() == prepared;
		to.bindings[name] = {copy, known ? binding->second.path : nullopt,
		                     known ? binding->second.tables : vector<string>(), true};
		return copy;
	}

	RebindQueryInfo OnRebindPreparedStatement(ClientContext &context, BindPreparedStatementCallbackInfo &info,
	                                          RebindQueryInfo current_rebind) override {
		if (current_rebind == RebindQueryInfo::DO_NOT_REBIND) {
			for (auto &binding : bindings) {
				if (binding.second.copied && binding.second.prepared.lock().get() == &info.prepared_statement) {
					PlanCopy(context, binding.first, binding.second, info.prepared_statement);
				}
			}
		}
		return RebindQueryInfo::DO_NOT_REBIND;
	}

private:
	struct Binding {
		weak_ptr<PreparedStatementData> prepared;
		// Not set for a PREPARE that OpenIVM did not see. An empty path is the default one.
		optional<SearchPath> path;
		vector<string> tables;
		bool copied;
	};

	// Repeats the PREPARE under its search path, and then restores the current one and `binding`.
	class PrepareScope {
	public:
		PrepareScope(ClientContext &context, const SearchPath &path, Binding &binding)
		    : current(ClientData::Get(context).catalog_search_path), other(MakeSearchPath(context, path)),
		      binding(binding), saved(binding) {
			std::swap(current, other);
		}
		~PrepareScope() {
			std::swap(current, other);
			binding = std::move(saved);
		}

	private:
		unique_ptr<CatalogSearchPath> &current;
		unique_ptr<CatalogSearchPath> other;
		Binding &binding;
		Binding saved;
	};

	static void PlanCopy(ClientContext &context, const Identifier &name, Binding &binding,
	                     PreparedStatementData &copy) {
		if (!binding.path) {
			throw BinderException("Cannot use prepared statement \"%s\" in this refresh hook, because it was prepared "
			                      "before OpenIVM was loaded: prepare it again",
			                      name);
		}
		const auto original_tables = binding.tables;
		PrepareScope scope(context, *binding.path, binding);
		auto prepare = make_uniq<PrepareStatement>();
		prepare->name = name;
		prepare->statement = copy.unbound_statement->Copy();
		Planner planner(context);
		planner.CreatePlan(std::move(prepare));
		vector<string> tables;
		FindBoundTables(*planner.plan, tables);
		if (tables != original_tables) {
			throw BinderException(
			    "Cannot use prepared statement \"%s\" in this refresh hook, because its table names "
			    "refer to other tables since it was prepared: prepare it again, or name its tables with "
			    "database and schema",
			    name);
		}
		auto prepared = planner.plan->Cast<LogicalPrepare>().prepared;
		if (planner.plan->RequireOptimizer()) {
			planner.plan = Optimizer(*planner.binder, context).Optimize(std::move(planner.plan));
		}
		// The optimizer may fit the plan to the data of this moment. That is fine, since each EXECUTE plans it again.
		prepared->properties.always_require_rebind = false;
		PhysicalPlanGenerator(context).Plan(std::move(planner.plan));
		copy.physical_plan = std::move(prepared->physical_plan);
		copy.properties = prepared->properties;
		copy.names = prepared->names;
		copy.types = prepared->types;
		copy.value_map = prepared->value_map;
	}

	identifier_map_t<Binding> bindings;
};

} // namespace

void CopySession(ClientContext &from, ClientContext &to) {
	to.config = from.config;
	to.config.enable_profiler = false;
	to.config.enable_progress_bar = false;
	to.config.get_result_collector = nullptr;
	LakeTransaction::Identify(to);
	ClientData::Get(to).catalog_search_path =
	    MakeSearchPath(to, ClientData::Get(from).catalog_search_path->GetSetPaths());
}

SessionConnection::SessionConnection(ClientContext &caller) : HelperConnection(caller), caller(caller) {
	CopySession(caller, *context);
	auto &from = ClientData::Get(caller);
	auto &to = ClientData::Get(*context);
	to.default_database = from.default_database;
	to.temporary_objects = from.temporary_objects;
	for (auto &prepared : from.prepared_statements) {
		copied[prepared.first] =
		    PreparedBindings::Get(caller).Copy(prepared.first, prepared.second, PreparedBindings::Get(*context));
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
			callers[prepared.first] =
			    PreparedBindings::Get(*context).Copy(prepared.first, prepared.second, PreparedBindings::Get(caller));
		}
	}
}

void SessionConnection::PostBind(PlannerExtensionInput &input, BoundStatement &statement) {
	if (statement.plan && statement.plan->type == LogicalOperatorType::LOGICAL_PREPARE) {
		PreparedBindings::Get(input.context)
		    .Record(statement.plan->Cast<LogicalPrepare>(),
		            ClientData::Get(input.context).catalog_search_path->GetSetPaths());
	}
}

} // namespace duckdb
