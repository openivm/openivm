#include "core/separate_metadata.hpp"

#include "core/metadata_writes.hpp"
#include "core/openivm_constants.hpp"
#include "core/openivm_debug.hpp"
#include "core/parser_create_mv_helpers.hpp"
#include "core/refresh_metadata.hpp"
#include "core/sql_utils.hpp"
#include "core/transaction_program.hpp"
#include "core/lake_transaction.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/parser/sql_statement.hpp"

namespace duckdb {

static constexpr const char *STATE = "openivm_separate_metadata";

shared_ptr<SeparateMetadata> SeparateMetadata::Attach(ClientContext &refresh, const string &view_catalog,
                                                      const string &view_name, Commit order) {
	auto state = make_shared_ptr<SeparateMetadata>(refresh, view_catalog, view_name, order);
	refresh.registered_state->Insert(STATE, state);
	return state;
}

shared_ptr<SeparateMetadata> SeparateMetadata::TryGet(ClientContext &refresh) {
	return refresh.registered_state->Get<SeparateMetadata>(STATE);
}

SeparateMetadata::SeparateMetadata(ClientContext &refresh, const string &view_catalog, const string &view_name_p,
                                   Commit order)
    : con(refresh), location(RefreshMetadata::UseCatalog(refresh, con, view_catalog)), view_name(view_name_p),
      order(order), lease(refresh, location, view_name) {
}

void SeparateMetadata::Run(ClientContext &caller, Connection &con, const shared_ptr<SeparateMetadata> &separate,
                           const string &program) {
	con.context->config.user_settings = caller.config.user_settings;
	LakeTransaction::Identify(*con.context);
	ClientData::Get(*con.context).catalog_search_path =
	    make_uniq<CatalogSearchPath>(*con.context, ClientData::Get(caller).catalog_search_path->GetSetPaths());
	auto result = con.Query(program);
	if (separate && result->HasError()) {
		separate->Abort();
	}
	result->ThrowIfError();
	if (separate) {
		MetadataLocator::FailPoint(*con.context, "after_data_commit");
		MetadataLocator::ConcurrentCommit(*con.context, "concurrent_commit_after_data");
		separate->CommitMetadata();
	}
}

void SeparateMetadata::Wrap(ClientContext &refresh, TransactionProgram &program) {
	if (order == Commit::MARKED) {
		Announce(refresh);
	}
	ProgramStep prepare;
	prepare.expand = [this](ClientContext &client) {
		Prepare(client);
		return vector<ProgramStep>();
	};
	program.steps.push_back(std::move(prepare));
}

bool SeparateMetadata::Contains(const QualifiedName &table) const {
	auto &names = MetadataTableNames();
	return StringUtil::CIEquals(table.Catalog().GetIdentifierName(), location.catalog) &&
	       StringUtil::CIEquals(table.Schema().GetIdentifierName(), location.schema) &&
	       std::any_of(names.begin(), names.end(), [&](const string &name) {
		       return StringUtil::CIEquals(table.Name().GetIdentifierName(), name);
	       });
}

void SeparateMetadata::Defer(unique_ptr<SQLStatement> statement) {
	statements.push_back(std::move(statement));
}

void SeparateMetadata::DeferDeltaCleanup(vector<string> cleanup) {
	TransactionalMVLockState::Get(*con.context).DeferDeltaCleanup(std::move(cleanup));
}

void SeparateMetadata::RequireLease(ClientContext &refresh, const string &test_point) {
	if (MetadataLocator::TestPoint(refresh, test_point)) {
		lease.SimulateTakeover(true);
	}
	lease.Require(RefreshMetadata::KeyDisplayName(view_name));
}

void SeparateMetadata::Begin() {
	renewal_pause = lease.PauseRenewal();
	con.BeginTransaction();
	// Writes the lease row first, so that a takeover by another client either came first and fails this transaction, or
	// waits for it.
	auto error = lease.Fence(con);
	if (!error.empty()) {
		throw TransactionException(error);
	}
}

void SeparateMetadata::Announce(ClientContext &refresh) {
	auto state = SqlUtils::QueryOrThrow(
	    con,
	    "SELECT refresh_in_progress, " + string(lease.Active() ? "COALESCE(refresh_epoch, 0)" : "0") + " FROM " +
	        location.Table(openivm::VIEWS_TABLE) + " WHERE " + RefreshMetadata::ViewKeyPredicate(view_name),
	    "Could not read the refresh state of the view: %s");
	if (state->RowCount() != 1) {
		throw CatalogException("the view is not registered");
	}
	auto marked = state->Collection().GetValue(0, 0);
	epoch = state->Collection().GetValue(1, 0).GetValue<int64_t>();
	Begin();
	SqlUtils::QueryOrThrow(
	    con, MetadataUpdate::View(view_name).Set("refresh_in_progress", Value::BOOLEAN(true)).ToSQL(location),
	    "Could not mark the view as being refreshed: %s");
	con.Commit();
	renewal_pause = {};
	retractable = marked.IsNull() || !marked.GetValue<bool>();
	OPENIVM_DEBUG_PRINT("[REFRESH] Marked %s, whose metadata commits after its data\n", view_name.c_str());
	MetadataLocator::FailPoint(refresh, "after_intent");
	MetadataLocator::ConcurrentCommit(refresh, "concurrent_commit_then_data_error");
	RequireLease(refresh, "lease_lost_before_data");
}

void SeparateMetadata::Prepare(ClientContext &refresh) {
	if (statements.empty()) {
		return;
	}
	lease.Require(RefreshMetadata::KeyDisplayName(view_name));
	if (MetadataLocator::TestPoint(refresh, "lease_lost_before_watermark")) {
		// This client does not notice, so only the fence can stop it.
		lease.SimulateTakeover(false);
	}
	Begin();
	for (auto &statement : statements) {
		con.Query(std::move(statement))->ThrowIfError();
	}
	if (lease.Active() && order == Commit::MARKED) {
		auto current =
		    SqlUtils::QueryOrThrow(con,
		                           "SELECT COALESCE(refresh_epoch, 0) FROM " + location.Table(openivm::VIEWS_TABLE) +
		                               " WHERE " + RefreshMetadata::ViewKeyPredicate(view_name),
		                           "Could not read the refresh epoch: %s");
		if (current->RowCount() != 1 || current->Collection().GetValue(0, 0).GetValue<int64_t>() != epoch) {
			throw TransactionException("Another OpenIVM client overran its refresh lease for this view; the next "
			                           "refresh recomputes it");
		}
	}
	// From here on the data may have committed even when its transaction reports an error.
	retractable = false;
	if (order == Commit::METADATA_FIRST) {
		CommitMetadata();
		retractable = true;
	}
	MetadataLocator::FailPoint(refresh, "before_data_commit");
}

void SeparateMetadata::CommitMetadata() {
	if (!con.HasActiveTransaction()) {
		return;
	}
	auto committed = con.Query("COMMIT");
	renewal_pause = {};
	if (!committed->HasError()) {
		return;
	}
	if (order != Commit::MARKED) {
		committed->ThrowError("Could not commit the OpenIVM metadata of '" +
		                      RefreshMetadata::KeyDisplayName(view_name) + "': ");
	}
	string recovery;
	if (lease.Active()) {
		// The data may have committed after a takeover, whose client may have cleared the marker since.
		auto poisoned = con.Query(MetadataUpdate::View(view_name)
		                              .Set("refresh_in_progress", Value::BOOLEAN(true))
		                              .Set("refresh_epoch", MetadataValue::Expression("COALESCE(refresh_epoch, 0) + 1"))
		                              .ToSQL(location));
		if (poisoned->HasError()) {
			recovery = ". OpenIVM could not mark the view for recomputation (" + poisoned->GetError() +
			           "); if another client refreshed it meanwhile, its contents may be wrong. Once the metadata "
			           "catalog is reachable, repair it with SET openivm_refresh_mode = 'full' and PRAGMA refresh";
		}
	}
	throw Exception(ExceptionType::EXECUTOR, "IVM refresh of '" + RefreshMetadata::KeyDisplayName(view_name) +
	                                             "' failed after data refresh: " + committed->GetError() + recovery);
}

void SeparateMetadata::Abort() {
	try {
		if (con.HasActiveTransaction()) {
			con.Rollback();
		}
		renewal_pause = {};
		if (!retractable) {
			return;
		}
		Begin();
		if (order == Commit::METADATA_FIRST) {
			con.Query(RefreshMetadata::ForgetViewSQL(location, view_name))->ThrowIfError();
			con.Commit();
			return;
		}
		auto retraction =
		    MetadataUpdate::View(view_name).Set("refresh_in_progress", Value::BOOLEAN(false)).ToSQL(location);
		if (lease.Active()) {
			// A client that overran its lease may have marked the view meanwhile. That marker must stay.
			retraction += " AND COALESCE(refresh_epoch, 0) = " + to_string(epoch);
		}
		con.Query(retraction)->ThrowIfError();
		con.Commit();
	} catch (std::exception &ex) {
		// A marker that stays only makes the next refresh recompute the view.
		OPENIVM_DEBUG_PRINT("[REFRESH] Could not retract the marker: %s\n", ex.what());
	}
}

void SeparateMetadata::Abandon() {
	retractable = false;
	lease.Abandon();
}

} // namespace duckdb
