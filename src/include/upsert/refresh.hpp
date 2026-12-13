#ifndef REFRESH_HPP
#define REFRESH_HPP

#pragma once

#include "duckdb.hpp"
#include "core/openivm_constants.hpp"

namespace duckdb {

string TransactionalRefreshQuery(ClientContext &context, const FunctionParameters &parameters);
string RefreshPipelineQuery(ClientContext &context, const FunctionParameters &parameters);
// SET openivm_internal_refresh_collation = id toggles a transactional refresh program's collation switch (a SET
// is the one statement it can run between others that returns no rows and runs code).
constexpr const char *REFRESH_COLLATION_SETTING = "openivm_internal_refresh_collation";
void RefreshCollationSetting(ClientContext &context, SetScope scope, Value &parameter);

} // namespace duckdb

#endif // REFRESH_HPP
