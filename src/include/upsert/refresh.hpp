#ifndef REFRESH_HPP
#define REFRESH_HPP

#pragma once

#include "duckdb.hpp"
#include "core/openivm_constants.hpp"

namespace duckdb {

string TransactionalRefreshQuery(ClientContext &context, const FunctionParameters &parameters);
string RefreshPipelineQuery(ClientContext &context, const FunctionParameters &parameters);
// The table function a refresh pragma expands to: (pipeline, pragma arguments). It compiles and runs the refresh in the
// transaction of the statement that calls it.
constexpr const char *EXECUTE_REFRESH_FUNCTION = "openivm_execute_refresh";
TableFunction ExecuteRefreshFunction();

} // namespace duckdb

#endif // REFRESH_HPP
