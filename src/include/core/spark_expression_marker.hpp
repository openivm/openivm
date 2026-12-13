#pragma once

namespace duckdb {

class BoundFunctionExpression;
class ExtensionLoader;

constexpr const char *OPENIVM_SPARK_SCHEMA_ONLY_SETTING = "openivm_spark_schema_only";

bool IsSparkExpressionMarker(const BoundFunctionExpression &expr);
void RegisterSparkExpressionMarker(ExtensionLoader &loader);

} // namespace duckdb
