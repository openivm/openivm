#include "core/vector_utils.hpp"
#include "core/parser_plan_helpers.hpp"
#include "core/metadata_json.hpp"

#include "core/openivm_constants.hpp"
#include "core/openivm_debug.hpp"
#include "core/plan_rewrite.hpp"
#include "core/plan_rewrite_internal.hpp"
#include "core/sql_utils.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "lpts_expression_renderer.hpp"
#include "lpts_pipeline.hpp"
#include "lpts_helpers.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/vector/array_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"
#include "rules/column_hider.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/function_entry.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/query_node/cte_node.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parser/query_error_context.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/bound_ref_wrapper.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/window_expression.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/planner/bind_context.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/optimizer/unnest_rewriter.hpp"
#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/logical_operator_repeatability.hpp"
#include "duckdb/planner/column_binding_map.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/optimizer/cte_inlining.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/remove_unused_columns.hpp"
#include "duckdb/parser/keyword_helper.hpp"
#include "duckdb/parser/constraints/not_null_constraint.hpp"
#include "duckdb/parser/constraints/unique_constraint.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_unnest_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/planner/expression_binder.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/expression/bound_subquery_expression.hpp"
#include "duckdb/planner/expression_nullability.hpp"
#include "duckdb/planner/operator/logical_distinct.hpp"
#include "duckdb/planner/operator/logical_join.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_unnest.hpp"
#include "storage/ducklake_scan.hpp"
#include "storage/ducklake_table_entry.hpp"

#include <set>
#include <cmath>
#include <limits>

namespace duckdb {

namespace {

struct SourceColumnsBindData : public TableFunctionData {
	explicit SourceColumnsBindData(TableCatalogEntry &table) : table(table) {
	}
	TableCatalogEntry &table;
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<SourceColumnsBindData>(table);
	}
	bool Equals(const FunctionData &other) const override {
		return &table == &other.Cast<SourceColumnsBindData>().table;
	}
};

static void RewriteSourceColumns(Binder &binder, SQLStatement &statement);

} // namespace

template <class T>
static void CanonicalizeNaNs(Vector &result, idx_t count) {
	auto values = FlatVector::GetDataMutable<T>(result);
	for (idx_t row = 0; row < count; row++) {
		if (FlatVector::Validity(result).RowIsValid(row) && std::isnan(values[row])) {
			values[row] = std::numeric_limits<T>::quiet_NaN();
		}
	}
}

static Vector CanonicalizeNaNKeys(const Vector &input, idx_t count) {
	if (!TypeVisitor::Contains(input.GetType(), [](const LogicalType &type) { return type.IsFloating(); })) {
		return Vector::Ref(input);
	}
	Vector result(input.GetType(), count);
	result.Append(input, count);
	switch (input.GetType().InternalType()) {
	case PhysicalType::FLOAT:
		CanonicalizeNaNs<float>(result, count);
		break;
	case PhysicalType::DOUBLE:
		CanonicalizeNaNs<double>(result, count);
		break;
	case PhysicalType::STRUCT:
		for (auto &child : StructVector::GetEntries(result)) {
			child.Reference(CanonicalizeNaNKeys(child, count));
		}
		break;
	case PhysicalType::LIST: {
		auto &child = ListVector::GetChildMutable(result);
		child.Reference(CanonicalizeNaNKeys(child, child.size()));
		break;
	}
	case PhysicalType::ARRAY: {
		auto &child = ArrayVector::GetChildMutable(result);
		child.Reference(CanonicalizeNaNKeys(child, child.size()));
		break;
	}
	default:
		throw InternalException("Unexpected nested floating candidate key type");
	}
	return result;
}

static void CandidateValueKey(DataChunk &input, ExpressionState &, Vector &result) {
	// SQL equality can hide payload types, interval components, and the sign of zero.
	auto canonical = TypeContainsVariant(input.data[0].GetType())
	                     ? CanonicalizeVariantVector(input.data[0], input.size())
	                     : Vector::Ref(input.data[0]);
	// NaN signs/payloads are unspecified; their state identity must survive
	// storage canonicalization. Signed zero and VARIANT payload types stay distinct.
	auto identity = CanonicalizeNaNKeys(canonical, input.size());
	auto output = FlatVector::GetDataMutable<string_t>(result);
	MemoryStream stream;
	for (idx_t row = 0; row < input.size(); row++) {
		stream.Rewind();
		BinarySerializer::Serialize(identity.GetValue(row), stream);
		output[row] =
		    StringVector::AddStringOrBlob(result, const_char_ptr_cast(stream.GetData()), stream.GetPosition());
	}
}

ScalarFunction CandidateValueKeyFunction() {
	return ScalarFunction("openivm_internal_value_key", {LogicalType::ANY}, LogicalType::BLOB, CandidateValueKey);
}

ScalarFunction NegativeSignFunction() {
	return ScalarFunction(openivm::NEGATIVE_SIGN_FUNCTION, {LogicalType::DOUBLE}, LogicalType::BOOLEAN,
	                      [](DataChunk &input, ExpressionState &, Vector &result) {
		                      UnaryExecutor::Execute<double, bool>(input.data[0], result, input.size(),
		                                                           [](double value) { return std::signbit(value); });
	                      });
}

TableFunction SourceColumnsFunction() {
	TableFunction function("openivm_source_columns", {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR},
	                       [](ClientContext &, TableFunctionInput &, DataChunk &) {
		                       throw InvalidInputException("OpenIVM source-column IR cannot execute directly");
	                       });
	function.bind_replace = [](ClientContext &context, TableFunctionBindInput &input) -> unique_ptr<TableRef> {
		auto entry = Catalog::GetEntry(
		    context,
		    SqlUtils::QualifyLookup(
		        EntryLookupInfo(CatalogType::TABLE_ENTRY, QualifiedName(Identifier(input.inputs[2].ToString()))),
		        Identifier(input.inputs[0].ToString()), Identifier(input.inputs[1].ToString())),
		    OnEntryNotFound::THROW_EXCEPTION);
		if (entry->type == CatalogType::VIEW_ENTRY) {
			auto &view = entry->Cast<ViewCatalogEntry>();
			auto view_binder = Binder::CreateBinder(context, input.binder, BinderType::VIEW_BINDER);
			view_binder->SetCanContainNulls(true);
			view_binder->SetSearchPath(view.ParentCatalog(), view.ParentSchema().name);
			view_binder->AddBoundView(view);
			auto query = view.GetQuery().Copy();
			RewriteSourceColumns(*view_binder, *query);
			SubqueryRef subquery(unique_ptr_cast<SQLStatement, SelectStatement>(std::move(query)));
			subquery.alias = input.ref.alias;
			subquery.column_name_alias = view.aliases;
			for (idx_t i = 0; i < input.ref.column_name_alias.size(); i++) {
				if (i < subquery.column_name_alias.size()) {
					subquery.column_name_alias[i] = input.ref.column_name_alias[i];
				} else {
					subquery.column_name_alias.push_back(input.ref.column_name_alias[i]);
				}
			}
			auto bound = view_binder->Bind(static_cast<TableRef &>(subquery));
			if (!view_binder->correlated_columns.empty()) {
				throw BinderException("Contents of view were altered - view bound correlated columns");
			}
			view.UpdateBinding(bound.types, bound.names);
			auto binder = Binder::CreateBinder(context, input.binder);
			binder->bind_context.AddView(bound.plan->GetRootIndex(), input.ref.alias, subquery, bound, view);
			OPENIVM_DEBUG_PRINT("[SOURCE COLUMNS] Bound view %s in its own search path\n", view.name.c_str());
			return make_uniq<BoundRefWrapper>(std::move(bound), std::move(binder));
		}
		auto &table = entry->Cast<TableCatalogEntry>();
		auto binder = Binder::CreateBinder(context, input.binder);
		auto index = binder->GenerateTableIndex();
		BoundStatement bound;
		for (auto &column : table.GetColumns().Logical()) {
			bound.names.push_back(column.Name());
			bound.types.push_back(column.Type());
		}
		auto function = SourceColumnsFunction();
		auto get = make_uniq<LogicalGet>(index, BoundTableFunction(function), make_uniq<SourceColumnsBindData>(table),
		                                 bound.types, bound.names, table.GetVirtualColumns());
		auto binding_names = BindContext::AliasColumnNames(table.name, bound.names, input.ref.column_name_alias);
		// A table binding keeps native virtual columns such as rowid bindable. The entry only
		// supplies the qualified alias: without it, generated columns bind as stored source values.
		binder->bind_context.AddTableFunction(index, input.ref.alias, binding_names, bound.types,
		                                      get->GetMutableColumnIds(), table, get->virtual_columns);
		binder->bind_context.GetBindingsList().back()->Cast<TableBinding>().entry = nullptr;
		bound.plan = std::move(get);
		OPENIVM_DEBUG_PRINT("[SOURCE COLUMNS] Preserving generated identities in %s.%s.%s\n",
		                    table.catalog.GetName().c_str(), table.schema.name.GetIdentifierName().c_str(),
		                    table.name.GetIdentifierName().c_str());
		return make_uniq<BoundRefWrapper>(std::move(bound), std::move(binder));
	};
	function.projection_pushdown = true;
	function.get_table_entry = [](const optional_ptr<const FunctionData> data) -> optional_ptr<TableCatalogEntry> {
		return data->Cast<SourceColumnsBindData>().table;
	};
	function.serialize = [](Serializer &serializer, const optional_ptr<FunctionData> data, const BoundTableFunction &) {
		auto &table = data->Cast<SourceColumnsBindData>().table;
		serializer.WriteProperty(100, "catalog", table.catalog.GetName());
		serializer.WriteProperty(101, "schema", table.schema.name.GetIdentifierName());
		serializer.WriteProperty(102, "table", table.name.GetIdentifierName());
	};
	function.deserialize = [](Deserializer &deserializer, BoundTableFunction &) -> unique_ptr<FunctionData> {
		auto catalog = deserializer.ReadProperty<string>(100, "catalog");
		auto schema = deserializer.ReadProperty<string>(101, "schema");
		auto name = deserializer.ReadProperty<string>(102, "table");
		auto table = Catalog::GetEntry<TableCatalogEntry>(
		    deserializer.Get<ClientContext &>(),
		    QualifiedName(Identifier(catalog), Identifier(schema), Identifier(name)), OnEntryNotFound::THROW_EXCEPTION);
		return make_uniq<SourceColumnsBindData>(*table);
	};
	return function;
}

namespace {

static void RewriteSourceColumns(Binder &binder, SQLStatement &statement) {
	// Bind generated columns as source values, not their current definitions. This
	// plan is compiler IR only: LPTS emits ordinary source SQL, while delta scans
	// read the materialized generated values captured with each signed change.
	SqlUtils::RewriteSourceReferences(statement, [&](unique_ptr<TableRef> &ref) {
		auto &base = ref->Cast<BaseTableRef>();
		if (base.at_clause) {
			return;
		}
		auto catalog = base.GetQualifiedName().Catalog().GetIdentifierName();
		auto schema = base.GetQualifiedName().Schema().GetIdentifierName();
		// The context-only resolver uses the caller's path. A view must check
		// schema/catalog ambiguity against its own entry retriever instead.
		if (catalog.empty() && !schema.empty() &&
		    DatabaseManager::Get(binder.context).GetDatabase(binder.context, Identifier(schema))) {
			auto local = binder.EntryRetriever().GetSchema(
			    EntryLookupInfo(CatalogType::SCHEMA_ENTRY, QualifiedName(Identifier(schema))),
			    OnEntryNotFound::RETURN_NULL);
			if (local) {
				throw BinderException(
				    "Ambiguous reference to catalog or schema \"%s\" - use a fully qualified path like \"%s.%s\"",
				    schema, local->ParentCatalog().GetName(), schema);
			}
			catalog = schema;
			schema.clear();
		}
		auto entry = binder.EntryRetriever().GetEntry(
		    SqlUtils::QualifyLookup(
		        EntryLookupInfo(CatalogType::TABLE_ENTRY, QualifiedName(Identifier(base.Table().GetIdentifierName()))),
		        Identifier(catalog), Identifier(schema)),
		    OnEntryNotFound::RETURN_NULL);
		if (!entry) {
			return;
		}
		if (entry->type != CatalogType::VIEW_ENTRY) {
			if (entry->type != CatalogType::TABLE_ENTRY || !entry->ParentCatalog().IsDuckCatalog()) {
				return;
			}
			auto &table = entry->Cast<TableCatalogEntry>();
			if (table.GetColumns().LogicalColumnCount() == table.GetColumns().PhysicalColumnCount()) {
				return;
			}
		}
		auto function = make_uniq<TableFunctionRef>();
		vector<unique_ptr<ParsedExpression>> arguments;
		for (auto &name : {entry->ParentCatalog().GetName(), entry->ParentSchema().name, entry->name}) {
			arguments.push_back(ConstantExpression::FromValue(Value(name)));
		}
		function->function = make_uniq<FunctionExpression>("openivm_source_columns", std::move(arguments));
		// CopyProperties requires equal ref types and omits column-name aliases.
		function->alias = std::move(ref->alias);
		function->column_name_alias = std::move(ref->column_name_alias);
		function->query_location = ref->query_location;
		function->sample = std::move(ref->sample);
		function->external_dependency = std::move(ref->external_dependency);
		ref = std::move(function);
	});
}

} // namespace

// DuckDB groups a BIT value by its byte-comparable sort key and selects the value itself through a hidden
// FIRST(x) aggregate aliased __collated_group, routing every reference to the group through that FIRST. The sort
// key is injective, so grouping by x is equivalent and leaves an ordinary group key that incremental maintenance
// supports. Only this binder-generated state is rewritten: a sort key the query itself groups by has no hidden
// FIRST, or is referenced as a BLOB output. Other group collations (intervals, TIMETZ, VARIANT, collated strings)
// merge distinct values, and FIRST picks among them; those stay as bound.
static void CollectInjectiveGroupCollations(LogicalOperator &op, const column_binding_set_t &referenced,
                                            column_binding_map_t<ColumnBinding> &remap) {
	for (auto &child : op.children) {
		CollectInjectiveGroupCollations(*child, referenced, remap);
	}
	if (op.type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		return;
	}
	auto &aggregate = op.Cast<LogicalAggregate>();
	if (aggregate.grouping_sets.size() > 1) {
		return;
	}
	vector<bool> removed(aggregate.expressions.size(), false);
	for (idx_t group_idx = 0; group_idx < aggregate.groups.size(); group_idx++) {
		auto &group = aggregate.groups[group_idx];
		if (group->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION ||
		    referenced.count(ColumnBinding(aggregate.group_index, ProjectionIndex(group_idx)))) {
			continue;
		}
		auto &sort_key = group->Cast<BoundFunctionExpression>();
		if (sort_key.Function().GetName().GetIdentifierName() != "bitstring_byte_comparable" ||
		    sort_key.GetChildren().size() != 1) {
			continue;
		}
		auto &value = sort_key.GetChildrenMutable()[0];
		for (idx_t aggr_idx = 0; aggr_idx < aggregate.expressions.size(); aggr_idx++) {
			auto &expression = *aggregate.expressions[aggr_idx];
			if (removed[aggr_idx] || expression.GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE ||
			    expression.GetAlias().GetIdentifierName() != "__collated_group") {
				continue;
			}
			auto &first = expression.Cast<BoundAggregateExpression>();
			if (first.Function().GetName().GetIdentifierName() == "first" && first.GetChildren().size() == 1 &&
			    first.GetChildren()[0]->Equals(*value)) {
				removed[aggr_idx] = true;
				remap[ColumnBinding(aggregate.aggregate_index, ProjectionIndex(aggr_idx))] =
				    ColumnBinding(aggregate.group_index, ProjectionIndex(group_idx));
				group = std::move(value);
				break;
			}
		}
	}
	idx_t kept = 0;
	for (idx_t aggr_idx = 0; aggr_idx < aggregate.expressions.size(); aggr_idx++) {
		if (removed[aggr_idx]) {
			continue;
		}
		if (kept != aggr_idx) {
			remap[ColumnBinding(aggregate.aggregate_index, ProjectionIndex(aggr_idx))] =
			    ColumnBinding(aggregate.aggregate_index, ProjectionIndex(kept));
			aggregate.expressions[kept] = std::move(aggregate.expressions[aggr_idx]);
		}
		kept++;
	}
	aggregate.expressions.resize(kept);
}

static void StripInjectiveGroupCollations(LogicalOperator &plan) {
	// Collects every column binding the plan's expressions reference.
	column_binding_set_t referenced;
	VisitPlanColumnRefs(plan, [&](BoundColumnRefExpression &ref) {
		referenced.insert(ref.Binding());
		return nullptr;
	});
	column_binding_map_t<ColumnBinding> remap;
	CollectInjectiveGroupCollations(plan, referenced, remap);
	if (remap.empty()) {
		return;
	}
	// Moves each column reference to the binding `remap` assigns it, in one step per reference.
	VisitPlanColumnRefs(plan, [&](BoundColumnRefExpression &ref) {
		auto entry = remap.find(ref.Binding());
		if (entry != remap.end()) {
			ref.BindingMutable() = entry->second;
		}
		return nullptr;
	});
	plan.ResolveOperatorTypes();
	OPENIVM_DEBUG_PRINT("[PlanRewrite] Grouped BIT keys by value instead of their sort key (%zu remapped)\n",
	                    remap.size());
}

void PlanWithSourceColumns(Planner &planner, unique_ptr<SQLStatement> statement) {
	RewriteSourceColumns(*planner.binder, *statement);
	planner.CreatePlan(std::move(statement));
	StripInjectiveGroupCollations(*planner.plan);
}

void RejectRowIdReferences(LogicalOperator &op) {
	// Before optimization a scan lists only the columns the query bound, so a rowid id here is a
	// user reference. Row-id placeholders (e.g. for COUNT(*)) are added later by the optimizer.
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		for (auto &id : op.Cast<LogicalGet>().GetColumnIds()) {
			if (id.IsRowIdColumn()) {
				throw BinderException("OpenIVM: materialized views cannot reference rowid (row identifiers are not "
				                      "stable across updates, deletes and checkpoints); use a key column instead");
			}
		}
	}
	LogicalOperatorVisitor::EnumerateExpressions(op, [](unique_ptr<Expression> *root) {
		ExpressionIterator::VisitExpression<BoundSubqueryExpression>(**root, [](const BoundSubqueryExpression &sub) {
			if (sub.Subquery().plan) {
				RejectRowIdReferences(*sub.Subquery().plan);
			}
		});
	});
	for (auto &child : op.children) {
		RejectRowIdReferences(*child);
	}
}

static bool IsExplicitBinaryCollation(const LogicalType &type) {
	if (type.id() != LogicalTypeId::VARCHAR) {
		return false;
	}
	const auto &collation = StringType::GetCollation(type);
	return StringUtil::CIEquals(collation, "binary") || StringUtil::CIEquals(collation, "c") ||
	       StringUtil::CIEquals(collation, "posix");
}

void PreserveBinaryCollationsForSerialization(LogicalOperator &plan) {
	LogicalOperatorVisitor::EnumerateExpressions(plan, [](unique_ptr<Expression> *root) {
		if (!root || !*root) {
			return;
		}
		ExpressionIterator::VisitExpressionClassMutable(
		    *root, ExpressionClass::BOUND_COLUMN_REF, [](unique_ptr<Expression> &expr) {
			    if (!IsExplicitBinaryCollation(expr->GetReturnType())) {
				    return;
			    }
			    // Binary collation binds without a comparison function. A
			    // no-op VARCHAR cast gives LPTS an expression on which to emit
			    // COLLATE, so rebinding cannot substitute the session default.
			    auto type = expr->GetReturnType();
			    auto alias = expr->GetAlias();
			    expr = BoundCastExpression::CreateDefault(std::move(expr), type, DefaultCasts::NopCast);
			    expr->SetAlias(std::move(alias));
		    });
	});
	for (auto &child : plan.children) {
		PreserveBinaryCollationsForSerialization(*child);
	}
}

static bool CarriesCollation(const LogicalType &type) {
	return type.id() == LogicalTypeId::VARCHAR && !StringType::GetCollation(type).empty();
}

// A NULL typed with the collations of `type`, at any nesting depth. Array elements keep their stored form.
static string CollatedNullSQL(const LogicalType &type) {
	if (!TypeVisitor::Contains(type, CarriesCollation)) {
		return "NULL::" + type.ToString();
	}
	switch (type.id()) {
	case LogicalTypeId::VARCHAR:
		return "(NULL::VARCHAR) COLLATE " + KeywordHelper::WriteQuotedAndEscaped(StringType::GetCollation(type), '"');
	case LogicalTypeId::LIST:
		return "system.main.list_value(" + CollatedNullSQL(ListType::GetChildType(type)) + ")";
	case LogicalTypeId::MAP:
		// An empty map: a NULL key is not a valid entry.
		return "system.main.map_from_entries(system.main.list_value(system.main.struct_pack(key := " +
		       CollatedNullSQL(MapType::KeyType(type)) + ", value := " + CollatedNullSQL(MapType::ValueType(type)) +
		       "))[1:0])";
	case LogicalTypeId::STRUCT: {
		const bool unnamed = StructType::IsUnnamed(type);
		vector<string> fields;
		for (auto &field : StructType::GetChildTypes(type)) {
			auto child = CollatedNullSQL(field.second);
			fields.push_back(unnamed ? child : SqlUtils::QuoteIdentifier(field.first) + " := " + child);
		}
		return string(unnamed ? "row(" : "system.main.struct_pack(") + StringUtil::Join(fields, ", ") + ")";
	}
	default:
		return "NULL::" + type.ToString();
	}
}

// Returns `cast_to_type(col, <witness>) AS col` for every column whose type carries a collation, casting to the
// uncollated type when `restore` is false and to a collated witness when it is true.
static vector<string> CollationCastReplacements(const vector<string> &column_names,
                                                const vector<LogicalType> &column_types, bool restore) {
	D_ASSERT(column_names.size() == column_types.size());
	vector<string> replacements;
	for (idx_t i = 0; i < column_names.size(); i++) {
		const auto &type = column_types[i];
		if (!TypeVisitor::Contains(type, CarriesCollation)) {
			continue;
		}
		auto column = SqlUtils::QuoteIdentifier(column_names[i]);
		auto witness = restore ? CollatedNullSQL(type) : "NULL::" + type.ToString();
		replacements.push_back("system.main.cast_to_type(" + column + ", " + witness + ") AS " + column);
	}
	return replacements;
}

string DuckLakeInitialLoadQuery(string query, const vector<string> &column_names,
                                const vector<LogicalType> &column_types) {
	// DuckLake storage rejects collated columns, so the initial load strips them: the
	// type spelling carries no collation, and cast_to_type applies even a no-op cast.
	// The user-facing view restores them (DuckLakeCollatedOutputsSQL).
	auto replacements = CollationCastReplacements(column_names, column_types, false);
	if (replacements.empty()) {
		return query;
	}
	return "SELECT * REPLACE (" + StringUtil::Join(replacements, ", ") + ") FROM (" + query + ") openivm_initial";
}

string DuckLakeCollatedOutputsSQL(const vector<string> &column_names, const vector<LogicalType> &column_types) {
	// Cast to a collated witness: a lambda over nested values would drop their collations.
	auto replacements = CollationCastReplacements(column_names, column_types, true);
	return replacements.empty() ? "" : " REPLACE (" + StringUtil::Join(replacements, ", ") + ")";
}

// Returns the first slot below a chain of single-child projections, appending each skipped projection
// (outermost first) to `skipped` when given.
static unique_ptr<LogicalOperator> *SkipUnaryProjections(unique_ptr<LogicalOperator> *slot,
                                                         vector<LogicalProjection *> *skipped = nullptr) {
	while (*slot && (*slot)->type == LogicalOperatorType::LOGICAL_PROJECTION && (*slot)->children.size() == 1) {
		if (skipped) {
			skipped->push_back(&(*slot)->Cast<LogicalProjection>());
		}
		slot = &(*slot)->children[0];
	}
	return slot;
}

void StripPublicationModifiers(ClientContext &context, unique_ptr<LogicalOperator> &plan, vector<string> &output_names,
                               string &suffix, string &ordering) {
	vector<LogicalProjection *> projections;
	auto *slot = SkipUnaryProjections(&plan, &projections);
	if (!*slot) {
		return;
	}
	vector<BoundOrderByNode> *orders = nullptr;
	idx_t limit = DConstants::INVALID_INDEX, offset = 0;
	double limit_percentage = -1;
	unique_ptr<LogicalOperator> *order_slot = nullptr;
	if ((*slot)->type == LogicalOperatorType::LOGICAL_TOP_N) {
		auto &top = (*slot)->Cast<LogicalTopN>();
		orders = &top.orders;
		limit = top.limit;
		offset = top.offset;
	} else if ((*slot)->type == LogicalOperatorType::LOGICAL_LIMIT) {
		auto &top = (*slot)->Cast<LogicalLimit>();
		if ((top.limit_val.Type() != LimitNodeType::UNSET && top.limit_val.Type() != LimitNodeType::CONSTANT_VALUE &&
		     top.limit_val.Type() != LimitNodeType::CONSTANT_PERCENTAGE) ||
		    (top.offset_val.Type() != LimitNodeType::UNSET && top.offset_val.Type() != LimitNodeType::CONSTANT_VALUE)) {
			return;
		}
		if (top.limit_val.Type() == LimitNodeType::CONSTANT_VALUE) {
			limit = top.limit_val.GetConstantValue();
		} else if (top.limit_val.Type() == LimitNodeType::CONSTANT_PERCENTAGE) {
			limit_percentage = top.limit_val.GetConstantPercentage();
		}
		if (top.offset_val.Type() == LimitNodeType::CONSTANT_VALUE) {
			offset = top.offset_val.GetConstantValue();
		}
		auto *candidate = SkipUnaryProjections(&(*slot)->children[0], &projections);
		if ((*candidate)->type == LogicalOperatorType::LOGICAL_ORDER_BY) {
			order_slot = candidate;
			orders = &(*candidate)->Cast<LogicalOrder>().orders;
		}
	} else if ((*slot)->type == LogicalOperatorType::LOGICAL_ORDER_BY) {
		orders = &(*slot)->Cast<LogicalOrder>().orders;
	} else {
		return;
	}
	if (orders) {
		// Publication expressions only refer to the unary output path. Avoid
		// re-running the full classifier (including source/join analysis) here.
		CreateMVPlanFacts facts;
		for (auto *node = plan.get(); node; node = node->children.size() == 1 ? node->children[0].get() : nullptr) {
			if (node->type == LogicalOperatorType::LOGICAL_PROJECTION) {
				facts.projections.push_back(&node->Cast<LogicalProjection>());
			} else if (node->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
				facts.aggregates.push_back(&node->Cast<LogicalAggregate>());
			}
		}
		vector<string> order_sql;
		for (idx_t i = 0; i < orders->size(); i++) {
			auto &order = (*orders)[i];
			string expression;
			if (!RenderPlanOutputExpression(context, *order.expression, *plan, facts, output_names, expression)) {
				// The outer projection hides a sort value (e.g. SELECT k ORDER BY SUM(v)).
				// Keep it in maintenance state; only its ordinal crosses the public boundary.
				D_ASSERT(!projections.empty());
				auto alias = string(openivm::SORT_VALUE_PREFIX) + to_string(i);
				auto &projection = *projections.back();
				auto value = order.expression->Copy();
				value->SetAlias(Identifier(alias));
				auto type = value->GetReturnType();
				ColumnBinding binding {projection.table_index, ProjectionIndex(projection.expressions.size())};
				projection.expressions.push_back(std::move(value));
				projection.ResolveOperatorTypes();
				vector<LogicalProjection *> ancestors(projections.begin(), projections.end() - 1);
				PropagateHiddenBindingThroughProjectionPath(ancestors, binding, type, alias);
				output_names.push_back(alias);
				expression = SqlUtils::QuoteIdentifier(alias);
			}
			if (IsExplicitBinaryCollation(order.expression->GetReturnType())) {
				expression = "(" + expression + ") COLLATE " +
				             SqlUtils::QuoteIdentifier(StringType::GetCollation(order.expression->GetReturnType()));
			}
			order_sql.push_back(expression + " " + order.GetOrderModifier());
		}
		ordering = "ORDER BY " + StringUtil::Join(order_sql, ", ");
	}
	suffix = ordering;
	if (limit != DConstants::INVALID_INDEX) {
		suffix += " LIMIT " + to_string(limit);
	} else if (limit_percentage >= 0) {
		suffix += " LIMIT " + Value::DOUBLE(limit_percentage).ToSQLString() + " PERCENT";
	}
	if (offset > 0) {
		suffix += " OFFSET " + to_string(offset);
	}
	if (order_slot) {
		*order_slot = std::move((*order_slot)->children[0]);
	}
	*slot = std::move((*slot)->children[0]);
	plan->ResolveOperatorTypes();
	OPENIVM_DEBUG_PRINT("[CREATE MV] Extracted publication modifiers: %s\n", suffix.c_str());
}

static LogicalOperator *TopKOrderingInput(LogicalOperator &selection, vector<BoundOrderByNode> *&orders) {
	if (selection.type == LogicalOperatorType::LOGICAL_TOP_N) {
		orders = &selection.Cast<LogicalTopN>().orders;
		return selection.children[0].get();
	} else if (selection.type == LogicalOperatorType::LOGICAL_LIMIT) {
		auto *node = SkipUnaryProjections(&selection.children[0])->get();
		if (node->type != LogicalOperatorType::LOGICAL_ORDER_BY) {
			return nullptr;
		}
		orders = &node->Cast<LogicalOrder>().orders;
		return node->children[0].get();
	}
	return nullptr;
}

static unique_ptr<Expression> BindTopKOrderIdentity(ClientContext &context, Binder &binder, const LogicalType &type,
                                                    ColumnBinding binding, const string &collation) {
	bool collated = SqlUtils::IsCollatedString(type, collation);
	if (!type.IsFloating() && !SqlUtils::IsTextIdentityType(type) && !collated) {
		return nullptr;
	}
	unique_ptr<Expression> value = make_uniq<BoundColumnRefExpression>(type, binding);
	if (type.IsFloating() || collated) {
		Optimizer optimizer(binder, context);
		if (type.IsFloating()) {
			return MakeNegativeZeroExpression(context, optimizer, std::move(value));
		}
		return optimizer.BindScalarFunction("hex", std::move(value));
	}
	return BoundCastExpression::AddCastToType(context, std::move(value), LogicalType::VARCHAR);
}

using TopKCTEDefinitions = unordered_map<TableIndex, LogicalOperator *>;

static BoundColumnRefExpression *GetLocalIdentityRef(Expression &expr);

bool ScanHasPrimaryKey(LogicalGet &get, const column_binding_set_t &keys) {
	auto table = get.GetTable();
	if (!table || !table->IsDuckTable() || !get.children.empty()) {
		return false;
	}
	unordered_set<idx_t> columns;
	auto &ids = get.GetColumnIds();
	for (auto &key : keys) {
		if (key.table_index == get.table_index && key.column_index < ids.size() &&
		    !ids[key.column_index].IsVirtualColumn() && !ids[key.column_index].HasChildren()) {
			columns.insert(ids[key.column_index].GetPrimaryIndex());
		}
	}
	for (auto &constraint : table->GetConstraints()) {
		if (constraint->type != ConstraintType::UNIQUE || !constraint->Cast<UniqueConstraint>().IsPrimaryKey()) {
			continue;
		}
		auto primary_key = constraint->Cast<UniqueConstraint>().GetLogicalIndexes(table->GetColumns());
		return std::all_of(primary_key.begin(), primary_key.end(),
		                   [&](LogicalIndex index) { return columns.count(index.index) > 0; });
	}
	return false;
}

static bool HasPrimaryKeyOrder(LogicalOperator &input, const column_binding_set_t &keys,
                               const TopKCTEDefinitions &ctes) {
	if (input.type == LogicalOperatorType::LOGICAL_FILTER || input.type == LogicalOperatorType::LOGICAL_ORDER_BY) {
		return HasPrimaryKeyOrder(*input.children[0], keys, ctes);
	}
	if (input.type == LogicalOperatorType::LOGICAL_PROJECTION) {
		auto &projection = input.Cast<LogicalProjection>();
		column_binding_set_t forwarded;
		for (auto &key : keys) {
			if (key.table_index != projection.table_index || key.column_index >= projection.expressions.size()) {
				continue;
			}
			if (auto *ref = GetLocalIdentityRef(*projection.expressions[key.column_index])) {
				forwarded.insert(ref->Binding());
			}
		}
		return !forwarded.empty() && HasPrimaryKeyOrder(*input.children[0], forwarded, ctes);
	}
	if (input.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		auto &ref = input.Cast<LogicalCTERef>();
		auto definition = ctes.find(ref.cte_index);
		if (ref.is_recurring || definition == ctes.end()) {
			return false;
		}
		auto bindings = definition->second->GetColumnBindings();
		column_binding_set_t forwarded;
		for (auto &key : keys) {
			if (key.table_index == ref.table_index && key.column_index < bindings.size()) {
				forwarded.insert(bindings[key.column_index]);
			}
		}
		return !forwarded.empty() && HasPrimaryKeyOrder(*definition->second, forwarded, ctes);
	}
	return input.type == LogicalOperatorType::LOGICAL_GET && ScanHasPrimaryKey(input.Cast<LogicalGet>(), keys);
}

static bool WindowOrderDistinguishesRows(LogicalOperator &input, const BoundWindowExpression &window,
                                         const string &collation, const TopKCTEDefinitions &ctes) {
	if (!window.ArgOrders().empty()) {
		return false;
	}
	column_binding_set_t keys;
	auto add_key = [&](Expression &expression) {
		auto *ref = GetLocalIdentityRef(expression);
		auto &type = expression.GetReturnType();
		if (ref && !SqlUtils::EqualityCanHideValueIdentity(type) &&
		    !SqlUtils::ContainsCollatedString(type, collation)) {
			keys.insert(ref->Binding());
		}
	};
	for (auto &partition : window.Partitions()) {
		add_key(*partition);
	}
	for (auto &order : window.OrderBy()) {
		add_key(*order.expression);
	}
	auto bindings = input.GetColumnBindings();
	// Ties between identical rows are harmless. A primary key also distinguishes peers
	// when it survives a row-preserving input path.
	return std::all_of(bindings.begin(), bindings.end(), [&](const ColumnBinding &key) { return keys.count(key); }) ||
	       (!keys.empty() && HasPrimaryKeyOrder(input, keys, ctes));
}

static bool WindowUsesPeerOrder(const BoundWindowExpression &window) {
	switch (window.GetExpressionType()) {
	case ExpressionType::WINDOW_ROW_NUMBER:
	case ExpressionType::WINDOW_NTILE:
	case ExpressionType::WINDOW_FIRST_VALUE:
	case ExpressionType::WINDOW_LAST_VALUE:
	case ExpressionType::WINDOW_NTH_VALUE:
	case ExpressionType::WINDOW_LEAD:
	case ExpressionType::WINDOW_LAG:
		return true;
	case ExpressionType::WINDOW_AGGREGATE: {
		auto row_boundary = [](WindowBoundary boundary) {
			return boundary == WindowBoundary::CURRENT_ROW_ROWS || boundary == WindowBoundary::EXPR_PRECEDING_ROWS ||
			       boundary == WindowBoundary::EXPR_FOLLOWING_ROWS;
		};
		return row_boundary(window.WindowStart()) || row_boundary(window.WindowEnd()) ||
		       window.AggregateFunction()->GetOrderDependent() == AggregateOrderDependent::ORDER_DEPENDENT;
	}
	default:
		return false;
	}
}

// Replaying the old bag cannot recover input order before the cutoff's own ORDER BY.
static bool TopKInputObservesRowOrder(const LogicalOperator &node, bool reject_windows,
                                      const TopKCTEDefinitions *ctes = nullptr, const string &collation = {}) {
	if (ctes && node.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		auto definition = ctes->find(node.Cast<LogicalCTERef>().cte_index);
		return definition != ctes->end() &&
		       TopKInputObservesRowOrder(*definition->second, reject_windows, ctes, collation);
	}
	if (node.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY &&
	    std::any_of(node.expressions.begin(), node.expressions.end(), [](const unique_ptr<Expression> &expression) {
		    return expression->Cast<BoundAggregateExpression>().Function().GetOrderDependent() ==
		           AggregateOrderDependent::ORDER_DEPENDENT;
	    })) {
		return true;
	}
	if (node.type == LogicalOperatorType::LOGICAL_WINDOW) {
		if (reject_windows) {
			return true;
		}
		for (auto &expression : node.expressions) {
			auto &window = expression->Cast<BoundWindowExpression>();
			if (WindowUsesPeerOrder(window) &&
			    (!ctes || !WindowOrderDistinguishesRows(*node.children[0], window, collation, *ctes))) {
				OPENIVM_DEBUG_PRINT("[TOPK] Window peers can change the stored cutoff result\n");
				return true;
			}
		}
	}
	return std::any_of(node.children.begin(), node.children.end(), [&](const unique_ptr<LogicalOperator> &child) {
		return TopKInputObservesRowOrder(*child, reject_windows, ctes, collation);
	});
}

static bool HasObservableTopKOrder(ClientContext &context, Binder &binder, LogicalOperator &plan,
                                   TopKCTEDefinitions &ctes) {
	if (plan.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
		ctes.emplace(plan.Cast<LogicalMaterializedCTE>().table_index, plan.children[0].get());
	}
	vector<BoundOrderByNode> *orders = nullptr;
	if (auto *input = TopKOrderingInput(plan, orders)) {
		auto collation = Settings::Get<DefaultCollationSetting>(context);
		if (TopKInputObservesRowOrder(*input, /*reject_windows=*/false, &ctes, collation)) {
			return false;
		}
		input->ResolveOperatorTypes();
		auto bindings = input->GetColumnBindings();
		for (idx_t i = 0; i < bindings.size(); i++) {
			auto identity = BindTopKOrderIdentity(context, binder, input->types[i], bindings[i], collation);
			if (identity && std::none_of(orders->begin(), orders->end(),
			                             [&](auto &order) { return order.expression->Equals(*identity); })) {
				return false;
			}
		}
	}
	return std::all_of(plan.children.begin(), plan.children.end(),
	                   [&](auto &child) { return HasObservableTopKOrder(context, binder, *child, ctes); });
}

bool HasObservableTopKOrder(ClientContext &context, Binder &binder, LogicalOperator &plan) {
	TopKCTEDefinitions ctes;
	return HasObservableTopKOrder(context, binder, plan, ctes);
}

bool TotalizeTopKOrder(LogicalOperator &selection, ClientContext *context, Binder *binder) {
	vector<BoundOrderByNode> *orders = nullptr;
	auto *input = TopKOrderingInput(selection, orders);
	if (!input) {
		return false;
	}
	// Preserve the user's ordering, then distinguish tied input rows by their remaining values.
	input->ResolveOperatorTypes();
	auto bindings = input->GetColumnBindings();
	column_binding_set_t ordered;
	for (auto &order : *orders) {
		if (order.expression->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			ordered.insert(order.expression->Cast<BoundColumnRefExpression>().Binding());
		}
	}
	bool changed = false;
	for (idx_t i = 0; i < bindings.size(); i++) {
		if (ordered.insert(bindings[i]).second) {
			orders->emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_LAST,
			                     make_uniq<BoundColumnRefExpression>(input->types[i], bindings[i]));
			changed = true;
		}
	}
	if (context) {
		const auto collation = Settings::Get<DefaultCollationSetting>(*context);
		for (idx_t i = 0; i < bindings.size(); i++) {
			auto identity = BindTopKOrderIdentity(*context, *binder, input->types[i], bindings[i], collation);
			if (identity) {
				orders->emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_LAST, std::move(identity));
				changed = true;
			}
		}
	}
	return changed;
}

bool TotalizeTopKOrders(ClientContext &context, Binder &binder, LogicalOperator &plan) {
	bool found = plan.type == LogicalOperatorType::LOGICAL_TOP_N || plan.type == LogicalOperatorType::LOGICAL_LIMIT;
	if (found && TotalizeTopKOrder(plan, &context, &binder)) {
		OPENIVM_DEBUG_PRINT("[CREATE MV] Added tie-breakers to nested %s\n",
		                    LogicalOperatorToString(plan.type).c_str());
	}
	for (auto &child : plan.children) {
		// Visit every child, even after a top-k was found.
		found = TotalizeTopKOrders(context, binder, *child) || found;
	}
	return found;
}

bool IsDerivedAggregate(const BoundAggregateExpression &aggregate) {
	return IsDerivedAggregate(aggregate.Function().GetName().GetIdentifierName());
}

static bool PrepareCtesForInlining(LogicalOperator *op, PlanRewriteNeeds &needs) {
	if (!op) {
		return false;
	}
	bool found_cte = op->type == LogicalOperatorType::LOGICAL_CTE_REF;
	if (op->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		needs.has_aggregate = true;
		auto &aggregate = op->Cast<LogicalAggregate>();
		for (auto &expression : aggregate.expressions) {
			if (expression->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
				continue;
			}
			auto &bound_aggregate = expression->Cast<BoundAggregateExpression>();
			needs.aggregate_filters = needs.aggregate_filters || bound_aggregate.GetFilter();
			needs.derived_aggregates = needs.derived_aggregates || IsDerivedAggregate(bound_aggregate);
		}
	} else if (op->type == LogicalOperatorType::LOGICAL_WINDOW) {
		needs.has_window = true;
		for (auto &expression : op->expressions) {
			auto &window = expression->Cast<BoundWindowExpression>();
			needs.running_window_state = needs.running_window_state || IsRunningWindowCandidate(window);
		}
	} else if (op->type == LogicalOperatorType::LOGICAL_DISTINCT) {
		needs.distinct = true;
	} else if (op->type == LogicalOperatorType::LOGICAL_INTERSECT || op->type == LogicalOperatorType::LOGICAL_EXCEPT) {
		// INTERSECT/EXCEPT are full-refresh boundaries. Their positional output
		// cannot carry branch-local hidden outer-join state, and full refresh does
		// not need that state in the first place.
		needs.blocking_set_operation = true;
	} else if (op->type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
		needs.fold_constant_scalar_subqueries = true;
	} else if (op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
	           op->type == LogicalOperatorType::LOGICAL_DELIM_JOIN) {
		auto &join = op->Cast<LogicalComparisonJoin>();
		needs.outer_join_support =
		    needs.outer_join_support || (op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
		                                 (join.join_type == JoinType::LEFT || join.join_type == JoinType::RIGHT ||
		                                  join.join_type == JoinType::OUTER));
		needs.semi_anti_subqueries = needs.semi_anti_subqueries || join.join_type == JoinType::MARK ||
		                             join.join_type == JoinType::SEMI || join.join_type == JoinType::ANTI ||
		                             join.join_type == JoinType::RIGHT_SEMI || join.join_type == JoinType::RIGHT_ANTI;
	}
	if (op->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
		found_cte = true;
		needs.inline_cte_refs = true;
		auto &cte = op->Cast<LogicalMaterializedCTE>();
		if (cte.materialize == CTEMaterialize::CTE_MATERIALIZE_ALWAYS) {
			cte.materialize = CTEMaterialize::CTE_MATERIALIZE_DEFAULT;
		}
	}
	for (auto &child : op->children) {
		found_cte = PrepareCtesForInlining(child.get(), needs) || found_cte;
	}
	return found_cte;
}

// DuckDB 2.0 represents correlated UNNEST as a table-in/out GET whose input
// projection computes the list expression. Its native CTE UNNEST rewriter only
// converts that GET when the projection slot is a column reference. Convert the
// deterministic computed slot to the equivalent LogicalUnnest first, then let
// the native rewriter remove the domain/deduplication CTEs.
static void NormalizeComputedUnnestGet(ClientContext &context, LogicalOperator &root,
                                       unique_ptr<LogicalOperator> &node) {
	for (auto &child : node->children) {
		NormalizeComputedUnnestGet(context, root, child);
	}
	if (node->type != LogicalOperatorType::LOGICAL_GET) {
		return;
	}
	auto &get = node->Cast<LogicalGet>();
	if (!ExpressionBinder::IsUnnestFunction(get.function.GetName()) || get.ordinality_idx.IsValid() ||
	    node->children.size() != 1 || node->children[0]->type != LogicalOperatorType::LOGICAL_PROJECTION) {
		return;
	}
	auto &projection = node->children[0]->Cast<LogicalProjection>();
	if (projection.children.size() != 1) {
		return;
	}
	auto bindings = node->GetColumnBindings();
	auto indexes = node->GetTableIndex();
	if (indexes.empty()) {
		return;
	}
	auto unnest_index = indexes[0];
	node->ResolveOperatorTypes();
	bool has_computed_input = false;
	for (idx_t i = 0; i < bindings.size(); i++) {
		if (bindings[i].table_index != unnest_index) {
			continue;
		}
		auto column = bindings[i].column_index.GetIndex();
		if (column >= projection.expressions.size() || projection.expressions[column]->IsVolatile()) {
			return;
		}
		has_computed_input = has_computed_input ||
		                     projection.expressions[column]->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF;
	}
	if (!has_computed_input) {
		return;
	}

	auto get_node = std::move(node);
	auto &input_projection = get_node->children[0]->Cast<LogicalProjection>();
	auto input = std::move(input_projection.children[0]);
	auto unnest = make_uniq<LogicalUnnest>(unnest_index);
	unnest->children.push_back(std::move(input));
	ColumnBindingReplacer replacer;
	for (idx_t i = 0; i < bindings.size(); i++) {
		auto &binding = bindings[i];
		if (binding.table_index != unnest_index) {
			continue;
		}
		auto column = binding.column_index.GetIndex();
		auto &input_expression = input_projection.expressions[column];
		auto alias = input_expression->GetAlias();
		auto unnest_expression = make_uniq<BoundUnnestExpression>(get_node->types[i]);
		unnest_expression->ChildMutable() = BoundCastExpression::AddArrayCastToList(context, input_expression->Copy());
		auto output = ColumnBinding::PushExpression(unnest->expressions, std::move(unnest_expression));
		input_expression =
		    make_uniq<BoundColumnRefExpression>(alias, get_node->types[i], ColumnBinding(unnest_index, output));
		input_projection.types[column] = get_node->types[i];
		replacer.replacement_bindings.emplace_back(
		    binding, ColumnBinding(input_projection.table_index, ProjectionIndex(column)), get_node->types[i]);
	}
	input_projection.children[0] = std::move(unnest);
	node = std::move(get_node->children[0]);
	replacer.stop_operator = *node;
	replacer.VisitOperator(root);
	OPENIVM_DEBUG_PRINT("[PlanRewrite] Normalized computed table-in/out UNNEST input\n");
}

// Native UNNEST normalization accepts one correlation condition. Pack the
// generated null-safe key tuple into one equivalent comparison, retaining every
// key (including NULLs) so the native rewriter can remove the deduplication join.
static bool ContainsUnnestGet(const LogicalOperator &op) {
	return (op.type == LogicalOperatorType::LOGICAL_GET &&
	        ExpressionBinder::IsUnnestFunction(op.Cast<LogicalGet>().function.GetName())) ||
	       std::any_of(op.children.begin(), op.children.end(),
	                   [](const unique_ptr<LogicalOperator> &child) { return ContainsUnnestGet(*child); });
}

static void PackUnnestCorrelationKeys(ClientContext &context, LogicalOperator &op, TableIndex domain = TableIndex()) {
	if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
		auto &cte = op.Cast<LogicalMaterializedCTE>();
		if (StringUtil::StartsWith(cte.ctename.GetIdentifierName(), "__duckdb_delim_") &&
		    !StringUtil::StartsWith(cte.ctename.GetIdentifierName(), "__duckdb_delim_dedup_")) {
			domain = cte.table_index;
		}
	}
	if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		auto &join = op.Cast<LogicalComparisonJoin>();
		bool domain_join = false;
		for (auto &child : join.children) {
			domain_join |=
			    child->type == LogicalOperatorType::LOGICAL_CTE_REF && child->Cast<LogicalCTERef>().cte_index == domain;
		}
		if (domain_join && ContainsUnnestGet(join) && join.join_type == JoinType::INNER && join.conditions.size() > 1 &&
		    std::all_of(join.conditions.begin(), join.conditions.end(), [](const JoinCondition &condition) {
			    return condition.IsComparison() &&
			           condition.GetComparisonType() == ExpressionType::COMPARE_NOT_DISTINCT_FROM;
		    })) {
			vector<unique_ptr<Expression>> left, right;
			for (idx_t i = 0; i < join.conditions.size(); i++) {
				auto &condition = join.conditions[i];
				left.push_back(condition.LeftReference()->Copy());
				right.push_back(condition.RightReference()->Copy());
				left.back()->SetAlias(Identifier("key_" + to_string(i)));
				right.back()->SetAlias(Identifier("key_" + to_string(i)));
			}
			FunctionBinder binder(context);
			auto lhs =
			    binder.BindScalarFunction(Identifier(DEFAULT_SCHEMA), Identifier("struct_pack"), std::move(left));
			auto rhs =
			    binder.BindScalarFunction(Identifier(DEFAULT_SCHEMA), Identifier("struct_pack"), std::move(right));
			join.conditions.clear();
			join.conditions.emplace_back(std::move(lhs), std::move(rhs), ExpressionType::COMPARE_NOT_DISTINCT_FROM);
			OPENIVM_DEBUG_PRINT("[PlanRewrite] Packed native UNNEST correlation keys\n");
		}
	}
	for (auto &child : op.children) {
		PackUnnestCorrelationKeys(context, *child, domain);
	}
}

// A deterministic correlated table function is row-local even though DuckDB
// 2.0 decorrelates it into domain CTE -> DISTINCT keys -> function -> join.
// Restore the row-local form so the source delta flows through the function
// directly, while carrying every source column needed above the removed join.
static bool NormalizeCorrelatedTableFunctionCTE(unique_ptr<LogicalOperator> &candidate) {
	for (auto &child : candidate->children) {
		if (NormalizeCorrelatedTableFunctionCTE(child)) {
			return true;
		}
	}
	if (candidate->type != LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
		return false;
	}
	auto &domain = candidate->Cast<LogicalMaterializedCTE>();
	if (domain.children.size() != 2) {
		return false;
	}

	auto join_owner = SkipUnaryProjections(&domain.children[1]);
	if ((*join_owner)->type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return false;
	}
	auto &join = (*join_owner)->Cast<LogicalComparisonJoin>();
	if (join.join_type != JoinType::INNER || join.children.size() != 2) {
		return false;
	}
	auto is_domain_ref = [&](const LogicalOperator &child) {
		return child.type == LogicalOperatorType::LOGICAL_CTE_REF &&
		       child.Cast<LogicalCTERef>().cte_index == domain.table_index;
	};
	if (!is_domain_ref(*join.children[0]) && !is_domain_ref(*join.children[1])) {
		return false;
	}
	idx_t domain_side = is_domain_ref(*join.children[0]) ? 0 : 1;
	auto function_side = 1 - domain_side;
	vector<LogicalProjection *> output_projections;
	auto function_owner = SkipUnaryProjections(&join.children[function_side], &output_projections);
	if ((*function_owner)->type != LogicalOperatorType::LOGICAL_GET) {
		return false;
	}
	auto &get = (*function_owner)->Cast<LogicalGet>();
	auto function_name = get.function.GetName().GetIdentifierName();
	auto repeatable = ClassifyLogicalOperatorRepeatability(get) == LogicalOperatorRepeatability::REPEATABLE ||
	                  StringUtil::CIEquals(function_name, "generate_series") ||
	                  StringUtil::CIEquals(function_name, "range");
	if (ExpressionBinder::IsUnnestFunction(get.function.GetName()) || get.GetTable() || !repeatable ||
	    get.children.size() != 1) {
		return false;
	}

	vector<LogicalProjection *> projections;
	auto dedup_owner = SkipUnaryProjections(&get.children[0], &projections);
	if ((*dedup_owner)->type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY || projections.empty()) {
		return false;
	}
	auto &dedup = (*dedup_owner)->Cast<LogicalAggregate>();
	if (dedup.children.size() != 1 || dedup.children[0]->type != LogicalOperatorType::LOGICAL_CTE_REF ||
	    dedup.children[0]->Cast<LogicalCTERef>().cte_index != domain.table_index || dedup.groups.empty()) {
		return false;
	}

	domain.children[0]->ResolveOperatorTypes();
	auto source_bindings = domain.children[0]->GetColumnBindings();
	auto source_types = domain.children[0]->types;
	auto domain_ref_bindings = join.children[domain_side]->GetColumnBindings();
	auto dedup_ref_bindings = dedup.children[0]->GetColumnBindings();
	auto dedup_bindings = dedup.GetColumnBindings();
	if (source_bindings.size() != domain_ref_bindings.size()) {
		return false;
	}

	ColumnBindingReplacer dedup_replacer;
	for (idx_t i = 0; i < dedup.groups.size(); i++) {
		if (dedup.groups[i]->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			return false;
		}
		auto input_binding = dedup.groups[i]->Cast<BoundColumnRefExpression>().Binding();
		auto entry = std::find(dedup_ref_bindings.begin(), dedup_ref_bindings.end(), input_binding);
		if (entry == dedup_ref_bindings.end()) {
			return false;
		}
		auto source_index = NumericCast<idx_t>(entry - dedup_ref_bindings.begin());
		dedup_replacer.replacement_bindings.emplace_back(dedup_bindings[i], source_bindings[source_index],
		                                                 source_types[source_index]);
	}
	*dedup_owner = std::move(domain.children[0]);
	dedup_replacer.VisitOperator(*get.children[0]);

	// Carry every domain column through the argument projections. The table-in/out
	// GET exposes selected child bindings through projected_input.
	auto carried_bindings = source_bindings;
	auto carry_through = [&](const vector<LogicalProjection *> &path) {
		bool appended = false;
		for (auto it = path.rbegin(); it != path.rend(); ++it) {
			auto &projection = **it;
			for (idx_t i = 0; i < carried_bindings.size(); i++) {
				carried_bindings[i] =
				    ExposeBindingInProjection(projection, carried_bindings[i], source_types[i], "", true, appended);
			}
			projection.ResolveOperatorTypes();
		}
	};
	carry_through(projections);
	auto function_input_bindings = get.children[0]->GetColumnBindings();
	for (auto &binding : carried_bindings) {
		auto entry = std::find(function_input_bindings.begin(), function_input_bindings.end(), binding);
		if (entry == function_input_bindings.end()) {
			return false;
		}
		auto input = NumericCast<idx_t>(entry - function_input_bindings.begin());
		if (!VectorContains(get.projected_input, input)) {
			get.projected_input.push_back(input);
		}
	}
	get.ResolveOperatorTypes();
	carry_through(output_projections);

	ColumnBindingReplacer domain_replacer;
	for (idx_t i = 0; i < domain_ref_bindings.size(); i++) {
		domain_replacer.replacement_bindings.emplace_back(domain_ref_bindings[i], carried_bindings[i], source_types[i]);
	}
	*join_owner = std::move(join.children[function_side]);
	candidate = std::move(domain.children[1]);
	domain_replacer.VisitOperator(*candidate);
	OPENIVM_DEBUG_PRINT("[PlanRewrite] Restored row-local correlated table function\n");
	return true;
}

// DuckDB binds an alias (array_agg, mean, min_by, ...) as a copy of its target function carrying the
// alias name. Rename bound aggregates to the catalog's alias_of target so name-based classification,
// rewrites and compiled SQL treat an alias exactly like the function it names.
static void CanonicalizeAggregateAliases(ClientContext &context, LogicalOperator &op) {
	for (auto &child : op.children) {
		CanonicalizeAggregateAliases(context, *child);
	}
	// Subqueries not yet planned into joins keep their plans inside expressions.
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *root) {
		ExpressionIterator::VisitExpression<BoundSubqueryExpression>(**root, [&](const BoundSubqueryExpression &sub) {
			if (sub.Subquery().plan) {
				CanonicalizeAggregateAliases(context, *sub.Subquery().plan);
			}
		});
	});
	if (op.type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		return;
	}
	for (auto &expression : op.expressions) {
		if (expression->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
			continue;
		}
		auto &function = expression->Cast<BoundAggregateExpression>().FunctionMutable();
		auto entry = SqlUtils::TryGetEntry(
		    context, CatalogType::AGGREGATE_FUNCTION_ENTRY, function.GetCatalogName().GetIdentifierName(),
		    function.GetSchemaName().GetIdentifierName(), function.GetName().GetIdentifierName());
		if (!entry) {
			continue;
		}
		auto &alias_of = entry->Cast<FunctionEntry>().alias_of;
		if (!alias_of.empty() && alias_of != function.GetName()) {
			OPENIVM_DEBUG_PRINT("[PlanRewrite] Canonicalized aggregate alias %s -> %s\n",
			                    function.GetName().GetIdentifierName().c_str(), alias_of.GetIdentifierName().c_str());
			function.SetName(alias_of);
		}
	}
}

PlanRewriteNeeds InlineCtesIfPresent(ClientContext &context, Binder &binder, unique_ptr<LogicalOperator> &plan) {
	PlanRewriteNeeds needs;
	CanonicalizeAggregateAliases(context, *plan);
	if (PrepareCtesForInlining(plan.get(), needs)) {
		PackUnnestCorrelationKeys(context, *plan);
		NormalizeComputedUnnestGet(context, *plan, plan);
		Optimizer cte_opt(binder, context);
		CTEInlining cte_inlining(cte_opt);
		plan = cte_inlining.Optimize(std::move(plan));
		while (NormalizeCorrelatedTableFunctionCTE(plan)) {
		}
		// Inline the single-use dedup CTE before native UNNEST normalization.
		// DuckDB 2.0's explicit nested-CTE branch temporarily leaves a null
		// domain child while updating bindings; the equivalent inline-dedup
		// branch replaces the domain node before walking the plan.
		UnnestRewriter unnest_rewriter(context);
		plan = unnest_rewriter.Optimize(std::move(plan));
		plan = cte_inlining.Optimize(std::move(plan));
	}
	return needs;
}

string QualifyCreateSourceTable(ClientContext &context, const string &table_name, const CreateMVPlanFacts &facts,
                                const string &current_catalog, const string &current_schema, const string &default_db,
                                const string &default_schema) {
	// The staged executor builds auxiliary state with the metadata schema selected. Name the
	// relation the view actually bound, which can come from any schema on the search path.
	vector<string> parts;
	try {
		parts = SqlUtils::ParseQualifiedIdentifier(table_name);
	} catch (const ParserException &) {
		// Table functions are SQL expressions rather than relation identifiers.
		return table_name;
	}
	if (parts.size() > 3) {
		return table_name;
	}
	const auto &source_name = parts.back();
	const string source_schema = parts.size() >= 2 ? parts[parts.size() - 2] : INVALID_SCHEMA;
	const string source_catalog = parts.size() == 3 ? parts[0] : INVALID_CATALOG;
	// Resolve public views before consulting physical scan facts: an MV binds to its
	// publication table, whose name differs from the caller's quoted SQL identifier.
	for (auto type : {CatalogType::TABLE_ENTRY, CatalogType::VIEW_ENTRY}) {
		auto entry = SqlUtils::TryGetEntry(context, type, source_catalog, source_schema, source_name);
		if (entry) {
			auto qualified =
			    SqlUtils::FullName(entry->ParentCatalog().GetName(), entry->ParentSchema().name, entry->name);
			OPENIVM_DEBUG_PRINT("[CREATE MV] Auxiliary source '%s' resolves to %s\n", table_name.c_str(),
			                    qualified.c_str());
			return qualified;
		}
	}
	const SourceTableInfo *bound = nullptr;
	bool bound_in_current_schema = false;
	for (auto &entry : facts.source_table_info) {
		auto &source = entry.second;
		if (!StringUtil::CIEquals(source.table_name, source_name) ||
		    (parts.size() >= 2 && !StringUtil::CIEquals(source.schema_name, source_schema)) ||
		    (parts.size() == 3 && !StringUtil::CIEquals(source.catalog_name, source_catalog))) {
			continue;
		}
		bool in_current_schema = StringUtil::CIEquals(source.catalog_name, current_catalog) &&
		                         StringUtil::CIEquals(source.schema_name, current_schema);
		// Same-named sources prefer the caller's schema, then a deterministic order.
		if (!bound || (in_current_schema && !bound_in_current_schema) ||
		    (in_current_schema == bound_in_current_schema &&
		     SqlUtils::FullName(source.catalog_name, source.schema_name, source.table_name) <
		         SqlUtils::FullName(bound->catalog_name, bound->schema_name, bound->table_name))) {
			bound = &source;
			bound_in_current_schema = in_current_schema;
		}
	}
	if (bound) {
		OPENIVM_DEBUG_PRINT("[CREATE MV] Auxiliary source '%s' bound to %s\n", table_name.c_str(),
		                    SqlUtils::FullName(bound->catalog_name, bound->schema_name, bound->table_name).c_str());
		return SqlUtils::FullName(bound->catalog_name, bound->schema_name, bound->table_name);
	}
	if (parts.size() > 1) {
		return table_name;
	}
	if (current_catalog.empty() || (current_catalog == default_db && current_schema == default_schema)) {
		return table_name;
	}
	return SqlUtils::QuoteIdentifier(current_catalog) + "." + SqlUtils::QuoteIdentifier(current_schema) + "." +
	       table_name;
}

// LPTS rendering of a plan in DuckDB's dialect, without the trailing ';'.
static string RenderPlanSQL(ClientContext &context, unique_ptr<LogicalOperator> &plan, const vector<string> &columns) {
	auto ast =
	    LogicalPlanToAst(context, plan, SqlDialect::DUCKDB, {}, CommonSubplanReusePolicy::PRESERVE_SOURCE_OCCURRENCES);
	return SqlUtils::StripTrailingSemicolon(AstToCteList(*ast, SqlDialect::DUCKDB)->ToQuery(true, columns));
}

string SparkBridgeInitialLoadSQL(ClientContext &context, const string &view_query,
                                 const vector<string> &selected_input_columns, const vector<string> &output_columns) {
	if (!StringUtil::Contains(view_query, openivm::GROUP_NEGATIVE_ZERO_COUNT_COL_PREFIX) &&
	    !StringUtil::Contains(view_query, openivm::NEGATIVE_SIGN_FUNCTION)) {
		return "";
	}
	auto statement = SqlUtils::TryParseSelect(view_query);
	if (!statement) {
		throw InternalException("The stored view query is not a single SELECT");
	}
	Planner planner(context);
	planner.CreatePlan(std::move(statement));
	// Rebinding a DISTINCT over a window can replace the original aliases with
	// generated aggregate names. Publication still refers to the bound names.
	auto names = IdentifiersToStrings(planner.names);
	NeutralizeNestedZeroCounts(*planner.plan, names);
	LowerNegativeSignWitness(context, *planner.plan, SqlDialect::SPARK);
	if (selected_input_columns.empty()) {
		return RenderPlanSQL(context, planner.plan, names);
	}
	auto ast = LogicalPlanToAst(context, planner.plan, SqlDialect::DUCKDB, {},
	                            CommonSubplanReusePolicy::PRESERVE_SOURCE_OCCURRENCES);
	return BuildDistinctSelectedViewSQL(*ast, selected_input_columns, output_columns);
}

// Compress paths as we go, including on long chains of join keys.
static ColumnBinding FindBindingParent(column_binding_map_t<ColumnBinding> &parents, ColumnBinding key) {
	parents.emplace(key, key);
	while (parents.at(key) != key) {
		auto &parent = parents.at(key);
		parent = parents.at(parent);
		key = parent;
	}
	return key;
}

bool OuterJoinAggregateNeedsRecompute(const CreateMVPlanFacts &facts, TableIndex group_index) {
	// A pass-through expression is a column reference under any number of casts.
	for (auto *agg : facts.aggregates) {
		for (auto &expr : agg->expressions) {
			if (expr->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
				continue;
			}
			auto &bound = expr->Cast<BoundAggregateExpression>();
			for (auto &child : bound.GetChildren()) {
				if (!GetColumnRefThroughCasts(child.get())) {
					return true;
				}
			}
		}
	}
	for (auto *proj : facts.projections) {
		for (auto &expr : proj->expressions) {
			if (GetColumnRefThroughCasts(expr.get())) {
				continue;
			}
			bool references_non_group = false;
			ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
			    *expr, [&](const BoundColumnRefExpression &ref) {
				    references_non_group = references_non_group || ref.Binding().table_index != group_index;
			    });
			if (references_non_group) {
				return true;
			}
		}
	}
	return false;
}

bool OuterJoinPreservedSideHasTableFunction(const CreateMVPlanFacts &facts) {
	for (auto *join : facts.comparison_joins) {
		if (join->join_type != JoinType::LEFT && join->join_type != JoinType::RIGHT) {
			continue;
		}
		idx_t preserved_child = join->join_type == JoinType::LEFT ? 0 : 1;
		if (join->children.size() <= preserved_child) {
			continue;
		}
		if (facts.positions.at(join->children[preserved_child].get()).contains_table_function) {
			return true;
		}
	}
	return false;
}

static void AddGetFacts(LogicalGet &get, const string &current_catalog, CreateMVPlanFacts &facts) {
	facts.gets_by_index[get.table_index] = &get;
	auto table_ref = get.GetTable();
	if (table_ref.get()) {
		auto &table = *table_ref.get();
		string table_name = table.name.GetIdentifierName();
		if (!table_name.empty() && !SqlUtils::IsDelta(table_name)) {
			auto key = SqlUtils::FullName(table.ParentCatalog().GetName().GetIdentifierName(),
			                              table.schema.name.GetIdentifierName(), table_name);
			if (facts.source_table_info
			        .emplace(key, SourceTableInfo {table_name, table.ParentCatalog().GetName().GetIdentifierName(),
			                                       table.schema.name.GetIdentifierName()})
			        .second) {
				facts.source_name_counts[table_name]++;
			}
		}
		facts.source_occurrences.push_back({table_name, 0, get.table_index});
	}
	if (get.function.GetName().GetIdentifierName() != "ducklake_scan" || !get.function.function_info) {
		return;
	}
	auto &info = get.function.function_info->Cast<DuckLakeFunctionInfo>();
	string cat = info.table.ParentCatalog().GetName().GetIdentifierName();
	if (cat.empty()) {
		if (current_catalog.empty()) {
			throw CatalogException("Could not resolve DuckLake catalog for table '" + info.table_name + "'");
		}
		cat = current_catalog;
	}
	auto schema = info.table.schema.name.GetIdentifierName();
	facts.ducklake_table_info[SqlUtils::FullName(cat, schema, info.table_name)] = DuckLakeSourceTableInfo {
	    info.table_name.GetIdentifierName(), cat, schema, static_cast<int64_t>(info.table_id.index)};
}

static void CollectCreateMVPlanFacts(LogicalOperator *op, const string &current_catalog, CreateMVPlanFacts &facts,
                                     bool seen_agg_above, const LogicalOperator *redundant_distinct,
                                     PlanAnalysis &analysis, TableIndex internal_delim_cte = TableIndex(),
                                     LogicalOperator *parent = nullptr) {
	if (!op) {
		return;
	}
	for (auto &binding : op->GetColumnBindings()) {
		facts.max_table_index = std::max(facts.max_table_index, binding.table_index.index);
	}
	bool internal_delim_dedup = false;
	if (internal_delim_cte.IsValid() && op->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		auto &aggregate = op->Cast<LogicalAggregate>();
		auto *input = op;
		while (input->children.size() == 1 && input->type != LogicalOperatorType::LOGICAL_CTE_REF) {
			input = input->children[0].get();
		}
		internal_delim_dedup = aggregate.expressions.empty() && input->type == LogicalOperatorType::LOGICAL_CTE_REF &&
		                       input->Cast<LogicalCTERef>().cte_index == internal_delim_cte;
	}
	if (!internal_delim_dedup) {
		AnalyzePlanOperator(*op, analysis, facts.pinned_timezone);
	}
	auto *logical_join = dynamic_cast<LogicalJoin *>(op);
	if (logical_join && (logical_join->join_type == JoinType::LEFT || logical_join->join_type == JoinType::RIGHT ||
	                     logical_join->join_type == JoinType::OUTER)) {
		facts.outer_joins.push_back(logical_join);
	}
	if (redundant_distinct && op != redundant_distinct && op->type == LogicalOperatorType::LOGICAL_DISTINCT) {
		facts.has_descendant_distinct = true;
	}
	if (op->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY && !internal_delim_dedup) {
		seen_agg_above = true;
		auto &agg = op->Cast<LogicalAggregate>();
		facts.aggregates.push_back(&agg);
	} else if (op->type == LogicalOperatorType::LOGICAL_UNION) {
		if (!seen_agg_above) {
			facts.has_union_before_aggregate = true;
		}
		auto &setop = op->Cast<LogicalSetOperation>();
		facts.setops_by_index[setop.table_index] = &setop;
	} else if (op->type == LogicalOperatorType::LOGICAL_INTERSECT || op->type == LogicalOperatorType::LOGICAL_EXCEPT) {
		facts.has_unsupported_set_operation = true;
	} else if (op->type == LogicalOperatorType::LOGICAL_PIVOT) {
		facts.has_pivot = true;
	}
	if (op->type == LogicalOperatorType::LOGICAL_FILTER) {
		facts.has_cardinality_changing_filter = true;
		if (!op->children.empty()) {
			auto *filter_input = op->children[0].get();
			while (filter_input && filter_input->type == LogicalOperatorType::LOGICAL_PROJECTION &&
			       filter_input->children.size() == 1) {
				filter_input = filter_input->children[0].get();
			}
			if (filter_input && filter_input->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
				facts.has_filter_above_aggregate = true;
			}
		}
	}
	if (op->type == LogicalOperatorType::LOGICAL_PROJECTION) {
		auto &proj = op->Cast<LogicalProjection>();
		if (!facts.first_projection) {
			facts.first_projection = &proj;
		}
		facts.projections.push_back(&proj);
		facts.projections_by_index[proj.table_index] = &proj;
	} else if (op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
	           op->type == LogicalOperatorType::LOGICAL_ASOF_JOIN ||
	           op->type == LogicalOperatorType::LOGICAL_DELIM_JOIN) {
		auto &join = op->Cast<LogicalComparisonJoin>();
		if (op->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
		    op->type == LogicalOperatorType::LOGICAL_ASOF_JOIN) {
			facts.comparison_joins.push_back(&join);
			for (auto &cond : join.conditions) {
				if (!cond.IsComparison()) {
					continue;
				}
				auto *left = cond.LeftReference().get();
				auto *right = cond.RightReference().get();
				if (left->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
				    right->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
					continue;
				}
				auto &left_ref = left->Cast<BoundColumnRefExpression>();
				auto &right_ref = right->Cast<BoundColumnRefExpression>();
				auto left_parent = FindBindingParent(facts.join_parents, left_ref.Binding());
				auto right_parent = FindBindingParent(facts.join_parents, right_ref.Binding());
				facts.join_parents.at(right_parent) = left_parent;
				facts.join_refs.push_back(&left_ref);
				facts.join_refs.push_back(&right_ref);
			}
		}
		if (op->type == LogicalOperatorType::LOGICAL_DELIM_JOIN && join.join_type == JoinType::SINGLE) {
			auto add_key = [&](Expression *expr) {
				if (expr && expr->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
					facts.single_delim_key_bindings.insert(expr->Cast<BoundColumnRefExpression>().Binding());
				}
			};
			for (auto &expr : join.duplicate_eliminated_columns) {
				add_key(expr.get());
			}
			for (auto &cond : join.conditions) {
				if (cond.IsComparison()) {
					add_key(cond.LeftReference().get());
					add_key(cond.RightReference().get());
				}
			}
		}
	} else if (op->type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op->Cast<LogicalGet>();
		facts.has_cardinality_changing_filter =
		    facts.has_cardinality_changing_filter || !!get.table_filters.HasFilters();
		AddGetFacts(get, current_catalog, facts);
	} else if (op->type == LogicalOperatorType::LOGICAL_CTE_REF) {
		auto &cte_ref = op->Cast<LogicalCTERef>();
		facts.cte_refs_by_table_index[cte_ref.table_index] = &cte_ref;
	} else if (op->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE && op->children.size() >= 2) {
		auto &cte = op->Cast<LogicalMaterializedCTE>();
		facts.cte_defs_by_index[cte.table_index] = op->children[0].get();
	} else if (op->type == LogicalOperatorType::LOGICAL_WINDOW) {
		facts.windows.push_back(&op->Cast<LogicalWindow>());
	}
	auto first = facts.plan_nodes_post_order.size();
	bool contains_table_function = false;
	auto collect_child = [&](LogicalOperator *child, PlanAnalysis &child_analysis, TableIndex child_delim_cte) {
		CollectCreateMVPlanFacts(child, current_catalog, facts, seen_agg_above, redundant_distinct, child_analysis,
		                         child_delim_cte, op);
		contains_table_function |= facts.positions.at(child).contains_table_function;
	};
	if (op->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
		auto &cte = op->Cast<LogicalMaterializedCTE>();
		PlanAnalysis body_analysis;
		if (!op->children.empty()) {
			collect_child(op->children[0].get(), body_analysis, internal_delim_cte);
		}
		if (op->children.size() >= 2) {
			auto consumer_delim = StringUtil::StartsWith(cte.ctename.GetIdentifierName(), "__duckdb_delim_")
			                          ? cte.table_index
			                          : internal_delim_cte;
			collect_child(op->children[1].get(), analysis, consumer_delim);
			MergeMaterializedCteBodyAnalysis(analysis, std::move(body_analysis));
		}
		for (idx_t i = 2; i < op->children.size(); i++) {
			PlanAnalysis ignored_analysis;
			collect_child(op->children[i].get(), ignored_analysis, internal_delim_cte);
		}
	} else if (op->type == LogicalOperatorType::LOGICAL_TOP_N || op->type == LogicalOperatorType::LOGICAL_LIMIT) {
		PlanAnalysis input_analysis;
		for (auto &child : op->children) {
			collect_child(child.get(), input_analysis, internal_delim_cte);
		}
		MergeTopKInputAnalysis(analysis, input_analysis);
	} else {
		for (auto &child : op->children) {
			collect_child(child.get(), analysis, internal_delim_cte);
		}
	}
	if (op->type == LogicalOperatorType::LOGICAL_GET) {
		contains_table_function = !op->Cast<LogicalGet>().GetTable();
	}
	facts.positions.emplace(op,
	                        PlanPosition {first, facts.plan_nodes_post_order.size(), parent, contains_table_function});
	facts.plan_nodes_post_order.push_back(op);
}

template <class OP>
static OP *LookupOperator(const unordered_map<TableIndex, OP *> &operators, TableIndex index) {
	auto it = operators.find(index);
	return it == operators.end() ? nullptr : it->second;
}

template <class MATCH>
static bool AnySetInput(LogicalSetOperation &setop, ProjectionIndex column, MATCH matches) {
	for (auto &child : setop.children) {
		auto outputs = child->GetColumnBindings();
		if (column < outputs.size() && matches(outputs[column])) {
			return true;
		}
	}
	return false;
}

// The aggregate function a column reference reads from one of `aggregates`, if any.
static optional_ptr<BoundAggregateExpression>
ReferencedAggregate(ColumnBinding binding, const unordered_map<TableIndex, LogicalAggregate *> &aggregates) {
	auto *aggregate = LookupOperator(aggregates, binding.table_index);
	if (!aggregate || binding.column_index >= aggregate->expressions.size()) {
		return nullptr;
	}
	auto &aggregate_expr = *aggregate->expressions[binding.column_index];
	return aggregate_expr.GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE
	           ? &aggregate_expr.Cast<BoundAggregateExpression>()
	           : nullptr;
}

static bool IsMinMaxAggregateColumn(const BoundColumnRefExpression &column_ref,
                                    const unordered_map<TableIndex, LogicalAggregate *> &aggregates) {
	auto aggregate = ReferencedAggregate(column_ref.Binding(), aggregates);
	return aggregate && (aggregate->Function().GetName().GetIdentifierName() == "min" ||
	                     aggregate->Function().GetName().GetIdentifierName() == "max");
}

static bool ExpressionReferencesMinMaxAggregate(Expression &expr,
                                                const unordered_map<TableIndex, LogicalAggregate *> &aggregates) {
	bool found = false;
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
	    expr, [&](const BoundColumnRefExpression &ref) { found = found || IsMinMaxAggregateColumn(ref, aggregates); });
	return found;
}

template <class MATCH>
static bool ExpressionReferencesAggregate(Expression &expr, const CreateMVPlanFacts &facts,
                                          const unordered_map<TableIndex, LogicalAggregate *> &aggregates,
                                          MATCH matches, idx_t depth = 0);

static Expression *ProjectionExpression(const CreateMVPlanFacts &facts, ColumnBinding binding) {
	auto *projection = LookupOperator(facts.projections_by_index, binding.table_index);
	return projection && binding.column_index < projection->expressions.size()
	           ? projection->expressions[binding.column_index].get()
	           : nullptr;
}

template <class MATCH>
static bool BindingReferencesAggregate(ColumnBinding binding, const CreateMVPlanFacts &facts,
                                       const unordered_map<TableIndex, LogicalAggregate *> &aggregates, MATCH matches,
                                       idx_t depth) {
	if (depth > 16) {
		return false;
	}
	if (auto aggregate = ReferencedAggregate(binding, aggregates)) {
		return matches(*aggregate);
	}
	if (auto *expr = ProjectionExpression(facts, binding)) {
		return ExpressionReferencesAggregate(*expr, facts, aggregates, matches, depth + 1);
	}
	auto *setop = LookupOperator(facts.setops_by_index, binding.table_index);
	return setop && AnySetInput(*setop, binding.column_index, [&](ColumnBinding input) {
		       return BindingReferencesAggregate(input, facts, aggregates, matches, depth + 1);
	       });
}

template <class MATCH>
static bool ExpressionReferencesAggregate(Expression &expr, const CreateMVPlanFacts &facts,
                                          const unordered_map<TableIndex, LogicalAggregate *> &aggregates,
                                          MATCH matches, idx_t depth) {
	if (depth > 16) {
		return false;
	}
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		return BindingReferencesAggregate(expr.Cast<BoundColumnRefExpression>().Binding(), facts, aggregates, matches,
		                                  depth);
	}

	bool found = false;
	ExpressionIterator::EnumerateChildren(expr, [&](Expression &child) {
		found = found || ExpressionReferencesAggregate(child, facts, aggregates, matches, depth + 1);
	});
	return found;
}

static void FinalizeCreateMVPlanFacts(CreateMVPlanFacts &facts) {
	unordered_map<TableIndex, LogicalAggregate *> aggregates;
	for (auto *aggregate : facts.aggregates) {
		aggregates[aggregate->aggregate_index] = aggregate;
	}
	if (aggregates.empty()) {
		return;
	}
	if (facts.analysis.found_nested_aggregate) {
		for (auto *aggregate : facts.aggregates) {
			for (auto &key : aggregate->groups) {
				facts.has_group_key_from_aggregate |= ExpressionReferencesAggregate(
				    *key, facts, aggregates, [](BoundAggregateExpression &) { return true; });
			}
		}
	}
	auto user_sum = [](BoundAggregateExpression &aggregate) {
		return aggregate.Function().GetName().GetIdentifierName() == "sum" &&
		       !IncrementalTableNames::IsInternalColumn(aggregate.GetAlias().GetIdentifierName());
	};
	for (auto *projection : facts.projections) {
		for (auto &expr : projection->expressions) {
			Expression *unwrapped = expr.get();
			while (BoundCastExpression::IsCast(*unwrapped)) {
				unwrapped = BoundCastExpression::ChildMutable(unwrapped->Cast<BoundFunctionExpression>()).get();
			}
			if (unwrapped->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF &&
			    ExpressionReferencesAggregate(*unwrapped, facts, aggregates, user_sum)) {
				facts.has_computed_sum_aggregate_projection = true;
			}
			if (expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
			    StringUtil::StartsWith(expr->GetAlias().GetIdentifierName(), "openivm_having_")) {
				if (IsMinMaxAggregateColumn(expr->Cast<BoundColumnRefExpression>(), aggregates)) {
					facts.has_hidden_minmax_having_column = true;
				}
			} else if (expr->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF &&
			           ExpressionReferencesMinMaxAggregate(*expr, aggregates)) {
				facts.has_computed_minmax_aggregate_projection = true;
			}
		}
	}
}

static bool ResolveCTEOutput(const CreateMVPlanFacts &facts, ColumnBinding &binding) {
	auto *ref = LookupOperator(facts.cte_refs_by_table_index, binding.table_index);
	auto *definition = ref ? LookupOperator(facts.cte_defs_by_index, ref->cte_index) : nullptr;
	if (!definition) {
		return false;
	}
	auto outputs = definition->GetColumnBindings();
	if (binding.column_index >= outputs.size()) {
		return false;
	}
	binding = outputs[binding.column_index];
	return true;
}

bool ResolvesToOutputBinding(TableIndex table_index, ProjectionIndex column_index, TableIndex group_index,
                             size_t group_count, const CreateMVPlanFacts &facts, bool through_casts, int depth) {
	if (depth > 16) {
		return false;
	}
	if (table_index == group_index) {
		return column_index < static_cast<idx_t>(group_count);
	}
	auto resolves = [&](ColumnBinding binding) {
		return ResolvesToOutputBinding(binding.table_index, binding.column_index, group_index, group_count, facts,
		                               through_casts, depth + 1);
	};
	ColumnBinding binding(table_index, column_index);
	if (auto *expr = ProjectionExpression(facts, binding)) {
		if (!through_casts && expr->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
			return false;
		}
		auto *ref = GetColumnRefThroughCasts(expr);
		return ref && resolves(ref->Binding());
	}
	if (auto *setop = LookupOperator(facts.setops_by_index, table_index)) {
		return column_index < setop->column_count && AnySetInput(*setop, column_index, resolves);
	}
	return ResolveCTEOutput(facts, binding) && resolves(binding);
}

LogicalAggregate *FindViewOutputAggregate(LogicalOperator *root) {
	return SpineAggregate(ViewOutputSpine(root));
}

static string ProjectionOutputName(const LogicalProjection &projection, idx_t expr_index,
                                   const CreateMVPlanFacts &facts, const vector<string> &output_names,
                                   const BoundColumnRefExpression &bcr) {
	// Stored names belong to the view's output projection, after sanitization and
	// deduplication. A CTE body visited first can have a different output order.
	if (facts.output_projection == &projection && expr_index < output_names.size() &&
	    !output_names[expr_index].empty() && !IncrementalTableNames::IsInternalColumn(output_names[expr_index])) {
		return output_names[expr_index];
	}
	auto &expr = projection.expressions[expr_index];
	if (!expr->GetAlias().GetIdentifierName().empty()) {
		return expr->GetAlias().GetIdentifierName();
	}
	return bcr.GetName().GetIdentifierName();
}

BoundColumnRefExpression *GetColumnRefThroughCasts(Expression *expr, string *cast_type) {
	if (cast_type) {
		cast_type->clear();
	}
	vector<string> cast_specs;
	while (expr) {
		if (BoundCastExpression::IsCast(*expr)) {
			auto &cast = expr->Cast<BoundFunctionExpression>();
			if (cast_type) {
				cast_specs.push_back(
				    SqlUtils::BuildCastSpec(expr->GetReturnType().ToString(), BoundCastExpression::IsTryCast(cast)));
			}
			expr = BoundCastExpression::ChildMutable(cast).get();
			continue;
		}
		// COALESCE(x, NULL, ...) of x's own type is x (#367): generated SQL wraps a left-joined aggregate this way.
		if (expr->GetExpressionType() == ExpressionType::OPERATOR_COALESCE) {
			auto &coalesce = expr->Cast<BoundOperatorExpression>();
			auto is_null_constant = [](Expression &arg) {
				Expression *e = &arg;
				while (BoundCastExpression::IsCast(*e)) {
					auto &cast = e->Cast<BoundFunctionExpression>();
					// Only a cast with default NULL handling keeps NULL as NULL. A cast to UNION has
					// special handling and turns NULL into a tagged, non-NULL value.
					if (cast.Function().GetNullHandling() != FunctionNullHandling::DEFAULT_NULL_HANDLING) {
						return false;
					}
					e = BoundCastExpression::ChildMutable(cast).get();
				}
				return e->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
				       e->Cast<BoundConstantExpression>().GetValue().IsNull();
			};
			auto &args = coalesce.GetChildrenMutable();
			if (!args.empty() && args[0]->GetReturnType() == expr->GetReturnType() &&
			    std::all_of(args.begin() + 1, args.end(),
			                [&](unique_ptr<Expression> &arg) { return is_null_constant(*arg); })) {
				expr = args[0].get();
				continue;
			}
		}
		break;
	}
	if (!expr || expr->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
		return nullptr;
	}
	if (cast_type) {
		for (auto it = cast_specs.rbegin(); it != cast_specs.rend(); it++) {
			*cast_type = SqlUtils::ComposeCastSpecs(*it, *cast_type);
		}
	}
	return &expr->Cast<BoundColumnRefExpression>();
}

// Visible outputs, plus hidden group keys, can name a group column.
static bool IsGroupColumnName(const string &name) {
	return !IncrementalTableNames::IsInternalColumn(name) || StringUtil::StartsWith(name, "openivm_group_key_");
}

static vector<string> FindGroupColumns(const CreateMVPlanFacts &facts, TableIndex group_index, size_t group_count,
                                       const vector<string> &output_names, bool use_output_bindings) {
	vector<string> group_names;
	auto is_group = [&](ColumnBinding binding) {
		return ResolvesToOutputBinding(binding.table_index, binding.column_index, group_index, group_count, facts,
		                               false);
	};
	auto add_bindings = [&](LogicalOperator &op) {
		auto bindings = op.GetColumnBindings();
		for (idx_t i = 0; i < bindings.size() && i < output_names.size(); i++) {
			if (!output_names[i].empty() && IsGroupColumnName(output_names[i]) && is_group(bindings[i])) {
				group_names.push_back(output_names[i]);
			}
		}
	};
	auto &root = *facts.root;
	if (use_output_bindings) {
		// A CTAS exposes its row count. The SELECT child carries the stored output bindings.
		add_bindings(root.type == LogicalOperatorType::LOGICAL_CREATE_TABLE ? *root.children[0] : root);
	}
	// Search the first projection or UNION on each branch, preferring a CTE's consumer over its producer.
	vector<LogicalOperator *> pending {&root};
	while (!pending.empty() && group_names.empty()) {
		auto *op = pending.back();
		pending.pop_back();
		if (op->type == LogicalOperatorType::LOGICAL_PROJECTION) {
			auto &projection = op->Cast<LogicalProjection>();
			for (idx_t i = 0; i < projection.expressions.size(); i++) {
				auto &expr = projection.expressions[i];
				if (expr->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
					continue;
				}
				auto &ref = expr->Cast<BoundColumnRefExpression>();
				if (!is_group(ref.Binding())) {
					continue;
				}
				auto name = ProjectionOutputName(projection, i, facts, output_names, ref);
				if (IsGroupColumnName(name)) {
					group_names.push_back(std::move(name));
				}
			}
		} else if (op->type == LogicalOperatorType::LOGICAL_UNION) {
			add_bindings(*op);
		} else if (op->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE && op->children.size() >= 2) {
			pending.push_back(op->children[0].get());
			pending.push_back(op->children[1].get());
		} else {
			for (auto i = op->children.size(); i > 0; i--) {
				pending.push_back(op->children[i - 1].get());
			}
		}
	}
	return group_names;
}

vector<string> DeriveGroupColumnNames(const CreateMVPlanFacts &facts, TableIndex group_index, size_t group_count,
                                      const vector<string> &output_names) {
	return FindGroupColumns(facts, group_index, group_count, output_names, true);
}

string BuildDistinctSelectedViewSQL(AstNode &node, const vector<string> &input_columns,
                                    const vector<string> &output_columns) {
	std::function<bool(AstNode &)> replace_input = [&](AstNode &candidate) {
		if (candidate.NodeType() == "Aggregate") {
			D_ASSERT(candidate.children.size() == 1);
			auto names = candidate.children[0]->OutputColumnNames();
			// CREATE-time DISTINCT normalization appends its support count after
			// the original input columns; the parent aggregate does not consume it.
			D_ASSERT(names.size() >= input_columns.size());
			names.resize(input_columns.size());
			candidate.children[0] =
			    make_uniq<AstGetNode>("", vector<string>(), "openivm_distinct_selected", TableIndex(0), input_columns,
			                          std::move(names), vector<string>());
			return true;
		}
		for (auto &child : candidate.children) {
			if (replace_input(*child)) {
				return true;
			}
		}
		return false;
	};
	if (!replace_input(node)) {
		throw InternalException("Missing aggregate for maintained DISTINCT selection");
	}
	OPENIVM_DEBUG_PRINT("[CREATE MV] Reading DISTINCT aggregate input from maintained selection\n");
	return AstToCteList(node)->ToQuery(true, output_columns);
}

static bool GetLogicalGetColumnName(LogicalGet &get, ProjectionIndex column_index, string &column);

void PopulateDistinctAggregateInputs(ClientContext &context, Binder &binder, const CreateMVPlanFacts &facts,
                                     const vector<string> &output_names, RefreshMetadata::DistinctAuxMeta &meta) {
	auto *parent = FindViewOutputAggregate(facts.root);
	D_ASSERT(parent);
	auto &aggregate = *parent;
	// Only a DISTINCT on this unary input path can feed direct tuple transitions.
	// Producer CTE definitions can contain other DISTINCTs with different schemas.
	auto input_spine = FindOutputSpine(aggregate.children[0].get(), [](const LogicalOperator &op) {
		return op.type == LogicalOperatorType::LOGICAL_FILTER || op.type == LogicalOperatorType::LOGICAL_ORDER_BY ||
		       op.type == LogicalOperatorType::LOGICAL_LIMIT || op.type == LogicalOperatorType::LOGICAL_TOP_N;
	});
	auto *input = input_spine.bottom;
	auto distinct =
	    input && input->type == LogicalOperatorType::LOGICAL_DISTINCT ? &input->Cast<LogicalDistinct>() : nullptr;
	vector<ColumnBinding> bindings;
	// Resolve unary inputs directly against a physical scan. Other input shapes
	// reuse the maintained candidate bag, whose selection preserves joins/UNIONs.
	auto *distinct_source = distinct ? distinct->children[0].get() : nullptr;
	vector<LogicalOperator *> filters;
	while (distinct_source &&
	       (distinct_source->type == LogicalOperatorType::LOGICAL_PROJECTION ||
	        distinct_source->type == LogicalOperatorType::LOGICAL_FILTER ||
	        distinct_source->type == LogicalOperatorType::LOGICAL_ORDER_BY) &&
	       distinct_source->children.size() == 1) {
		if (distinct_source->type == LogicalOperatorType::LOGICAL_FILTER) {
			filters.push_back(distinct_source);
		}
		distinct_source = distinct_source->children[0].get();
	}
	bool candidate_input =
	    !distinct_source || distinct_source->type != LogicalOperatorType::LOGICAL_GET ||
	    std::any_of(facts.plan_nodes_post_order.begin(), facts.plan_nodes_post_order.end(), [](LogicalOperator *node) {
		    return node->type == LogicalOperatorType::LOGICAL_TOP_N || node->type == LogicalOperatorType::LOGICAL_LIMIT;
	    });
	auto default_collation = Settings::Get<DefaultCollationSetting>(context);
	if (candidate_input) {
		// Keep the candidate bag, not just today's selected rows: deletes must refill the boundary.
		LogicalGet *source = nullptr;
		for (auto &node : facts.plan_nodes_post_order) {
			if (node->type == LogicalOperatorType::LOGICAL_GET && node->Cast<LogicalGet>().GetTable()) {
				source = &node->Cast<LogicalGet>();
				break;
			}
		}
		D_ASSERT(source);
		auto table = source->GetTable();
		meta.source = SqlUtils::FullName(table->ParentCatalog().GetName(), table->schema.name, table->name);
		meta.cols.clear();
		meta.source_exprs.clear();
		meta.filter.clear();
		vector<LogicalType> source_types;
		for (auto &entry : facts.gets_by_index) {
			auto &get = *entry.second;
			if (get.GetTable().get() != table.get()) {
				continue;
			}
			for (idx_t i = 0; i < get.GetColumnIds().size(); i++) {
				string column;
				if (!GetLogicalGetColumnName(get, ProjectionIndex(i), column)) {
					throw InternalException("Could not resolve DISTINCT candidate column");
				}
				auto expression = SqlUtils::QuoteIdentifier(column);
				if (!VectorContains(meta.source_exprs, expression)) {
					meta.cols.push_back("openivm_topk_source_" + to_string(meta.cols.size()));
					meta.source_exprs.push_back(expression);
					meta.selected_source_columns.push_back(column);
					source_types.push_back(get.GetColumnType(ColumnIndex(get.GetColumnIds()[i].GetPrimaryIndex())));
				}
			}
		}
		for (idx_t i = 0, source_count = source_types.size(); i < source_count; i++) {
			auto identity = SqlUtils::ValueIdentitySQL(meta.source_exprs[i], source_types[i], default_collation);
			if (!identity.empty()) {
				meta.cols.push_back("openivm_topk_identity_" + to_string(meta.cols.size()));
				meta.source_exprs.push_back(std::move(identity));
			}
		}
		bindings = aggregate.children[0]->GetColumnBindings();
		aggregate.children[0]->ResolveOperatorTypes();
		for (idx_t i = 0; i < bindings.size(); i++) {
			auto column = "openivm_topk_input_" + to_string(i);
			meta.selected_input_columns.push_back(column);
			auto identity = SqlUtils::ValueIdentitySQL(SqlUtils::QuoteIdentifier(column),
			                                           aggregate.children[0]->types[i], default_collation);
			if (!identity.empty()) {
				meta.selected_identity_exprs.push_back(std::move(identity));
			}
		}
		unique_ptr<LogicalOperator> selected_plan;
		if (facts.cte_defs_by_index.empty()) {
			selected_plan = aggregate.children[0]->Copy(context);
		} else {
			// CTE_REFs need their enclosing definitions before extracting the input.
			auto selection_context = facts.root->Copy(context);
			InlineMaterializedCteRefs(context, binder, selection_context);
			auto copied_aggregate = FindViewOutputAggregate(selection_context.get());
			D_ASSERT(copied_aggregate && copied_aggregate->aggregate_index == aggregate.aggregate_index);
			selected_plan = std::move(copied_aggregate->children[0]);
		}
		D_ASSERT(selected_plan->GetColumnBindings().size() == meta.selected_input_columns.size());
		meta.selected_input_sql = RenderPlanSQL(context, selected_plan, meta.selected_input_columns);
		// The selection keeps stable column aliases when the source is renamed.
		meta.selected_input_sql =
		    SqlUtils::ReplaceTableReferences(meta.selected_input_sql, meta.source, "openivm_topk_candidates");
		OPENIVM_DEBUG_PRINT("[CREATE MV] Retained %zu candidate columns for DISTINCT input\n", meta.cols.size());
	} else {
		D_ASSERT(distinct);
		bindings = distinct->GetColumnBindings();
		D_ASSERT(bindings.size() == meta.cols.size());
		distinct->ResolveOperatorTypes();
		const auto &distinct_types = distinct->types;
		// Resolve the input through bound projections and filters. Parsed CTE names
		// have no catalog identity, and their expressions must also apply to delta rows.
		auto &get = distinct_source->Cast<LogicalGet>();
		auto table = get.GetTable();
		D_ASSERT(table);
		meta.source = SqlUtils::FullName(table->ParentCatalog().GetName(), table->schema.name, table->name);
		LptsExpressionRenderer::BindingResolver resolve_input;
		LptsExpressionRenderer input_renderer(
		    context, SqlDialect::DUCKDB,
		    [&](const ColumnBinding &binding, const char *where) { return resolve_input(binding, where); });
		resolve_input = [&](const ColumnBinding &binding, const char *) -> string {
			if (binding.table_index == get.table_index) {
				string column;
				if (!GetLogicalGetColumnName(get, binding.column_index, column)) {
					throw InternalException("Could not resolve DISTINCT source column");
				}
				return SqlUtils::QuoteIdentifier(column);
			}
			return input_renderer.ExpressionToAliasedString(
			    *facts.projections_by_index.at(binding.table_index)->expressions[binding.column_index]);
		};
		meta.source_exprs.clear();
		for (idx_t i = 0; i < bindings.size(); i++) {
			BoundColumnRefExpression input(LogicalType::SQLNULL, bindings[i]);
			meta.source_exprs.push_back(input_renderer.ExpressionToAliasedString(input));
		}
		auto predicates = input_renderer.ScanFiltersToSql(get);
		for (auto *filter : filters) {
			for (auto &expression : filter->expressions) {
				predicates.push_back("(" + input_renderer.ExpressionToAliasedString(*expression) + ")");
			}
		}
		meta.filter = StringUtil::Join(predicates, " AND ");
		OPENIVM_DEBUG_PRINT("[CREATE MV] Resolved DISTINCT input to bound source %s\n", meta.source.c_str());

		// Floating columns keep per-column sign counts; other identity-bearing types need representatives.
		vector<string> identities;
		bool needs_representative = false;
		for (idx_t i = 0; i < distinct_types.size(); i++) {
			auto &type = distinct_types[i];
			identities.push_back(
			    SqlUtils::ValueIdentitySQL(SqlUtils::QuoteIdentifier(meta.cols[i]), type, default_collation));
			if (type.IsFloating()) {
				meta.sign_columns.push_back(meta.cols[i]);
			} else if (!identities.back().empty()) {
				needs_representative = true;
			}
		}
		// Per-column counters cannot preserve correlations between floating signs.
		meta.representative_input = needs_representative || meta.sign_columns.size() > 1;
		if (meta.representative_input) {
			meta.sign_columns.clear();
			meta.selected_source_columns = meta.cols;
			meta.selected_input_columns = meta.cols;
			// The bound DISTINCT key can carry a collation absent from the source column. Apply it only
			// to equivalence classes and logical outputs, leaving the persisted tuple payload uncollated.
			for (auto &type : distinct_types) {
				meta.selected_group_collations.push_back(
				    type.id() == LogicalTypeId::VARCHAR ? StringType::GetCollation(type) : string());
			}
			if (std::all_of(meta.selected_group_collations.begin(), meta.selected_group_collations.end(),
			                [](const string &collation) { return collation.empty(); })) {
				meta.selected_group_collations.clear();
			}
			meta.selected_input_sql = "SELECT " + meta.RepresentativeKeys({}, true) + " FROM openivm_topk_candidates";
			for (idx_t i = 0; i < distinct_types.size(); i++) {
				if (identities[i].empty()) {
					continue;
				}
				meta.selected_identity_exprs.push_back(std::move(identities[i]));
				meta.cols.push_back(meta.InternalColumn("openivm_tuple_identity_" + to_string(i)));
				meta.source_exprs.push_back(
				    SqlUtils::ValueIdentitySQL(meta.source_exprs[i], distinct_types[i], default_collation));
			}
			OPENIVM_DEBUG_PRINT("[CREATE MV] Retaining representatives for %zu DISTINCT identity keys\n",
			                    meta.selected_identity_exprs.size());
		}
	}

	auto group_cols = DeriveGroupColumnNames(facts, aggregate.group_index, aggregate.groups.size(), output_names);
	// Declare recursive callbacks separately: MSVC cannot capture a renderer in its own initializer.
	LptsExpressionRenderer::BindingResolver resolve_group;
	LptsExpressionRenderer renderer(context, SqlDialect::DUCKDB, [&](const ColumnBinding &binding, const char *where) {
		return resolve_group(binding, where);
	});
	resolve_group = [&](const ColumnBinding &binding, const char *) -> string {
		auto match = std::find(bindings.begin(), bindings.end(), binding);
		if (match != bindings.end()) {
			auto &columns = meta.selected_input_sql.empty() ? meta.cols : meta.selected_input_columns;
			return SqlUtils::QuoteIdentifier(columns[match - bindings.begin()]);
		}
		if (binding.table_index == aggregate.group_index) {
			return renderer.ExpressionToAliasedString(*aggregate.groups[binding.column_index]);
		}
		return renderer.ExpressionToAliasedString(
		    *facts.projections_by_index.at(binding.table_index)->expressions[binding.column_index]);
	};
	if (!candidate_input) {
		// Maintained selections already include this path. Ordinary DISTINCT must
		// filter its old/new representatives, rather than filtering source support.
		vector<string> predicates;
		for (auto *node = aggregate.children[0].get(); node != distinct && node->children.size() == 1;
		     node = node->children[0].get()) {
			if (node->type == LogicalOperatorType::LOGICAL_FILTER) {
				for (auto &expression : node->expressions) {
					predicates.push_back("(" + renderer.ExpressionToAliasedString(*expression) + ")");
				}
			}
		}
		meta.post_filter = StringUtil::Join(predicates, " AND ");
		OPENIVM_DEBUG_PRINT("[CREATE MV] DISTINCT representative filter: %s\n", meta.post_filter.c_str());
	}
	for (auto &expression : aggregate.expressions) {
		auto &input = expression->Cast<BoundAggregateExpression>();
		if (input.Function().GetName().GetIdentifierName() != "sum") {
			continue;
		}
		// Boolean SUM counts true values. Use a signed numeric input before weighting;
		// the other SUM inputs use their accumulator type to make negation safe.
		auto type = input.GetChildren()[0]->GetReturnType().id() == LogicalTypeId::BOOLEAN ? LogicalType::BIGINT
		                                                                                   : input.GetReturnType();
		meta.sum_input_expr =
		    "CAST(" + renderer.ExpressionToAliasedString(*input.GetChildren()[0]) + " AS " + type.ToString() + ")";
	}

	auto output_spine = ViewOutputSpine(facts.root);
	D_ASSERT(!output_spine.projections.empty());
	for (auto &column : group_cols) {
		auto name = std::find(output_names.begin(), output_names.end(), column);
		D_ASSERT(name != output_names.end());
		meta.group_inputs.push_back(
		    {column, renderer.ExpressionToAliasedString(
		                 *output_spine.projections.front()->expressions[name - output_names.begin()])});
	}
	OPENIVM_DEBUG_PRINT("[CREATE MV] Retained %zu DISTINCT aggregate group expressions\n", meta.group_inputs.size());
}

vector<string> DeriveScalarDelimKeyColumnNames(const CreateMVPlanFacts &facts, const vector<string> &output_names) {
	vector<string> group_names;
	auto *top_projection = facts.first_projection;
	if (top_projection) {
		for (idx_t expr_idx = 0; expr_idx < top_projection->expressions.size() && expr_idx < output_names.size();
		     expr_idx++) {
			auto &expr = top_projection->expressions[expr_idx];
			if (expr && expr->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
			    facts.single_delim_key_bindings.count(expr->Cast<BoundColumnRefExpression>().Binding()) &&
			    !output_names[expr_idx].empty() && !IncrementalTableNames::IsInternalColumn(output_names[expr_idx])) {
				AddUniqueCI(group_names, output_names[expr_idx]);
			}
		}
	}
	if (group_names.empty() && !output_names.empty() && !IncrementalTableNames::IsInternalColumn(output_names[0])) {
		// Scalar correlated subqueries normally project the duplicate-eliminated outer keys
		// first. Use that shape as a fallback if binding aliases were hidden by projection
		// rewrites.
		group_names.push_back(output_names[0]);
	}
	return group_names;
}

vector<string> DeriveAggregateGroupColumnNames(const CreateMVPlanFacts &facts, const vector<string> &output_names,
                                               bool include_first_aggregate) {
	vector<string> group_names;
	for (idx_t i = include_first_aggregate ? 0 : 1; i < facts.aggregates.size(); i++) {
		auto &agg = *facts.aggregates[i];
		if (agg.groups.empty()) {
			continue;
		}
		for (auto &name : FindGroupColumns(facts, agg.group_index, agg.groups.size(), output_names, false)) {
			AddUniqueCI(group_names, name);
		}
	}
	return group_names;
}

static constexpr idx_t BASE_BINDING_DEPTH = 16;
static constexpr idx_t LINEAR_BINDING_DEPTH = 64;

static BoundColumnRefExpression *GetLocalIdentityRef(Expression &expr) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		return nullptr;
	}
	auto &ref = expr.Cast<BoundColumnRefExpression>();
	return ref.Depth() == 0 ? &ref : nullptr;
}

// Stop at a non-projection binding or at the expression that actually defines the value.
static bool ChaseProjectionBinding(ColumnBinding &binding, const CreateMVPlanFacts &facts, idx_t depth_limit,
                                   Expression *&definition,
                                   const std::function<BoundColumnRefExpression *(Expression &)> &next_ref) {
	definition = nullptr;
	for (idx_t depth = 0; depth < depth_limit; depth++) {
		if (!binding.table_index.IsValid() || !binding.column_index.IsValid()) {
			return false;
		}
		auto *proj = LookupOperator(facts.projections_by_index, binding.table_index);
		if (!proj) {
			return true;
		}
		if (binding.column_index >= proj->expressions.size()) {
			return false;
		}
		auto &expr = *proj->expressions[binding.column_index];
		auto *next = next_ref(expr);
		if (!next || next->Depth() != 0) {
			definition = &expr;
			return true;
		}
		binding = next->Binding();
	}
	return false;
}

static bool ChaseIdentityBinding(ColumnBinding &binding, const CreateMVPlanFacts &facts, idx_t depth_limit) {
	Expression *definition;
	return ChaseProjectionBinding(binding, facts, depth_limit, definition, GetLocalIdentityRef);
}

static bool ResolveBareBindingToGet(ColumnBinding binding, const CreateMVPlanFacts &facts, LogicalGet *&get,
                                    ProjectionIndex &column_index) {
	if (!ChaseIdentityBinding(binding, facts, BASE_BINDING_DEPTH)) {
		return false;
	}
	get = LookupOperator(facts.gets_by_index, binding.table_index);
	column_index = binding.column_index;
	return get != nullptr;
}

static string ResolveBindingToBaseColumn(BoundColumnRefExpression *bcr, const CreateMVPlanFacts &facts) {
	auto binding = bcr->Binding();
	Expression *definition;
	if (bcr->Depth() != 0 ||
	    !ChaseProjectionBinding(binding, facts, BASE_BINDING_DEPTH, definition, GetLocalIdentityRef)) {
		return "";
	}
	if (definition) {
		return definition->GetAlias().empty() ? definition->GetName().GetIdentifierName()
		                                      : definition->GetAlias().GetIdentifierName();
	}
	auto *get = LookupOperator(facts.gets_by_index, binding.table_index);
	string column;
	return get && GetLogicalGetColumnName(*get, binding.column_index, column) ? column : "";
}

using ProjectionLineageArm = RefreshMetadata::ProjectionKeyLineageArm;

static string OccurrenceKey(const string &table, idx_t occurrence) {
	return StringUtil::Lower(table) + "#" + to_string(occurrence);
}

static string OccurrenceKey(const OccurrenceColumnRef &ref) {
	return OccurrenceKey(ref.table, ref.occurrence);
}

static bool GetLogicalGetColumnName(LogicalGet &get, ProjectionIndex column_index, string &column) {
	if (get.GetTable().get()) {
		auto &ids = get.GetColumnIds();
		if (column_index < ids.size()) {
			auto base_idx = ids[column_index].GetPrimaryIndex();
			auto &cols = get.GetTable().get()->GetColumns();
			if (base_idx < cols.LogicalColumnCount()) {
				column = cols.GetColumn(LogicalIndex(base_idx)).Name().GetIdentifierName();
				return true;
			}
		}
	}
	if (column_index < get.names.size()) {
		column = get.names[column_index].GetIdentifierName();
		return true;
	}
	return false;
}

static bool GetLogicalGetColumnType(LogicalGet &get, ProjectionIndex column_index, LogicalType &type) {
	const auto &columns = get.GetColumnIds();
	if (column_index >= columns.size()) {
		return false;
	}
	type = get.GetColumnType(columns[column_index]);
	return true;
}

static bool IsKeyReference(const Expression &expr, const vector<ColumnBinding> &keys) {
	// Casts and computed expressions need a separate equivalence proof.
	return expr.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
	       VectorContains(keys, expr.Cast<BoundColumnRefExpression>().Binding());
}

static vector<ColumnBinding> DirectSourceKeyBindings(LogicalOperator &op, const CreateMVPlanFacts &facts,
                                                     const string &key, TableCatalogEntry *&source, idx_t depth = 0,
                                                     bool grouped_distinct = false) {
	if (depth > 64) {
		return {};
	}
	auto bindings = op.GetColumnBindings();
	vector<ColumnBinding> result;
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		auto *table = get.GetTable().get();
		if (!table || !get.children.empty() || (source && source != table)) {
			return {};
		}
		source = table;
		for (idx_t i = 0; i < bindings.size(); i++) {
			string column;
			if (GetLogicalGetColumnName(get, bindings[i].column_index, column) && StringUtil::CIEquals(column, key)) {
				result.push_back(bindings[i]);
			}
		}
		return result;
	}
	if (op.type == LogicalOperatorType::LOGICAL_CTE_REF) {
		auto &ref = op.Cast<LogicalCTERef>();
		auto def = facts.cte_defs_by_index.find(ref.cte_index);
		if (def == facts.cte_defs_by_index.end()) {
			return {};
		}
		auto keys = DirectSourceKeyBindings(*def->second, facts, key, source, depth + 1, grouped_distinct);
		auto outputs = def->second->GetColumnBindings();
		for (idx_t i = 0; i < bindings.size() && i < outputs.size(); i++) {
			if (VectorContains(keys, outputs[i])) {
				result.push_back(bindings[i]);
			}
		}
		return result;
	}
	if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE && op.children.size() == 2) {
		return DirectSourceKeyBindings(*op.children[1], facts, key, source, depth + 1, grouped_distinct);
	}
	if (op.children.empty()) {
		return {};
	}
	auto left = DirectSourceKeyBindings(*op.children[0], facts, key, source, depth + 1, grouped_distinct);
	if (left.empty()) {
		return {};
	}
	if (grouped_distinct && op.type == LogicalOperatorType::LOGICAL_UNION && op.Cast<LogicalSetOperation>().setop_all) {
		auto outputs = op.children[0]->GetColumnBindings();
		for (idx_t i = 0; i < bindings.size(); i++) {
			if (VectorContains(left, outputs[i])) {
				result.push_back(bindings[i]);
			}
		}
		for (idx_t arm = 1; arm < op.children.size() && !result.empty(); arm++) {
			TableCatalogEntry *arm_source = nullptr;
			auto keys = DirectSourceKeyBindings(*op.children[arm], facts, key, arm_source, depth + 1, true);
			auto arm_outputs = op.children[arm]->GetColumnBindings();
			result.erase(std::remove_if(result.begin(), result.end(),
			                            [&](const ColumnBinding &binding) {
				                            return !VectorContains(keys, arm_outputs[binding.column_index]);
			                            }),
			             result.end());
		}
		return result;
	}
	if (!grouped_distinct && op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN && op.children.size() == 2) {
		auto &join = op.Cast<LogicalComparisonJoin>();
		if (join.join_type != JoinType::INNER) {
			return {};
		}
		auto right = DirectSourceKeyBindings(*op.children[1], facts, key, source, depth + 1);
		bool same_key = std::any_of(join.conditions.begin(), join.conditions.end(), [&](const JoinCondition &c) {
			return c.IsComparison() &&
			       (c.GetComparisonType() == ExpressionType::COMPARE_EQUAL ||
			        c.GetComparisonType() == ExpressionType::COMPARE_NOT_DISTINCT_FROM) &&
			       IsKeyReference(*c.LeftReference(), left) && IsKeyReference(*c.RightReference(), right);
		});
		if (!same_key) {
			return {};
		}
		for (auto &binding : bindings) {
			if (VectorContains(left, binding) || VectorContains(right, binding)) {
				result.push_back(binding);
			}
		}
		return result;
	}
	if (op.children.size() != 1) {
		return {};
	}
	if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
		return left;
	}
	if (grouped_distinct && op.type == LogicalOperatorType::LOGICAL_DISTINCT) {
		auto &distinct = op.Cast<LogicalDistinct>();
		if (distinct.distinct_type == DistinctType::DISTINCT && !distinct.order_by) {
			// Plain DISTINCT groups by its whole input row, including the partition key.
			return left;
		}
	}
	if (op.type == LogicalOperatorType::LOGICAL_PROJECTION) {
		auto &projection = op.Cast<LogicalProjection>();
		for (idx_t i = 0; i < projection.expressions.size(); i++) {
			if (IsKeyReference(*projection.expressions[i], left)) {
				result.emplace_back(projection.table_index, ProjectionIndex(i));
			}
		}
	} else if (op.type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		auto &aggregate = op.Cast<LogicalAggregate>();
		if (aggregate.grouping_sets.size() > 1) {
			return {};
		}
		for (idx_t i = 0; i < aggregate.groups.size(); i++) {
			if (IsKeyReference(*aggregate.groups[i], left) &&
			    (aggregate.grouping_sets.empty() || aggregate.grouping_sets[0].count(ProjectionIndex(i)))) {
				result.emplace_back(aggregate.group_index, ProjectionIndex(i));
			}
		}
	}
	return result;
}

// The SELECT under a CTAS root, whose bindings correspond to the stored output names.
static LogicalOperator *SelectRoot(LogicalOperator *root) {
	return root->type == LogicalOperatorType::LOGICAL_CREATE_TABLE && root->children.size() == 1
	           ? root->children[0].get()
	           : root;
}

static pair<string, string> FindSourcePartition(const CreateMVPlanFacts &facts, const vector<string> &output_names,
                                                bool grouped_distinct,
                                                case_insensitive_map_t<string> *all_keys = nullptr) {
	if (!facts.root || facts.source_occurrences.empty()) {
		return {};
	}
	auto *root = SelectRoot(facts.root);
	auto outputs = root->GetColumnBindings();
	auto &scan = *facts.gets_by_index.at(facts.source_occurrences.front().table_index);
	idx_t first_output = MinValue<idx_t>(outputs.size(), output_names.size());
	pair<string, string> partition;
	for (auto &binding : scan.GetColumnBindings()) {
		string column;
		if (!GetLogicalGetColumnName(scan, binding.column_index, column)) {
			continue;
		}
		TableCatalogEntry *source = nullptr;
		auto keys = DirectSourceKeyBindings(*root, facts, column, source, 0, grouped_distinct);
		for (idx_t i = 0; i < first_output; i++) {
			if (!IncrementalTableNames::IsInternalColumn(output_names[i]) && VectorContains(keys, outputs[i])) {
				if (all_keys) {
					(*all_keys)[output_names[i]] = column;
					continue;
				}
				partition = {output_names[i], column};
				// Grouped DISTINCT prefers the first output. Ordinary groups prefer the first source column.
				if (!grouped_distinct) {
					return partition;
				}
				first_output = i;
				break;
			}
		}
	}
	return partition;
}

pair<string, string> DeriveGroupedDistinctPartition(const CreateMVPlanFacts &facts,
                                                    const vector<string> &output_names) {
	return FindSourcePartition(facts, output_names, true);
}

pair<string, string> DeriveDirectSourceGroupKey(const CreateMVPlanFacts &facts, const vector<string> &output_names) {
	if (!facts.root) {
		return {};
	}
	auto *root = SelectRoot(facts.root);
	// Inductive invariant: output partition k reads only source partition k.
	// Selection/projection preserve it; aggregation must group by k; joins must
	// equate k on both arms. Global aggregates, windows and cross-key joins fail.
	auto outputs = root->GetColumnBindings();
	for (idx_t i = 0; i < outputs.size() && i < output_names.size(); i++) {
		if (IncrementalTableNames::IsInternalColumn(output_names[i])) {
			continue;
		}
		TableCatalogEntry *source = nullptr;
		auto keys = DirectSourceKeyBindings(*root, facts, output_names[i], source);
		if (VectorContains(keys, outputs[i])) {
			// Same name at the source and the output: no source key to record.
			return {output_names[i], ""};
		}
	}
	// The key can be renamed on its way to the output (SELECT uid AS id). Try each source column and record its
	// name, so refresh reads the source column and projects it under the output name (#367).
	return FindSourcePartition(facts, output_names, false);
}

static BoundColumnRefExpression *NullableTrimLookupRef(Expression &expr, string &spec);

// allow_seed_normalization also follows NULLIF(TRIM(col), '') projections (requires cast_type).
// through_shared also follows CTE scans to their definition and the plain group keys of an aggregate, which carry
// the values they read. Window lineage uses it to trace keys through decorrelated subqueries.
static bool ResolveBindingToGetColumn(ColumnBinding binding, const CreateMVPlanFacts &facts, LogicalGet *&get,
                                      string &column, ProjectionIndex *base_column = nullptr,
                                      string *cast_type = nullptr, bool allow_seed_normalization = false,
                                      bool through_shared = false) {
	auto next_ref = [&](Expression &expr) {
		string projection_cast;
		auto *next = GetColumnRefThroughCasts(&expr, cast_type ? &projection_cast : nullptr);
		if (!next && allow_seed_normalization && cast_type) {
			next = NullableTrimLookupRef(expr, projection_cast);
		}
		if (next && cast_type && !projection_cast.empty()) {
			*cast_type = SqlUtils::ComposeCastSpecs(*cast_type, projection_cast);
		}
		return next;
	};
	Expression *definition;
	for (idx_t depth = 0;; depth++) {
		if (depth >= BASE_BINDING_DEPTH ||
		    !ChaseProjectionBinding(binding, facts, BASE_BINDING_DEPTH, definition, next_ref) || definition) {
			return false;
		}
		get = LookupOperator(facts.gets_by_index, binding.table_index);
		if (get) {
			break;
		}
		if (!through_shared) {
			return false;
		}
		if (ResolveCTEOutput(facts, binding)) {
			continue;
		}
		// Search every node: the DISTINCT that decorrelation adds is not among facts.aggregates.
		auto &nodes = facts.plan_nodes_post_order;
		auto node = std::find_if(nodes.begin(), nodes.end(), [&](LogicalOperator *candidate) {
			return candidate->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY &&
			       candidate->Cast<LogicalAggregate>().group_index == binding.table_index;
		});
		auto *aggregate = node == nodes.end() ? nullptr : &(*node)->Cast<LogicalAggregate>();
		if (!aggregate || aggregate->grouping_sets.size() > 1 || binding.column_index >= aggregate->groups.size()) {
			return false;
		}
		auto *group = next_ref(*aggregate->groups[binding.column_index]);
		if (!group || group->Depth() != 0) {
			return false;
		}
		binding = group->Binding();
	}
	if (base_column) {
		*base_column = binding.column_index;
	}
	return GetLogicalGetColumnName(*get, binding.column_index, column);
}

static bool SetOccurrenceRef(LogicalGet &get, const CreateMVPlanFacts &facts, OccurrenceColumnRef &out) {
	auto occurrence = facts.occurrence_by_index.find(get.table_index);
	if (occurrence == facts.occurrence_by_index.end()) {
		return false;
	}
	out.table = occurrence->second.table;
	out.occurrence = occurrence->second.occurrence;
	return true;
}

static bool ResolveBindingToOccurrenceRef(ColumnBinding binding, const CreateMVPlanFacts &facts,
                                          OccurrenceColumnRef &out) {
	LogicalGet *get = nullptr;
	return ResolveBindingToGetColumn(binding, facts, get, out.column) && SetOccurrenceRef(*get, facts, out);
}

static bool IsStringSentinel(const Expression &expr, bool null_sentinel) {
	if (expr.GetReturnType() != LogicalType::VARCHAR) {
		return false;
	}
	auto *value = &expr;
	if (BoundCastExpression::IsCast(*value)) {
		value = &BoundCastExpression::Child(value->Cast<BoundFunctionExpression>());
	}
	if (value->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
		return false;
	}
	auto &constant = value->Cast<BoundConstantExpression>().GetValue();
	return null_sentinel ? constant.IsNull()
	                     : (!constant.IsNull() && constant.type().id() == LogicalTypeId::VARCHAR &&
	                        StringValue::Get(constant).empty());
}

// NULLIF(TRIM(x), '') binds to CASE WHEN TRIM(x) = '' THEN NULL ELSE TRIM(x) END.
// Preserve the transform on the seed delta, not on the fact's partition key.
static BoundColumnRefExpression *NullableTrimLookupRef(Expression &expr, string &spec) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_CASE || expr.GetReturnType() != LogicalType::VARCHAR) {
		return nullptr;
	}
	auto &branch = expr.Cast<BoundCaseExpression>();
	if (branch.CaseChecks().size() != 1 ||
	    branch.ElseMutable()->GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
		return nullptr;
	}
	auto &check = branch.CaseChecks().front();
	if (check.when_expr->GetExpressionType() != ExpressionType::COMPARE_EQUAL ||
	    !IsStringSentinel(*check.then_expr, true)) {
		return nullptr;
	}
	auto &eq = check.when_expr->Cast<BoundFunctionExpression>();
	if (!BoundComparisonExpression::Left(eq).Equals(*branch.ElseMutable()) ||
	    !IsStringSentinel(BoundComparisonExpression::Right(eq), false)) {
		return nullptr;
	}
	auto &trim = branch.ElseMutable()->Cast<BoundFunctionExpression>();
	if (trim.Function().GetName().GetIdentifierName() != "trim" || trim.GetChildrenMutable().size() != 1 ||
	    trim.GetChildrenMutable()[0]->GetReturnType() != LogicalType::VARCHAR ||
	    trim.Function().GetCatalogName().GetIdentifierName() != SYSTEM_CATALOG ||
	    trim.Function().GetSchemaName().GetIdentifierName() != DEFAULT_SCHEMA) {
		return nullptr;
	}
	string casts;
	auto *ref = GetColumnRefThroughCasts(trim.GetChildrenMutable()[0].get(), &casts);
	if (ref) {
		spec = SqlUtils::ComposeCastSpecs("openivm_expr:NULLIF(TRIM({openivm_column}), '')", casts);
	}
	return ref;
}

static bool ResolveBindingToOccurrenceRefWithCast(ColumnBinding binding, const CreateMVPlanFacts &facts,
                                                  OccurrenceColumnRef &out, string &cast_type,
                                                  const LogicalType &expression_type,
                                                  bool allow_seed_normalization = false, bool through_shared = false) {
	LogicalGet *get = nullptr;
	ProjectionIndex base_column;
	if (!ResolveBindingToGetColumn(binding, facts, get, out.column, &base_column, &cast_type, allow_seed_normalization,
	                               through_shared) ||
	    !SetOccurrenceRef(*get, facts, out)) {
		return false;
	}
	LogicalType base_type;
	if (cast_type.empty() && GetLogicalGetColumnType(*get, base_column, base_type) && !(base_type == expression_type)) {
		cast_type = expression_type.ToString();
	}
	return true;
}

struct ProjectionLineageEdge {
	OccurrenceColumnRef from;
	OccurrenceColumnRef to;
};

using ProjectionGraph = unordered_map<string, vector<ProjectionLineageEdge>>;

static ProjectionGraph BuildProjectionGraph(const CreateMVPlanFacts &facts) {
	ProjectionGraph graph;
	for (auto *join : facts.comparison_joins) {
		if (join->join_type != JoinType::INNER) {
			continue;
		}
		for (auto &cond : join->conditions) {
			if (!cond.IsComparison() || cond.GetComparisonType() != ExpressionType::COMPARE_EQUAL) {
				continue;
			}
			auto *left = GetColumnRefThroughCasts(cond.LeftReference().get());
			auto *right = GetColumnRefThroughCasts(cond.RightReference().get());
			OccurrenceColumnRef lref, rref;
			if (left && right && ResolveBindingToOccurrenceRef(left->Binding(), facts, lref) &&
			    ResolveBindingToOccurrenceRef(right->Binding(), facts, rref)) {
				graph[OccurrenceKey(lref)].push_back({lref, rref});
				graph[OccurrenceKey(rref)].push_back({rref, lref});
			}
		}
	}
	return graph;
}

bool ProducesAtMostOneRow(LogicalOperator &node) {
	LogicalOperator *current = &node;
	while ((current->type == LogicalOperatorType::LOGICAL_PROJECTION ||
	        current->type == LogicalOperatorType::LOGICAL_FILTER) &&
	       !current->children.empty()) {
		current = current->children[0].get();
	}
	if (current->type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		return false;
	}
	auto &aggregate = current->Cast<LogicalAggregate>();
	return aggregate.groups.empty() && aggregate.grouping_sets.size() <= 1;
}

static bool ResolveBindingToGroupKey(const ColumnBinding &binding,
                                     const unordered_map<TableIndex, const LogicalProjection *> &projections,
                                     const LogicalAggregate &aggregate, idx_t &group_index, idx_t depth = 0) {
	if (depth > 16) {
		return false;
	}
	if (binding.table_index == aggregate.group_index) {
		if (binding.column_index >= aggregate.groups.size()) {
			return false;
		}
		group_index = binding.column_index;
		return true;
	}
	auto projection = projections.find(binding.table_index);
	if (projection == projections.end() || binding.column_index >= projection->second->expressions.size()) {
		return false;
	}
	auto &expression = projection->second->expressions[binding.column_index];
	if (expression->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		return false;
	}
	auto &column = expression->Cast<BoundColumnRefExpression>();
	return ResolveBindingToGroupKey(column.Binding(), projections, aggregate, group_index, depth + 1);
}

bool IsRedundantDistinctOverGroupKeys(LogicalOperator &node) {
	if (node.type != LogicalOperatorType::LOGICAL_DISTINCT || node.children.empty()) {
		return false;
	}
	auto &distinct = node.Cast<LogicalDistinct>();
	if (distinct.distinct_type != DistinctType::DISTINCT || distinct.order_by) {
		return false;
	}

	auto *output = node.children[0].get();
	auto spine = FindOutputSpine(
	    output, [](const LogicalOperator &op) { return op.type == LogicalOperatorType::LOGICAL_FILTER; });
	if (!spine.bottom || spine.bottom->type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		return false;
	}
	auto projections = spine.ProjectionMap();
	auto &aggregate = spine.bottom->Cast<LogicalAggregate>();
	if (aggregate.groups.empty() || aggregate.grouping_sets.size() > 1) {
		return false;
	}
	if (!aggregate.grouping_sets.empty() && aggregate.grouping_sets[0].size() != aggregate.groups.size()) {
		return false;
	}

	auto output_bindings = output->GetColumnBindings();
	if (output_bindings.size() != aggregate.groups.size()) {
		return false;
	}
	vector<bool> seen_group(aggregate.groups.size(), false);
	for (auto &binding : output_bindings) {
		idx_t group_index;
		if (!ResolveBindingToGroupKey(binding, projections, aggregate, group_index) || seen_group[group_index]) {
			return false;
		}
		seen_group[group_index] = true;
	}
	return true;
}

CreateMVPlanFacts BuildCreateMVPlanFacts(LogicalOperator *plan, const string &current_catalog, bool pinned_timezone) {
	CreateMVPlanFacts facts;
	facts.root = plan;
	facts.pinned_timezone = pinned_timezone;
	auto spine = ViewOutputSpine(plan, /*include_distinct=*/true);
	facts.output_projection = spine.projections.empty() ? nullptr : spine.projections.front();
	LogicalOperator *top = plan;
	while (top && top->children.size() == 1 &&
	       (top->type == LogicalOperatorType::LOGICAL_CREATE_TABLE ||
	        top->type == LogicalOperatorType::LOGICAL_PROJECTION || top->type == LogicalOperatorType::LOGICAL_FILTER ||
	        top->type == LogicalOperatorType::LOGICAL_ORDER_BY || top->type == LogicalOperatorType::LOGICAL_LIMIT ||
	        top->type == LogicalOperatorType::LOGICAL_TOP_N)) {
		top = top->children[0].get();
	}
	facts.has_top_level_redundant_distinct =
	    top && top->type == LogicalOperatorType::LOGICAL_DISTINCT && !top->children.empty() &&
	    (ProducesAtMostOneRow(*top->children[0]) || IsRedundantDistinctOverGroupKeys(*top));
	CollectCreateMVPlanFacts(plan, current_catalog, facts, false,
	                         facts.has_top_level_redundant_distinct ? top : nullptr, facts.analysis);
	// Number self-joins after all sources are known. A bare name containing dots can also
	// spell a qualified name, so keep the two namespaces separate.
	unordered_map<string, idx_t> bare, qualified;
	for (auto &source : facts.source_occurrences) {
		if (facts.source_name_counts[source.table] > 1) {
			auto table = facts.gets_by_index.at(source.table_index)->GetTable();
			source.table = SqlUtils::FullName(table->ParentCatalog().GetName(), table->schema.name, table->name);
			source.occurrence = qualified[source.table]++;
		} else {
			source.occurrence = bare[StringUtil::Lower(source.table)]++;
		}
		facts.occurrence_by_index[source.table_index] = source;
	}
	FinalizeCreateMVPlanFacts(facts);
	return facts;
}

static bool BuildProjectionLineageArm(const ProjectionSourceOccurrence &source, const OccurrenceColumnRef &key_ref,
                                      const ProjectionGraph &graph, ProjectionLineageArm &arm) {
	const auto source_key = OccurrenceKey(source.table, source.occurrence);
	const auto target_key = OccurrenceKey(key_ref);
	// The first incoming edge on this breadth-first search both marks an occurrence
	// visited and records the join key to follow when walking back from the output.
	unordered_map<string, const ProjectionLineageEdge *> incoming {{source_key, nullptr}};
	vector<string> queue {source_key};
	for (idx_t pos = 0; pos < queue.size() && !incoming.count(target_key); pos++) {
		auto neighbors = graph.find(queue[pos]);
		if (neighbors == graph.end()) {
			continue;
		}
		for (auto &edge : neighbors->second) {
			auto next = OccurrenceKey(edge.to);
			if (incoming.emplace(next, &edge).second) {
				queue.push_back(std::move(next));
			}
		}
	}
	auto target = incoming.find(target_key);
	if (target == incoming.end()) {
		return false;
	}
	arm.source = source.table;
	arm.occurrence = source.occurrence;
	arm.source_col = key_ref.column;
	for (auto *edge = target->second; edge; edge = incoming.at(OccurrenceKey(edge->from))) {
		arm.steps.push_back({edge->to.table, edge->to.occurrence, edge->to.column, arm.source_col});
		arm.source_col = edge->from.column;
	}
	std::reverse(arm.steps.begin(), arm.steps.end());
	return true;
}

string BuildRefreshLineageJson(const vector<string> &entries) {
	if (entries.empty()) {
		return "";
	}
	return "{\"v\":1,\"items\":[" + StringUtil::Join(entries, ",") + "]}";
}

bool BuildProjectionKeyLineage(const CreateMVPlanFacts &facts, const vector<string> &output_names,
                               RefreshMetadata::ProjectionKeyLineage &out) {
	auto *top_projection = facts.first_projection;
	if (!facts.root || !top_projection || facts.source_occurrences.size() < 3) {
		return false;
	}
	auto graph = BuildProjectionGraph(facts);
	if (graph.empty()) {
		return false;
	}

	for (idx_t expr_i = 0; expr_i < top_projection->expressions.size(); expr_i++) {
		auto &expr = top_projection->expressions[expr_i];
		auto *bcr = GetColumnRefThroughCasts(expr.get());
		if (!bcr) {
			continue;
		}
		OccurrenceColumnRef key_ref;
		if (!ResolveBindingToOccurrenceRef(bcr->Binding(), facts, key_ref)) {
			continue;
		}
		string output_col = ProjectionOutputName(*top_projection, expr_i, facts, output_names, *bcr);
		if (output_col.empty() || IncrementalTableNames::IsInternalColumn(output_col)) {
			continue;
		}

		vector<ProjectionLineageArm> arms;
		for (auto &occurrence : facts.source_occurrences) {
			ProjectionLineageArm arm;
			if (!BuildProjectionLineageArm(occurrence, key_ref, graph, arm)) {
				break;
			}
			arms.push_back(std::move(arm));
		}
		if (arms.size() != facts.source_occurrences.size()) {
			continue;
		}

		out.output_col = output_col;
		out.key_source = key_ref.table;
		out.key_occurrence = key_ref.occurrence;
		out.key_col = key_ref.column;
		out.arms = std::move(arms);
		return true;
	}
	return false;
}

bool BuildLeftJoinKeySource(const CreateMVPlanFacts &facts, RefreshMetadata::LeftJoinKeySource &out) {
	auto *join = FindProjectionKeyJoin(*facts.root);
	if (!join || join->join_type != JoinType::LEFT) {
		return false;
	}
	OccurrenceColumnRef source;
	if (auto *scan = FindScopeIdentityScan(*facts.root)) {
		// The rewrite stored a hash of this scan's columns as the scope in place of the join's key.
		scan->ResolveOperatorTypes();
		auto bindings = scan->GetColumnBindings();
		for (idx_t i = 0; i < bindings.size(); i++) {
			string cast_type;
			if (!ResolveBindingToOccurrenceRefWithCast(bindings[i], facts, source, cast_type, scan->types[i]) ||
			    !cast_type.empty() || (i > 0 && (source.table != out.table || source.occurrence != out.occurrence))) {
				return false;
			}
			out.table = source.table;
			out.occurrence = source.occurrence;
			out.identity_columns.push_back(source.column);
		}
		return true;
	}
	auto *preserved_key = GetColumnRefThroughCasts(join->conditions[0].LeftReference().get(), &out.cast_type);
	if (!preserved_key || !ResolveBindingToOccurrenceRefWithCast(preserved_key->Binding(), facts, source, out.cast_type,
	                                                             preserved_key->GetReturnType())) {
		return false;
	}
	out.table = source.table;
	out.occurrence = source.occurrence;
	out.column = source.column;
	out.cardinality_transition_check_safe = facts.outer_joins.size() == 1 && join->conditions.size() == 1 &&
	                                        join->conditions[0].GetComparisonType() == ExpressionType::COMPARE_EQUAL;
	return true;
}

// The scan and other bindings an expression reads, through the plan's projections.
static void CollectLeafBindings(Expression &expr, const CreateMVPlanFacts &facts, column_binding_set_t &leaves,
                                column_binding_set_t &active) {
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(expr, [&](const BoundColumnRefExpression &ref) {
		auto binding = ref.Binding();
		auto *projection = LookupOperator(facts.projections_by_index, binding.table_index);
		if (!projection || binding.column_index >= projection->expressions.size() || !active.insert(binding).second) {
			leaves.insert(binding);
			return;
		}
		CollectLeafBindings(*projection->expressions[binding.column_index], facts, leaves, active);
		active.erase(binding);
	});
}

static bool ReadsScan(Expression &expr, const CreateMVPlanFacts &facts, TableIndex scan, bool *only_scan = nullptr) {
	column_binding_set_t leaves;
	column_binding_set_t active;
	CollectLeafBindings(expr, facts, leaves, active);
	idx_t from_scan = 0;
	for (auto &leaf : leaves) {
		from_scan += leaf.table_index == scan;
	}
	if (only_scan) {
		*only_scan = from_scan == leaves.size();
	}
	return from_scan > 0;
}

// Records `join`'s lookup when nothing in `above` reads it but outputs computed from it alone, and its key
// compares stored outputs with its columns.
static void TryBuildLookupPatch(ClientContext &context, LogicalOperator &root, const CreateMVPlanFacts &facts,
                                const vector<string> &output_names, LogicalComparisonJoin &join,
                                const vector<LogicalOperator *> &above, RefreshMetadata::LeftJoinKeySource &out) {
	// A projection that only renames columns is NULL where the join pads the scan. One that computes a value is not.
	auto *lookup_node = join.children[1].get();
	while (lookup_node->type == LogicalOperatorType::LOGICAL_PROJECTION) {
		for (auto &expression : lookup_node->expressions) {
			if (expression->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
				return;
			}
		}
		lookup_node = lookup_node->children[0].get();
	}
	if (lookup_node->type != LogicalOperatorType::LOGICAL_GET) {
		return;
	}
	auto &scan = lookup_node->Cast<LogicalGet>();
	auto occurrence = facts.occurrence_by_index.find(scan.table_index);
	if (!scan.GetTable().get() || scan.table_filters.HasFilters() || occurrence == facts.occurrence_by_index.end()) {
		return;
	}
	auto uses = facts.source_name_counts.find(occurrence->second.table);
	if (uses == facts.source_name_counts.end() || uses->second != 1) {
		return;
	}
	auto column_name = [&](ColumnBinding binding, string &name) {
		auto &ids = scan.GetColumnIds();
		if (binding.column_index >= ids.size() || ids[binding.column_index].IsVirtualColumn() ||
		    ids[binding.column_index].GetPrimaryIndex() >= scan.names.size()) {
			return false;
		}
		name = scan.names[ids[binding.column_index].GetPrimaryIndex()].GetIdentifierName();
		return true;
	};
	for (auto *node : above) {
		vector<reference<Expression>> read;
		if (node->type == LogicalOperatorType::LOGICAL_FILTER) {
			for (auto &expression : node->expressions) {
				read.push_back(*expression);
			}
		} else if (node->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
			for (auto &condition : node->Cast<LogicalComparisonJoin>().conditions) {
				if (!condition.IsComparison()) {
					return;
				}
				read.push_back(*condition.LeftReference());
				read.push_back(*condition.RightReference());
			}
		}
		for (auto &expression : read) {
			if (ReadsScan(expression.get(), facts, scan.table_index)) {
				return;
			}
		}
	}

	RefreshMetadata::LeftJoinKeySource::LookupPatch patch;
	patch.table = occurrence->second.table;
	for (auto &condition : join.conditions) {
		if (!condition.IsComparison() || condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL) {
			return;
		}
		auto *stored = condition.LeftReference().get();
		auto *lookup = condition.RightReference().get();
		if (stored->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
		    lookup->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			return;
		}
		// The lookup's side renames a scan column, possibly through projections.
		auto scan_column = [&](Expression &side) {
			auto binding = side.Cast<BoundColumnRefExpression>().Binding();
			while (auto *projection = LookupOperator(facts.projections_by_index, binding.table_index)) {
				if (binding.column_index >= projection->expressions.size() ||
				    projection->expressions[binding.column_index]->GetExpressionClass() !=
				        ExpressionClass::BOUND_COLUMN_REF) {
					break;
				}
				binding = projection->expressions[binding.column_index]->Cast<BoundColumnRefExpression>().Binding();
			}
			return binding;
		};
		if (scan_column(*stored).table_index == scan.table_index) {
			std::swap(stored, lookup);
		}
		string lookup_key;
		auto lookup_binding = scan_column(*lookup);
		if (lookup_binding.table_index != scan.table_index || !column_name(lookup_binding, lookup_key)) {
			return;
		}
		auto view_key =
		    ResolvePlanOutputColumn(stored->Cast<BoundColumnRefExpression>().Binding(), root, facts, output_names);
		if (view_key.empty() || IncrementalTableNames::IsInternalColumn(view_key)) {
			return;
		}
		patch.view_keys.push_back(std::move(view_key));
		patch.lookup_keys.push_back(std::move(lookup_key));
	}

	bool resolved = true;
	column_binding_set_t active;
	LptsExpressionRenderer *self = nullptr;
	LptsExpressionRenderer renderer(context, SqlDialect::DUCKDB, [&](const ColumnBinding &binding, const char *) {
		string name;
		if (binding.table_index == scan.table_index) {
			resolved = resolved && column_name(binding, name);
			return string(RefreshMetadata::LeftJoinKeySource::LOOKUP_ALIAS) + "." + SqlUtils::QuoteIdentifier(name);
		}
		auto *projection = LookupOperator(facts.projections_by_index, binding.table_index);
		if (!projection || binding.column_index >= projection->expressions.size() || !active.insert(binding).second) {
			resolved = false;
			return string("NULL");
		}
		auto sql = self->ExpressionToAliasedString(*projection->expressions[binding.column_index]);
		active.erase(binding);
		return sql;
	});
	self = &renderer;
	auto bindings = root.GetColumnBindings();
	if (bindings.size() > output_names.size() || bindings.size() != root.types.size()) {
		return;
	}
	for (idx_t i = 0; i < bindings.size(); i++) {
		BoundColumnRefExpression output(root.types[i], bindings[i]);
		bool only_lookup = false;
		if (!ReadsScan(output, facts, scan.table_index, &only_lookup)) {
			continue;
		}
		string sql;
		try {
			sql = renderer.ExpressionToAliasedString(output);
		} catch (const NotImplementedException &) {
			resolved = false;
		}
		if (!only_lookup || !resolved || IncrementalTableNames::IsInternalColumn(output_names[i])) {
			return;
		}
		patch.columns.push_back(output_names[i]);
		patch.expressions.push_back(std::move(sql));
	}
	if (!patch.view_keys.empty() && !patch.columns.empty()) {
		out.patches.push_back(std::move(patch));
	}
}

void BuildLeftJoinLookupPatches(ClientContext &context, LogicalOperator &plan, const CreateMVPlanFacts &facts,
                                const vector<string> &output_names, RefreshMetadata::LeftJoinKeySource &out) {
	if (out.identity_columns.empty()) {
		return;
	}
	plan.ResolveOperatorTypes();
	vector<LogicalOperator *> above;
	for (auto *node = &plan; node; node = node->children[0].get()) {
		if (node->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
			auto &join = node->Cast<LogicalComparisonJoin>();
			if (join.join_type != JoinType::LEFT) {
				return;
			}
			TryBuildLookupPatch(context, plan, facts, output_names, join, above, out);
		} else if (node->type != LogicalOperatorType::LOGICAL_PROJECTION &&
		           node->type != LogicalOperatorType::LOGICAL_FILTER) {
			return;
		}
		above.push_back(node);
	}
}

static string NullableGetTableName(LogicalGet &get) {
	auto table = get.GetTable();
	if (table.get() && !table.get()->name.empty()) {
		return table.get()->name.GetIdentifierName();
	}
	if (get.function.GetName().GetIdentifierName() == "ducklake_scan" && get.function.function_info) {
		return get.function.function_info->Cast<DuckLakeFunctionInfo>().table_name.GetIdentifierName();
	}
	return "";
}

static string NormalizeNullableTableName(const string &table_name) {
	string last = SqlUtils::LastIdentifierPart(table_name);
	for (const string prefix : {openivm::DATA_TABLE_PREFIX, openivm::DELTA_PREFIX}) {
		if (last.size() > prefix.size() && last.rfind(prefix, 0) == 0) {
			last = last.substr(prefix.size());
		}
	}
	return StringUtil::Lower(last);
}

template <class FUNC>
static void VisitNullableInputs(const CreateMVPlanFacts &facts, FUNC visit) {
	for (auto *join : facts.outer_joins) {
		if (!join || join->children.size() < 2) {
			continue;
		}
		if (join->join_type != JoinType::LEFT) {
			visit(*join, *join->children[0]);
		}
		if (join->join_type != JoinType::RIGHT) {
			visit(*join, *join->children[1]);
		}
	}
}

bool BuildLeftJoinNullableSources(const CreateMVPlanFacts &facts, RefreshMetadata::LeftJoinNullableSources &out) {
	out.complete = true;
	std::set<string> tables;
	bool found_any = false;
	VisitNullableInputs(facts, [&](LogicalJoin &, LogicalOperator &input) {
		found_any = true;
		facts.VisitSubtree(input, [&](LogicalOperator &node) {
			if (node.type == LogicalOperatorType::LOGICAL_CTE_REF) {
				out.complete = false;
			} else if (node.type == LogicalOperatorType::LOGICAL_GET) {
				auto table = NullableGetTableName(node.Cast<LogicalGet>());
				if (table.empty()) {
					out.complete = false;
				} else {
					tables.insert(NormalizeNullableTableName(table));
				}
			}
		});
	});
	out.tables.assign(tables.begin(), tables.end());
	return found_any;
}

// Only the planner needs occurrence IDs to distinguish arms of a self-join.
struct WindowLineageOp : RefreshMetadata::WindowPartitionLineageOp {
	idx_t source_occurrence;
	idx_t lookup_occurrence = 0;

	WindowLineageOp(const string &output, const OccurrenceColumnRef &ref, const string &cast)
	    : source_occurrence(ref.occurrence) {
		output_col = output;
		source = ref.table;
		source_col = ref.column;
		source_cast = cast;
	}
};

struct WindowLookupEdge {
	idx_t join_id;
	OccurrenceColumnRef lookup_join;
	string lookup_cast;
	OccurrenceColumnRef changed_join;
	string changed_cast;
	// Match changed values to lookup values with IS NOT DISTINCT FROM.
	bool null_safe = false;
};

struct WindowEquivalenceEdge {
	idx_t join_id;
	OccurrenceColumnRef first;
	OccurrenceColumnRef second;
	bool widened;
};

static bool operator==(const OccurrenceColumnRef &a, const OccurrenceColumnRef &b) {
	return StringUtil::CIEquals(a.table, b.table) && a.occurrence == b.occurrence &&
	       StringUtil::CIEquals(a.column, b.column);
}

static bool ResolveBindingToOccurrenceRefsInternal(ColumnBinding binding, const CreateMVPlanFacts &facts,
                                                   vector<OccurrenceColumnRef> &out, int depth,
                                                   bool direct_only = false, bool through_shared = false) {
	if (depth >= 16) {
		return false;
	}
	OccurrenceColumnRef direct_ref;
	LogicalGet *get = nullptr;
	string cast_type;
	if (ResolveBindingToGetColumn(binding, facts, get, direct_ref.column, nullptr, direct_only ? &cast_type : nullptr,
	                              false, through_shared) &&
	    cast_type.empty() && SetOccurrenceRef(*get, facts, direct_ref)) {
		AddUnique(out, direct_ref);
		return true;
	}
	if (auto *setop = LookupOperator(facts.setops_by_index, binding.table_index)) {
		// A set output represents different rows in each arm. Only use source
		// deltas directly when every arm passes through the partition key.
		vector<OccurrenceColumnRef> arms;
		for (auto &child : setop->children) {
			auto bindings = child->GetColumnBindings();
			if (binding.column_index >= bindings.size() ||
			    !ResolveBindingToOccurrenceRefsInternal(bindings[binding.column_index], facts, arms, depth + 1, true,
			                                            through_shared)) {
				return false;
			}
		}
		for (auto &arm : arms) {
			AddUnique(out, arm);
		}
		return !arms.empty();
	}
	auto *projected = ProjectionExpression(facts, binding);
	if (!projected) {
		return false;
	}
	auto &expression = *projected;
	if (direct_only) {
		return expression.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF &&
		       ResolveBindingToOccurrenceRefsInternal(expression.Cast<BoundColumnRefExpression>().Binding(), facts, out,
		                                              depth + 1, true, through_shared);
	}
	bool found = false;
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(expression, [&](const BoundColumnRefExpression &ref) {
		if (ref.Binding() != binding) {
			found |=
			    ResolveBindingToOccurrenceRefsInternal(ref.Binding(), facts, out, depth + 1, false, through_shared);
		}
	});
	return found;
}

static bool ResolveBindingToOccurrenceRefs(ColumnBinding binding, const CreateMVPlanFacts &facts,
                                           vector<OccurrenceColumnRef> &out, bool through_shared = false) {
	out.clear();
	return ResolveBindingToOccurrenceRefsInternal(binding, facts, out, 0, false, through_shared);
}

static bool IsDirectWindowKey(const Expression &key, const CreateMVPlanFacts &facts, bool integral_only = false);

static bool IsLosslessIntegerJoinKey(const Expression &key, const CreateMVPlanFacts &facts) {
	// Both raw operands must fit in the exact signed/unsigned common type used at refresh.
	return key.GetReturnType().id() != LogicalTypeId::UHUGEINT && IsDirectWindowKey(key, facts, true);
}

// Edges of one comparison between the two inputs of a join. comparison_join is false for an
// equality filtered over a cross product, which behaves like an INNER comparison join.
static void CollectWindowConditionEdges(Expression &left_expr, Expression &right_expr, ExpressionType comparison,
                                        JoinType join_type, bool comparison_join, idx_t join_id,
                                        const CreateMVPlanFacts &facts,
                                        const unordered_set<string> &null_extended_sources,
                                        vector<WindowEquivalenceEdge> &equivalence_edges,
                                        vector<WindowLookupEdge> &lookup_edges, bool allow_seed_normalization) {
	const bool null_safe = comparison == ExpressionType::COMPARE_NOT_DISTINCT_FROM;
	auto add_lookup_edge = [&](OccurrenceColumnRef lookup_ref, string lookup_cast, OccurrenceColumnRef changed_ref,
	                           string changed_cast) {
		lookup_edges.push_back({join_id, std::move(lookup_ref), std::move(lookup_cast), std::move(changed_ref),
		                        std::move(changed_cast), null_safe});
	};
	bool null_safe_inner = comparison_join && join_type == JoinType::INNER && null_safe;
	bool null_safe_semi = comparison_join && join_type == JoinType::SEMI && null_safe;
	if (comparison != ExpressionType::COMPARE_EQUAL && !null_safe_inner && !null_safe_semi) {
		return;
	}
	string left_cast;
	string right_cast;
	auto *left = GetColumnRefThroughCasts(&left_expr, &left_cast);
	auto *right = GetColumnRefThroughCasts(&right_expr, &right_cast);
	if (!left || !right) {
		return;
	}
	OccurrenceColumnRef left_ref, right_ref;
	if (!ResolveBindingToOccurrenceRefWithCast(left->Binding(), facts, left_ref, left_cast, left->GetReturnType(),
	                                           false, true) ||
	    !ResolveBindingToOccurrenceRefWithCast(right->Binding(), facts, right_ref, right_cast, right->GetReturnType(),
	                                           allow_seed_normalization && join_type == JoinType::LEFT, true)) {
		return;
	}
	if (join_type == JoinType::SEMI) {
		// A changed right row can only admit or drop left rows with its key.
		add_lookup_edge(left_ref, left_cast, right_ref, right_cast);
	} else if (null_safe_inner) {
		// An outer join can add or remove a padded NULL without a source
		// delta for that key. Null-safe equalities only transfer direct keys.
		if (null_extended_sources.count(OccurrenceKey(left_ref)) ||
		    null_extended_sources.count(OccurrenceKey(right_ref))) {
			return;
		}
	} else {
		switch (join_type) {
		case JoinType::INNER:
		case JoinType::LEFT:
			add_lookup_edge(left_ref, left_cast, right_ref, right_cast);
			add_lookup_edge(right_ref, right_cast, left_ref, left_cast);
			break;
		case JoinType::RIGHT:
			add_lookup_edge(right_ref, right_cast, left_ref, left_cast);
			add_lookup_edge(left_ref, left_cast, right_ref, right_cast);
			break;
		default:
			break;
		}
	}
	if (join_type == JoinType::INNER) {
		bool widened = !left_cast.empty() || !right_cast.empty();
		if (!widened || (comparison_join && IsLosslessIntegerJoinKey(left_expr, facts) &&
		                 IsLosslessIntegerJoinKey(right_expr, facts))) {
			equivalence_edges.push_back({join_id, std::move(left_ref), std::move(right_ref), widened});
		}
	}
}

// Whether a filter directly above a MARK join keeps only rows whose marker is TRUE.
static bool MarkFilteredDirectlyAbove(const LogicalComparisonJoin &join, const CreateMVPlanFacts &facts) {
	const ColumnBinding mark(join.mark_index, ProjectionIndex(0));
	std::function<bool(const Expression &)> requires_mark = [&](const Expression &expr) {
		if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND &&
		    expr.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION) {
			auto &children = expr.Cast<BoundConjunctionExpression>().GetChildren();
			return std::any_of(children.begin(), children.end(),
			                   [&](const unique_ptr<Expression> &child) { return requires_mark(*child); });
		}
		if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
		    expr.Cast<BoundColumnRefExpression>().Depth() != 0) {
			return false;
		}
		auto binding = expr.Cast<BoundColumnRefExpression>().Binding();
		return ChaseIdentityBinding(binding, facts, LINEAR_BINDING_DEPTH) && binding == mark;
	};
	// Projections can carry the marker to the filter; no other operator may see it first.
	const LogicalOperator *current = &join;
	auto *parent = facts.positions.at(current).parent;
	// A materialized CTE passes the rows of its body, its last child, through unchanged.
	while (parent && (parent->type == LogicalOperatorType::LOGICAL_PROJECTION ||
	                  (parent->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE &&
	                   parent->children.back().get() == current))) {
		current = parent;
		parent = facts.positions.at(current).parent;
	}
	return parent && parent->type == LogicalOperatorType::LOGICAL_FILTER &&
	       std::any_of(parent->expressions.begin(), parent->expressions.end(),
	                   [&](const unique_ptr<Expression> &expr) { return requires_mark(*expr); });
}

static void CollectWindowJoinEdges(LogicalComparisonJoin &join, const CreateMVPlanFacts &facts,
                                   const unordered_set<string> &null_extended_sources,
                                   vector<WindowEquivalenceEdge> &equivalence_edges,
                                   vector<WindowLookupEdge> &lookup_edges, bool allow_seed_normalization) {
	if (join.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
	    join.type != LogicalOperatorType::LOGICAL_ASOF_JOIN) {
		return;
	}
	auto join_id = facts.positions.at(&join).index;
	auto join_type = join.join_type;
	if (join_type == JoinType::MARK && MarkFilteredDirectlyAbove(join, facts)) {
		// WHERE <mark> keeps a left row only when it matches, as a SEMI join does. A NULL
		// marker is filtered out just like FALSE, so a NULL right key changes no output row.
		join_type = JoinType::SEMI;
	}
	for (auto &condition : join.conditions) {
		if (!condition.IsComparison()) {
			continue;
		}
		CollectWindowConditionEdges(*condition.LeftReference(), *condition.RightReference(),
		                            condition.GetComparisonType(), join_type,
		                            join.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN, join_id, facts,
		                            null_extended_sources, equivalence_edges, lookup_edges, allow_seed_normalization);
	}
}

// Equalities filtered directly over a cross product (`FROM a, b WHERE a.k = b.k`) relate the
// product's inputs exactly like the conditions of an INNER comparison join.
static void CollectCrossProductFilterEdges(const CreateMVPlanFacts &facts,
                                           const unordered_set<string> &null_extended_sources,
                                           vector<WindowEquivalenceEdge> &equivalence_edges,
                                           vector<WindowLookupEdge> &lookup_edges) {
	std::function<void(Expression &, idx_t)> add_conjunct = [&](Expression &expr, idx_t filter_id) {
		if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND &&
		    expr.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION) {
			for (auto &child : expr.Cast<BoundConjunctionExpression>().GetChildrenMutable()) {
				add_conjunct(*child, filter_id);
			}
			return;
		}
		if (!BoundComparisonExpression::IsComparison(expr)) {
			return;
		}
		auto &comparison = expr.Cast<BoundFunctionExpression>();
		CollectWindowConditionEdges(*BoundComparisonExpression::LeftMutable(comparison),
		                            *BoundComparisonExpression::RightMutable(comparison), expr.GetExpressionType(),
		                            JoinType::INNER, false, filter_id, facts, null_extended_sources, equivalence_edges,
		                            lookup_edges, false);
	};
	for (const auto &node : facts.plan_nodes_post_order) {
		auto &op = *node;
		if (op.type != LogicalOperatorType::LOGICAL_FILTER || op.children.size() != 1 ||
		    op.children[0]->type != LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
			continue;
		}
		auto filter_id = facts.positions.at(&op).index;
		for (auto &expr : op.expressions) {
			add_conjunct(*expr, filter_id);
		}
	}
}

static const Expression &WindowKeyExpression(const Expression &expr, const CreateMVPlanFacts &facts) {
	auto *current = &expr;
	for (idx_t depth = 0; depth < 16 && current->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF; depth++) {
		auto binding = current->Cast<BoundColumnRefExpression>().Binding();
		auto *projection = ProjectionExpression(facts, binding);
		if (!projection) {
			break;
		}
		current = projection;
	}
	return *current;
}

// The value an output column carries, also through the group keys of an aggregate above the window: a row
// grouped by the partition key reads exactly the rows of that partition.
static const Expression &OutputKeyExpression(const Expression &expr, const CreateMVPlanFacts &facts) {
	auto *current = &WindowKeyExpression(expr, facts);
	for (idx_t depth = 0; depth < 16 && current->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF; depth++) {
		auto &ref = current->Cast<BoundColumnRefExpression>();
		auto binding = ref.Binding();
		auto aggregate =
		    std::find_if(facts.aggregates.begin(), facts.aggregates.end(), [&](const LogicalAggregate *candidate) {
			    return candidate->group_index == binding.table_index;
		    });
		if (ref.Depth() != 0 || aggregate == facts.aggregates.end() ||
		    binding.column_index >= (*aggregate)->groups.size() || (*aggregate)->grouping_sets.size() > 1) {
			break;
		}
		current = &WindowKeyExpression(*(*aggregate)->groups[binding.column_index], facts);
	}
	return *current;
}

// A cast to VARCHAR that keeps distinct values distinct and equal values equal, so its result identifies exactly
// the partitions of its input. Floating zeros and time zone renderings are excluded.
static bool IsInjectiveTextCast(const LogicalType &from, const LogicalType &to) {
	if (to.id() != LogicalTypeId::VARCHAR || !StringType::GetCollation(to).empty() || from.HasAlias()) {
		return false;
	}
	return from.IsIntegral() || from.id() == LogicalTypeId::BOOLEAN || from.id() == LogicalTypeId::DECIMAL ||
	       from.id() == LogicalTypeId::DATE || from.id() == LogicalTypeId::UUID;
}

// The window key under an injective cast of a stored output, or nullptr.
static const Expression *InjectiveKeyCastChild(const Expression &key, const CreateMVPlanFacts &facts) {
	if (!BoundCastExpression::IsCast(key)) {
		return nullptr;
	}
	const auto &cast = key.Cast<BoundFunctionExpression>();
	const auto &child = BoundCastExpression::Child(cast);
	const auto &from = child.GetReturnType();
	const auto &to = key.GetReturnType();
	// An integer CAST either keeps the value or fails. TRY_CAST also needs to fit every input to avoid
	// merging out-of-range keys with NULL.
	bool exact_integer = from.IsIntegral() && to.IsIntegral() && !from.HasAlias() && !to.HasAlias() &&
	                     (!BoundCastExpression::IsTryCast(cast) || BoundCastExpression::CastIsInvertible(from, to));
	return IsInjectiveTextCast(from, to) || exact_integer ? &WindowKeyExpression(child, facts) : nullptr;
}

static bool IsDirectWindowKey(const Expression &key, const CreateMVPlanFacts &facts, bool integral_only) {
	const auto &expression = WindowKeyExpression(key, facts);
	const auto &type = expression.GetReturnType();
	if (integral_only && (!type.IsIntegral() || type.HasAlias())) {
		return false;
	}
	if (expression.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
		if (!integral_only) {
			return true;
		}
		auto binding = expression.Cast<BoundColumnRefExpression>().Binding();
		auto *source = LookupOperator(facts.gets_by_index, binding.table_index);
		LogicalType source_type;
		return source && GetLogicalGetColumnType(*source, binding.column_index, source_type) && source_type == type;
	}
	if (!BoundCastExpression::IsCast(expression)) {
		return false;
	}
	const auto &child = BoundCastExpression::Child(expression.Cast<BoundFunctionExpression>());
	const auto &from = child.GetReturnType();
	const auto &to = expression.GetReturnType();
	if (!integral_only && IsInjectiveTextCast(from, to)) {
		return IsDirectWindowKey(child, facts, false);
	}
	return from.IsIntegral() && to.IsIntegral() && !from.HasAlias() && !to.HasAlias() &&
	       BoundCastExpression::CastIsInvertible(from, to) && IsDirectWindowKey(child, facts, integral_only);
}

static const OccurrenceColumnRef *OtherWindowKey(const WindowEquivalenceEdge &edge, const OccurrenceColumnRef &key) {
	if (edge.first == key) {
		return &edge.second;
	}
	return edge.second == key ? &edge.first : nullptr;
}

static bool IsEarlyWindowEvidence(const unordered_map<string, idx_t> &first_windows, const OccurrenceColumnRef &ref,
                                  idx_t node_id) {
	auto first = first_windows.find(OccurrenceKey(ref));
	return first == first_windows.end() || node_id <= first->second;
}

struct WindowKeyEquality {
	const CreateMVPlanFacts &facts;
	const vector<WindowEquivalenceEdge> &edges;
	const unordered_set<string> &nullable_sources;

	bool operator()(const Expression &left, const Expression &right, const PlanPosition &input) const {
		if (Expression::Equals(left, right)) {
			return true;
		}
		if (edges.empty() || left.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
		    right.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
			return false;
		}
		OccurrenceColumnRef first, last;
		string left_cast, right_cast;
		if (!ResolveBindingToOccurrenceRefWithCast(left.Cast<BoundColumnRefExpression>().Binding(), facts, first,
		                                           left_cast, left.GetReturnType(), false, true) ||
		    !ResolveBindingToOccurrenceRefWithCast(right.Cast<BoundColumnRefExpression>().Binding(), facts, last,
		                                           right_cast, right.GetReturnType(), false, true) ||
		    !left_cast.empty() || !right_cast.empty() || nullable_sources.count(OccurrenceKey(first))) {
			return false;
		}
		// Use only key equalities established in this window's input.
		vector<OccurrenceColumnRef> equivalents {std::move(first)};
		for (idx_t i = 0; i < equivalents.size(); i++) {
			for (const auto &edge : edges) {
				if (!input.Contains(edge.join_id)) {
					continue;
				}
				auto *other = OtherWindowKey(edge, equivalents[i]);
				if (!other || nullable_sources.count(OccurrenceKey(*other))) {
					continue;
				}
				if (*other == last) {
					return true;
				}
				AddUnique(equivalents, *other);
			}
		}
		return false;
	}
};

static bool IsCommonWindowKey(const CreateMVPlanFacts &facts, const Expression &key,
                              const WindowKeyEquality &equal_keys) {
	for (const auto *window : facts.windows) {
		auto &input = facts.positions.at(window);
		for (const auto &expression : window->expressions) {
			if (expression->GetExpressionClass() != ExpressionClass::BOUND_WINDOW) {
				continue;
			}
			const auto &partitions = expression->Cast<BoundWindowExpression>().Partitions();
			if (std::none_of(partitions.begin(), partitions.end(), [&](const unique_ptr<Expression> &partition) {
				    return equal_keys(WindowKeyExpression(*partition, facts), key, input);
			    })) {
				return false;
			}
		}
	}
	return true;
}

static bool HasPlainCoalescePartition(const Expression &key, const CreateMVPlanFacts &facts,
                                      const vector<OccurrenceColumnRef> &refs, const string &source_name) {
	if (key.GetExpressionType() != ExpressionType::OPERATOR_COALESCE) {
		return false;
	}
	auto &children = key.Cast<BoundOperatorExpression>().GetChildren();
	return refs.size() == children.size() &&
	       std::all_of(refs.begin(), refs.end(),
	                   [&](const OccurrenceColumnRef &ref) { return StringUtil::CIEquals(ref.column, source_name); }) &&
	       std::all_of(children.begin(), children.end(), [&](const unique_ptr<Expression> &child) {
		       return WindowKeyExpression(*child, facts).GetExpressionType() == ExpressionType::BOUND_COLUMN_REF;
	       });
}

static void CollectWindowPartitionRefs(LogicalWindow &window, const CreateMVPlanFacts &facts,
                                       const vector<string> &partition_columns, vector<WindowLineageOp> &direct_ops,
                                       unordered_map<string, const Expression *> &window_keys,
                                       unordered_set<string> &coalesce_candidates, const WindowKeyEquality &equal_keys,
                                       const unordered_map<string, idx_t> &first_windows) {
	auto &input = facts.positions.at(&window);
	for (auto &expression : window.expressions) {
		if (expression->GetExpressionClass() != ExpressionClass::BOUND_WINDOW) {
			continue;
		}
		auto &window_expression = expression->Cast<BoundWindowExpression>();
		for (auto &partition : window_expression.Partitions()) {
			string partition_cast;
			auto *column_ref = GetColumnRefThroughCasts(partition.get(), &partition_cast);
			if (!column_ref) {
				continue;
			}
			const auto &key = WindowKeyExpression(*partition, facts);
			vector<OccurrenceColumnRef> refs;
			if (BoundCastExpression::IsCast(key) && IsDirectWindowKey(key, facts)) {
				OccurrenceColumnRef direct;
				auto source_cast = partition_cast;
				if (ResolveBindingToOccurrenceRefWithCast(column_ref->Binding(), facts, direct, source_cast,
				                                          column_ref->GetReturnType(), false, true)) {
					partition_cast = std::move(source_cast);
					refs.push_back(std::move(direct));
				}
			}
			if (refs.empty() && !ResolveBindingToOccurrenceRefs(column_ref->Binding(), facts, refs, true)) {
				continue;
			}
			for (auto &ref : refs) {
				for (auto &stored : partition_columns) {
					auto spec = RefreshMetadata::ParseWindowColumn(stored);
					auto &output_col = spec.first;
					auto &source_col = spec.second;
					if (!StringUtil::CIEquals(source_col, ref.column)) {
						continue;
					}
					auto output = StringUtil::Lower(output_col);
					auto entry = window_keys.find(output);
					if (entry != window_keys.end() && entry->second && !equal_keys(*entry->second, key, input)) {
						// A text form of the key still identifies the same partitions.
						auto *window_key = InjectiveKeyCastChild(*entry->second, facts);
						if (!window_key || !equal_keys(*window_key, key, input)) {
							entry->second = nullptr;
						}
					}
					if (!IsEarlyWindowEvidence(first_windows, ref, input.index)) {
						continue;
					}
					if (HasPlainCoalescePartition(key, facts, refs, source_col)) {
						coalesce_candidates.insert(std::move(output));
					}
					direct_ops.emplace_back(output_col, ref, partition_cast);
				}
			}
		}
	}
}

static bool operator==(const WindowLineageOp &a, const WindowLineageOp &b) {
	return a.kind == b.kind && StringUtil::CIEquals(a.output_col, b.output_col) &&
	       StringUtil::CIEquals(a.source, b.source) && a.source_occurrence == b.source_occurrence &&
	       StringUtil::CIEquals(a.source_col, b.source_col) && StringUtil::CIEquals(a.source_cast, b.source_cast) &&
	       StringUtil::CIEquals(a.lookup, b.lookup) && a.lookup_occurrence == b.lookup_occurrence &&
	       StringUtil::CIEquals(a.lookup_col, b.lookup_col) && StringUtil::CIEquals(a.lookup_cast, b.lookup_cast) &&
	       StringUtil::CIEquals(a.lookup_out, b.lookup_out) &&
	       StringUtil::CIEquals(a.lookup_out_cast, b.lookup_out_cast) && a.null_safe == b.null_safe;
}

static bool HasEquivalentPartitionRef(const vector<WindowLineageOp> &ops, const OccurrenceColumnRef &ref,
                                      const string &output_col) {
	for (auto &op : ops) {
		if (op.kind == WindowLineageKind::DIRECT && StringUtil::CIEquals(op.output_col, output_col) &&
		    StringUtil::CIEquals(op.source, ref.table) && op.source_occurrence == ref.occurrence &&
		    StringUtil::CIEquals(op.source_col, ref.column)) {
			return true;
		}
	}
	return false;
}

static bool RejectsNullPadding(const Expression &filter, const vector<ColumnBinding> &bindings) {
	auto type = filter.GetExpressionType();
	if (type == ExpressionType::CONJUNCTION_AND || type == ExpressionType::CONJUNCTION_OR) {
		const auto &children = filter.Cast<BoundConjunctionExpression>().GetChildren();
		auto rejects = [&](const unique_ptr<Expression> &child) {
			return RejectsNullPadding(*child, bindings);
		};
		return type == ExpressionType::CONJUNCTION_AND ? std::any_of(children.begin(), children.end(), rejects)
		                                               : std::all_of(children.begin(), children.end(), rejects);
	}

	// An operand proved non-NULL by the filter cannot come from padding if
	// it would become NULL when this join side's columns are all NULL.
	bool rejects_padding = false;
	ExpressionIterator::EnumerateChildren(filter, [&](const Expression &operand) {
		if (!rejects_padding && FilterRejectsNull(filter, operand)) {
			rejects_padding = ExpressionBecomesNull(operand, [&](const BoundColumnRefExpression &column) {
				return column.Depth() == 0 && VectorContains(bindings, column.Binding());
			});
		}
	});
	return rejects_padding;
}

static unordered_set<string> NullExtendedWindowSources(const CreateMVPlanFacts &facts) {
	unordered_set<string> sources;
	VisitNullableInputs(facts, [&](LogicalJoin &join, LogicalOperator &input) {
		// Only a filter directly above this join excludes padding before
		// any window or other operator can observe it.
		auto *parent = facts.positions.at(&join).parent;
		if (parent && parent->type == LogicalOperatorType::LOGICAL_FILTER) {
			auto bindings = input.GetColumnBindings();
			const auto &predicates = parent->expressions;
			if (std::any_of(predicates.begin(), predicates.end(), [&](const unique_ptr<Expression> &predicate) {
				    return RejectsNullPadding(*predicate, bindings);
			    })) {
				return;
			}
		}
		facts.VisitSources(input, [&](const ProjectionSourceOccurrence &source) {
			sources.insert(OccurrenceKey(source.table, source.occurrence));
		});
	});
	return sources;
}

vector<string> DuckLakeWindowScope(const vector<string> &partition_cols, const vector<string> &column_names,
                                   string *proof_spec) {
	if (partition_cols.empty()) {
		return {};
	}
	auto prepared = PrepareOutputNames(nullptr, column_names);
	// Preserve the existing single-key change-feed path when a quoted
	// identifier adds a second common key. Filtering by the previously
	// usable key covers every affected partition without filtering by a tuple.
	const string *selected = nullptr;
	string physical_spec;
	for (const auto &spec : partition_cols) {
		auto parsed = RefreshMetadata::ParseWindowColumn(spec);
		bool exact_physical = VectorContains(column_names, parsed.first);
		if (partition_cols.size() > 1 &&
		    (!exact_physical || parsed.first.find('=') != string::npos || parsed.second.find('=') != string::npos ||
		     RefreshMetadata::IsTaggedWindowColumn(spec))) {
			continue;
		}
		// Match the prepared alias first. An unrelated raw alias can have the same spelling.
		auto match = std::find_if(prepared.begin(), prepared.end(),
		                          [&](const string &name) { return StringUtil::CIEquals(name, parsed.first); });
		if (match == prepared.end() && !exact_physical) {
			continue;
		}
		if (selected) {
			return {};
		}
		selected = &spec;
		const auto &physical = match == prepared.end() ? parsed.first : column_names[match - prepared.begin()];
		physical_spec =
		    physical == parsed.first ? spec : RefreshMetadata::SerializeWindowColumn(physical, parsed.second);
	}
	if (!selected) {
		return {};
	}
	if (proof_spec) {
		*proof_spec = *selected;
	}
	return {std::move(physical_spec)};
}

static const BoundWindowExpression *GetSingleRowNumber(const LogicalWindow &window) {
	if (window.expressions.size() != 1 ||
	    window.expressions.front()->GetExpressionClass() != ExpressionClass::BOUND_WINDOW ||
	    window.expressions.front()->GetExpressionType() != ExpressionType::WINDOW_ROW_NUMBER) {
		return nullptr;
	}
	return &window.expressions.front()->Cast<BoundWindowExpression>();
}

bool WindowPlanRequiresResultDiff(const CreateMVPlanFacts &facts, vector<string> &partition_columns,
                                  const vector<string> &output_names,
                                  const RefreshMetadata::WindowPartitionLineage &lineage) {
	if (!facts.setops_by_index.empty() &&
	    std::none_of(partition_columns.begin(), partition_columns.end(), [&](const string &partition) {
		    return lineage.IsProven(RefreshMetadata::ParseWindowColumn(partition).first);
	    })) {
		return true;
	}
	vector<const LogicalDistinct *> distinct_ops;
	for (const auto &node : facts.plan_nodes_post_order) {
		auto type = node->type;
		if (type == LogicalOperatorType::LOGICAL_LIMIT || type == LogicalOperatorType::LOGICAL_TOP_N) {
			return true;
		}
		if (type == LogicalOperatorType::LOGICAL_DISTINCT) {
			auto &distinct = node->Cast<LogicalDistinct>();
			if (distinct.distinct_type == DistinctType::DISTINCT_ON) {
				distinct_ops.push_back(&distinct);
			}
		}
	}
	if (distinct_ops.empty()) {
		// DuckLake can scope a composite latest-row partition by one proven
		// component. Every partition it retains is still complete.
		if (!facts.ducklake_table_info.empty() && facts.source_occurrences.size() == 1 &&
		    partition_columns.size() > 1 && facts.windows.size() == 1 && GetSingleRowNumber(*facts.windows.front()) &&
		    std::all_of(partition_columns.begin(), partition_columns.end(), [&](const string &column) {
			    auto key = RefreshMetadata::ParseWindowColumn(column);
			    return !RefreshMetadata::IsTaggedWindowColumn(column) && key.first == key.second &&
			           lineage.IsProven(key.first);
		    })) {
			partition_columns.resize(1);
		}
		return false;
	}

	if (!facts.output_projection) {
		return true;
	}
	const auto &projection = *facts.output_projection;
	vector<string> scoped_columns;
	for (const auto &partition : partition_columns) {
		auto output = RefreshMetadata::ParseWindowColumn(partition).first;
		if (!lineage.IsProven(output)) {
			continue;
		}
		auto position = std::find_if(output_names.begin(), output_names.end(),
		                             [&](const string &name) { return StringUtil::CIEquals(output, name); });
		auto index = static_cast<idx_t>(position - output_names.begin());
		if (position == output_names.end() || index >= projection.expressions.size()) {
			continue;
		}
		const auto &key = WindowKeyExpression(*projection.expressions[index], facts);
		// A key common to every window and DISTINCT ON keeps both row
		// contributions and winner replacements within the refresh scope.
		if (std::all_of(distinct_ops.begin(), distinct_ops.end(), [&](const LogicalDistinct *distinct) {
			    return std::any_of(distinct->distinct_targets.begin(), distinct->distinct_targets.end(),
			                       [&](const unique_ptr<Expression> &target) {
				                       return Expression::Equals(WindowKeyExpression(*target, facts), key);
			                       });
		    })) {
			scoped_columns.push_back(partition);
		}
	}
	if (scoped_columns.empty()) {
		return true;
	}
	if (scoped_columns.size() != partition_columns.size()) {
		OPENIVM_DEBUG_PRINT("[WINDOW] Narrowing DISTINCT ON refresh to %zu shared keys\n", scoped_columns.size());
		partition_columns = std::move(scoped_columns);
	}
	return false;
}

static bool IsRawWindowKey(const Expression &expr, const CreateMVPlanFacts &facts, const WindowLineageOp &key) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		return false;
	}
	auto &ref = expr.Cast<BoundColumnRefExpression>();
	LogicalGet *get = nullptr;
	ProjectionIndex column_index;
	if (ref.Depth() != 0 || !ResolveBareBindingToGet(ref.Binding(), facts, get, column_index)) {
		return false;
	}
	string column;
	auto occ = facts.occurrence_by_index.find(get->table_index);
	return occ != facts.occurrence_by_index.end() && occ->second.table == key.source &&
	       occ->second.occurrence == key.source_occurrence && GetLogicalGetColumnName(*get, column_index, column) &&
	       StringUtil::CIEquals(column, key.source_col);
}

static bool RawWindowKeyIsProjected(const CreateMVPlanFacts &facts, const vector<string> &output_names,
                                    const WindowLineageOp &key) {
	if (!facts.first_projection || !key.source_cast.empty()) {
		return false;
	}
	auto &exprs = facts.first_projection->expressions;
	for (idx_t i = 0; i < exprs.size() && i < output_names.size(); ++i) {
		if (StringUtil::CIEquals(output_names[i], key.output_col) && IsRawWindowKey(*exprs[i], facts, key)) {
			return true;
		}
	}
	return false;
}

static bool HasSinglePartitionRowNumber(const BoundWindowExpression &row_number) {
	return row_number.Partitions().size() == 1 && row_number.GetChildren().empty() && row_number.ArgOrders().empty() &&
	       !row_number.Filter();
}

static bool IsOrderedPartitionRowNumber(const BoundWindowExpression &row_number) {
	return HasSinglePartitionRowNumber(row_number) && !row_number.OrderBy().empty() && !row_number.IgnoreNulls() &&
	       !row_number.Distinct();
}

static bool IsNormalizedSeedLookup(const CreateMVPlanFacts &facts, const vector<string> &output_names,
                                   const vector<WindowLineageOp> &direct_ops) {
	if (facts.comparison_joins.size() != 1 || facts.comparison_joins.front()->conditions.size() != 1 ||
	    facts.windows.size() != 1 || !GetSingleRowNumber(*facts.windows.front()) ||
	    facts.source_occurrences.size() != 2 ||
	    facts.source_occurrences[0].table == facts.source_occurrences[1].table ||
	    !facts.analysis.incremental_compatible || direct_ops.size() != 1 ||
	    !RawWindowKeyIsProjected(facts, output_names, direct_ops.front())) {
		return false;
	}
	// Only the preserved side may supply the partition: an unmatched LEFT JOIN
	// row can appear or disappear without bearing the changed right-side key.
	auto &join = *facts.comparison_joins.front();
	if (join.join_type != JoinType::LEFT || join.children.size() != 2) {
		return false;
	}
	auto *left = join.children[0].get();
	while (
	    (left->type == LogicalOperatorType::LOGICAL_PROJECTION || left->type == LogicalOperatorType::LOGICAL_FILTER) &&
	    left->children.size() == 1) {
		left = left->children[0].get();
	}
	auto &window = *facts.windows.front();
	auto &partitions = GetSingleRowNumber(window)->Partitions();
	if (left != &window || partitions.size() != 1 || !IsRawWindowKey(*partitions.front(), facts, direct_ops.front())) {
		return false;
	}
	for (const auto &node : facts.plan_nodes_post_order) {
		switch (node->type) {
		case LogicalOperatorType::LOGICAL_CREATE_TABLE:
		case LogicalOperatorType::LOGICAL_PROJECTION:
		case LogicalOperatorType::LOGICAL_FILTER:
		case LogicalOperatorType::LOGICAL_WINDOW:
		case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
		case LogicalOperatorType::LOGICAL_DISTINCT:
		case LogicalOperatorType::LOGICAL_GET:
			break;
		default:
			return false;
		}
	}
	return true;
}

static bool IsWindowOrderTrimType(const LogicalType &type) {
	auto id = type.id();
	return (type.IsIntegral() && id != LogicalTypeId::HUGEINT && id != LogicalTypeId::UHUGEINT) ||
	       (LogicalType::TypeIsTimestamp(type) && id != LogicalTypeId::TIMESTAMP_NS) || id == LogicalTypeId::DECIMAL ||
	       id == LogicalTypeId::DATE;
}

static bool IsConstantOne(const Expression &expr) {
	auto *current = &expr;
	while (BoundCastExpression::IsCast(*current)) {
		current = &BoundCastExpression::Child(current->Cast<BoundFunctionExpression>());
	}
	if (current->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
		return false;
	}
	auto &value = current->Cast<BoundConstantExpression>().GetValue();
	return value.type().IsSigned() && value.type().id() != LogicalTypeId::HUGEINT && !value.IsNull() &&
	       value.GetValue<int64_t>() == 1;
}

static bool IsWindowOutputRef(const Expression &expr, const CreateMVPlanFacts &facts, const LogicalWindow &window) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		return false;
	}
	auto &ref = expr.Cast<BoundColumnRefExpression>();
	auto binding = ref.Binding();
	return ref.Depth() == 0 && ChaseIdentityBinding(binding, facts, BASE_BINDING_DEPTH) &&
	       binding == ColumnBinding(window.window_index, ProjectionIndex(0));
}

static bool IsRankEqualsOne(const Expression &expr, const CreateMVPlanFacts &facts, const LogicalWindow &window) {
	if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
		auto &children = expr.Cast<BoundConjunctionExpression>().GetChildren();
		return std::any_of(children.begin(), children.end(),
		                   [&](const unique_ptr<Expression> &child) { return IsRankEqualsOne(*child, facts, window); });
	}
	if (expr.GetExpressionType() != ExpressionType::COMPARE_EQUAL || !BoundComparisonExpression::IsComparison(expr)) {
		return false;
	}
	auto &comparison = expr.Cast<BoundFunctionExpression>();
	auto &left = BoundComparisonExpression::Left(comparison);
	auto &right = BoundComparisonExpression::Right(comparison);
	return (IsWindowOutputRef(left, facts, window) && IsConstantOne(right)) ||
	       (IsConstantOne(left) && IsWindowOutputRef(right, facts, window));
}

// A key whose pending rows all sort strictly after its materialized rank-1 row leaves that row on top, so it
// can be left out of the affected keys. Needs a leading DESC order column of the partition's source, exposed
// bare by the output, with rank = 1 selected. A NULL order value never qualifies a key for the trim.
static bool BuildWindowOrderTrim(const CreateMVPlanFacts &facts, const vector<string> &output_names,
                                 const WindowLineageOp &direct, string &order_col, string &order_out) {
	auto decline = [](const char *reason) {
		OPENIVM_DEBUG_PRINT("[WINDOW ORDER TRIM] declined: %s\n", reason);
		return false;
	};
	if (!facts.root || !facts.first_projection || facts.windows.size() != 1) {
		return decline("unsupported plan shape");
	}
	auto &window = *facts.windows.front();
	auto *row_number_expr = GetSingleRowNumber(window);
	if (!row_number_expr) {
		return decline("window is not a single ROW_NUMBER");
	}
	auto &row_number = *row_number_expr;
	if (!IsOrderedPartitionRowNumber(row_number)) {
		return decline("unsupported ROW_NUMBER specification");
	}
	auto &leading = row_number.OrderBy().front();
	if (leading.type != OrderType::DESCENDING ||
	    leading.expression->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
		return decline("leading ORDER BY key is not a plain descending column");
	}
	LogicalGet *get = nullptr;
	ProjectionIndex column_index;
	string name;
	LogicalType type;
	if (!ResolveBareBindingToGet(leading.expression->Cast<BoundColumnRefExpression>().Binding(), facts, get,
	                             column_index) ||
	    !GetLogicalGetColumnName(*get, column_index, name) || !GetLogicalGetColumnType(*get, column_index, type) ||
	    !IsWindowOrderTrimType(type)) {
		return decline("leading ORDER BY key is not a supported plain source column");
	}
	auto occurrence = facts.occurrence_by_index.find(get->table_index);
	if (occurrence == facts.occurrence_by_index.end() || occurrence->second.table != direct.source ||
	    occurrence->second.occurrence != direct.source_occurrence) {
		return decline("leading ORDER BY key is not read from the partition source");
	}
	bool selects_rank_one = false;
	for (auto *ancestor = facts.positions.at(&window).parent; ancestor;
	     ancestor = facts.positions.at(ancestor).parent) {
		switch (ancestor->type) {
		case LogicalOperatorType::LOGICAL_CREATE_TABLE:
		case LogicalOperatorType::LOGICAL_PROJECTION:
		case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
			break;
		case LogicalOperatorType::LOGICAL_FILTER:
			for (auto &expr : ancestor->expressions) {
				selects_rank_one = selects_rank_one || IsRankEqualsOne(*expr, facts, window);
			}
			break;
		default:
			return decline("unsupported operator above the window");
		}
	}
	if (!selects_rank_one) {
		return decline("rank 1 is not selected");
	}
	WindowLineageOp order_key = direct;
	order_key.source_col = name;
	order_key.source_cast.clear();
	auto &exprs = facts.first_projection->expressions;
	for (idx_t i = 0; i < exprs.size() && i < output_names.size(); ++i) {
		if (!IncrementalTableNames::IsInternalColumn(output_names[i]) && IsRawWindowKey(*exprs[i], facts, order_key)) {
			order_col = name;
			order_out = output_names[i];
			return true;
		}
	}
	return decline("leading ORDER BY key is not exposed by the output");
}

// DuckDB decorrelates EXISTS through a CTE containing the ranked input. Its output
// still denotes the same key. An IN mark can depend on NULLs of unrelated keys.
static const Expression *RankedCorrelationKey(const CreateMVPlanFacts &facts, const Expression &output) {
	if (facts.ducklake_table_info.empty() || facts.windows.size() != 1 || facts.source_occurrences.size() != 2 ||
	    facts.comparison_joins.size() != 1 || facts.cte_defs_by_index.size() != 1 ||
	    output.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
		return nullptr;
	}
	auto &join = *facts.comparison_joins.front();
	auto binding = output.Cast<BoundColumnRefExpression>().Binding();
	if (join.join_type != JoinType::MARK || join.conditions.size() != 1 || !join.conditions.front().IsComparison() ||
	    join.conditions.front().GetComparisonType() != ExpressionType::COMPARE_NOT_DISTINCT_FROM ||
	    !ResolveCTEOutput(facts, binding)) {
		return nullptr;
	}
	auto *column = ProjectionExpression(facts, binding);
	return column ? &WindowKeyExpression(*column, facts) : nullptr;
}

bool BuildWindowPartitionLineageOps(const CreateMVPlanFacts &facts, const vector<string> &partition_columns,
                                    const vector<string> &output_names, RefreshMetadata::WindowPartitionLineage &out,
                                    vector<RefreshMetadata::WindowPartitionLineageOp> *direct_out) {
	out = RefreshMetadata::WindowPartitionLineage();
	// An empty proof is still a proof: refresh must not plan the view again to look for one.
	out.proven_columns.emplace();
	if (direct_out) {
		direct_out->clear();
	}
	if (!facts.root || partition_columns.empty()) {
		return false;
	}
	if (facts.source_occurrences.empty()) {
		return false;
	}

	unordered_map<string, idx_t> first_windows;
	for (auto *window : facts.windows) {
		auto window_id = facts.positions.at(window).index;
		facts.VisitSources(*window, [&](const ProjectionSourceOccurrence &source) {
			auto entry = first_windows.emplace(OccurrenceKey(source.table, source.occurrence), window_id);
			entry.first->second = MinValue(entry.first->second, window_id);
		});
	}

	auto nullable_sources = NullExtendedWindowSources(facts);
	vector<WindowEquivalenceEdge> edges;
	vector<WindowLookupEdge> lookup_edges;
	for (auto *join : facts.comparison_joins) {
		CollectWindowJoinEdges(*join, facts, nullable_sources, edges, lookup_edges, false);
	}
	CollectCrossProductFilterEdges(facts, nullable_sources, edges, lookup_edges);

	const WindowKeyEquality equal_keys {facts, edges, nullable_sources};
	vector<WindowLineageOp> direct_ops;
	unordered_map<string, const Expression *> window_keys;
	string correlated_key;
	if (facts.output_projection) {
		const auto &projection = *facts.output_projection;
		for (idx_t i = 0; i < projection.expressions.size() && i < output_names.size(); i++) {
			auto *output = &OutputKeyExpression(*projection.expressions[i], facts);
			if (auto *key = RankedCorrelationKey(facts, *output)) {
				if (partition_columns.size() == 1 &&
				    StringUtil::CIEquals(RefreshMetadata::ParseWindowColumn(partition_columns.front()).first,
				                         output_names[i])) {
					correlated_key = output_names[i];
				}
				output = key;
			}
			window_keys.emplace(StringUtil::Lower(output_names[i]), output);
		}
	}
	unordered_set<string> coalesce_candidates;
	for (auto *window : facts.windows) {
		CollectWindowPartitionRefs(*window, facts, partition_columns, direct_ops, window_keys, coalesce_candidates,
		                           equal_keys, first_windows);
	}
	if (direct_ops.empty()) {
		return false;
	}
	if (direct_out) {
		direct_out->assign(direct_ops.begin(), direct_ops.end());
	}

	// A normalized seed lookup can follow NULLIF(TRIM(...)) on the LEFT JOIN lookup side. Only lookup edges
	// change: equivalence edges come from INNER joins.
	const bool normalized_seed =
	    partition_columns.size() == 1 && IsNormalizedSeedLookup(facts, output_names, direct_ops);
	if (normalized_seed) {
		vector<WindowEquivalenceEdge> seed_edges;
		lookup_edges.clear();
		for (auto *join : facts.comparison_joins) {
			CollectWindowJoinEdges(*join, facts, nullable_sources, seed_edges, lookup_edges, true);
		}
		CollectCrossProductFilterEdges(facts, nullable_sources, seed_edges, lookup_edges);
	}

	vector<WindowLineageOp> partition_ops;
	for (auto &op : direct_ops) {
		AddUnique(partition_ops, op);
	}

	// Expand each new arm once. Keep the existing edge order within each round
	// so equally short paths still choose the same cast.
	for (idx_t first = 0; first < partition_ops.size();) {
		const auto end = partition_ops.size();
		for (auto &edge : edges) {
			for (idx_t i = first; i < end; i++) {
				const auto &direct = partition_ops[i];
				auto *other = OtherWindowKey(edge, {direct.source, direct.source_occurrence, direct.source_col});
				// An equality must precede the first window that reads the new source.
				if (!other || !IsEarlyWindowEvidence(first_windows, *other, edge.join_id) ||
				    HasEquivalentPartitionRef(partition_ops, *other, direct.output_col)) {
					continue;
				}
				// A wider source can contain unmatched values outside the
				// projection's type. Let the key comparison widen as needed.
				if (edge.widened) {
					auto key = window_keys.find(StringUtil::Lower(direct.output_col));
					if (key == window_keys.end() || !key->second) {
						continue;
					}
					const auto &type = key->second->GetReturnType();
					// UHUGEINT has no lossless common type with signed keys.
					if (!type.IsIntegral() || type.HasAlias() || type.id() == LogicalTypeId::UHUGEINT) {
						continue;
					}
				}
				WindowLineageOp equivalent(direct.output_col, *other, edge.widened ? string() : direct.source_cast);
				partition_ops.push_back(std::move(equivalent));
			}
		}
		first = end;
	}

	vector<WindowLineageOp> ops = partition_ops;

	for (auto &edge : lookup_edges) {
		// A later join can narrow the output without narrowing the input of
		// an earlier window that reads this source.
		if (!IsEarlyWindowEvidence(first_windows, edge.changed_join, edge.join_id)) {
			continue;
		}
		for (auto &direct : partition_ops) {
			if (!StringUtil::CIEquals(edge.lookup_join.table, direct.source) ||
			    edge.lookup_join.occurrence != direct.source_occurrence) {
				continue;
			}
			if (StringUtil::CIEquals(edge.lookup_join.column, direct.source_col) &&
			    StringUtil::CIEquals(edge.changed_join.table, direct.source) &&
			    edge.changed_join.occurrence == direct.source_occurrence) {
				continue;
			}
			WindowLineageOp lookup(direct.output_col, edge.changed_join, edge.changed_cast);
			lookup.kind = WindowLineageKind::LOOKUP;
			lookup.lookup = direct.source;
			lookup.lookup_occurrence = direct.source_occurrence;
			lookup.lookup_col = edge.lookup_join.column;
			lookup.lookup_cast = edge.lookup_cast;
			lookup.lookup_out = direct.source_col;
			lookup.lookup_out_cast = direct.source_cast;
			lookup.null_safe = edge.null_safe;
			AddUnique(ops, std::move(lookup));
		}
	}

	// A lookup only sees matching base rows. It cannot report a NULL partition
	// introduced on the nullable side. Each occurrence also needs coverage, even
	// when several aliases share a single recorded delta table.
	unordered_map<string, unordered_set<string>> covered;
	for (auto &op : ops) {
		covered[StringUtil::Lower(op.output_col)].insert(OccurrenceKey(op.source, op.source_occurrence));
	}
	string preserved_source;
	if (facts.source_occurrences.size() == nullable_sources.size() + 1) {
		for (const auto &source : facts.source_occurrences) {
			if (!nullable_sources.count(OccurrenceKey(source.table, source.occurrence))) {
				preserved_source = source.table;
				break;
			}
		}
		// A change to a physical source shared by an optional alias can also
		// change that alias's match, even when it is the preserved input.
		for (const auto &source : facts.source_occurrences) {
			if (StringUtil::CIEquals(source.table, preserved_source) &&
			    nullable_sources.count(OccurrenceKey(source.table, source.occurrence))) {
				preserved_source.clear();
				break;
			}
		}
	}
	unordered_map<string, string> output_casts;
	for (const auto &entry : covered) {
		if (entry.second.size() != facts.source_occurrences.size()) {
			continue;
		}
		auto found = window_keys.find(entry.first);
		if (found == window_keys.end() || !found->second) {
			continue;
		}
		const auto *key = found->second;
		// A computed namesake may have produced no lineage. Check the projected
		// key against every window, using the equalities at that window's input.
		string output_cast;
		bool cast_key = false;
		if (!IsCommonWindowKey(facts, *key, equal_keys)) {
			auto *window_key = InjectiveKeyCastChild(*key, facts);
			if (!window_key || !IsCommonWindowKey(facts, *window_key, equal_keys)) {
				continue;
			}
			// Changed keys are reported in the stored text form. Integer keys compare exactly as they are.
			if (key->GetReturnType().id() == LogicalTypeId::VARCHAR) {
				output_cast = key->GetReturnType().ToString();
			}
			key = window_key;
			cast_key = true;
		}
		const auto nullable_operand = [&](const WindowLineageOp &op) {
			return StringUtil::CIEquals(op.output_col, entry.first) &&
			       nullable_sources.count(OccurrenceKey(op.source, op.source_occurrence));
		};
		if (IsDirectWindowKey(*key, facts) && std::none_of(direct_ops.begin(), direct_ops.end(), nullable_operand)) {
			out.proven_columns->push_back(entry.first);
			if (!output_cast.empty()) {
				output_casts.emplace(entry.first, std::move(output_cast));
			}
			continue;
		}
		if (cast_key || !coalesce_candidates.count(entry.first) || preserved_source.empty()) {
			continue;
		}
		// For one preserved input, every alternative must be discoverable
		// through a lookup from that input. The stored output must be the
		// same COALESCE expression over those nullable columns.
		bool covers_alternatives = std::all_of(direct_ops.begin(), direct_ops.end(), [&](const WindowLineageOp &op) {
			if (!StringUtil::CIEquals(op.output_col, entry.first)) {
				return true;
			}
			return nullable_operand(op) && std::any_of(ops.begin(), ops.end(), [&](const WindowLineageOp &lookup) {
				       return lookup.kind == WindowLineageKind::LOOKUP &&
				              StringUtil::CIEquals(lookup.output_col, op.output_col) &&
				              StringUtil::CIEquals(lookup.lookup, op.source) &&
				              lookup.lookup_occurrence == op.source_occurrence &&
				              StringUtil::CIEquals(lookup.lookup_out, op.source_col) &&
				              !nullable_sources.count(OccurrenceKey(lookup.source, lookup.source_occurrence));
			       });
		});
		if (covers_alternatives) {
			out.coalesce_columns.push_back(entry.first);
			out.coalesce_preserved_source = preserved_source;
		}
	}
	std::sort(out.proven_columns->begin(), out.proven_columns->end());
	std::sort(out.coalesce_columns.begin(), out.coalesce_columns.end());
	const bool has_lookup = ops.size() > partition_ops.size();
	auto &seed = direct_ops.front();
	string order_col, order_out;
	const bool order_trim =
	    normalized_seed && has_lookup && BuildWindowOrderTrim(facts, output_names, seed, order_col, order_out);
	for (auto &op : ops) {
		// A direct arm for the same occurrence already supplies this key.
		if (op.kind == WindowLineageKind::LOOKUP && out.IsProven(op.output_col) &&
		    std::any_of(partition_ops.begin(), partition_ops.end(), [&](const WindowLineageOp &direct) {
			    return direct.source_occurrence == op.source_occurrence &&
			           StringUtil::CIEquals(direct.source, op.source) &&
			           StringUtil::CIEquals(direct.output_col, op.output_col);
		    })) {
			continue;
		}
		auto output_cast = output_casts.find(StringUtil::Lower(op.output_col));
		if (output_cast != output_casts.end()) {
			auto &cast = op.kind == WindowLineageKind::DIRECT ? op.source_cast : op.lookup_out_cast;
			cast = SqlUtils::ComposeCastSpecs(output_cast->second, cast);
		}
		if (order_trim && op.kind == WindowLineageKind::DIRECT && op.source == seed.source &&
		    op.source_occurrence == seed.source_occurrence && StringUtil::CIEquals(op.source_col, seed.source_col) &&
		    StringUtil::CIEquals(op.output_col, seed.output_col)) {
			op.order_col = order_col;
			op.order_out = order_out;
		}
		out.ops.push_back(std::move(op));
	}
	if (!correlated_key.empty() && out.IsProven(correlated_key) && out.ops.size() == 2 &&
	    std::all_of(out.ops.begin(), out.ops.end(), [&](const auto &op) {
		    return op.kind == WindowLineageKind::DIRECT && out.IsProven(op.output_col) && op.source_cast.empty();
	    })) {
		out.keyed_sources = true;
	}
	// Ops without a proven key still identify every source a partition reads.
	return !out.ops.empty();
}

static bool IsGroupScopeTieSafeType(const LogicalType &type) {
	auto id = type.id();
	return type.IsIntegral() || LogicalType::TypeIsTimestamp(type) || id == LogicalTypeId::BOOLEAN ||
	       id == LogicalTypeId::DECIMAL || id == LogicalTypeId::DATE || id == LogicalTypeId::TIME ||
	       id == LogicalTypeId::UUID || (id == LogicalTypeId::VARCHAR && StringType::GetCollation(type).empty());
}

vector<string> DirectUnionGroupKeys(ClientContext &context, const string &query, const vector<string> &keys) {
	auto statement = SqlUtils::TryParseSelect(query);
	if (!statement) {
		return {};
	}
	Planner planner(context);
	PlanWithSourceColumns(planner, std::move(statement));
	auto facts = BuildCreateMVPlanFacts(planner.plan.get(), SqlUtils::SessionDefaultLocation(context).catalog);
	if (facts.setops_by_index.empty() || facts.aggregates.empty()) {
		return {};
	}
	case_insensitive_map_t<string> columns;
	auto outputs = IdentifiersToStrings(planner.names);
	// Follow only bare keys present in every grouping set and every arm.
	// An alias is fine, an expression or a different source column is not.
	FindSourcePartition(facts, outputs, true, &columns);
	vector<string> projections;
	for (auto &key : keys) {
		auto entry = columns.find(key);
		if (entry == columns.end() || std::count(outputs.begin(), outputs.end(), key) != 1) {
			return {};
		}
		auto pos = std::find(outputs.begin(), outputs.end(), key) - outputs.begin();
		if (!IsGroupScopeTieSafeType(planner.types[NumericCast<idx_t>(pos)])) {
			return {};
		}
		projections.push_back(SqlUtils::QuoteIdentifier(entry->second) + " AS " + SqlUtils::QuoteIdentifier(key));
	}
	return projections;
}

bool BuildWindowGroupScopeLineage(const CreateMVPlanFacts &facts, const vector<string> &output_names,
                                  vector<string> &partition_columns, RefreshMetadata::WindowPartitionLineage &lineage) {
	partition_columns.clear();
	lineage = RefreshMetadata::WindowPartitionLineage();
	auto &ops = lineage.ops;
	auto decline = [](const char *reason) {
		OPENIVM_DEBUG_PRINT("[WINDOW GROUP SCOPE] declined: %s\n", reason);
		return false;
	};
	if (!facts.root || !facts.first_projection || !facts.analysis.incremental_compatible ||
	    !facts.ducklake_table_info.empty() || !facts.comparison_joins.empty() || !facts.outer_joins.empty() ||
	    !facts.setops_by_index.empty() || !facts.cte_refs_by_table_index.empty() || !facts.cte_defs_by_index.empty() ||
	    facts.windows.size() != 1 || facts.aggregates.size() != 1 || facts.source_occurrences.size() != 1) {
		return decline("unsupported plan shape");
	}
	for (const auto &node : facts.plan_nodes_post_order) {
		switch (node->type) {
		case LogicalOperatorType::LOGICAL_CREATE_TABLE:
		case LogicalOperatorType::LOGICAL_PROJECTION:
		case LogicalOperatorType::LOGICAL_FILTER:
		case LogicalOperatorType::LOGICAL_WINDOW:
		case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		case LogicalOperatorType::LOGICAL_GET:
			break;
		default:
			return decline("unsupported plan node");
		}
	}

	auto &window = *facts.windows.front();
	auto &aggregate = *facts.aggregates.front();
	auto *row_number_expr = GetSingleRowNumber(window);
	if (!row_number_expr) {
		return decline("window is not a single ROW_NUMBER");
	}
	auto &row_number = *row_number_expr;
	if (!IsOrderedPartitionRowNumber(row_number)) {
		return decline("unsupported ROW_NUMBER specification");
	}

	// Rows tied on the ORDER BY keys must also agree on every column read above the
	// window; otherwise the unspecified tie-break could move a different row to rank 1.
	std::set<string> ranking_columns;
	LogicalGet *partition_get = nullptr;
	ProjectionIndex partition_column_index;
	string partition_name;
	auto add_ranking_column = [&](Expression &expr, bool is_partition) {
		if (expr.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
			return false;
		}
		LogicalGet *get = nullptr;
		ProjectionIndex column_index;
		string name;
		if (!ResolveBareBindingToGet(expr.Cast<BoundColumnRefExpression>().Binding(), facts, get, column_index) ||
		    !GetLogicalGetColumnName(*get, column_index, name)) {
			return false;
		}
		if (is_partition) {
			partition_get = get;
			partition_column_index = column_index;
			partition_name = name;
		}
		ranking_columns.insert(std::to_string(get->table_index.index) + ":" + StringUtil::Lower(name));
		return true;
	};
	if (!add_ranking_column(*row_number.Partitions().front(), true)) {
		return decline("partition key is not a plain source column");
	}
	for (auto &order : row_number.OrderBy()) {
		if (!add_ranking_column(*order.expression, false)) {
			return decline("ORDER BY key is not a plain source column");
		}
	}

	bool aggregate_above_window = false;
	vector<const vector<unique_ptr<Expression>> *> consumers;
	for (auto *ancestor = facts.positions.at(&window).parent; ancestor;
	     ancestor = facts.positions.at(ancestor).parent) {
		switch (ancestor->type) {
		case LogicalOperatorType::LOGICAL_CREATE_TABLE:
			continue;
		case LogicalOperatorType::LOGICAL_PROJECTION:
			if (ancestor != facts.first_projection) {
				continue;
			}
			break;
		case LogicalOperatorType::LOGICAL_FILTER:
			break;
		case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
			if (ancestor != &aggregate || aggregate_above_window) {
				return decline("unsupported aggregate placement");
			}
			aggregate_above_window = true;
			consumers.push_back(&aggregate.groups);
			break;
		default:
			return decline("unsupported node above window");
		}
		consumers.push_back(&ancestor->expressions);
	}
	if (!aggregate_above_window || aggregate.groups.size() != 1 || aggregate.grouping_sets.size() > 1 ||
	    !aggregate.grouping_functions.empty()) {
		return decline("expected a single plain GROUP BY above the window");
	}
	static const std::set<string> allowed_aggregates = {"sum", "count",   "count_star", "min",
	                                                    "max", "bool_or", "bool_and"};
	for (auto &expr : aggregate.expressions) {
		if (expr->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
			return decline("unsupported aggregate expression");
		}
		auto &call = expr->Cast<BoundAggregateExpression>();
		if (call.IsDistinct() || call.GetOrderBys() ||
		    !allowed_aggregates.count(call.Function().GetName().GetIdentifierName())) {
			return decline("unsupported aggregate function");
		}
	}

	std::function<bool(const Expression &, idx_t)> covered = [&](const Expression &expr, idx_t depth) {
		if (expr.GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY ||
		    expr.GetExpressionClass() == ExpressionClass::BOUND_WINDOW || expr.GetReturnType().IsFloating()) {
			return false;
		}
		if (expr.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
			bool ok = true;
			ExpressionIterator::EnumerateChildren(expr,
			                                      [&](const Expression &child) { ok = ok && covered(child, depth); });
			return ok;
		}
		auto &ref = expr.Cast<BoundColumnRefExpression>();
		if (ref.Depth() != 0 || depth >= BASE_BINDING_DEPTH) {
			return false;
		}
		auto binding = ref.Binding();
		if (binding.table_index == window.window_index || binding.table_index == aggregate.group_index ||
		    binding.table_index == aggregate.aggregate_index || binding.table_index == aggregate.groupings_index) {
			return true;
		}
		if (auto *get = LookupOperator(facts.gets_by_index, binding.table_index)) {
			string name;
			LogicalType type;
			return GetLogicalGetColumnName(*get, binding.column_index, name) &&
			       GetLogicalGetColumnType(*get, binding.column_index, type) && IsGroupScopeTieSafeType(type) &&
			       ranking_columns.count(std::to_string(binding.table_index.index) + ":" + StringUtil::Lower(name)) !=
			           0;
		}
		auto *projection = ProjectionExpression(facts, binding);
		return projection && covered(*projection, depth + 1);
	};
	for (auto *expressions : consumers) {
		for (auto &expr : *expressions) {
			if (!covered(*expr, 0)) {
				return decline(
				    "column read above the window is unresolved, not tie-safe or not covered by the ranking keys");
			}
		}
	}
	LogicalType partition_type;
	if (!GetLogicalGetColumnType(*partition_get, partition_column_index, partition_type) ||
	    !IsGroupScopeTieSafeType(partition_type)) {
		return decline("partition key type is not tie-safe");
	}

	if (aggregate.groups.front()->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
		return decline("group key is not a plain column");
	}
	LogicalGet *group_get = nullptr;
	ProjectionIndex group_column_index;
	string group_name;
	if (!ResolveBareBindingToGet(aggregate.groups.front()->Cast<BoundColumnRefExpression>().Binding(), facts, group_get,
	                             group_column_index) ||
	    group_get != partition_get || !GetLogicalGetColumnName(*group_get, group_column_index, group_name)) {
		return decline("group key does not resolve to the ranked source");
	}
	if (group_column_index == partition_column_index) {
		return decline("group key is the window partition key");
	}
	auto occurrence_it = facts.occurrence_by_index.find(partition_get->table_index);
	if (occurrence_it == facts.occurrence_by_index.end()) {
		return decline("source occurrence not found");
	}

	string output_name;
	idx_t visible_matches = 0;
	auto &top_expressions = facts.first_projection->expressions;
	for (idx_t i = 0; i < top_expressions.size(); ++i) {
		if (top_expressions[i]->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
			continue;
		}
		auto &ref = top_expressions[i]->Cast<BoundColumnRefExpression>();
		if (ResolvesToOutputBinding(ref.Binding().table_index, ref.Binding().column_index, aggregate.group_index, 1,
		                            facts, false)) {
			output_name = ProjectionOutputName(*facts.first_projection, i, facts, output_names, ref);
			visible_matches++;
		}
	}
	if (visible_matches != 1 || output_name.empty() || IncrementalTableNames::IsInternalColumn(output_name)) {
		return decline("group key is not exposed exactly once");
	}

	const auto &table = occurrence_it->second.table;
	RefreshMetadata::WindowPartitionLineageOp direct;
	direct.kind = WindowLineageKind::DIRECT;
	direct.output_col = output_name;
	direct.source = table;
	direct.source_col = group_name;
	ops.push_back(direct);
	// Parents of every current row of a changed child cover the new winner and any
	// surviving old winner; deleted old rows are covered by the direct arm.
	auto lookup = direct;
	lookup.kind = WindowLineageKind::LOOKUP;
	lookup.source_col = partition_name;
	lookup.lookup = table;
	lookup.lookup_col = partition_name;
	lookup.lookup_out = group_name;
	lookup.null_safe = true;
	ops.push_back(lookup);
	// The visible GROUP BY key is the refresh scope.
	lineage.proven_columns = vector<string> {output_name};
	partition_columns.push_back(RefreshMetadata::SerializeWindowColumn(output_name, group_name));
	return true;
}

static bool IsRowLocalDeterministicExpression(const Expression &expr) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_AGGREGATE:
	case ExpressionClass::BOUND_WINDOW:
	case ExpressionClass::BOUND_SUBQUERY:
	case ExpressionClass::BOUND_UNNEST:
		return false;
	case ExpressionClass::BOUND_COLUMN_REF:
		if (expr.Cast<BoundColumnRefExpression>().Depth() != 0) {
			return false;
		}
		break;
	case ExpressionClass::BOUND_FUNCTION:
		if (IsVolatileExpression(expr)) {
			return false;
		}
		break;
	default:
		break;
	}
	bool supported = true;
	ExpressionIterator::EnumerateChildren(
	    expr, [&](const Expression &child) { supported = supported && IsRowLocalDeterministicExpression(child); });
	return supported;
}

static bool AllRowLocalDeterministic(const vector<unique_ptr<Expression>> &expressions) {
	return std::all_of(expressions.begin(), expressions.end(), [](const unique_ptr<Expression> &expr) {
		return expr && IsRowLocalDeterministicExpression(*expr);
	});
}

// True when the predicate is a bound on the row number that row 1 always satisfies, so every
// non-empty partition keeps at least one output row.
// With `only_first`, the predicate must also reject every other row number.
static bool KeepsFirstRowNumber(const Expression &expr, const ColumnBinding &row_number, const CreateMVPlanFacts &facts,
                                bool only_first = false) {
	if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND &&
	    expr.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION) {
		auto &children = expr.Cast<BoundConjunctionExpression>().GetChildren();
		bool rejects_others = !only_first;
		for (auto &child : children) {
			if (!child || !KeepsFirstRowNumber(*child, row_number, facts)) {
				return false;
			}
			rejects_others = rejects_others || KeepsFirstRowNumber(*child, row_number, facts, true);
		}
		return !children.empty() && rejects_others;
	}
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION ||
	    !BoundComparisonExpression::IsComparison(expr)) {
		return false;
	}
	auto &comparison = expr.Cast<BoundFunctionExpression>();
	auto comparison_type = comparison.GetExpressionType();
	const Expression *column = &BoundComparisonExpression::Left(comparison);
	const Expression *constant = &BoundComparisonExpression::Right(comparison);
	if (column->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		std::swap(column, constant);
		comparison_type = FlipComparisonExpression(comparison_type);
	}
	if (column->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		return false;
	}
	auto &column_ref = column->Cast<BoundColumnRefExpression>();
	auto binding = column_ref.Binding();
	if (column_ref.Depth() != 0 || !ChaseIdentityBinding(binding, facts, LINEAR_BINDING_DEPTH) ||
	    binding != row_number) {
		return false;
	}
	if (BoundCastExpression::IsCast(*constant)) {
		auto &cast = constant->Cast<BoundFunctionExpression>();
		if (!BoundCastExpression::TargetType(cast).IsIntegral()) {
			return false;
		}
		constant = &BoundCastExpression::Child(cast);
	}
	if (constant->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
		return false;
	}
	auto &value = constant->Cast<BoundConstantExpression>().GetValue();
	if (value.IsNull() || !value.type().IsIntegral()) {
		return false;
	}
	auto limit_value = value.DefaultTryCastAs(LogicalType::BIGINT, nullptr, true);
	if (!limit_value) {
		return false;
	}
	auto limit = limit_value->GetValue<int64_t>();
	switch (comparison_type) {
	case ExpressionType::COMPARE_EQUAL:
		return limit == 1;
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return only_first ? limit == 1 : limit >= 1;
	case ExpressionType::COMPARE_LESSTHAN:
		return only_first ? limit == 2 : limit >= 2;
	default:
		return false;
	}
}

static bool RegisterLinearProjection(LogicalProjection &projection, const CreateMVPlanFacts &facts,
                                     unordered_set<TableIndex> &table_indexes) {
	return LookupOperator(facts.projections_by_index, projection.table_index) == &projection &&
	       table_indexes.insert(projection.table_index).second && AllRowLocalDeterministic(projection.expressions);
}

// A single ROW_NUMBER over one plain partition column, ordered by row-local deterministic expressions.
// With `composite`, it may partition by several plain columns.
static const BoundWindowExpression *GetLinearRowNumber(const LogicalWindow &window, bool composite = false) {
	auto *row_number = GetSingleRowNumber(window);
	if (!row_number || row_number->Partitions().empty() || (!composite && row_number->Partitions().size() != 1) ||
	    !row_number->GetChildren().empty() || !row_number->ArgOrders().empty() || row_number->Filter() ||
	    row_number->StartExpr() || row_number->EndExpr()) {
		return nullptr;
	}
	for (auto &partition : row_number->Partitions()) {
		if (!GetLocalIdentityRef(*partition)) {
			return nullptr;
		}
	}
	for (auto &order : row_number->OrderBy()) {
		if (!order.expression || !IsRowLocalDeterministicExpression(*order.expression)) {
			return nullptr;
		}
	}
	return row_number;
}

// A single deterministic ROW_NUMBER. Return the leading order column for a
// rank-one filter, or the bare rank column if the projection keeps all rows.
string WindowAppendColumn(ClientContext &context, const string &query, const vector<string> &outputs,
                          const string &partition, bool first_only) {
	auto statement = SqlUtils::TryParseSelect(query);
	if (!statement) {
		return "";
	}
	Planner planner(context);
	PlanWithSourceColumns(planner, std::move(statement));
	InlineCtesIfPresent(context, *planner.binder, planner.plan);
	auto facts = BuildCreateMVPlanFacts(planner.plan.get(), SqlUtils::SessionDefaultLocation(context).catalog);
	if (facts.windows.size() != 1 || facts.source_occurrences.size() != 1 || facts.gets_by_index.size() != 1) {
		return "";
	}
	auto &window = *facts.windows.front();
	auto rank = GetLinearRowNumber(window);
	auto &scan = *facts.gets_by_index.begin()->second;
	auto &source = facts.source_occurrences.front();
	WindowLineageOp key(partition, {source.table, source.occurrence, partition}, "");
	string order, output;
	if (!rank || !scan.GetTable() || scan.extra_info.sample_options ||
	    !IsRawWindowKey(*rank->Partitions().front(), facts, key) ||
	    !IsGroupScopeTieSafeType(rank->Partitions().front()->GetReturnType()) ||
	    (first_only &&
	     (!BuildWindowOrderTrim(facts, outputs, key, order, output) || !StringUtil::CIEquals(order, output)))) {
		return "";
	}
	bool above = false;
	for (auto *node : facts.plan_nodes_post_order) {
		if (node == &scan) {
			continue;
		}
		if (node == &window) {
			above = true;
			continue;
		}
		if (!first_only && above && node != facts.root) {
			return "";
		}
		if (node->type == LogicalOperatorType::LOGICAL_FILTER && above) {
			if (!first_only || node->expressions.size() != 1 ||
			    !KeepsFirstRowNumber(*node->expressions[0], ColumnBinding(window.window_index, ProjectionIndex(0)),
			                         facts, true)) {
				return "";
			}
		} else if ((node->type != LogicalOperatorType::LOGICAL_PROJECTION &&
		            node->type != LogicalOperatorType::LOGICAL_FILTER) ||
		           !AllRowLocalDeterministic(node->expressions)) {
			return "";
		}
	}
	if (first_only) {
		return SqlUtils::QuoteIdentifier(order);
	}
	// The output must be a projection immediately above the window. No
	// column other than the bare rank can depend on the assigned position.
	if (!RawWindowKeyIsProjected(facts, outputs, key) || facts.first_projection != facts.root ||
	    facts.root->expressions.size() > outputs.size()) {
		return "";
	}
	string number;
	for (idx_t i = 0; i < facts.root->expressions.size(); ++i) {
		auto &expr = *facts.root->expressions[i];
		if (!IsGroupScopeTieSafeType(expr.GetReturnType())) {
			return "";
		}
		bool reads_rank = false;
		ExpressionIterator::EnumerateExpression(facts.root->expressions[i], [&](const Expression &child) {
			if (child.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
			    child.Cast<BoundColumnRefExpression>().Binding().table_index == window.window_index) {
				reads_rank = true;
			}
		});
		if (reads_rank) {
			if (!number.empty() || expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
				return "";
			}
			number = SqlUtils::QuoteIdentifier(outputs[i]);
		}
	}
	return number;
}

// A rank-one filter also ignores duplicate copies when its partition and
// ordering identify the complete input row. Never rely on arbitrary tie order.
static bool DeduplicatesInput(const CreateMVPlanFacts &facts, LogicalOperator &node) {
	if (node.type == LogicalOperatorType::LOGICAL_DISTINCT) {
		return node.Cast<LogicalDistinct>().distinct_type != DistinctType::DISTINCT_ON;
	}
	if (node.type != LogicalOperatorType::LOGICAL_WINDOW || node.children.size() != 1) {
		return false;
	}
	auto &window = node.Cast<LogicalWindow>();
	auto *rank = GetLinearRowNumber(window);
	if (!rank || rank->OrderBy().empty()) {
		return false;
	}
	column_binding_set_t ordering;
	auto include = [&](Expression &value) {
		if (auto *ref = GetLocalIdentityRef(value)) {
			if (IsGroupScopeTieSafeType(ref->GetReturnType())) {
				ordering.insert(ref->Binding());
			}
		}
	};
	include(*rank->Partitions().front());
	for (auto &order : rank->OrderBy()) {
		include(*order.expression);
	}
	for (auto binding : node.children[0]->GetColumnBindings()) {
		if (!ordering.count(binding)) {
			return false;
		}
	}
	auto *filter = facts.positions.at(&node).parent;
	while (filter && filter->type == LogicalOperatorType::LOGICAL_PROJECTION) {
		filter = facts.positions.at(filter).parent;
	}
	return filter && filter->type == LogicalOperatorType::LOGICAL_FILTER &&
	       std::any_of(filter->expressions.begin(), filter->expressions.end(),
	                   [&](const auto &expr) { return IsRankEqualsOne(*expr, facts, window); });
}

// A lookup that exposes the partition columns and one payload. The ordering
// can change without changing the lookup when the payload is constant per key.
static bool RankedLookup(const CreateMVPlanFacts &facts, LogicalGet &scan, WindowRankedLookup &lookup) {
	auto column = [&](Expression &expr, string &name) {
		auto ref = GetLocalIdentityRef(expr);
		LogicalGet *get;
		ProjectionIndex index;
		if (!ref || !IsGroupScopeTieSafeType(ref->GetReturnType()) ||
		    !ResolveBareBindingToGet(ref->Binding(), facts, get, index) || get != &scan ||
		    !GetLogicalGetColumnName(scan, index, name)) {
			return false;
		}
		name = SqlUtils::QuoteIdentifier(name);
		return true;
	};
	auto next = [&](LogicalOperator &op) {
		auto node = facts.positions.at(&op).parent;
		while (node && node->type == LogicalOperatorType::LOGICAL_PROJECTION &&
		       std::all_of(node->expressions.begin(), node->expressions.end(),
		                   [](auto &e) { return GetLocalIdentityRef(*e) != nullptr; })) {
			node = facts.positions.at(node).parent;
		}
		return node;
	};
	auto node = next(scan);
	if (!node || node->type != LogicalOperatorType::LOGICAL_WINDOW) {
		return false;
	}
	auto &window = node->Cast<LogicalWindow>();
	auto rank = GetLinearRowNumber(window, true);
	auto filter = next(window);
	if (!rank || !filter || filter->type != LogicalOperatorType::LOGICAL_FILTER || filter->expressions.size() != 1 ||
	    filter->expressions[0]->GetExpressionType() != ExpressionType::COMPARE_EQUAL ||
	    !IsRankEqualsOne(*filter->expressions[0], facts, window)) {
		return false;
	}
	auto output = facts.positions.at(filter).parent;
	if (!output || output->type != LogicalOperatorType::LOGICAL_PROJECTION) {
		return false;
	}
	string name;
	for (auto &order : rank->OrderBy()) {
		if (!column(*order.expression, name)) {
			return false;
		}
	}
	vector<string> partition;
	for (auto &expr : rank->Partitions()) {
		if (!column(*expr, name)) {
			return false;
		}
		partition.push_back(name);
		auto &keys = rank->Partitions().size() == 1 ? lookup.keys : lookup.composite;
		if (!VectorContains(keys, name)) {
			keys.push_back(name);
		}
	}
	for (auto &expr : output->expressions) {
		if (!column(*expr, name)) {
			return false;
		}
		if (!VectorContains(partition, name)) {
			if (!lookup.value.empty() && lookup.value != name) {
				return false;
			}
			lookup.value = name;
		}
	}
	return true;
}

// Monthly summaries count entities after a rank-one filter. If the group
// plus the counted value determines the partition, COUNT(x) already counts
// each non-NULL value once. Follow only identity projections.
static bool UniqueRankedCount(const CreateMVPlanFacts &facts) {
	if (facts.aggregates.size() != 1 || facts.windows.size() != 2 || !facts.comparison_joins.empty()) {
		return false;
	}
	auto &group = *facts.aggregates.front();
	if (group.grouping_sets.size() > 1 ||
	    (!group.grouping_sets.empty() && group.grouping_sets.front().size() != group.groups.size())) {
		return false;
	}
	auto filter = SkipUnaryProjections(&group.children[0])->get();
	if (filter->type != LogicalOperatorType::LOGICAL_FILTER) {
		return false;
	}
	auto input = SkipUnaryProjections(&filter->children[0])->get();
	if (input->type != LogicalOperatorType::LOGICAL_WINDOW) {
		return false;
	}
	auto &window = input->Cast<LogicalWindow>();
	auto rank = GetLinearRowNumber(window, true);
	if (!rank || !std::any_of(filter->expressions.begin(), filter->expressions.end(),
	                          [&](const auto &expr) { return IsRankEqualsOne(*expr, facts, window); })) {
		return false;
	}
	column_binding_set_t keys;
	auto include = [&](Expression &expr) {
		auto ref = GetLocalIdentityRef(expr);
		if (!ref || !IsGroupScopeTieSafeType(ref->GetReturnType())) {
			return false;
		}
		auto binding = ref->Binding();
		return ChaseIdentityBinding(binding, facts, LINEAR_BINDING_DEPTH) && keys.insert(binding).second;
	};
	if (!std::all_of(group.groups.begin(), group.groups.end(), [&](auto &e) { return include(*e); })) {
		return false;
	}
	bool found = false;
	for (auto &expr : group.expressions) {
		auto &agg = expr->Cast<BoundAggregateExpression>();
		if (agg.IsDistinct()) {
			if (found || agg.GetFilter() || agg.GetOrderBys() ||
			    agg.Function().GetName().GetIdentifierName() != "count" || agg.GetChildren().size() != 1 ||
			    !include(*agg.GetChildren().front())) {
				return false;
			}
			found = true;
		}
	}
	return found && std::all_of(rank->Partitions().begin(), rank->Partitions().end(), [&](auto &part) {
		       auto binding = GetLocalIdentityRef(*part)->Binding();
		       return ChaseIdentityBinding(binding, facts, LINEAR_BINDING_DEPTH) && keys.count(binding);
	       });
}

// An additive monthly rollup can subtract the old winners of changed entities
// and add the new ones. A tie must agree on every column read from the scan.
// Return the counted entity first, then the integer inputs that must be non-NULL.
static vector<string> RankedSumInputs(const CreateMVPlanFacts &facts, LogicalGet &scan) {
	if (facts.gets_by_index.size() != 1) {
		return {};
	}
	auto column = [&](const Expression &expr, string &name) {
		auto &e = WindowKeyExpression(expr, facts);
		if (e.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
		    !IsGroupScopeTieSafeType(e.GetReturnType())) {
			return false;
		}
		auto binding = e.Cast<BoundColumnRefExpression>().Binding();
		return binding.table_index == scan.table_index && GetLogicalGetColumnName(scan, binding.column_index, name);
	};
	case_insensitive_set_t seen;
	auto visit = [&](const Expression &e) {
		string name;
		if (column(e, name)) {
			seen.insert(name);
		}
	};
	for (auto *window : facts.windows) {
		auto rank = GetLinearRowNumber(*window, true);
		if (rank && !rank->Partitions().empty()) {
			for (auto &expr : rank->Partitions()) {
				visit(*expr);
			}
			for (auto &order : rank->OrderBy()) {
				visit(*order.expression);
			}
		}
	}
	if (seen.size() != scan.GetColumnIds().size()) {
		return {};
	}
	vector<string> inputs(1);
	for (auto &expr : facts.aggregates.front()->expressions) {
		auto &agg = expr->Cast<BoundAggregateExpression>();
		if (agg.GetChildren().size() != 1 || agg.GetFilter() || agg.GetOrderBys()) {
			return {};
		}
		auto &arg = WindowKeyExpression(*agg.GetChildren().front(), facts);
		if (agg.IsDistinct()) {
			// UniqueRankedCount proved there is just one COUNT(DISTINCT ...).
			if (!column(arg, inputs[0])) {
				return {};
			}
			continue;
		}
		if (agg.Function().GetName().GetIdentifierName() != "sum" || arg.GetReturnType() != LogicalType::INTEGER) {
			return {};
		}
		if (arg.GetExpressionClass() == ExpressionClass::BOUND_CASE) {
			auto &c = arg.Cast<BoundCaseExpression>();
			auto non_null = [](const Expression &e) {
				auto *v = &e;
				if (BoundCastExpression::IsCast(e)) {
					auto &cast = e.Cast<BoundFunctionExpression>();
					if (BoundCastExpression::IsTryCast(cast)) {
						return false;
					}
					v = &BoundCastExpression::Child(cast);
				}
				return v->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
				       !v->Cast<BoundConstantExpression>().GetValue().IsNull();
			};
			if (!non_null(c.Else()) || !std::all_of(c.CaseChecks().begin(), c.CaseChecks().end(),
			                                        [&](auto &check) { return non_null(*check.then_expr); })) {
				return {};
			}
		} else {
			string name;
			if (!column(arg, name)) {
				return {};
			}
			inputs.push_back(name);
		}
	}
	return inputs;
}

static void SimplifyRankedCount(string &query) {
	// The raw query is attempt-local. Only change the aliased CTE
	// projection, so users of that name keep the same output schema.
	auto statement = SqlUtils::TryParseSelect(query);
	if (!statement) {
		return;
	}
	FunctionExpression *count = nullptr;
	for (auto &cte : statement->node->cte_map.map) {
		auto *body = cte.second->query_node.get();
		if (!body || body->type != QueryNodeType::SELECT_NODE) {
			continue;
		}
		for (auto &expr : body->Cast<SelectNode>().select_list) {
			if (expr->GetExpressionClass() != ExpressionClass::FUNCTION) {
				continue;
			}
			auto &fn = expr->Cast<FunctionExpression>();
			if (!fn.Distinct() || fn.FunctionName().GetIdentifierName() != "count") {
				continue;
			}
			if (count || !expr->HasAlias() || fn.GetArguments().size() != 1 || fn.Filter() || fn.ExportState() ||
			    fn.GetArguments()[0].GetExpression().GetExpressionClass() != ExpressionClass::COLUMN_REF) {
				return;
			}
			count = &fn;
		}
	}
	if (count) {
		count->DistinctMutable() = false;
		query = statement->ToString();
	}
}

// Compare the values read by every occurrence of this input, before filters and normalization.
vector<string> WindowInputColumns(ClientContext &context, string &query, const string &source, bool &distinct,
                                  WindowRankedLookup *lookups, vector<string> &sum_inputs) {
	distinct = true;
	auto statement = SqlUtils::TryParseSelect(query);
	if (!statement) {
		return {};
	}
	Planner planner(context);
	PlanWithSourceColumns(planner, std::move(statement));
	InlineCtesIfPresent(context, *planner.binder, planner.plan);
	// A published parent projects all its columns. Keep only the ones read above it.
	Optimizer optimizer(*planner.binder, context);
	RemoveUnusedColumns(optimizer).VisitOperator(planner.plan);
	auto facts = BuildCreateMVPlanFacts(planner.plan.get(), SqlUtils::SessionDefaultLocation(context).catalog);
	const bool unique_count = UniqueRankedCount(facts);
	if (unique_count) {
		SimplifyRankedCount(query);
	}
	vector<string> keys;
	for (auto &entry : facts.gets_by_index) {
		auto &scan = *entry.second;
		auto table = scan.GetTable();
		if (!table || scan.extra_info.sample_options) {
			return {};
		}
		if (!StringUtil::CIEquals(source, SqlUtils::FullName(table->ParentCatalog().GetName(),
		                                                     table->ParentSchema().name, table->name))) {
			continue;
		}
		auto &ids = scan.GetColumnIds();
		if (ids.empty() || !scan.children.empty() ||
		    std::any_of(scan.names.begin(), scan.names.end(), [](const auto &name) {
			    return StringUtil::CIEquals(name.GetIdentifierName(), openivm::MULTIPLICITY_COL);
		    })) {
			return {};
		}
		if (unique_count) {
			sum_inputs = RankedSumInputs(facts, scan);
		}
		auto *node = facts.positions.at(&scan).parent;
		while (node && (node->type == LogicalOperatorType::LOGICAL_FILTER ||
		                node->type == LogicalOperatorType::LOGICAL_PROJECTION ||
		                node->type == LogicalOperatorType::LOGICAL_UNION)) {
			if (!AllRowLocalDeterministic(node->expressions)) {
				return {};
			}
			node = facts.positions.at(node).parent;
		}
		if (lookups && !RankedLookup(facts, scan, *lookups)) {
			return {};
		}
		distinct = distinct && node && DeduplicatesInput(facts, *node);
		for (auto &id : ids) {
			if (id.IsVirtualColumn() || id.GetPrimaryIndex() >= scan.names.size()) {
				return {};
			}
			auto type = scan.GetColumnType(id);
			if (type.HasAlias() || (!type.IsFloating() && !IsGroupScopeTieSafeType(type))) {
				return {};
			}
			auto name = SqlUtils::QuoteIdentifier(scan.names[id.GetPrimaryIndex()].GetIdentifierName());
			if (type.id() == LogicalTypeId::VARCHAR) {
				name = "system.main.encode(" + name + ")";
			}
			if (!VectorContains(keys, name)) {
				keys.push_back(name);
				if (type.IsFloating()) {
					// Grouping alone loses the sign of a zero.
					keys.push_back("system.main.signbit(" + name + ")");
					distinct = false;
				}
			}
		}
	}
	return keys;
}

static bool ReadsWindow(const LogicalOperator &node) {
	return node.type == LogicalOperatorType::LOGICAL_WINDOW ||
	       std::any_of(node.children.begin(), node.children.end(), [](auto &child) { return ReadsWindow(*child); });
}

// An aggregate over whole partitions that include `key`, so it reads only rows of the current row's key.
static bool IsKeyedPartitionAggregate(const Expression &expr, const ColumnBinding &key, bool grouped_join = false) {
	if (expr.GetExpressionClass() != ExpressionClass::BOUND_WINDOW ||
	    expr.GetExpressionType() != ExpressionType::WINDOW_AGGREGATE) {
		return false;
	}
	auto &window = expr.Cast<BoundWindowExpression>();
	// Replaying a complete key also preserves a running integral sum over
	// date peers. Never split the peers of a RANGE frame.
	if (!window.OrderBy().empty() &&
	    (!grouped_join || !window.AggregateFunction() ||
	     window.AggregateFunction()->GetName().GetIdentifierName() != "sum" || window.GetChildren().size() != 1 ||
	     !window.GetChildren()[0]->GetReturnType().IsIntegral() || window.OrderBy().size() != 1 ||
	     !GetLocalIdentityRef(*window.OrderBy()[0].expression) ||
	     (window.OrderBy()[0].expression->GetReturnType().id() != LogicalTypeId::DATE &&
	      window.OrderBy()[0].expression->GetReturnType().id() != LogicalTypeId::TIMESTAMP) ||
	     window.WindowEnd() != WindowBoundary::CURRENT_ROW_RANGE)) {
		return false;
	}
	if (!window.AggregateFunction() || !window.ArgOrders().empty() || window.StartExpr() || window.EndExpr() ||
	    window.WindowExclude() != WindowExcludeMode::NO_OTHER ||
	    window.WindowStart() != WindowBoundary::UNBOUNDED_PRECEDING ||
	    (window.WindowEnd() != WindowBoundary::CURRENT_ROW_RANGE &&
	     window.WindowEnd() != WindowBoundary::UNBOUNDED_FOLLOWING) ||
	    window.AggregateFunction()->GetOrderDependent() == AggregateOrderDependent::ORDER_DEPENDENT ||
	    !AllRowLocalDeterministic(window.GetChildren()) ||
	    (window.Filter() && !IsRowLocalDeterministicExpression(*window.Filter()))) {
		return false;
	}
	bool keyed = false;
	for (auto &partition : window.Partitions()) {
		auto *ref = GetLocalIdentityRef(*partition);
		if (!ref) {
			return false;
		}
		keyed = keyed || ref->Binding() == key;
	}
	return keyed;
}

// Joins of a keyed input to a lookup: an input that is linear in its own join column instead of the key.
struct LinearWindowLookups {
	struct Lookup {
		// A source the lookup scans, and its scanned column that is the lookup's join column.
		string source;
		string source_col;
		// The keyed input's column that the join equates with it.
		ColumnBinding spine_column;
		bool matches_null;
	};
	vector<Lookup> lookups;
	// The scanned key column of every keyed scan that no join above pads with NULLs.
	unordered_map<TableIndex, string> spine_scans;
	unordered_set<TableIndex> nullable_scans;
	// An aggregate proven separately over a second key of the same union.
	const LogicalWindow *shared_partition = nullptr;
	// The grouped DuckLake paths check integer-valued DOUBLE sums at refresh.
	string *exact_sum_input = nullptr;
	bool preserved = true;
};

// `key` is the partition key of the window above, while it is still passed through unchanged. Rows of
// one key then depend only on source rows of that key: a window below must partition by it, and a
// filter above a window may only bound that window's row number.
// `key_columns` receives, per source table, the scanned column that is the key itself; empty when
// some scan of that table computes the key or reads it from another column.
// With `lookups`, an input that carries the key may also group by it, number rows within partitions
// finer than it, and LEFT or INNER join a lookup: an input that is linear in a join column of its own.
static bool IsLinearWindowInput(LogicalOperator &node, const CreateMVPlanFacts &facts,
                                unordered_set<TableIndex> &table_indexes, idx_t &scans, idx_t depth,
                                optional<ColumnBinding> key, case_insensitive_map_t<string> &key_columns,
                                LinearWindowLookups *lookups = nullptr) {
	if (depth > 256) {
		return false;
	}
	switch (node.type) {
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
		// Groups of one key aggregate only rows of that key.
		auto &aggregate = node.Cast<LogicalAggregate>();
		if (!lookups || !key || node.children.size() != 1 || aggregate.grouping_sets.size() > 1 ||
		    !aggregate.grouping_functions.empty() || key->table_index != aggregate.group_index ||
		    key->column_index >= aggregate.groups.size() || !AllRowLocalDeterministic(aggregate.groups) ||
		    !table_indexes.insert(aggregate.group_index).second ||
		    !table_indexes.insert(aggregate.aggregate_index).second) {
			return false;
		}
		for (auto &expression : aggregate.expressions) {
			if (expression->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
				return false;
			}
			auto &function = expression->Cast<BoundAggregateExpression>();
			if (function.GetOrderBys() || !AllRowLocalDeterministic(function.GetChildren()) ||
			    (function.GetFilter() && !IsRowLocalDeterministicExpression(*function.GetFilter()))) {
				return false;
			}
			if (function.Function().GetOrderDependent() == AggregateOrderDependent::ORDER_DEPENDENT) {
				auto *ref =
				    function.GetChildren().size() == 1 ? GetLocalIdentityRef(*function.GetChildren()[0]) : nullptr;
				LogicalGet *get = nullptr;
				ProjectionIndex index;
				if (!lookups->exact_sum_input || !lookups->exact_sum_input->empty() ||
				    function.Function().GetName().GetIdentifierName() != "sum" || !ref ||
				    ref->GetReturnType().id() != LogicalTypeId::DOUBLE ||
				    !ResolveBareBindingToGet(ref->Binding(), facts, get, index) ||
				    !GetLogicalGetColumnName(*get, index, *lookups->exact_sum_input)) {
					return false;
				}
			}
		}
		auto *ref = GetLocalIdentityRef(*aggregate.groups[key->column_index]);
		if (!ref) {
			return false;
		}
		key = ref->Binding();
		break;
	}
	case LogicalOperatorType::LOGICAL_PROJECTION: {
		auto &projection = node.Cast<LogicalProjection>();
		if (node.children.size() != 1 || !RegisterLinearProjection(projection, facts, table_indexes)) {
			return false;
		}
		auto *ref =
		    key && key->table_index == projection.table_index && key->column_index < projection.expressions.size()
		        ? GetLocalIdentityRef(*projection.expressions[key->column_index])
		        : nullptr;
		key = ref ? optional<ColumnBinding>(ref->Binding()) : optional<ColumnBinding>();
		break;
	}
	case LogicalOperatorType::LOGICAL_FILTER: {
		if (node.children.size() != 1) {
			return false;
		}
		auto *ranked = node.children[0].get();
		while (ranked->children.size() == 1 && (ranked->type == LogicalOperatorType::LOGICAL_PROJECTION ||
		                                        ranked->type == LogicalOperatorType::LOGICAL_FILTER)) {
			ranked = ranked->children[0].get();
		}
		if (ranked->type != LogicalOperatorType::LOGICAL_WINDOW) {
			// Filtering the output of a proven keyed join cannot mix its keys.
			if ((ReadsWindow(node) && (!lookups || facts.ducklake_table_info.empty())) ||
			    !AllRowLocalDeterministic(node.expressions)) {
				return false;
			}
			break;
		}
		if (!GetLinearRowNumber(ranked->Cast<LogicalWindow>(), lookups != nullptr)) {
			// Column 0 of an aggregate window is not a row number.
			return false;
		}
		ColumnBinding row_number(ranked->Cast<LogicalWindow>().window_index, ProjectionIndex(0));
		for (auto &expression : node.expressions) {
			if (!expression || !KeepsFirstRowNumber(*expression, row_number, facts)) {
				return false;
			}
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_WINDOW: {
		auto &window = node.Cast<LogicalWindow>();
		auto *row_number = GetLinearRowNumber(window, lookups != nullptr);
		if (!key || node.children.size() != 1 || !table_indexes.insert(window.window_index).second) {
			return false;
		}
		if (lookups && lookups->shared_partition == &window) {
			break;
		}
		if (row_number ? std::none_of(row_number->Partitions().begin(), row_number->Partitions().end(),
		                              [&](const unique_ptr<Expression> &partition) {
			                              return partition->Cast<BoundColumnRefExpression>().Binding() == *key;
		                              })
		               : window.expressions.empty() ||
		                     !std::all_of(window.expressions.begin(), window.expressions.end(),
		                                  [&](const unique_ptr<Expression> &expression) {
			                                  return expression &&
			                                         IsKeyedPartitionAggregate(*expression, *key,
			                                                                   lookups && lookups->exact_sum_input &&
			                                                                       !facts.comparison_joins.empty());
		                                  })) {
			return false;
		}
		break;
	}
	case LogicalOperatorType::LOGICAL_DISTINCT:
		if (node.children.size() != 1 || node.Cast<LogicalDistinct>().distinct_type != DistinctType::DISTINCT) {
			return false;
		}
		break;
	case LogicalOperatorType::LOGICAL_UNION: {
		auto &setop = node.Cast<LogicalSetOperation>();
		if (!setop.setop_all || node.children.size() < 2 || !table_indexes.insert(setop.table_index).second) {
			return false;
		}
		for (auto &child : node.children) {
			auto bindings = child->GetColumnBindings();
			auto child_key = key && key->table_index == setop.table_index && key->column_index < bindings.size()
			                     ? optional<ColumnBinding>(bindings[key->column_index])
			                     : optional<ColumnBinding>();
			if (!IsLinearWindowInput(*child, facts, table_indexes, scans, depth + 1, child_key, key_columns, lookups)) {
				return false;
			}
		}
		return true;
	}
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN: {
		// A conjunct equating both inputs' keys joins rows of one key only with rows of that key. The
		// key must come from an input the join preserves: its NULL padding carries no source key.
		auto &join = node.Cast<LogicalComparisonJoin>();
		bool keeps_right = join.join_type == JoinType::INNER;
		if (!key || node.children.size() != 2 || !node.expressions.empty() ||
		    (!keeps_right && join.join_type != JoinType::LEFT && join.join_type != JoinType::SEMI &&
		     join.join_type != JoinType::ANTI)) {
			return false;
		}
		optional<ColumnBinding> left_key;
		optional<ColumnBinding> right_key;
		// The first other conjunct that equates a column of each input.
		optional<ColumnBinding> spine_column;
		optional<ColumnBinding> lookup_key;
		bool matches_null = false;
		for (auto &condition : join.conditions) {
			if (!condition.IsComparison() || !IsRowLocalDeterministicExpression(condition.GetLHS()) ||
			    !IsRowLocalDeterministicExpression(condition.GetRHS())) {
				return false;
			}
			auto *left = GetLocalIdentityRef(condition.GetLHS());
			auto *right = GetLocalIdentityRef(condition.GetRHS());
			// Plain columns of one tie-safe type compare without a cast or a collation.
			if (left_key || !left || !right || left->GetReturnType() != right->GetReturnType() ||
			    !IsGroupScopeTieSafeType(left->GetReturnType()) ||
			    (condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL &&
			     condition.GetComparisonType() != ExpressionType::COMPARE_NOT_DISTINCT_FROM)) {
				continue;
			}
			if (left->Binding() != *key && !(keeps_right && right->Binding() == *key)) {
				if (!spine_column) {
					spine_column = left->Binding();
					lookup_key = right->Binding();
					matches_null = condition.GetComparisonType() == ExpressionType::COMPARE_NOT_DISTINCT_FROM;
				}
				continue;
			}
			left_key = left->Binding();
			right_key = right->Binding();
		}
		if (left_key) {
			if (!IsLinearWindowInput(*node.children[0], facts, table_indexes, scans, depth + 1, left_key, key_columns,
			                         lookups)) {
				return false;
			}
			// A source row below an input the join pads with NULLs does not name every row that reads it.
			const bool preserved = lookups && lookups->preserved;
			if (lookups) {
				lookups->preserved = preserved && keeps_right;
			}
			bool linear = IsLinearWindowInput(*node.children[1], facts, table_indexes, scans, depth + 1, right_key,
			                                  key_columns, lookups);
			if (lookups) {
				lookups->preserved = preserved;
			}
			return linear;
		}
		// The key must stay on the preserved input. Either input of an inner join can carry it.
		auto *spine = node.children[0].get();
		auto *lookup = node.children[1].get();
		if (keeps_right && !facts.ducklake_table_info.empty() && VectorContains(lookup->GetColumnBindings(), *key)) {
			std::swap(spine, lookup);
			std::swap(spine_column, lookup_key);
		}
		case_insensitive_map_t<string> lookup_columns;
		if (!lookups || (!spine_column && (facts.ducklake_table_info.empty() || keeps_right)) ||
		    (!keeps_right && join.join_type != JoinType::LEFT) || !VectorContains(spine->GetColumnBindings(), *key) ||
		    !IsLinearWindowInput(*spine, facts, table_indexes, scans, depth + 1, key, key_columns, lookups) ||
		    !IsLinearWindowInput(*lookup, facts, table_indexes, scans, depth + 1, lookup_key, lookup_columns)) {
			return false;
		}
		if (!spine_column) {
			// A dimension joined on an expression has no inverse key. Leave its scan
			// unfiltered and require it to be unchanged at refresh. It must not also
			// occur under another alias that the keyed repair would filter.
			return lookup_columns.size() == 1 &&
			       std::count_if(facts.source_occurrences.begin(), facts.source_occurrences.end(),
			                     [&](const auto &occurrence) {
				                     return StringUtil::CIEquals(occurrence.table, lookup_columns.begin()->first);
			                     }) == 1;
		}
		for (auto &column : lookup_columns) {
			if (column.second.empty()) {
				return false;
			}
			lookups->lookups.push_back({column.first, column.second, *spine_column, matches_null});
		}
		return true;
	}
	case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
		// Constant rows never change; their keys are recomputed on every refresh.
		return node.children.empty();
	case LogicalOperatorType::LOGICAL_GET: {
		auto &get = node.Cast<LogicalGet>();
		scans++;
		auto occurrence = facts.occurrence_by_index.find(get.table_index);
		if (!node.children.empty() || !node.expressions.empty() ||
		    LookupOperator(facts.gets_by_index, get.table_index) != &get ||
		    occurrence == facts.occurrence_by_index.end() || !table_indexes.insert(get.table_index).second) {
			return false;
		}
		string column;
		if (!key || key->table_index != get.table_index || !GetLogicalGetColumnName(get, key->column_index, column)) {
			column.clear();
		}
		auto entry = key_columns.emplace(occurrence->second.table, column);
		if (!entry.second && !StringUtil::CIEquals(entry.first->second, column)) {
			entry.first->second.clear();
		}
		if (lookups && !column.empty()) {
			lookups->spine_scans[get.table_index] = column;
			if (!lookups->preserved) {
				lookups->nullable_scans.insert(get.table_index);
			}
		}
		return true;
	}
	default:
		return false;
	}
	return IsLinearWindowInput(*node.children[0], facts, table_indexes, scans, depth + 1, key, key_columns, lookups);
}

// The output column that is the partition key of the first window below the output, when that window is
// a ROW_NUMBER over one plain column and exactly one visible output column passes the key through.
static string TopWindowOutputKey(const CreateMVPlanFacts &facts, const vector<string> &output_names) {
	LogicalOperator *top = facts.first_projection;
	while (top->type != LogicalOperatorType::LOGICAL_WINDOW && top->children.size() == 1) {
		top = top->children[0].get();
	}
	auto *row_number =
	    top->type == LogicalOperatorType::LOGICAL_WINDOW ? GetLinearRowNumber(top->Cast<LogicalWindow>()) : nullptr;
	ColumnBinding partition;
	if (row_number) {
		partition = row_number->Partitions()[0]->Cast<BoundColumnRefExpression>().Binding();
	} else if (!facts.ducklake_table_info.empty() && facts.windows.size() > 1 &&
	           top->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		// When each ranking is a lookup, try the exposed key of the first
		// LEFT JOIN. IsLinearWindowInput must still prove every input.
		while (top->children[0]->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
			top = top->children[0].get();
		}
		auto &join = top->Cast<LogicalComparisonJoin>();
		if (join.join_type != JoinType::LEFT || join.conditions.size() != 1 || !join.conditions[0].IsComparison()) {
			return "";
		}
		auto *key = GetLocalIdentityRef(join.conditions[0].GetLHS());
		if (!key) {
			return "";
		}
		partition = key->Binding();
	} else {
		return "";
	}
	if (!ChaseIdentityBinding(partition, facts, LINEAR_BINDING_DEPTH)) {
		return "";
	}
	string output_col;
	for (idx_t i = 0; i < output_names.size() && i < facts.first_projection->expressions.size(); i++) {
		ColumnBinding output(facts.first_projection->table_index, ProjectionIndex(i));
		if (ChaseIdentityBinding(output, facts, LINEAR_BINDING_DEPTH) && output == partition) {
			if (!output_col.empty()) {
				return "";
			}
			output_col = output_names[i];
		}
	}
	return output_col;
}

// One LOOKUP op per lookup: the keys of the current rows of the scan that supplies the join value. The
// scan must carry that value and the key unchanged. A NULL-padded row can never match an ordinary equality.
static bool AddLookupLineageOps(const CreateMVPlanFacts &facts, const LinearWindowLookups &lookups,
                                const string &output_col, vector<RefreshMetadata::WindowPartitionLineageOp> &out) {
	auto pending = lookups.lookups;
	for (idx_t i = 0; i < pending.size(); ++i) {
		auto lookup = pending[i];
		auto binding = lookup.spine_column;
		LogicalGet *get = nullptr;
		bool expanded_union = false;
		for (idx_t depth = 0; depth < LINEAR_BINDING_DEPTH && !get; depth++) {
			if (!ChaseIdentityBinding(binding, facts, LINEAR_BINDING_DEPTH)) {
				return false;
			}
			get = LookupOperator(facts.gets_by_index, binding.table_index);
			if (get) {
				break;
			}
			// Each UNION ALL arm can supply the lookup value for a ranked key.
			if (auto *setop = LookupOperator(facts.setops_by_index, binding.table_index)) {
				if (facts.ducklake_table_info.empty() || !setop->setop_all ||
				    setop->type != LogicalOperatorType::LOGICAL_UNION || setop->children.empty()) {
					return false;
				}
				for (auto &child : setop->children) {
					auto columns = child->GetColumnBindings();
					if (binding.column_index >= columns.size()) {
						return false;
					}
					lookup.spine_column = columns[binding.column_index];
					pending.push_back(lookup);
				}
				expanded_union = true;
				break;
			}
			// A GROUP BY column is the grouped value itself.
			auto aggregate =
			    std::find_if(facts.aggregates.begin(), facts.aggregates.end(), [&](const LogicalAggregate *candidate) {
				    return candidate->group_index == binding.table_index;
			    });
			auto *group = aggregate != facts.aggregates.end() && binding.column_index < (*aggregate)->groups.size()
			                  ? GetLocalIdentityRef(*(*aggregate)->groups[binding.column_index])
			                  : nullptr;
			if (!group) {
				return false;
			}
			binding = group->Binding();
		}
		if (expanded_union) {
			continue;
		}
		auto spine = get ? lookups.spine_scans.find(get->table_index) : lookups.spine_scans.end();
		auto occurrence = get ? facts.occurrence_by_index.find(get->table_index) : facts.occurrence_by_index.end();
		RefreshMetadata::WindowPartitionLineageOp op;
		if (spine == lookups.spine_scans.end() || occurrence == facts.occurrence_by_index.end() ||
		    (lookups.nullable_scans.count(get->table_index) &&
		     (lookup.matches_null || facts.ducklake_table_info.empty())) ||
		    !GetLogicalGetColumnName(*get, binding.column_index, op.lookup_col)) {
			return false;
		}
		op.kind = WindowLineageKind::LOOKUP;
		op.output_col = output_col;
		op.source = lookup.source;
		op.source_col = lookup.source_col;
		op.lookup = occurrence->second.table;
		op.lookup_out = spine->second;
		op.null_safe = true;
		if (std::none_of(out.begin(), out.end(), [&](const RefreshMetadata::WindowPartitionLineageOp &other) {
			    return other.kind == op.kind && StringUtil::CIEquals(other.source, op.source) &&
			           StringUtil::CIEquals(other.source_col, op.source_col) &&
			           StringUtil::CIEquals(other.lookup, op.lookup) &&
			           StringUtil::CIEquals(other.lookup_col, op.lookup_col) &&
			           StringUtil::CIEquals(other.lookup_out, op.lookup_out);
		    })) {
			out.push_back(std::move(op));
		}
	}
	return !lookups.lookups.empty();
}

// How the projections above an unpartitioned ROW_NUMBER use it: `rank_columns` maps the columns of
// `rank_table` that are the rank itself, under at most one cast, to whether that cast is a TRY_CAST.
// False when an expression reads the rank in any other way.
static bool PassRankThroughProjection(const LogicalProjection &projection, TableIndex &rank_table,
                                      unordered_map<idx_t, bool> &rank_columns, bool &rank_is_cast) {
	auto rank_use = [&](const Expression &expr) -> optional<bool> {
		auto *ref = expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF
		                ? &expr.Cast<BoundColumnRefExpression>()
		                : nullptr;
		if (!ref || ref->Depth() != 0 || ref->Binding().table_index != rank_table) {
			return {};
		}
		auto entry = rank_columns.find(ref->Binding().column_index.GetIndex());
		return entry == rank_columns.end() ? optional<bool>() : optional<bool>(entry->second);
	};
	unordered_map<idx_t, bool> passed;
	bool cast_here = false;
	for (idx_t i = 0; i < projection.expressions.size(); i++) {
		const Expression *expr = projection.expressions[i].get();
		bool is_cast = BoundCastExpression::IsCast(*expr);
		bool try_cast = false;
		if (is_cast) {
			auto &cast = expr->Cast<BoundFunctionExpression>();
			try_cast = BoundCastExpression::IsTryCast(cast);
			expr = &BoundCastExpression::Child(cast);
		}
		if (auto use = rank_use(*expr)) {
			if (is_cast && rank_is_cast) {
				return false;
			}
			cast_here = cast_here || is_cast;
			passed[i] = *use || try_cast;
			continue;
		}
		bool reads_rank = false;
		ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
		    *projection.expressions[i],
		    [&](const BoundColumnRefExpression &ref) { reads_rank = reads_rank || rank_use(ref).has_value(); });
		if (reads_rank) {
			return false;
		}
	}
	rank_is_cast = rank_is_cast || cast_here;
	rank_table = projection.table_index;
	rank_columns = std::move(passed);
	return true;
}

// FULL JOIN pads either side with NULL on a miss. Only the coalesced pair of equal
// join keys therefore identifies both unmatched rows and matches after ranking.
static bool RankedFullJoinInputs(const CreateMVPlanFacts &facts, const Expression &output,
                                 unordered_set<TableIndex> &indexes, idx_t &scans,
                                 case_insensitive_map_t<string> &columns) {
	auto &join = *facts.comparison_joins.front();
	if (join.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN || join.conditions.size() != 1 ||
	    !join.expressions.empty() || join.children.size() != 2 || facts.windows.size() != 2 ||
	    facts.source_occurrences.size() != 2) {
		return false;
	}
	for (auto *parent = facts.positions.at(&join).parent; parent; parent = facts.positions.at(parent).parent) {
		if (parent->type == LogicalOperatorType::LOGICAL_CREATE_TABLE) {
			break;
		}
		if ((parent->type != LogicalOperatorType::LOGICAL_PROJECTION &&
		     parent->type != LogicalOperatorType::LOGICAL_FILTER) ||
		    !AllRowLocalDeterministic(parent->expressions)) {
			return false;
		}
	}
	auto &condition = join.conditions.front();
	auto &value = WindowKeyExpression(output, facts);
	if (!condition.IsComparison() || condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL ||
	    value.GetExpressionType() != ExpressionType::OPERATOR_COALESCE ||
	    !IsGroupScopeTieSafeType(value.GetReturnType())) {
		return false;
	}
	auto &keys = value.Cast<BoundOperatorExpression>().GetChildren();
	if (keys.size() != 2) {
		return false;
	}
	column_binding_set_t pair;
	for (auto &expr : keys) {
		auto *ref = GetLocalIdentityRef(*expr);
		if (!ref) {
			return false;
		}
		auto binding = ref->Binding();
		if (!ChaseIdentityBinding(binding, facts, LINEAR_BINDING_DEPTH) || !pair.insert(binding).second) {
			return false;
		}
	}
	for (idx_t side = 0; side < 2; side++) {
		auto *ref = GetLocalIdentityRef(side ? condition.GetRHS() : condition.GetLHS());
		if (!ref || ref->GetReturnType() != value.GetReturnType()) {
			return false;
		}
		auto binding = ref->Binding();
		if (!ChaseIdentityBinding(binding, facts, LINEAR_BINDING_DEPTH) || !pair.erase(binding) ||
		    !IsLinearWindowInput(*join.children[side], facts, indexes, scans, 0, ref->Binding(), columns)) {
			return false;
		}
	}
	return true;
}

// A daily fact joins two summaries of one DuckLake source. Require an
// aggregate on each side so every SUM sees at most the source multiplicity.
static LogicalAggregate *WindowGroupBelow(LogicalOperator *node) {
	while (node->children.size() == 1 && node->type != LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
		node = node->children.front().get();
	}
	return node->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY ? &node->Cast<LogicalAggregate>()
	                                                                         : nullptr;
}

static bool IsJoinedGroupPair(const CreateMVPlanFacts &facts) {
	if (facts.ducklake_table_info.empty() || facts.aggregates.size() != 2 || facts.comparison_joins.size() != 1 ||
	    !facts.setops_by_index.empty() || facts.source_occurrences.size() != 2 ||
	    !StringUtil::CIEquals(facts.source_occurrences.front().table, facts.source_occurrences.back().table)) {
		return false;
	}
	auto &join = *facts.comparison_joins.front();
	return join.join_type == JoinType::LEFT && join.children.size() == 2 && WindowGroupBelow(join.children[0].get()) &&
	       WindowGroupBelow(join.children[1].get());
}

// The same two grouped arms occur without a rank. The preserved key must be
// exposed unchanged, group both scans and be equated by the join. Keep
// CURRENT_DIFF as the fallback when the DOUBLE sum cannot be proved exact.
void SetJoinedGroupScope(const CreateMVPlanFacts &facts, const vector<string> &names,
                         const vector<string> &group_columns, RefreshMetadata::GroupRecomputeSourceOccurrence &source) {
	if (!facts.root || !facts.first_projection || !facts.windows.empty() || !IsJoinedGroupPair(facts)) {
		return;
	}
	for (auto *group : facts.aggregates) {
		if (!group->grouping_sets.empty() && group->grouping_sets.front().size() != group->groups.size()) {
			return;
		}
		for (auto &expr : group->groups) {
			if (!IsGroupScopeTieSafeType(expr->GetReturnType())) {
				return;
			}
		}
	}
	auto *root = SelectRoot(facts.root);
	if (root != facts.first_projection) {
		return;
	}
	auto bindings = root->GetColumnBindings();
	for (idx_t i = 0; i < bindings.size() && i < names.size(); i++) {
		if (!VectorContains(group_columns, names[i]) || !root->expressions[i]->GetReturnType().IsIntegral()) {
			continue;
		}
		LinearWindowLookups scope;
		unordered_set<TableIndex> inputs;
		idx_t scans = 0;
		case_insensitive_map_t<string> columns;
		string sum_input;
		scope.exact_sum_input = &sum_input;
		if (IsLinearWindowInput(*root, facts, inputs, scans, 0, bindings[i], columns, &scope) &&
		    scans == source.count && scope.lookups.empty() && !sum_input.empty() &&
		    StringUtil::CIEquals(columns[source.table_name], names[i])) {
			// Each proof holds independently for both grouped inputs. Their
			// intersection keeps a change to a common (or NULL) first key local.
			if (source.exact_sum_input.empty()) {
				source.source_key = names[i];
				source.exact_sum_input = std::move(sum_input);
			} else if (sum_input == source.exact_sum_input) {
				source.additional_keys.push_back(names[i]);
			}
		}
	}
}

// Monthly facts group one input, optionally after a per-entity winner.
// Daily facts join two summaries. ORDER BY must identify every visible group. The last visible leading group key
// scopes the repair. For equal prefixes even hidden sort fields retain their
// relative order in the local (or stored) row number.
static bool GroupedRankLineage(const CreateMVPlanFacts &facts, const vector<string> &names, LogicalWindow &outer,
                               const BoundWindowExpression &ranking, RefreshMetadata::WindowGlobalRank rank,
                               RefreshMetadata::WindowPartitionLineage &lineage) {
	auto *join = facts.comparison_joins.empty() ? nullptr : facts.comparison_joins.front();
	auto &group = join ? *WindowGroupBelow(join->children[0].get()) : *facts.aggregates.front();
	auto *right = join ? WindowGroupBelow(join->children[1].get()) : nullptr;
	// In the joined shape the date is constant and right-side groups can
	// match through COALESCE. Only their ordered measures may reach the output.
	if (right) {
		auto &date = WindowKeyExpression(*ranking.OrderBy().front().expression, facts);
		if (date.GetReturnType().id() != LogicalTypeId::DATE || !date.IsFoldable() ||
		    std::any_of(facts.first_projection->expressions.begin(), facts.first_projection->expressions.end(),
		                [&](const auto &expr) { return ReadsScan(*expr, facts, right->group_index); })) {
			return false;
		}
	}
	if (ranking.OrderBy().size() != group.groups.size() + (right ? 1 + right->expressions.size() : 0) ||
	    (!group.grouping_sets.empty() && group.grouping_sets.front().size() != group.groups.size()) ||
	    (right && !right->grouping_sets.empty() && right->grouping_sets.front().size() != right->groups.size())) {
		return false;
	}
	column_binding_set_t seen;
	optional<ColumnBinding> key;
	bool visible_prefix = true;
	for (idx_t pos = right ? 1 : 0; pos < ranking.OrderBy().size(); pos++) {
		auto &order = ranking.OrderBy()[pos];
		auto *ref = GetLocalIdentityRef(*order.expression);
		if (!ref || !IsGroupScopeTieSafeType(ref->GetReturnType())) {
			return false;
		}
		auto binding = ref->Binding();
		if (!ChaseIdentityBinding(binding, facts, LINEAR_BINDING_DEPTH) || !seen.insert(binding).second) {
			return false;
		}
		if (right && pos > group.groups.size()) {
			if (binding.table_index != right->aggregate_index || binding.column_index >= right->expressions.size()) {
				return false;
			}
			continue;
		}
		if (binding.table_index != group.group_index || binding.column_index >= group.groups.size()) {
			return false;
		}
		if (!visible_prefix) {
			continue;
		}
		visible_prefix = false;
		if (order.type != OrderType::ASCENDING || order.null_order != OrderByNullType::NULLS_FIRST ||
		    !ref->GetReturnType().IsIntegral()) {
			continue;
		}
		for (idx_t i = 0; i < names.size(); i++) {
			ColumnBinding output(facts.first_projection->table_index, ProjectionIndex(i));
			if (!ChaseIdentityBinding(output, facts, LINEAR_BINDING_DEPTH) || output != binding) {
				continue;
			}
			if (IncrementalTableNames::IsInternalColumn(names[i]) ||
			    std::count_if(names.begin(), names.end(),
			                  [&](const string &n) { return StringUtil::CIEquals(n, names[i]); }) != 1) {
				return false;
			}
			visible_prefix = !join;
			rank.group_order.push_back(names[i]);
			key = ref->Binding();
			break;
		}
	}
	if (!key) {
		return false;
	}
	rank.key_col = rank.group_order.back();
	auto &source = facts.source_occurrences.front().table;
	LinearWindowLookups scope;
	string sum_input;
	scope.exact_sum_input = &sum_input;
	case_insensitive_map_t<string> shared;
	for (auto *window : facts.windows) {
		if (window == &outer) {
			continue;
		}
		auto *winner = GetLinearRowNumber(*window, true);
		if (!winner || scope.shared_partition || winner->OrderBy().empty()) {
			return false;
		}
		auto &entity = *winner->Partitions().front();
		unordered_set<TableIndex> inputs;
		idx_t scans = 0;
		LinearWindowLookups peers;
		if (!IsGroupScopeTieSafeType(entity.GetReturnType()) ||
		    !IsLinearWindowInput(*window, facts, inputs, scans, 0, entity.Cast<BoundColumnRefExpression>().Binding(),
		                         shared, &peers) ||
		    scans != 1 || shared[source].empty()) {
			return false;
		}
		scope.shared_partition = window;
	}
	unordered_set<TableIndex> inputs;
	idx_t scans = 0;
	case_insensitive_map_t<string> columns;
	if (!IsLinearWindowInput(*outer.children[0], facts, inputs, scans, 0, key, columns, &scope) ||
	    scans != facts.source_occurrences.size() || !scope.lookups.empty() || columns[source].empty()) {
		return false;
	}
	lineage = RefreshMetadata::WindowPartitionLineage();
	RefreshMetadata::WindowPartitionLineageOp op;
	op.kind = WindowLineageKind::LINEAR;
	op.output_col = rank.key_col;
	op.source = source;
	op.source_col = columns[source];
	lineage.ops.push_back(op);
	if (scope.shared_partition) {
		// A moved winner can change the old group and the new group. Include
		// all competitors of entities contributing to either group.
		op.kind = WindowLineageKind::LOOKUP;
		op.lookup_out = op.source_col;
		op.source_col = op.lookup_col = shared[source];
		op.lookup = source;
		op.null_safe = true;
		lineage.ops.push_back(op);
	}
	lineage.proven_columns = vector<string> {rank.key_col};
	lineage.global_rank = std::move(rank);
	lineage.exact_sum_input = std::move(sum_input);
	lineage.keyed_sources = join != nullptr;
	return true;
}

bool BuildLinearWindowPartitionLineageOps(const CreateMVPlanFacts &facts, const vector<string> &partition_columns,
                                          const vector<string> &output_names,
                                          RefreshMetadata::WindowPartitionLineage &lineage, bool global_rank,
                                          vector<string> *lookup_scope) {
	auto decline = [](const char *reason) {
		OPENIVM_DEBUG_PRINT("[LINEAR WINDOW] lineage declined: %s\n", reason);
		return false;
	};
	vector<RefreshMetadata::WindowPartitionLineageOp> out;
	// Joins leave no single window to start from; the key is followed from the output instead.
	const bool ranked_union = lookup_scope && !facts.ducklake_table_info.empty() && facts.comparison_joins.empty() &&
	                          !facts.setops_by_index.empty() && facts.windows.size() == 3 && facts.aggregates.empty();
	const bool keyed_joins = !facts.comparison_joins.empty() || ranked_union;
	const bool joined_groups = facts.windows.size() == 1 && IsJoinedGroupPair(facts);
	const bool grouped_rank =
	    global_rank &&
	    (joined_groups || (!facts.ducklake_table_info.empty() && facts.aggregates.size() == 1 &&
	                       facts.source_occurrences.size() == 1 && facts.setops_by_index.empty() && !keyed_joins));
	if (!facts.root || !facts.first_projection || (!global_rank && !lookup_scope && partition_columns.size() != 1) ||
	    facts.source_occurrences.empty() || (!keyed_joins && (lookup_scope || !facts.outer_joins.empty())) ||
	    (!lookup_scope && !grouped_rank && !facts.aggregates.empty())) {
		return decline("unsupported plan shape");
	}
	unordered_set<TableIndex> table_indexes;
	LogicalOperator *top = facts.first_projection;
	// The operator the linear proof starts from: the output, or the input of the global rank.
	LogicalOperator *node = facts.root;
	if (node->type == LogicalOperatorType::LOGICAL_CREATE_TABLE) {
		if (node->children.size() != 1) {
			return decline("CREATE has no unique input");
		}
		node = node->children[0].get();
	}
	if (node != facts.first_projection) {
		return decline("root does not expose the top projection");
	}
	if (keyed_joins && !grouped_rank) {
		if (global_rank) {
			return decline("a joined window needs a partition key");
		}
		auto output_col = partition_columns.empty() ? TopWindowOutputKey(facts, output_names)
		                                            : RefreshMetadata::ParseWindowColumn(partition_columns[0]).first;
		auto output = std::find_if(output_names.begin(), output_names.end(),
		                           [&](const string &name) { return StringUtil::CIEquals(name, output_col); });
		if (output == output_names.end() || IncrementalTableNames::IsInternalColumn(output_col) ||
		    std::count_if(output_names.begin(), output_names.end(),
		                  [&](const string &name) { return StringUtil::CIEquals(name, output_col); }) != 1) {
			return decline("joined windows need one visible partition key");
		}
		ColumnBinding output_key(facts.first_projection->table_index,
		                         ProjectionIndex(static_cast<idx_t>(output - output_names.begin())));
		idx_t scans = 0;
		case_insensitive_map_t<string> key_columns;
		LinearWindowLookups lookups;
		string sum_input;
		if (joined_groups) {
			lookups.exact_sum_input = &sum_input;
		}
		case_insensitive_map_t<string> shared_columns;
		if (ranked_union) {
			// A ranked union counts peers by one key, then chooses a winner by
			// another. Prove the input below the count is linear in BOTH keys.
			for (auto *window : facts.windows) {
				if (GetLinearRowNumber(*window, true)) {
					continue;
				}
				if (lookups.shared_partition || window->expressions.size() != 1) {
					return false;
				}
				auto &expr = window->expressions.front()->Cast<BoundWindowExpression>();
				auto *ref = expr.Partitions().size() == 1 ? GetLocalIdentityRef(*expr.Partitions()[0]) : nullptr;
				unordered_set<TableIndex> seen;
				idx_t inputs = 0;
				LinearWindowLookups peers;
				if (!ref || !IsGroupScopeTieSafeType(ref->GetReturnType()) ||
				    !IsKeyedPartitionAggregate(expr, ref->Binding()) ||
				    !IsLinearWindowInput(*window, facts, seen, inputs, 0, ref->Binding(), shared_columns, &peers) ||
				    inputs != facts.source_occurrences.size()) {
					return false;
				}
				lookups.shared_partition = window;
			}
			if (!lookups.shared_partition) {
				return false;
			}
		}
		bool full_pair = !facts.ducklake_table_info.empty() && !lookup_scope && facts.comparison_joins.size() == 1 &&
		                 facts.comparison_joins.front()->join_type == JoinType::OUTER;
		bool linear = full_pair ? output_key.column_index < top->expressions.size() &&
		                              RankedFullJoinInputs(facts, *top->expressions[output_key.column_index],
		                                                   table_indexes, scans, key_columns)
		                        : IsLinearWindowInput(*node, facts, table_indexes, scans, 0, output_key, key_columns,
		                                              lookup_scope ? &lookups : nullptr);
		if (!linear || scans != facts.source_occurrences.size()) {
			return decline("rows of one output key read source rows of other keys");
		}
		// A join of delta rows names only keys changed on both sides, so each source names its own.
		for (auto &occurrence : facts.source_occurrences) {
			auto source_col = key_columns.find(occurrence.table);
			if (source_col == key_columns.end()) {
				// Only lookups scan this source.
				continue;
			}
			if (source_col->second.empty()) {
				return decline("a joined source does not scan the key as one plain column");
			}
			if (std::none_of(out.begin(), out.end(), [&](const RefreshMetadata::WindowPartitionLineageOp &op) {
				    return StringUtil::CIEquals(op.source, occurrence.table);
			    })) {
				out.emplace_back();
				out.back().output_col = output_col;
				out.back().source = occurrence.table;
				out.back().source_col = source_col->second;
			}
		}
		if (ranked_union) {
			// A change on any arm affects the owners of its old and new peer
			// groups on every arm. The same lookups retain their competitors.
			auto owners = out;
			for (auto &changed : owners) {
				if (shared_columns[changed.source].empty()) {
					return false;
				}
				for (auto &owner : owners) {
					auto op = changed;
					op.kind = WindowLineageKind::LOOKUP;
					op.source_col = shared_columns[changed.source];
					op.lookup = owner.source;
					op.lookup_col = shared_columns[owner.source];
					op.lookup_out = owner.source_col;
					op.null_safe = true;
					out.push_back(std::move(op));
				}
			}
			*lookup_scope = {RefreshMetadata::SerializeWindowColumn(output_col, output_col)};
		} else if (lookup_scope) {
			if (joined_groups) {
				if (out.size() != 1 || !lookups.lookups.empty()) {
					return decline("both summaries must read the same source key");
				}
			} else if (!AddLookupLineageOps(facts, lookups, output_col, out)) {
				return decline("no lookup reads its join value from a preserved keyed scan");
			}
			*lookup_scope = {RefreshMetadata::SerializeWindowColumn(output_col, output_col)};
		}
		lineage = RefreshMetadata::WindowPartitionLineage();
		lineage.ops = std::move(out);
		lineage.proven_columns = vector<string> {output_col};
		lineage.exact_sum_input = std::move(sum_input);
		lineage.keyed_sources = true;
		return true;
	}
	RefreshMetadata::WindowGlobalRank rank;
	optional<ColumnBinding> rank_key;
	if (global_rank) {
		vector<LogicalProjection *> projections;
		while (top->type == LogicalOperatorType::LOGICAL_PROJECTION && top->children.size() == 1) {
			projections.push_back(&top->Cast<LogicalProjection>());
			top = top->children[0].get();
		}
		auto *ranking = top->type == LogicalOperatorType::LOGICAL_WINDOW && top->children.size() == 1
		                    ? GetSingleRowNumber(top->Cast<LogicalWindow>())
		                    : nullptr;
		if (!ranking || !ranking->Partitions().empty() || !ranking->GetChildren().empty() ||
		    !ranking->ArgOrders().empty() || ranking->Filter() || ranking->StartExpr() || ranking->EndExpr() ||
		    ranking->OrderBy().empty() || (joined_groups && ranking->OrderBy().size() < 2) ||
		    (!grouped_rank && ranking->OrderBy().size() != 1)) {
			return decline("no unpartitioned ROW_NUMBER directly under the output projections");
		}
		auto &order = ranking->OrderBy()[joined_groups ? 1 : 0];
		auto *order_ref = GetLocalIdentityRef(*order.expression);
		// Ordering a numeric key does not depend on a collation.
		if (!order_ref || !order_ref->GetReturnType().IsNumeric() || order.type == OrderType::ORDER_DEFAULT ||
		    order.type == OrderType::INVALID || order.null_order == OrderByNullType::ORDER_DEFAULT ||
		    order.null_order == OrderByNullType::INVALID) {
			return decline("global rank is not ordered by one numeric column");
		}
		rank.descending = order.type == OrderType::DESCENDING;
		rank.nulls_first = order.null_order == OrderByNullType::NULLS_FIRST;
		rank_key = order_ref->Binding();
		if (!ChaseIdentityBinding(*rank_key, facts, LINEAR_BINDING_DEPTH)) {
			return decline("cannot resolve the global rank order binding");
		}
		auto rank_table = top->Cast<LogicalWindow>().window_index;
		unordered_map<idx_t, bool> rank_columns {{0, false}};
		bool rank_is_cast = false;
		for (auto projection = projections.rbegin(); projection != projections.rend(); ++projection) {
			if (!RegisterLinearProjection(**projection, facts, table_indexes) ||
			    !PassRankThroughProjection(**projection, rank_table, rank_columns, rank_is_cast)) {
				return decline("an output expression computes on the global rank");
			}
		}
		if (rank_columns.size() != 1 || rank_columns.begin()->first >= output_names.size() ||
		    IncrementalTableNames::IsInternalColumn(output_names[rank_columns.begin()->first]) ||
		    !table_indexes.insert(top->Cast<LogicalWindow>().window_index).second) {
			return decline("global rank is not exposed exactly once");
		}
		rank.rank_col = output_names[rank_columns.begin()->first];
		rank.try_cast = rank_columns.begin()->second;
		if (grouped_rank) {
			auto type = facts.first_projection->expressions[rank_columns.begin()->first]->GetReturnType().id();
			return (type == LogicalTypeId::BIGINT || type == LogicalTypeId::INTEGER) &&
			       GroupedRankLineage(facts, output_names, top->Cast<LogicalWindow>(), *ranking, std::move(rank),
			                          lineage);
		}
		node = top->children[0].get();
		top = node;
	}
	while (top->type != LogicalOperatorType::LOGICAL_WINDOW && top->children.size() == 1) {
		top = top->children[0].get();
	}
	if (top->type != LogicalOperatorType::LOGICAL_WINDOW) {
		return decline("no window on the output path");
	}
	auto &window = top->Cast<LogicalWindow>();
	auto *row_number_expr = GetLinearRowNumber(window);
	if (!row_number_expr) {
		return decline("window is not a single row-local ROW_NUMBER over one partition column");
	}
	auto &row_number = *row_number_expr;
	auto &partition_ref = row_number.Partitions()[0]->Cast<BoundColumnRefExpression>();
	auto partition_binding = partition_ref.Binding();
	if (!ChaseIdentityBinding(partition_binding, facts, LINEAR_BINDING_DEPTH)) {
		return decline("cannot resolve partition binding");
	}
	if (rank_key && *rank_key != partition_binding) {
		return decline("global rank is not ordered by the partition key");
	}

	// The visible key must be the partition value itself, proven by column binding rather than by name.
	auto &top_expressions = facts.first_projection->expressions;
	auto preserves_partition = [&](idx_t index) {
		if (index >= top_expressions.size() ||
		    top_expressions[index]->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			return false;
		}
		auto &output_ref = top_expressions[index]->Cast<BoundColumnRefExpression>();
		auto output_binding = output_ref.Binding();
		return output_ref.Depth() == 0 && ChaseIdentityBinding(output_binding, facts, LINEAR_BINDING_DEPTH) &&
		       output_binding == partition_binding;
	};
	string output_col;
	idx_t output_index = DConstants::INVALID_INDEX;
	if (global_rank) {
		for (idx_t i = 0; i < output_names.size(); i++) {
			if (preserves_partition(i)) {
				if (output_index != DConstants::INVALID_INDEX) {
					return decline("partition key is exposed more than once");
				}
				output_index = i;
			}
		}
		if (output_index == DConstants::INVALID_INDEX) {
			return decline("partition key is not exposed");
		}
		output_col = output_names[output_index];
		rank.key_col = output_col;
	} else {
		output_col = RefreshMetadata::ParseWindowColumn(partition_columns[0]).first;
		for (idx_t i = 0; i < output_names.size(); i++) {
			if (StringUtil::CIEquals(output_names[i], output_col)) {
				if (output_index != DConstants::INVALID_INDEX) {
					return decline("partition output name is ambiguous");
				}
				output_index = i;
			}
		}
	}
	if (output_col.empty() || IncrementalTableNames::IsInternalColumn(output_col)) {
		return decline("partition key is not visible");
	}
	if (std::count_if(output_names.begin(), output_names.end(),
	                  [&](const string &name) { return StringUtil::CIEquals(name, output_col); }) != 1 ||
	    !preserves_partition(output_index)) {
		return decline("partition output does not preserve the partition binding");
	}

	ColumnBinding row_number_binding(window.window_index, ProjectionIndex(0));
	// A global rank is a function of the key only when the partition keeps exactly its first row.
	bool unique_key = !global_rank;
	while (node != &window) {
		if (node->children.size() != 1) {
			return decline("non-unary operator above the window");
		}
		if (node->type == LogicalOperatorType::LOGICAL_PROJECTION) {
			if (!RegisterLinearProjection(node->Cast<LogicalProjection>(), facts, table_indexes)) {
				return decline("invalid or non-deterministic projection above the window");
			}
		} else if (node->type == LogicalOperatorType::LOGICAL_FILTER) {
			for (auto &expression : node->expressions) {
				if (!expression || !KeepsFirstRowNumber(*expression, row_number_binding, facts)) {
					return decline("filter can exclude row 1 of a partition");
				}
				unique_key = unique_key || KeepsFirstRowNumber(*expression, row_number_binding, facts, true);
			}
		} else {
			return decline("unsupported operator above the window");
		}
		node = node->children[0].get();
	}
	if (!unique_key) {
		return decline("global rank input can hold several rows of one key");
	}
	idx_t scans = 0;
	case_insensitive_map_t<string> key_columns;
	if (!table_indexes.insert(window.window_index).second || window.children.size() != 1 ||
	    !IsLinearWindowInput(*window.children[0], facts, table_indexes, scans, 0, partition_ref.Binding(),
	                         key_columns) ||
	    scans != facts.source_occurrences.size()) {
		return decline("window input is not linear over all source occurrences");
	}

	case_insensitive_set_t emitted;
	for (auto &occurrence : facts.source_occurrences) {
		if (!emitted.insert(occurrence.table).second) {
			continue;
		}
		RefreshMetadata::WindowPartitionLineageOp op;
		op.kind = WindowLineageKind::LINEAR;
		op.output_col = output_col;
		op.source = occurrence.table;
		op.source_col = key_columns[occurrence.table];
		out.push_back(std::move(op));
	}
	if (out.empty()) {
		return false;
	}
	// The visible key is the partition binding itself, so it is proven at the only window.
	lineage = RefreshMetadata::WindowPartitionLineage();
	lineage.ops = std::move(out);
	lineage.proven_columns = vector<string> {output_col};
	if (global_rank) {
		lineage.global_rank = std::move(rank);
	}
	return true;
}

// A nullable business key can share its rank-one partition with a fallback row.
// Only a direct pair from a single scan admits the bucket expansion at refresh.
static optional<pair<ColumnBinding, ColumnBinding>> NullableLatestPartition(const CreateMVPlanFacts &facts,
                                                                            const LogicalWindow &window) {
	auto *rank = GetSingleRowNumber(window);
	if (facts.ducklake_table_info.empty() || facts.windows.size() != 1 || !rank || rank->Partitions().size() != 1) {
		return {};
	}
	auto &part = WindowKeyExpression(*rank->Partitions().front(), facts);
	if (part.GetExpressionType() != ExpressionType::OPERATOR_COALESCE ||
	    !IsGroupScopeTieSafeType(part.GetReturnType())) {
		return {};
	}
	auto &args = part.Cast<BoundOperatorExpression>().GetChildren();
	if (args.size() != 2) {
		return {};
	}
	auto &primary = WindowKeyExpression(*args[0], facts);
	auto &fallback = WindowKeyExpression(*args[1], facts);
	if (primary.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF ||
	    fallback.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
		return {};
	}
	return make_pair(primary.Cast<BoundColumnRefExpression>().Binding(),
	                 fallback.Cast<BoundColumnRefExpression>().Binding());
}

bool BuildDerivedWindowKeys(ClientContext &context, const CreateMVPlanFacts &facts, const vector<string> &output_names,
                            vector<RefreshMetadata::WindowPartitionLineageOp> &keys) {
	auto decline = [&keys](const char *reason) {
		OPENIVM_DEBUG_PRINT("[DERIVED WINDOW KEY] declined: %s\n", reason);
		keys.clear();
		return false;
	};
	keys.clear();
	if (!facts.root || !facts.first_projection || facts.source_occurrences.size() != 1) {
		return decline("not one source under a top projection");
	}
	LogicalOperator *node = facts.root;
	if (node->type == LogicalOperatorType::LOGICAL_CREATE_TABLE && node->children.size() == 1) {
		node = node->children[0].get();
	}
	if (node != facts.first_projection) {
		return decline("root does not expose the top projection");
	}
	// Row-local projections and filters around windows over one scan: every output row reads only source
	// rows that share its value of each column all windows partition by.
	unordered_set<TableIndex> table_indexes;
	optional<column_binding_set_t> window_keys;
	optional<ColumnBinding> null_fallback;
	for (; node->type != LogicalOperatorType::LOGICAL_GET; node = node->children[0].get()) {
		if (node->children.size() != 1) {
			return decline("operator is not unary");
		}
		if (node->type == LogicalOperatorType::LOGICAL_PROJECTION) {
			if (!RegisterLinearProjection(node->Cast<LogicalProjection>(), facts, table_indexes)) {
				return decline("projection is not row-local and deterministic");
			}
		} else if (node->type == LogicalOperatorType::LOGICAL_FILTER) {
			if (!AllRowLocalDeterministic(node->expressions)) {
				return decline("filter is not row-local and deterministic");
			}
		} else if (node->type == LogicalOperatorType::LOGICAL_WINDOW) {
			for (auto &expression : node->expressions) {
				if (!expression || expression->GetExpressionClass() != ExpressionClass::BOUND_WINDOW) {
					return decline("window operator computes something other than a window");
				}
				column_binding_set_t partitions;
				if (auto pair = NullableLatestPartition(facts, node->Cast<LogicalWindow>())) {
					partitions.insert(pair->first);
					null_fallback = pair->second;
				}
				for (auto &partition : expression->Cast<BoundWindowExpression>().Partitions()) {
					auto *ref = GetLocalIdentityRef(*partition);
					auto binding = ref ? ref->Binding() : ColumnBinding();
					if (ref && ChaseIdentityBinding(binding, facts, LINEAR_BINDING_DEPTH)) {
						partitions.insert(binding);
					}
				}
				if (window_keys) {
					for (auto key = window_keys->begin(); key != window_keys->end();) {
						key = partitions.count(*key) ? std::next(key) : window_keys->erase(key);
					}
				} else {
					window_keys = std::move(partitions);
				}
			}
		} else {
			return decline("operator other than projection, filter and window");
		}
	}
	auto &get = node->Cast<LogicalGet>();
	auto occurrence = facts.occurrence_by_index.find(get.table_index);
	if (occurrence == facts.occurrence_by_index.end() || !window_keys || window_keys->empty()) {
		return decline("no scanned column partitions every window");
	}

	// Each output is rendered over the scan. It is a key when it reads one partition column and nothing else.
	const auto placeholder = SqlUtils::ColumnPlaceholder();
	optional<ColumnBinding> key;
	idx_t reads = 0;
	bool keyed = true;
	LptsExpressionRenderer::BindingResolver resolve;
	LptsExpressionRenderer renderer(context, SqlDialect::DUCKDB, [&](const ColumnBinding &binding, const char *where) {
		return resolve(binding, where);
	});
	resolve = [&](const ColumnBinding &binding, const char *) -> string {
		if (binding.table_index == get.table_index) {
			keyed = keyed && window_keys->count(binding) && (!key || *key == binding);
			key = binding;
			reads++;
			return string(placeholder);
		}
		auto *projection = LookupOperator(facts.projections_by_index, binding.table_index);
		// The chain is acyclic, so the rendering ends at the scan or at a window result.
		if (!keyed || !projection || !table_indexes.count(binding.table_index) ||
		    binding.column_index >= projection->expressions.size()) {
			keyed = false;
			return "NULL";
		}
		auto &expression = *projection->expressions[binding.column_index];
		auto rendered = renderer.ExpressionToAliasedString(expression);
		return GetLocalIdentityRef(expression) ? rendered : "(" + rendered + ")";
	};
	bool derived = false;
	auto &outputs = facts.first_projection->expressions;
	for (idx_t i = 0; i < outputs.size() && i < output_names.size(); i++) {
		key.reset();
		reads = 0;
		keyed = true;
		string rendered;
		try {
			rendered = renderer.ExpressionToAliasedString(*outputs[i]);
		} catch (const std::exception &) {
			continue;
		}
		RefreshMetadata::WindowPartitionLineageOp op;
		// A literal that spells the placeholder would be read as the column.
		auto placeholders =
		    (rendered.size() - StringUtil::Replace(rendered, placeholder, "").size()) / placeholder.size();
		if (!keyed || !key || placeholders != reads || IncrementalTableNames::IsInternalColumn(output_names[i]) ||
		    !GetLogicalGetColumnName(get, key->column_index, op.source_col)) {
			continue;
		}
		if (std::count_if(output_names.begin(), output_names.end(),
		                  [&](const string &name) { return StringUtil::CIEquals(name, output_names[i]); }) != 1) {
			return decline("a key output name is ambiguous");
		}
		op.output_col = output_names[i];
		op.source = occurrence->second.table;
		if (rendered != placeholder) {
			// The view may never evaluate the function on rows its filters drop. An error there is no key.
			op.source_cast = SqlUtils::BuildColumnExpressionSpec("TRY(" + rendered + ")");
			derived = true;
		}
		if (null_fallback) {
			if (get.table_index != null_fallback->table_index ||
			    !GetLogicalGetColumnName(get, null_fallback->column_index, op.null_fallback_col)) {
				return decline("fallback is not a column of the same input");
			}
			keys.push_back(std::move(op));
			return true;
		}
		keys.push_back(std::move(op));
	}
	// Plain keys alone are what the partition columns already record.
	return derived || decline("no output is a function of a partition column");
}

static bool ContainsTopK(const LogicalOperator &node) {
	return node.type == LogicalOperatorType::LOGICAL_TOP_N || node.type == LogicalOperatorType::LOGICAL_LIMIT ||
	       std::any_of(node.children.begin(), node.children.end(),
	                   [](const unique_ptr<LogicalOperator> &child) { return ContainsTopK(*child); });
}

static bool WindowNeedsTopKScope(const LogicalOperator &node, bool top_k_above) {
	top_k_above |= node.type == LogicalOperatorType::LOGICAL_TOP_N || node.type == LogicalOperatorType::LOGICAL_LIMIT;
	if (node.type == LogicalOperatorType::LOGICAL_WINDOW && (top_k_above || ContainsTopK(*node.children[0]))) {
		return true;
	}
	return std::any_of(node.children.begin(), node.children.end(), [&](const unique_ptr<LogicalOperator> &child) {
		return WindowNeedsTopKScope(*child, top_k_above);
	});
}

bool WindowNeedsTopKScope(const LogicalOperator &root) {
	return WindowNeedsTopKScope(root, false);
}

LogicalWindow *OutputPathWindow(LogicalOperator &root, OutputSpine *out_spine) {
	// A top-k above the window selects rows across partitions, so partitions alone cannot scope a refresh.
	auto spine = FindOutputSpine(&root, [](const LogicalOperator &op) {
		return op.type == LogicalOperatorType::LOGICAL_CREATE_TABLE || op.type == LogicalOperatorType::LOGICAL_FILTER ||
		       op.type == LogicalOperatorType::LOGICAL_ORDER_BY;
	});
	if (spine.projections.empty() || !spine.bottom || spine.bottom->type != LogicalOperatorType::LOGICAL_WINDOW) {
		return nullptr;
	}
	if (out_spine) {
		*out_spine = spine;
	}
	return &spine.bottom->Cast<LogicalWindow>();
}

unique_ptr<Expression> ExpressOutputOverWindowInput(LogicalOperator &root, idx_t output_index) {
	OutputSpine spine;
	auto *window = OutputPathWindow(root, &spine);
	if (!window || output_index >= spine.projections.front()->expressions.size()) {
		return nullptr;
	}
	auto expr = spine.projections.front()->expressions[output_index]->Copy();
	bool valid = true;
	for (idx_t i = 1; i < spine.projections.size(); i++) {
		auto &projection = *spine.projections[i];
		ExpressionIterator::VisitExpressionMutable<BoundColumnRefExpression>(
		    expr, [&](BoundColumnRefExpression &ref, unique_ptr<Expression> &slot) {
			    auto binding = ref.Binding();
			    valid = valid && ref.Depth() == 0 && binding.table_index == projection.table_index &&
			            binding.column_index < projection.expressions.size();
			    if (valid) {
				    slot = projection.expressions[binding.column_index]->Copy();
			    }
		    });
	}
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(*expr, [&](const BoundColumnRefExpression &ref) {
		valid = valid && ref.Depth() == 0 && ref.Binding().table_index != window->window_index;
	});
	if (!valid) {
		return nullptr;
	}
	return expr;
}

// Projections, filters, UNION ALL and inner joins propagate exact row deltas down to a nested top-k, whose
// maintained difference is an exact row delta whatever its own input computes.
static bool IsRowDeltaWindowInput(const LogicalOperator &node, bool &found_top_k) {
	switch (node.type) {
	case LogicalOperatorType::LOGICAL_TOP_N:
	case LogicalOperatorType::LOGICAL_LIMIT:
		found_top_k = true;
		return !TopKInputObservesRowOrder(*node.children[0], /*reject_windows=*/true);
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_FILTER:
		if (!AllRowLocalDeterministic(node.expressions)) {
			return false;
		}
		break;
	case LogicalOperatorType::LOGICAL_UNION:
		if (!node.Cast<LogicalSetOperation>().setop_all) {
			return false;
		}
		break;
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
		if (node.Cast<LogicalComparisonJoin>().join_type != JoinType::INNER) {
			return false;
		}
		break;
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
		break;
	case LogicalOperatorType::LOGICAL_GET:
		return !!node.Cast<LogicalGet>().GetTable();
	default:
		return false;
	}
	return std::all_of(node.children.begin(), node.children.end(), [&](const unique_ptr<LogicalOperator> &child) {
		return IsRowDeltaWindowInput(*child, found_top_k);
	});
}

// The column partition keys every window expression shares, in the first expression's order. Each expression's
// partitions refine theirs; a computed key is simply not shared.
static vector<ColumnBinding> SharedWindowPartitionBindings(const LogicalWindow &window) {
	vector<ColumnBinding> shared;
	for (idx_t i = 0; i < window.expressions.size(); i++) {
		vector<ColumnBinding> partitions;
		for (auto &partition : window.expressions[i]->Cast<BoundWindowExpression>().Partitions()) {
			if (partition->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
				partitions.push_back(partition->Cast<BoundColumnRefExpression>().Binding());
			}
		}
		if (i == 0) {
			shared = std::move(partitions);
			continue;
		}
		shared.erase(std::remove_if(shared.begin(), shared.end(),
		                            [&](const ColumnBinding &key) { return !VectorContains(partitions, key); }),
		             shared.end());
	}
	return shared;
}

// Outputs of root that pass one of `keys` through unchanged. A computed output can split a partition (signed zeros)
// or fail on rows a filter above the window drops, so only the raw key identifies one.
static vector<idx_t> PartitionKeyOutputs(LogicalOperator &root, idx_t output_count, const vector<ColumnBinding> &keys) {
	vector<idx_t> outputs;
	for (idx_t i = 0; i < output_count; i++) {
		auto expr = ExpressOutputOverWindowInput(root, i);
		if (expr && expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
		    VectorContains(keys, expr->Cast<BoundColumnRefExpression>().Binding())) {
			outputs.push_back(i);
		}
	}
	return outputs;
}

void InjectHiddenWindowPartitionKeys(LogicalOperator &root) {
	OutputSpine spine;
	auto *window = OutputPathWindow(root, &spine);
	if (!window || !ContainsTopK(*window->children[0])) {
		return;
	}
	auto keys = SharedWindowPartitionBindings(*window);
	if (keys.empty() || !PartitionKeyOutputs(root, spine.projections.front()->expressions.size(), keys).empty()) {
		return;
	}
	auto &input = *window->children[0];
	input.ResolveOperatorTypes();
	auto input_bindings = input.GetColumnBindings();
	for (idx_t k = 0; k < keys.size(); k++) {
		auto position = std::find(input_bindings.begin(), input_bindings.end(), keys[k]) - input_bindings.begin();
		PropagateHiddenBindingThroughProjectionPath(spine.projections, keys[k],
		                                            input.types[NumericCast<idx_t>(position)],
		                                            string(openivm::WINDOW_KEY_PREFIX) + to_string(k));
	}
	root.ResolveOperatorTypes();
	OPENIVM_DEBUG_PRINT("[CREATE MV] Exposed %zu hidden window partition keys over a nested top-k\n", keys.size());
}

vector<string> TopKWindowPartitionColumns(LogicalOperator &root, const vector<string> &output_names) {
	auto *window = OutputPathWindow(root);
	bool found_top_k = false;
	if (!window || !IsRowDeltaWindowInput(*window->children[0], found_top_k) || !found_top_k) {
		OPENIVM_DEBUG_PRINT("[TOPK WINDOW] window input does not propagate row deltas from a nested top-k\n");
		return {};
	}
	vector<string> columns;
	for (auto i : PartitionKeyOutputs(root, output_names.size(), SharedWindowPartitionBindings(*window))) {
		auto &name = output_names[i];
		auto same_name = [&](const string &other) {
			return StringUtil::CIEquals(other, name);
		};
		if ((!IncrementalTableNames::IsInternalColumn(name) ||
		     StringUtil::StartsWith(name, openivm::WINDOW_KEY_PREFIX)) &&
		    std::count_if(output_names.begin(), output_names.end(), same_name) == 1) {
			columns.push_back(name);
		}
	}
	OPENIVM_DEBUG_PRINT("[TOPK WINDOW] %zu partition key outputs read from the window input delta\n", columns.size());
	return columns;
}

// Scope refresh only when the stored output passes through the same source
// value as the window key. A cast or a like-named join column can miss rows.
static string FindQuotedWindowOutput(const CreateMVPlanFacts &facts, const LogicalProjection &projection,
                                     const vector<string> &output_names, const string &name, bool order,
                                     string &source_column) {
	LogicalGet *source = nullptr;
	ProjectionIndex source_index;
	auto record_key = [&](const Expression &expr) {
		if (!StringUtil::CIEquals(expr.GetName().GetIdentifierName(), name)) {
			return true;
		}
		if (expr.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
			return false;
		}
		LogicalGet *get = nullptr;
		ProjectionIndex index;
		string column, cast;
		if (!ResolveBindingToGetColumn(expr.Cast<BoundColumnRefExpression>().Binding(), facts, get, column, &index,
		                               &cast) ||
		    !cast.empty() || (source && (source != get || source_index != index))) {
			return false;
		}
		source = get;
		source_index = index;
		source_column = std::move(column);
		return true;
	};
	for (auto *window : facts.windows) {
		for (auto &expression : window->expressions) {
			if (expression->GetExpressionClass() != ExpressionClass::BOUND_WINDOW) {
				continue;
			}
			auto &bound = expression->Cast<BoundWindowExpression>();
			if (order) {
				for (auto &entry : bound.OrderBy()) {
					if (!record_key(*entry.expression)) {
						return "";
					}
				}
			} else {
				for (auto &entry : bound.Partitions()) {
					if (!record_key(*entry)) {
						return "";
					}
				}
			}
		}
	}
	for (idx_t i = 0; source && i < projection.expressions.size(); i++) {
		auto &expr = *projection.expressions[i];
		if (expr.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
			continue;
		}
		auto &column_ref = expr.Cast<BoundColumnRefExpression>();
		LogicalGet *get = nullptr;
		ProjectionIndex index;
		string column, cast;
		if (ResolveBindingToGetColumn(column_ref.Binding(), facts, get, column, &index, &cast) && get == source &&
		    index == source_index && cast.empty()) {
			auto output = ProjectionOutputName(projection, i, facts, output_names, column_ref);
			if (!output.empty() && !IncrementalTableNames::IsInternalColumn(output)) {
				return output;
			}
		}
	}
	return "";
}

void ResolveWindowOutputNames(const CreateMVPlanFacts &facts, vector<string> &partition_columns,
                              const vector<string> &output_names, bool order) {
	if (partition_columns.empty()) {
		return;
	}
	auto *top_projection = facts.first_projection;
	if (!top_projection) {
		// Every key is read back under its own name; encode one that looks like an encoded mapping.
		for (auto &column : partition_columns) {
			if (RefreshMetadata::IsTaggedWindowColumn(column)) {
				column = RefreshMetadata::SerializeWindowColumn(column, column);
			}
		}
		return;
	}

	vector<string> resolved;
	for (auto &partition_column : partition_columns) {
		if (partition_column.find('=') != string::npos) {
			string source;
			auto output = !facts.output_projection
			                  ? string()
			                  : FindQuotedWindowOutput(facts, *facts.output_projection, output_names, partition_column,
			                                           order, source);
			if (!output.empty()) {
				// Preserve that this key needed quoted-name resolution even
				// if the underlying physical column has an ordinary name.
				resolved.push_back(
				    RefreshMetadata::SerializeWindowColumn(output, source, source.find('=') == string::npos));
			} else if (order) {
				partition_columns.clear();
				return;
			} else {
				// Refreshing by the remaining keys still covers every partition of this one.
				OPENIVM_DEBUG_PRINT("[WINDOW] Partition key '%s' has no stored output; scoping without it\n",
				                    partition_column.c_str());
			}
			continue;
		}
		string output_column;
		for (idx_t expr_i = 0; expr_i < top_projection->expressions.size(); expr_i++) {
			auto &expr = top_projection->expressions[expr_i];
			auto *bcr = GetColumnRefThroughCasts(expr.get());
			if (!bcr) {
				continue;
			}
			string base_col = ResolveBindingToBaseColumn(bcr, facts);
			// The reference's own name is the output alias, so it only identifies the key when the base column
			// cannot be resolved; otherwise `other AS key` would be mistaken for the partition key.
			bool same_key = base_col.empty()
			                    ? StringUtil::CIEquals(bcr->GetName().GetIdentifierName(), partition_column)
			                    : StringUtil::CIEquals(base_col, partition_column);
			if (!same_key) {
				continue;
			}
			string output_col = ProjectionOutputName(*top_projection, expr_i, facts, output_names, *bcr);
			if (!output_col.empty() && !IncrementalTableNames::IsInternalColumn(output_col)) {
				output_column = std::move(output_col);
			}
			break;
		}
		if (!output_column.empty()) {
			resolved.push_back(RefreshMetadata::SerializeWindowColumn(output_column, partition_column));
		} else if (!RefreshMetadata::IsTaggedWindowColumn(partition_column)) {
			// An unresolved key keeps its bare name: a same-named output may be a transformed expression.
			resolved.push_back(partition_column);
		} else if (order) {
			// A bare name with the encoding prefix would read back as a mapping. Order keys keep their name.
			resolved.push_back(RefreshMetadata::SerializeWindowColumn(partition_column, partition_column));
		} else {
			// No raw output carries this partition key, so it cannot scope the refresh.
			OPENIVM_DEBUG_PRINT("[WINDOW] Partition key '%s' has no stored output; scoping without it\n",
			                    partition_column.c_str());
		}
	}
	partition_columns = std::move(resolved);
}

void ResolveAggregateGroupColumnsThroughJoinKeys(const CreateMVPlanFacts &facts, vector<string> &aggregate_columns,
                                                 const vector<string> &output_names) {
	auto *top_projection = facts.first_projection;
	if (aggregate_columns.empty() || !top_projection || facts.join_refs.empty()) {
		return;
	}
	auto parents = facts.join_parents;
	column_binding_map_t<string> output_by_parent;
	for (idx_t expr_i = 0; expr_i < top_projection->expressions.size(); expr_i++) {
		auto &expr = top_projection->expressions[expr_i];
		auto *bcr = GetColumnRefThroughCasts(expr.get());
		if (!bcr) {
			continue;
		}
		string output_col = ProjectionOutputName(*top_projection, expr_i, facts, output_names, *bcr);
		if (output_col.empty() || IncrementalTableNames::IsInternalColumn(output_col)) {
			continue;
		}
		output_by_parent.emplace(FindBindingParent(parents, bcr->Binding()), output_col);
	}

	for (auto &group_col : aggregate_columns) {
		if (ContainsCI(output_names, group_col)) {
			continue;
		}
		for (auto *ref : facts.join_refs) {
			string ref_col = ResolveBindingToBaseColumn(ref, facts);
			if (ref_col.empty()) {
				ref_col = ref->GetName().GetIdentifierName();
			}
			if (!StringUtil::CIEquals(ref_col, group_col) &&
			    !StringUtil::CIEquals(ref->GetName().GetIdentifierName(), group_col)) {
				continue;
			}
			auto parent = FindBindingParent(parents, ref->Binding());
			auto out_it = output_by_parent.find(parent);
			if (out_it != output_by_parent.end()) {
				group_col = out_it->second;
				break;
			}
		}
		if (ContainsCI(output_names, group_col)) {
			continue;
		}
		for (auto i = group_col.find('_'); i != string::npos && i + 1 < group_col.size();
		     i = group_col.find('_', i + 1)) {
			auto suffix = group_col.substr(i + 1);
			auto matches = [&](const string &name) {
				return StringUtil::CIEquals(name, suffix);
			};
			auto match = std::find_if(output_names.begin(), output_names.end(), matches);
			if (match != output_names.end() && std::none_of(match + 1, output_names.end(), matches)) {
				group_col = *match;
				break;
			}
		}
	}
}

string ExtractFullOuterJoinMetadata(const CreateMVPlanFacts &facts) {
	struct FullOuterEdge {
		OccurrenceColumnRef left;
		OccurrenceColumnRef right;
	};
	vector<FullOuterEdge> edges;
	auto add_edge = [&](const OccurrenceColumnRef &left, const OccurrenceColumnRef &right) {
		for (const auto &edge : edges) {
			if (StringUtil::CIEquals(edge.left.table, left.table) &&
			    StringUtil::CIEquals(edge.left.column, left.column) &&
			    StringUtil::CIEquals(edge.right.table, right.table) &&
			    StringUtil::CIEquals(edge.right.column, right.column)) {
				return;
			}
		}
		edges.push_back({left, right});
	};
	auto *projection_join = facts.analysis.found_aggregation ? nullptr : FindProjectionKeyJoin(*facts.root);
	for (auto *join : facts.comparison_joins) {
		if (join->join_type != JoinType::OUTER) {
			continue;
		}
		if (projection_join && join != projection_join) {
			continue;
		}
		for (auto &condition : join->conditions) {
			if (!condition.IsComparison() || condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL) {
				continue;
			}
			auto left_ref = GetColumnRefThroughCasts(condition.LeftReference().get());
			auto right_ref = GetColumnRefThroughCasts(condition.RightReference().get());
			if (!left_ref || !right_ref) {
				continue;
			}
			vector<OccurrenceColumnRef> left_sources;
			vector<OccurrenceColumnRef> right_sources;
			if (!ResolveBindingToOccurrenceRefs(left_ref->Binding(), facts, left_sources) ||
			    !ResolveBindingToOccurrenceRefs(right_ref->Binding(), facts, right_sources)) {
				continue;
			}
			for (const auto &left : left_sources) {
				for (const auto &right : right_sources) {
					add_edge(left, right);
				}
			}
		}
	}
	if (edges.empty()) {
		return "";
	}

	vector<string> serialized_edges;
	serialized_edges.reserve(edges.size());
	for (const auto &edge : edges) {
		MetadataJson::Writer writer;
		writer.Str("left_table", edge.left.table);
		writer.Str("left_column", edge.left.column);
		writer.Str("right_table", edge.right.table);
		writer.Str("right_column", edge.right.column);
		serialized_edges.push_back(writer.Finish());
	}
	MetadataJson::Writer writer;
	writer.Objects("edges", serialized_edges);
	OPENIVM_DEBUG_PRINT("[CREATE MV] Recorded %zu physical FULL OUTER key edges\n", edges.size());
	return writer.Finish();
}

static bool ScopePresenceMatches(ColumnBinding binding, const string &name, const CreateMVPlanFacts &facts) {
	if (auto *projected = ProjectionExpression(facts, binding)) {
		auto &expression = *projected;
		if (expression.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
			auto &value = expression.Cast<BoundConstantExpression>().GetValue();
			return expression.GetAlias().GetIdentifierName() == name && !value.IsNull() && value.GetValue<bool>();
		}
		if (expression.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
			return ScopePresenceMatches(expression.Cast<BoundColumnRefExpression>().Binding(), name, facts);
		}
	}
	for (auto *aggregate : facts.aggregates) {
		if (binding.table_index != aggregate->aggregate_index) {
			continue;
		}
		auto &expression = aggregate->expressions[binding.column_index]->Cast<BoundAggregateExpression>();
		if (expression.Function().GetName().GetIdentifierName() == "bool_or" && expression.GetChildren().size() == 1 &&
		    expression.GetChildren()[0]->GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
			return ScopePresenceMatches(expression.GetChildren()[0]->Cast<BoundColumnRefExpression>().Binding(), name,
			                            facts);
		}
	}
	auto *setop = LookupOperator(facts.setops_by_index, binding.table_index);
	return setop && AnySetInput(*setop, binding.column_index,
	                            [&](ColumnBinding input) { return ScopePresenceMatches(input, name, facts); });
}

// The FULL OUTER scope presence column a projection adds, or "".
static string FullScopePresenceColumn(const LogicalProjection &projection) {
	for (auto &expression : projection.expressions) {
		if (expression->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
		    StringUtil::StartsWith(expression->GetAlias().GetIdentifierName(), openivm::FULL_SCOPE_PREFIX)) {
			return expression->GetAlias().GetIdentifierName();
		}
	}
	return "";
}

static bool CollectFullOuterScopeSources(LogicalOperator &node, const LogicalProjection &input_projection,
                                         const CreateMVPlanFacts &facts, const string &presence,
                                         vector<RefreshMetadata::FullOuterScopeInput> &sources) {
	string input_presence = presence;
	if (node.type == LogicalOperatorType::LOGICAL_PROJECTION) {
		auto own_presence = FullScopePresenceColumn(node.Cast<LogicalProjection>());
		input_presence = own_presence.empty() ? input_presence : own_presence;
	}
	if (node.type == LogicalOperatorType::LOGICAL_GET) {
		auto entry = facts.occurrence_by_index.find(node.Cast<LogicalGet>().table_index);
		if (entry == facts.occurrence_by_index.end()) {
			return false;
		}
		RefreshMetadata::FullOuterScopeInput input;
		input.table = entry->second.table;
		input.occurrence = entry->second.occurrence;
		bool found = false;
		for (idx_t i = 0; i < input_projection.expressions.size(); i++) {
			if (ScopePresenceMatches(ColumnBinding(TableIndex(input_projection.table_index), ProjectionIndex(i)),
			                         input_presence, facts)) {
				input.presence_index = i;
				found = true;
				break;
			}
		}
		D_ASSERT(found);
		if (!found) {
			throw InternalException("Missing source presence in FULL JOIN input");
		}
		sources.push_back(std::move(input));
	}
	for (auto &child : node.children) {
		if (!CollectFullOuterScopeSources(*child, input_projection, facts, input_presence, sources)) {
			return false;
		}
	}
	return true;
}

vector<RefreshMetadata::FullOuterScope> BuildFullOuterScopes(const CreateMVPlanFacts &facts) {
	vector<RefreshMetadata::FullOuterScope> scopes;
	for (auto *join : facts.comparison_joins) {
		if ((join->join_type != JoinType::OUTER && join->join_type != JoinType::LEFT &&
		     join->join_type != JoinType::RIGHT) ||
		    join->conditions.empty()) {
			continue;
		}
		RefreshMetadata::FullOuterScope scope;
		bool complete = true;
		for (idx_t side = 0; side < 2; side++) {
			auto &child = *join->children[side];
			if (child.type != LogicalOperatorType::LOGICAL_PROJECTION) {
				complete = false;
				break;
			}
			auto &projection = child.Cast<LogicalProjection>();
			auto &source = side == 0 ? scope.left : scope.right;
			source.presence_column = FullScopePresenceColumn(projection);
			if (source.presence_column.empty()) {
				complete = false;
				break;
			}
			source.key_column = source.presence_column + "_key";
			if (!CollectFullOuterScopeSources(child, projection, facts, source.presence_column, source.inputs) ||
			    source.inputs.empty()) {
				complete = false;
				break;
			}
		}
		if (complete) {
			scopes.push_back(std::move(scope));
		}
	}
	return scopes;
}

static string SanitizeOutputName(const string &name, bool preserve_spark_names) {
	if (IncrementalTableNames::IsInternalColumn(name)) {
		return name;
	}
	if (preserve_spark_names && name.find('$') != string::npos &&
	    std::all_of(name.begin(), name.end(), [](unsigned char c) { return isalnum(c) || c == '_' || c == '$'; })) {
		return name;
	}
	return SqlUtils::SanitizeColumnName(name, name, preserve_spark_names ? "$" : "");
}

static bool IsReservedMaterializedViewOutputName(const string &name) {
	return StringUtil::CIEquals(name, openivm::MULTIPLICITY_COL) ||
	       StringUtil::CIEquals(name, openivm::TIMESTAMP_COL) ||
	       StringUtil::CIEquals(name, openivm::PUBLISHED_ORDINAL_COL) ||
	       StringUtil::CIStartsWith(name, openivm::ROWS_POSITION_PREFIX) ||
	       StringUtil::CIStartsWith(name, openivm::RUNNING_INPUT_PREFIX);
}

void ValidateMaterializedViewOutputNames(const vector<string> &original_names, const vector<string> &output_names,
                                         idx_t visible_count) {
	case_insensitive_set_t helper_names;
	for (idx_t i = visible_count; i < output_names.size(); i++) {
		helper_names.insert(output_names[i]);
	}
	for (idx_t i = 0; i < visible_count; i++) {
		// Sanitization can turn a visible alias such as "openivm.multiplicity" into a helper name. The
		// published view drops every output the column hider matches, however it got its name (#193).
		auto &original = original_names[i];
		auto &output = output_names[i];
		if (IsReservedMaterializedViewOutputName(original) || IsReservedMaterializedViewOutputName(output) ||
		    IncrementalTableNames::IsInternalColumn(output) || helper_names.count(output)) {
			throw BinderException("Materialized-view output uses reserved OpenIVM column '%s'", original);
		}
	}
}

static LogicalOperator *FindTopNameSource(LogicalOperator *plan) {
	for (auto *walk = plan; walk;) {
		if (walk->type == LogicalOperatorType::LOGICAL_PROJECTION ||
		    walk->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
			return walk;
		}
		if ((walk->type == LogicalOperatorType::LOGICAL_ORDER_BY || walk->type == LogicalOperatorType::LOGICAL_LIMIT ||
		     walk->type == LogicalOperatorType::LOGICAL_TOP_N || walk->type == LogicalOperatorType::LOGICAL_DISTINCT ||
		     walk->type == LogicalOperatorType::LOGICAL_FILTER) &&
		    !walk->children.empty()) {
			walk = walk->children[0].get();
			continue;
		}
		break;
	}
	return nullptr;
}

// Names the plan's remaining (hidden) outputs after the top projection or aggregate: an output takes its
// expression's alias, or openivm_col_<index> when it has none. Aggregate outputs start after the group columns.
static void AppendHiddenOutputNames(LogicalOperator *plan, vector<string> &output_names) {
	auto output_count = plan->GetColumnBindings().size();
	auto *name_source = FindTopNameSource(plan);
	if (!name_source) {
		return;
	}
	idx_t first_expression_output = name_source->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY
	                                    ? name_source->Cast<LogicalAggregate>().groups.size()
	                                    : 0;
	auto &expressions = name_source->expressions;
	while (output_names.size() < output_count) {
		idx_t idx = output_names.size();
		string alias;
		if (idx >= first_expression_output && idx - first_expression_output < expressions.size()) {
			alias = expressions[idx - first_expression_output]->GetAlias().GetIdentifierName();
		}
		output_names.push_back(alias.empty() ? "openivm_col_" + to_string(idx) : alias);
	}
}

void DeduplicateOutputNames(vector<string> &names, bool case_sensitive) {
	unordered_set<string> seen;
	for (auto &name : names) {
		if (IncrementalTableNames::IsInternalColumn(name)) {
			continue;
		}
		auto candidate = name;
		idx_t suffix = 1;
		while (!seen.insert(case_sensitive ? candidate : StringUtil::Lower(candidate)).second) {
			candidate = name + "_" + to_string(suffix++);
		}
		name = std::move(candidate);
	}
}

vector<string> PrepareOutputNames(LogicalOperator *select_plan, const vector<string> &planner_names,
                                  bool preserve_spark_names) {
	auto output_names = planner_names;
	for (auto &name : output_names) {
		name = SanitizeOutputName(name, preserve_spark_names);
	}
	if (select_plan) {
		AppendHiddenOutputNames(select_plan, output_names);
	}
	DeduplicateOutputNames(output_names);
	return output_names;
}

// Alias that tags a select-list entry DuckDB names after its own text (`SUM(v)` -> `sum(v)`), followed by that name.
static const string DERIVED_OUTPUT_MARKER = "openivm_derived_output:";

// Whether an entry expands into several select-list outputs (`*`, `t.*`, `COLUMNS(...)`, a filtered star such as
// `* LIKE 'a%'`), following Binder::FindStarExpression. DuckDB names those outputs after the source columns or the
// entry's alias. An unpacked `*COLUMNS(...)` only expands function arguments, the star of `COUNT(t.*)` is rewritten
// with the aggregate, and a star in an aggregate or window FILTER expands the predicate. Iterative, since expressions
// can nest past the native stack.
static bool ExpandsSelectList(const ParsedExpression &expression) {
	vector<const ParsedExpression *> pending {&expression};
	while (!pending.empty()) {
		auto *current = pending.back();
		pending.pop_back();
		if (StarExpression::IsColumnsUnpacked(*current)) {
			continue;
		}
		if (current->GetExpressionClass() == ExpressionClass::STAR) {
			return true;
		}
		const ParsedExpression *skipped = nullptr, *filter = nullptr;
		if (current->GetExpressionClass() == ExpressionClass::FUNCTION) {
			auto &function = current->Cast<FunctionExpression>();
			filter = function.Filter().get();
			if (Binder::IsQualifiedCountStar(*current)) {
				skipped = &function.GetArguments()[0].GetExpression();
			}
		} else if (current->GetExpressionClass() == ExpressionClass::WINDOW) {
			auto &window = current->Cast<WindowExpression>();
			filter = window.Filter().get();
			if (Binder::IsQualifiedCountStar(*current)) {
				skipped = &window.GetArguments()[0].GetExpression();
			}
		}
		ParsedExpressionIterator::EnumerateChildren(*current, [&](const ParsedExpression &child) {
			if (&child != skipped && &child != filter) {
				pending.push_back(&child);
			}
		});
	}
	return false;
}

// One output of a query node: DuckDB's name for it, and whether DuckDB named it after an expression's text.
struct OutputProvenance {
	string name;
	bool derived;
};

// Describes the outputs of a query node by binding each SELECT that names them on its own, under the CTE scopes that
// enclose it. Only the first branch of a positional set operation names outputs; UNION BY NAME merges its branches
// by name in branch order, and an output is derived only when every branch that produces it derives it.
class OutputProvenanceBinder {
public:
	explicit OutputProvenanceBinder(ClientContext &context) : context(context) {
	}

	bool Describe(const QueryNode &node, vector<OutputProvenance> &outputs) {
		if (node.type == QueryNodeType::SELECT_NODE) {
			return DescribeSelect(node.Cast<SelectNode>(), outputs);
		}
		scopes.push_back(&node.cte_map);
		bool described = false;
		if (node.type == QueryNodeType::CTE_NODE) {
			auto &child = node.Cast<CTENode>().child;
			described = child && Describe(*child, outputs);
		} else if (node.type == QueryNodeType::SET_OPERATION_NODE) {
			auto &set_operation = node.Cast<SetOperationNode>();
			bool by_name = set_operation.setop_type == SetOperationType::UNION_BY_NAME;
			described = by_name ? DescribeUnionByName(set_operation, outputs)
			                    : !set_operation.children.empty() && Describe(*set_operation.children[0], outputs);
			scopes.pop_back();
			return described && TakeBoundNames(node, by_name, outputs);
		}
		scopes.pop_back();
		return described;
	}

private:
	// Binds the SELECT as written and again with each entry DuckDB names after its text tagged by its position
	// (`openivm_derived_output:<i>`). A tag never changes a SELECT's width, so the two binds line up by position, and
	// an output is derived when its tagged counterpart carries a tag. Result modifiers are dropped from the tagged
	// copy: they never change output names or widths. Column references (`v`, `#1`) and entries that expand the select
	// list stay untagged, since DuckDB names their outputs after the source columns or the entry's alias.
	bool DescribeSelect(const SelectNode &select, vector<OutputProvenance> &outputs) {
		auto names = BindNames(select.Copy());
		auto tagged = select.Copy();
		tagged->modifiers.clear();
		auto &select_list = tagged->Cast<SelectNode>().select_list;
		for (idx_t i = 0; i < select_list.size(); i++) {
			auto &expression = select_list[i];
			auto expression_class = expression->GetExpressionClass();
			if (!expression->HasAlias() && expression_class != ExpressionClass::COLUMN_REF &&
			    expression_class != ExpressionClass::POSITIONAL_REFERENCE && !ExpandsSelectList(*expression)) {
				expression->SetAlias(Identifier(DERIVED_OUTPUT_MARKER + to_string(i)));
			}
		}
		auto tagged_names = BindNames(std::move(tagged));
		if (tagged_names.size() != names.size()) {
			return false;
		}
		for (idx_t i = 0; i < names.size(); i++) {
			outputs.push_back({names[i], StringUtil::StartsWith(tagged_names[i], DERIVED_OUTPUT_MARKER)});
		}
		return true;
	}

	// Takes a set operation's names from DuckDB itself, which can relabel them (a set operation with modifiers is
	// wrapped in a subquery that deduplicates its labels). Positional outputs line up by position; merged BY NAME
	// outputs must also keep their names.
	bool TakeBoundNames(const QueryNode &node, bool by_name, vector<OutputProvenance> &outputs) {
		auto names = BindNames(node.Copy());
		if (names.size() != outputs.size()) {
			return false;
		}
		for (idx_t i = 0; i < names.size(); i++) {
			if (by_name && !StringUtil::CIEquals(names[i], outputs[i].name)) {
				return false;
			}
			outputs[i].name = names[i];
		}
		return true;
	}

	// Merges the branches as Binder::BuildUnionByNameInfo does: case-insensitively, in order of first appearance.
	bool DescribeUnionByName(const SetOperationNode &set_operation, vector<OutputProvenance> &outputs) {
		case_insensitive_map_t<idx_t> positions;
		for (auto &child : set_operation.children) {
			vector<OutputProvenance> branch;
			if (!Describe(*child, branch)) {
				return false;
			}
			for (auto &output : branch) {
				auto existing = positions.find(output.name);
				if (existing != positions.end()) {
					outputs[existing->second].derived &= output.derived;
				} else {
					positions.emplace(output.name, outputs.size());
					outputs.push_back(output);
				}
			}
		}
		return !set_operation.children.empty();
	}

	// Binds a node under the CTE scopes that enclose it and returns its output names. Each enclosing WITH wraps the
	// node in `SELECT * FROM (<node>)` carrying that WITH, mirroring the original nesting, so DuckDB resolves every
	// CTE in its own lexical scope. The wrapper deduplicates repeated labels (`k`, `k_1`); callers compare binds by
	// position and never by those labels, except UNION BY NAME branches, which cannot repeat a name.
	vector<string> BindNames(unique_ptr<QueryNode> node) {
		for (idx_t i = scopes.size(); i-- > 0;) {
			if (scopes[i]->map.empty()) {
				continue;
			}
			auto subquery = make_uniq<SelectStatement>();
			subquery->node = std::move(node);
			auto scope = make_uniq<SelectNode>();
			scope->select_list.push_back(make_uniq<StarExpression>());
			scope->from_table = make_uniq<SubqueryRef>(std::move(subquery));
			scope->cte_map = scopes[i]->Copy();
			node = std::move(scope);
		}
		auto statement = make_uniq<SelectStatement>();
		statement->node = std::move(node);
		Planner planner(context);
		PlanWithSourceColumns(planner, std::move(statement));
		return IdentifiersToStrings(planner.names);
	}

	ClientContext &context;
	vector<const CommonTableExpressionMap *> scopes;
};

vector<string> PreparePublicOutputNames(ClientContext &context, const QueryNode &query,
                                        const vector<string> &planner_names, idx_t visible_count,
                                        bool preserve_spark_names) {
	// The plan rewrite can append hidden outputs (openivm_distinct_count); the query itself has `visible_count`.
	idx_t count = MinValue<idx_t>(visible_count, planner_names.size());
	vector<OutputProvenance> outputs;
	bool described = false;
	try {
		described = OutputProvenanceBinder(context).Describe(query, outputs) && outputs.size() == count;
	} catch (std::exception &) {
	}
	// A description bound under a WITH carries the scope wrapper's deduplicated labels.
	vector<Identifier> query_names;
	for (idx_t i = 0; i < count; i++) {
		query_names.emplace_back(planner_names[i]);
	}
	auto deduplicated =
	    IdentifiersToStrings(BindContext::AliasColumnNames(Identifier("openivm_query"), query_names, {}));
	vector<string> names;
	for (idx_t i = 0; i < count; i++) {
		// Explicit aliases and pass-through columns keep DuckDB's own name, as a plain view would. An output whose
		// description does not match the query's own name has no provenance and keeps it too.
		bool derived = described && outputs[i].derived &&
		               (StringUtil::CIEquals(outputs[i].name, planner_names[i]) ||
		                StringUtil::CIEquals(outputs[i].name, deduplicated[i]));
		names.push_back(derived ? SanitizeOutputName(planner_names[i], preserve_spark_names) : planner_names[i]);
	}
	DeduplicateOutputNames(names);
	OPENIVM_DEBUG_PRINT("[CREATE MV] Public output names (%s): %s\n", described ? "bound" : "unresolved",
	                    StringUtil::Join(names, ", ").c_str());
	return names;
}

static bool IsAggregateFunctionUnsupportedByLpts(const string &fn_name) {
	return fn_name == "quantile_cont" || fn_name == "quantile_disc" || fn_name == "percentile_cont" ||
	       fn_name == "percentile_disc" || fn_name == "approx_quantile" || fn_name == "mad" || fn_name == "median" ||
	       fn_name == "mode" ||
	       // Statistical aggregates whose children LPTS re-aliases to internal
	       // `tN_col` names; the serialized SQL refers to those names against the
	       // original FROM clause and fails binding at CREATE-table time.
	       fn_name == "corr" || fn_name == "covar_pop" || fn_name == "covar_samp" || fn_name == "regr_avgx" ||
	       fn_name == "regr_avgy" || fn_name == "regr_count" || fn_name == "regr_intercept" || fn_name == "regr_r2" ||
	       fn_name == "regr_slope" || fn_name == "regr_sxx" || fn_name == "regr_sxy" || fn_name == "regr_syy";
}

bool PlanNeedsOriginalSqlForLpts(const CreateMVPlanFacts &facts) {
	if (facts.has_pivot) {
		return true;
	}
	if (facts.analysis.found_semi_anti_join && facts.windows.empty() && !FindViewOutputAggregate(facts.root)) {
		for (auto &node : facts.plan_nodes_post_order) {
			auto *join = dynamic_cast<LogicalJoin *>(node);
			if (join && join->join_type == JoinType::MARK) {
				// LPTS can retain distinct right payloads and fan out a projected EXISTS.
				return true;
			}
		}
	}
	for (auto *aggregate : facts.aggregates) {
		for (auto &expr : aggregate->expressions) {
			if (expr->GetExpressionType() != ExpressionType::BOUND_AGGREGATE) {
				continue;
			}
			auto &bound_agg = expr->Cast<BoundAggregateExpression>();
			if (IsAggregateFunctionUnsupportedByLpts(bound_agg.Function().GetName().GetIdentifierName())) {
				return true;
			}
		}
	}
	return false;
}

bool IsPacLoaded(ClientContext &context) {
	Value pac_check_val;
	return context.TryGetCurrentSetting(Identifier("pac_check"), pac_check_val);
}

void ForwardPacSettingsIfLoaded(ClientContext &context, Connection &con) {
	if (!IsPacLoaded(context)) {
		return;
	}
	for (auto &name : {"pac_mi", "pac_seed", "pac_m", "pac_noise", "pac_hash_repair", "pac_check", "pac_rewrite",
	                   "pac_conservative_mode"}) {
		Value val;
		if (context.TryGetCurrentSetting(Identifier(name), val) && !val.IsNull()) {
			con.Query("SET " + string(name) + " = " + val.ToString());
		}
	}
}

using LeftJoinInnerTableMap = unordered_map<const LogicalComparisonJoin *, std::set<TableIndex>>;

// Which base tables read as NULL in a null-padded row of join `oj`.
//
// It is not just oj's own inner side: in a chain c ⟕ o ⟕ l ⟕ s, when a line disappears the supplier
// joined to that line's key disappears too, and anything joined to the supplier after it, and so on.
// So start from oj's inner subtree and close transitively over any join whose condition touches an
// already-NULL table, adding that join's inner side. Aggregates over these tables contribute 0 to the
// null-padded row; aggregates over the preserved side still contribute.
static std::set<TableIndex> ComputeNullTablesForLevel(const CreateMVPlanFacts &facts, LogicalComparisonJoin *oj,
                                                      const LeftJoinInnerTableMap &inner_tables) {
	// The caller passes only binary LEFT joins, all of which are in inner_tables.
	auto null_tables = inner_tables.at(oj);
	auto touches_null = [&](Expression *side) {
		auto *cref = GetColumnRefThroughCasts(side);
		LogicalGet *g = nullptr;
		string c;
		return cref && ResolveBindingToGetColumn(cref->Binding(), facts, g, c) && g &&
		       null_tables.count(g->table_index);
	};
	bool changed = true;
	while (changed) {
		changed = false;
		for (auto *other : facts.comparison_joins) {
			if (other == oj || other->join_type != JoinType::LEFT || other->children.size() != 2) {
				continue;
			}
			auto &other_inner = inner_tables.at(other);
			if (std::all_of(other_inner.begin(), other_inner.end(),
			                [&](TableIndex idx) { return null_tables.count(idx) > 0; })) {
				continue;
			}
			if (std::any_of(other->conditions.begin(), other->conditions.end(), [&](const JoinCondition &cond) {
				    return cond.IsComparison() &&
				           (touches_null(cond.LeftReference().get()) || touches_null(cond.RightReference().get()));
			    })) {
				null_tables.insert(other_inner.begin(), other_inner.end());
				changed = true;
			}
		}
	}
	return null_tables;
}

// Secondary delta for ONE LEFT JOIN level. `level` indexes the emitted placeholders, and
// `null_tables` is the set of base tables that read NULL in this level's null-padded row (see
// ComputeNullTablesForLevel) which decides each aggregate's contribution.
static bool IsUnfilteredGetSubtree(LogicalOperator *op) {
	while (op && op->type == LogicalOperatorType::LOGICAL_PROJECTION && op->children.size() == 1) {
		op = op->children[0].get();
	}
	return op && op->type == LogicalOperatorType::LOGICAL_GET && !op->Cast<LogicalGet>().table_filters.HasFilters();
}

static bool ColumnIsNotNull(LogicalGet &get, const string &column_name) {
	auto table = get.GetTable();
	if (!table.get() || !table.get()->ColumnExists(Identifier(column_name))) {
		return false;
	}
	auto column_index = table.get()->GetColumn(Identifier(column_name)).Logical();
	for (auto &constraint : table.get()->GetConstraints()) {
		if (constraint->type == ConstraintType::NOT_NULL &&
		    constraint->Cast<NotNullConstraint>().index == column_index) {
			return true;
		}
	}
	return false;
}

// The qualified identity of the view source `get` scans, which also names its base table; empty otherwise.
static string ResolveSourceBase(const CreateMVPlanFacts &facts, LogicalGet &get) {
	auto table = get.GetTable();
	if (!table.get()) {
		return "";
	}
	auto identity = SqlUtils::FullName(table->ParentCatalog().GetName(), table->schema.name, table->name);
	return facts.source_table_info.count(identity) ? identity : string();
}

// A match-key filter can travel down joins and direct projections to its source.
static bool CanFilterPreviousSourceKey(LogicalOperator &node, ColumnBinding key, const LogicalGet &source) {
	switch (node.type) {
	case LogicalOperatorType::LOGICAL_GET: {
		if (&node != &source || key.table_index != source.table_index) {
			return false;
		}
		auto &ids = source.GetColumnIds();
		return key.column_index < ids.size() && !ids[key.column_index].IsVirtualColumn() &&
		       !ids[key.column_index].HasChildren();
	}
	case LogicalOperatorType::LOGICAL_PROJECTION: {
		auto &projection = node.Cast<LogicalProjection>();
		if (key.table_index != projection.table_index || key.column_index >= projection.expressions.size()) {
			return false;
		}
		auto &expr = *projection.expressions[key.column_index];
		return expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
		       CanFilterPreviousSourceKey(*node.children[0], expr.Cast<BoundColumnRefExpression>().Binding(), source);
	}
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
	case LogicalOperatorType::LOGICAL_FILTER:
		for (auto &child : node.children) {
			auto bindings = child->GetColumnBindings();
			if (VectorContains(bindings, key)) {
				return CanFilterPreviousSourceKey(*child, key, source);
			}
		}
		return false;
	default:
		return false;
	}
}

static string BuildLeftJoinPreviousPreservedSQL(const string &sql, const CreateMVPlanFacts &facts,
                                                LogicalOperator &plan, const string &key_source,
                                                const string &filter_key) {
	struct PreviousSource {
		std::set<string> columns;
		idx_t occurrences = 0;
	};
	unordered_map<string, PreviousSource> sources;
	ForEachPlanOperator(plan, [&](LogicalOperator &node) {
		if (node.type != LogicalOperatorType::LOGICAL_GET) {
			return;
		}
		auto &get = node.Cast<LogicalGet>();
		auto identity = ResolveSourceBase(facts, get);
		if (identity.empty()) {
			return;
		}
		auto &source = sources[identity];
		source.occurrences++;
		for (auto &column : get.GetColumnIds()) {
			auto index = column.GetPrimaryIndex();
			if (!column.IsVirtualColumn() && index < get.names.size()) {
				source.columns.insert(get.names[index].GetIdentifierName());
			}
		}
	});

	return SqlUtils::RewriteTableReferences(sql, [&](const vector<string> &parts) -> string {
		if (parts.size() != 3) {
			return "";
		}
		auto identity = SqlUtils::FullName(parts[0], parts[1], parts[2]);
		if (facts.source_table_info.count(identity) == 0) {
			return "";
		}
		auto previous = SqlUtils::QuoteIdentifier(string(openivm::LJSEC_OLD_SOURCE_PREFIX) + identity);
		if (facts.ducklake_table_info.count(identity) != 0) {
			return previous;
		}
		auto source = sources.find(identity);
		if (source == sources.end() || source->second.columns.empty()) {
			return previous;
		}
		// A repeated table can play several roles. Restrict it by key only when the
		// key originates from a single occurrence through direct bindings.
		const bool keyed = !filter_key.empty() && identity == key_source && source->second.occurrences == 1;
		string candidates =
		    keyed ? " SEMI JOIN (SELECT __k FROM __transitions WHERE __newc > 0) openivm_first_match ON "
		            "openivm_scope_source." +
		                SqlUtils::QuoteIdentifier(filter_key) + " = openivm_first_match.__k"
		          : " SEMI JOIN (SELECT 1 FROM __transitions WHERE __newc > 0 LIMIT 1) openivm_first_match "
		            "ON TRUE";
		auto delta = SqlUtils::QuoteIdentifier(string(openivm::LJSEC_OLD_NATIVE_DELTA_PREFIX) + identity);
		vector<string> columns(source->second.columns.begin(), source->second.columns.end());
		return SqlUtils::BuildPreviousSourceRowsSQL(identity, delta, "", columns, candidates);
	});
}

// Appends this level's SQL and source identities to `meta`; false when the level is unsupported.
static bool BuildLeftJoinSecondaryForLevel(Binder &binder, const CreateMVPlanFacts &facts,
                                           const vector<string> &output_names, const string &view_name,
                                           LogicalComparisonJoin *oj, size_t level,
                                           const std::set<TableIndex> &null_tables,
                                           const string &delta_view_catalog_prefix,
                                           RefreshMetadata::LeftJoinSecondaryMeta &meta) {
	if (facts.aggregates.size() != 1) {
		return false;
	}
	if (!oj || oj->join_type != JoinType::LEFT || oj->conditions.size() != 1 || oj->children.size() != 2) {
		return false;
	}
	// Binder can flatten a filtered preserved-side subquery by lifting its
	// LogicalFilter above the join. Inspect the complete view plan as well as
	// the local children; secondary transition counts are valid only when no
	// additional cardinality predicate exists anywhere in this aggregate view.
	if (facts.has_cardinality_changing_filter) {
		return false;
	}
	// __newc below counts rows directly in the inner base table. A filter or any other
	// cardinality-changing inner subtree (including a right-only ON predicate pushed below
	// the join) would make that count differ from the actual join matches.
	if (!IsUnfilteredGetSubtree(oj->children[1].get())) {
		return false;
	}
	auto &condition = oj->conditions[0];
	if (condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL ||
	    condition.LeftReference()->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
	    condition.RightReference()->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
		return false;
	}
	// Every LEFT JOIN level needs the secondary, including a SINGLE left join whose preserved side is a
	// bare table. The old comment here claimed the primary delta already emits the null-padded
	// reappearance for that case; it does not. The primary emits only a retraction of the previously
	// matched row, and the MERGE's gating then synthesises the user-visible NULL/0 values. That leaves
	// openivm_count_star at 0 for a group that still has a NULL-padded output row, which makes it
	// impossible to tell "this group still exists, unmatched" from "this group is gone" -- and so
	// emptied groups could never be cleaned up. Emitting the reappearance restores that distinction.
	auto &agg = *facts.aggregates[0];
	size_t G = agg.groups.size();
	if (G == 0 || output_names.size() < G + agg.expressions.size()) {
		return false;
	}
	// Deepest-join keys: condition.left = preserved side, condition.right = inner (null) side.
	auto &pres_ref = condition.LeftReference()->Cast<BoundColumnRefExpression>();
	auto &inner_ref = condition.RightReference()->Cast<BoundColumnRefExpression>();
	ColumnBinding key_pres = pres_ref.Binding();
	auto resolve_side = [&](ColumnBinding binding, LogicalGet *&get, string &col, string &identity) {
		if (!ResolveBindingToGetColumn(binding, facts, get, col) || !get) {
			return false;
		}
		identity = ResolveSourceBase(facts, *get);
		return !identity.empty();
	};
	// Losing the last inner match creates a NULL-padded row for every current preserved row,
	// including rows inserted in this batch. Gaining the first match must retract a NULL pad
	// for old preserved rows; new rows never materialized that pad.
	LogicalGet *inner_get = nullptr, *pres_get = nullptr;
	string inner_col, inner_identity, pres_col, pres_identity;
	if (!resolve_side(inner_ref.Binding(), inner_get, inner_col, inner_identity) ||
	    !resolve_side(key_pres, pres_get, pres_col, pres_identity)) {
		return false;
	}
	string qcol = SqlUtils::QuoteIdentifier(inner_col);
	if (pres_get->table_index == inner_get->table_index || StringUtil::CIEquals(pres_identity, inner_identity)) {
		// This transition program assumes independently tracked preserved and nullable inputs.
		return false;
	}

	// Classify each aggregate output column's contribution to a null-padded row of the deepest join.
	// output_names layout: [group cols (G)] [visible aggregates (agg.expressions, in order)] [hidden helpers].
	// Visible: resolve the arg's base table — inner-side count/sum -> 0, preserved-side count -> 1
	// (preserved-side sum needs the value: unsupported for now -> bail). count_star (no arg) -> 1.
	// Hidden: openivm_count_star -> 1, openivm_match_count / openivm_nonnull_sum_count* -> 0 (all inner-derived).
	size_t num_agg = output_names.size() - G;
	vector<string> contribs;
	for (size_t j = 0; j < num_agg; j++) {
		if (j < agg.expressions.size()) {
			auto &e = agg.expressions[j];
			if (e->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
				return false;
			}
			auto &ba = e->Cast<BoundAggregateExpression>();
			string fn = StringUtil::Lower(ba.Function().GetName().GetIdentifierName());
			if (ba.GetChildren().empty()) {
				contribs.push_back("1"); // count_star: null-padded row still counts
				continue;
			}
			auto *cref = GetColumnRefThroughCasts(ba.GetChildren()[0].get());
			if (!cref) {
				return false;
			}
			LogicalGet *g = nullptr;
			string c;
			bool resolved = ResolveBindingToGetColumn(cref->Binding(), facts, g, c);
			bool is_inner = resolved && g && null_tables.count(g->table_index) > 0;
			if (fn == "count") {
				if (!is_inner && (!resolved || !g || !ColumnIsNotNull(*g, c))) {
					return false;
				}
				contribs.push_back(is_inner ? "0" : "1");
				// Preserved-side COUNT: the MERGE must NOT gate it by the (inner-side) match_count.
				// A failed level discards `meta`, so partial additions never escape.
				if (!is_inner) {
					AddUnique(meta.preserved_cols, output_names[G + j]);
				}
			} else if (fn == "sum" && is_inner) {
				contribs.push_back("0"); // preserved-side SUM needs the value; unsupported
			} else {
				return false;
			}
		} else {
			// Hidden helper columns are internally generated with fixed openivm_* names (never
			// user-chosen), so an exact/prefix match is safe and tighter than a bare substring search.
			const string &col = output_names[G + j];
			if (StringUtil::CIEquals(col, "openivm_count_star")) {
				contribs.push_back("1");
			} else if (StringUtil::CIEquals(col, "openivm_match_count") ||
			           StringUtil::StartsWith(col, "openivm_nonnull_sum_count")) {
				contribs.push_back("0");
			} else {
				return false;
			}
		}
	}

	// The secondary delta consumes only group keys and the join key. Prune the
	// copied subtree so unused source columns do not enter old-row matching.
	auto &context = binder.context;
	auto x_plan = oj->children[0]->Copy(context);
	x_plan->ResolveOperatorTypes();
	auto x_bindings = x_plan->GetColumnBindings();
	vector<unique_ptr<Expression>> expressions;
	vector<string> x_names;
	auto add_output = [&](ColumnBinding binding, const string &name) {
		auto pos = std::find(x_bindings.begin(), x_bindings.end(), binding);
		if (pos == x_bindings.end()) {
			return false;
		}
		expressions.push_back(make_uniq<BoundColumnRefExpression>(x_plan->types[pos - x_bindings.begin()], binding));
		x_names.push_back(name);
		return true;
	};
	for (idx_t i = 0; i < G; i++) {
		auto *group = GetColumnRefThroughCasts(agg.groups[i].get());
		if (!group || !add_output(group->Binding(), "__g" + to_string(i))) {
			return false;
		}
	}
	if (!add_output(key_pres, "__k")) {
		return false;
	}
	auto projection = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(expressions));
	projection->children.push_back(std::move(x_plan));
	x_plan = std::move(projection);
	Optimizer optimizer(binder, context);
	RemoveUnusedColumns(optimizer).VisitOperator(x_plan);
	x_plan->ResolveOperatorTypes();

	auto x_sql = RenderPlanSQL(context, x_plan, x_names);
	if (x_sql.empty()) {
		return false;
	}

	// Project the scan inputs before restoring their bags. Unused columns can be
	// volatile generated values and must not participate in row matching.
	auto filter_key = CanFilterPreviousSourceKey(*oj->children[0], key_pres, *pres_get) ? pres_col : string();
	auto old_x_sql = BuildLeftJoinPreviousPreservedSQL(x_sql, facts, *x_plan, pres_identity, filter_key);

	// delta_mv columns: group cols + aggregate cols + openivm_multiplicity (matches the primary INSERT).
	string col_list;
	string sel;
	for (size_t j = 0; j < G + contribs.size(); j++) {
		col_list += SqlUtils::QuoteIdentifier(output_names[j]) + ", ";
		sel += (j < G ? "X.\"__g" + std::to_string(j) + "\"" : contribs[j - G]) + ", ";
	}
	col_list += "openivm_multiplicity";

	// Must carry the same catalog prefix the delta table was created with. Unqualified works only when
	// the MV's state lives in the default catalog; a DuckLake-backed view's delta table is
	// dl.main.openivm_delta_<view>, and an unqualified INSERT there fails the whole refresh.
	string dmv = delta_view_catalog_prefix + SqlUtils::QuoteIdentifier(SqlUtils::DeltaName(view_name));
	// The inner delta row source is resolved at refresh: a regular table reads its
	// openivm_delta_<table>, a DuckLake table reads ducklake_table_insertions/deletions between
	// snapshots (whose IDs only exist at refresh time). It yields columns (__k, __m).
	string inner_delta_src =
	    string(openivm::LJSEC_INNER_DELTA_PREFIX) + std::to_string(level) + string(openivm::LJSEC_PLACEHOLDER_SUFFIX);
	// Share right-side transition counts between the current and old preserved inputs.
	// Keep the correlated count: DuckDB decorrelates it efficiently without an
	// additional full GROUP BY over the right table.
	string transitions = "SELECT __t.__k, __newc FROM (SELECT __k, SUM(__m) AS dsum FROM " + inner_delta_src +
	                     " GROUP BY __k) __t, LATERAL (SELECT (SELECT COUNT(*) FROM " + inner_identity +
	                     " ib WHERE ib." + qcol +
	                     " = __t.__k) AS __newc) __n WHERE (__newc > 0) <> ((__newc - __t.dsum) > 0)";
	string sql = "INSERT INTO " + dmv + " (" + col_list + ") WITH __transitions AS (" + transitions + ") SELECT " +
	             sel + "1 FROM __transitions __t JOIN (" + x_sql +
	             ") X ON X.__k = __t.__k WHERE __t.__newc = 0 UNION ALL SELECT " + sel +
	             "-1 FROM __transitions __t JOIN (" + old_x_sql + ") X ON X.__k = __t.__k WHERE __t.__newc > 0;";
	OPENIVM_DEBUG_PRINT("[CREATE] LEFT JOIN secondary level %zu uses current/previous preserved rows\n", level);

	meta.sql += (meta.sql.empty() ? "" : "\n") + sql;
	meta.inner_tables.push_back(inner_identity);
	meta.inner_keys.push_back(inner_col);
	return true;
}

// Emit a secondary delta for EVERY LEFT JOIN level whose preserved side is itself a join.
//
// A chain of N tables has N-1 LEFT JOIN levels, and a disappearing match at ANY of them can strand a
// preserved-side count. Correcting only the outermost level (the previous behaviour) left
// COUNT(intermediate_key) undercounted for 4+ table chains: with c ⟕ o ⟕ l ⟕ s, deleting an order's
// last line dropped that order from COUNT(o.oid) because the `⟕ l` level had no correction.
//
// The per-level SQL fragments are concatenated and each level's inner source identity is stored in
// index-aligned arrays, so refresh can resolve each level's placeholder independently (a regular
// table reads its delta table, a DuckLake table reads snapshot insertions/deletions).
RefreshMetadata::LeftJoinSecondaryMeta BuildLeftJoinSecondaryDeltaSQL(Binder &binder, const CreateMVPlanFacts &facts,
                                                                      const vector<string> &output_names,
                                                                      const string &view_name,
                                                                      const string &delta_view_catalog_prefix) {
	RefreshMetadata::LeftJoinSecondaryMeta meta;
	LeftJoinInnerTableMap join_inner_tables;
	for (auto *join : facts.comparison_joins) {
		if (!join || join->join_type != JoinType::LEFT || join->children.size() != 2) {
			continue;
		}
		auto &indices = join_inner_tables[join];
		facts.VisitSubtree(*join->children[1], [&](LogicalOperator &node) {
			if (node.type == LogicalOperatorType::LOGICAL_GET) {
				indices.insert(node.Cast<LogicalGet>().table_index);
			}
		});
	}
	size_t level = 0;
	for (auto *oj : facts.comparison_joins) {
		if (!oj || oj->join_type != JoinType::LEFT || oj->conditions.empty() || oj->children.size() != 2) {
			continue;
		}
		// Every LEFT JOIN level gets a secondary, including the innermost one whose preserved side is a
		// bare table -- see the note in BuildLeftJoinSecondaryForLevel for why the primary delta does
		// NOT cover that case.
		auto null_tables = ComputeNullTablesForLevel(facts, oj, join_inner_tables);
		if (!BuildLeftJoinSecondaryForLevel(binder, facts, output_names, view_name, oj, level, null_tables,
		                                    delta_view_catalog_prefix, meta)) {
			// An unsupported level makes the whole correction incomplete, and a partial correction is
			// worse than none (it would double-count the levels it does cover). Bail entirely.
			return {};
		}
		level++;
	}
	return meta;
}

} // namespace duckdb
