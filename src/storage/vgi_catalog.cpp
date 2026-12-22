// © Copyright 2025, 2026 Query Farm LLC - https://query.farm
#include "storage/vgi_catalog.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "vgi_engine_compat.hpp"
#include "vgi_memo_arena.hpp"
#include "vgi_result_cache.hpp"
#include "vgi_table_function_impl.hpp"

#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/storage/database_size.hpp"
#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/execution/operator/persistent/physical_merge_into.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/planner/operator/logical_create_table.hpp"
#include "duckdb/planner/operator/logical_delete.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/planner/operator/logical_merge_into.hpp"
#include "duckdb/planner/operator/logical_update.hpp"

#include "storage/vgi_physical_write.hpp"
#include "storage/vgi_schema_entry.hpp"
#include "storage/vgi_table_entry.hpp"
#include "storage/vgi_transaction.hpp"
#include "vgi_catalog_rpc.hpp"
#include "vgi_constraint_contract.hpp"
#include "vgi_companion_catalogs.hpp"
#include "vgi_exception.hpp"
#include "vgi_logging.hpp"
#include "vgi_oauth.hpp" // BuildCatalogIdentityScope (per-identity disk flush)

namespace duckdb {

static int WriteResultModeRank(const string &mode) {
	if (mode == "count") {
		return 0;
	}
	if (mode == "rows") {
		return 1;
	}
	if (mode == "changes") {
		return 2;
	}
	throw InternalException("Unknown validated VGI write result mode '%s'", mode);
}

static void RequireWriteResultMode(const VgiTableEntry &table, const string &operation, bool return_chunk) {
	const auto requested = return_chunk ? "rows" : "count";
	const auto &modes = table.GetTableInfo().write_result_modes;
	auto entry = modes.find(operation);
	if (entry == modes.end()) {
		throw BinderException(
		    vgi::ErrorInfo(vgi::error_subtype::kUnsupported)
		        .Set(vgi::error_key::kTable, table.name.GetIdentifierName())
		        .Set(vgi::error_key::kOperation, StringUtil::Upper(operation)),
		    StringUtil::Format("Table '%s' does not support %s", table.name, StringUtil::Upper(operation)));
	}
	// Only a table that declares this operation needs the constraint-enforcement
	// profile. Checked after the operation itself, so a read-only constrained
	// table reports "does not support UPDATE" whether or not the worker
	// negotiated vgi.constraint.enforce.v1.
	vgi::RequireNativeConstraintWrite(*table.GetCatalog().Cast<VgiCatalog>().attach_result(), table.GetTableInfo());
	if (WriteResultModeRank(entry->second) < WriteResultModeRank(requested)) {
		throw BinderException(
		    vgi::ErrorInfo(vgi::error_subtype::kUnsupported)
		        .Set(vgi::error_key::kTable, table.name.GetIdentifierName())
		        .Set(vgi::error_key::kOperation, StringUtil::Upper(operation))
		        .ExpectedActual(requested, entry->second),
		    StringUtil::Format("Table '%s' does not support result mode '%s' for %s (maximum is '%s')", table.name,
		                       requested, StringUtil::Upper(operation), entry->second));
	}
}

// Engines without TableCatalogEntry::GetDeleteReturningVirtualColumns (upstream
// DuckDB; see vgi_engine_compat.hpp) bind DELETE ... RETURNING as the user
// columns followed by every scan virtual column (rowid), and a reference to
// rowid binds. The provider's RETURNING rows carry user columns only, and this
// hook cannot see which columns the query uses, so refuse before any row is
// deleted rather than return values the worker never sent.
static void RequireDeleteReturningLayout(const VgiTableEntry &table, bool return_chunk) {
#if VGI_ENGINE_HAS_DELETE_RETURNING_VIRTUAL_COLUMNS
	(void)table;
	(void)return_chunk;
#else
	if (return_chunk && !table.GetVirtualColumns().empty()) {
		throw BinderException(
		    vgi::ErrorInfo(vgi::error_subtype::kUnsupported)
		        .Set(vgi::error_key::kTable, table.name.GetIdentifierName())
		        .Set(vgi::error_key::kOperation, "DELETE"),
		    StringUtil::Format("DELETE ... RETURNING on VGI table '%s' needs "
		                       "TableCatalogEntry::GetDeleteReturningVirtualColumns (duckdb/duckdb#28089), which this "
		                       "DuckDB engine lacks (see vgi_engine_features()). Run the DELETE without RETURNING, "
		                       "or use a Haybarn build.",
		                       table.name));
	}
#endif
}

VgiCatalog::VgiCatalog(AttachedDatabase &db_p, const std::string &internal_name, AccessMode access_mode,
                       std::shared_ptr<vgi::VgiAttachParameters> attach_params,
                       std::shared_ptr<vgi::CatalogAttachResult> attach_result, VgiObjectCounts eager_load_thresholds)
    : Catalog(db_p), access_mode_(access_mode), attach_parameters_(std::move(attach_params)),
      attach_result_(std::move(attach_result)), internal_name_(internal_name),
      eager_load_thresholds_(eager_load_thresholds), schemas(*this) {
	if (attach_result_) {
		last_known_catalog_version_.store(attach_result_->catalog_version);
	}
}

VgiCatalog::~VgiCatalog() {
	graveyard_->Close();
}

// Release the companion catalogs this attach referenced. Refcount-aware: a
// companion shared with another attached VGI catalog stays until its last
// referencer releases it (ReleaseCompanionCatalogs). DuckDB calls OnDetach
// after DetachInternal removed this database, without the database-manager
// lock, so a nested DetachDatabase is safe here.
void VgiCatalog::OnDetach(ClientContext &context) {
	// The attachment owns remote resources independently of individual queries.
	// DuckDB has already detached this catalog, so a cleanup failure cannot undo
	// that operation; the provider's expiry policy handles lost notifications.
	if (attach_result_ && !attach_result_->attach_opaque_data.empty()) {
		try {
			vgi::InvokeCatalogDetach({attach_parameters_, attach_result_->attach_opaque_data, {}}, context);
		} catch (const std::exception &error) {
			VGI_LOG(context, "catalog.detach.error", {{"catalog", internal_name_}, {"error_message", error.what()}});
		}
	}
	// Release the catalog's artifact pin; running/pooled subprocesses hold their
	// own leases, so cleanup cannot race live code.
	attach_parameters_->ReleaseWorkerArtifactAnchor();
	if (companion_catalogs_.empty()) {
		return;
	}
	vgi::ReleaseCompanionCatalogs(context, companion_catalogs_);
	companion_catalogs_.clear();
}

void VgiCatalog::Initialize(bool load_builtin) {
	// Schemas are loaded lazily.
}

optional<Identifier> VgiCatalog::GetDefaultSchema() const {
	if (!attach_result_ || !attach_result_->default_schema)
		return optional<Identifier>();
	return Identifier(*attach_result_->default_schema);
}

optional_ptr<CatalogEntry> VgiCatalog::CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) {
	if (access_mode_ == AccessMode::READ_ONLY) {
		throw BinderException(vgi::ErrorInfo(vgi::error_subtype::kReadOnly)
		                          .Set(vgi::error_key::kCatalog, GetName().GetIdentifierName())
		                          .Set(vgi::error_key::kOperation, "CREATE SCHEMA"),
		                      StringUtil::Format("Cannot CREATE SCHEMA in read-only VGI catalog '%s'", GetName()));
	}

	auto &context = transaction.GetContext();
	if (info.IsNested())
		throw NotImplementedException("Nested VGI schema creation is not yet qualified");
	if (!attach_result_) {
		throw IOException("VGI CREATE SCHEMA: catalog '%s' has no attach_result_", GetName());
	}
	auto &vgi_tx = VgiTransaction::Get(context, *this);

	auto on_conflict = vgi::MapOnConflict(info.on_conflict);

	vgi::CatalogRpcContext rpc_ctx {attach_parameters_, attach_result_->attach_opaque_data,
	                                vgi_tx.GetTransactionOpaqueData()};
	std::optional<std::string> comment;
	if (!info.comment.IsNull()) {
		comment = info.comment.GetValue<std::string>();
	}
	std::map<std::string, std::string> tags(info.tags.begin(), info.tags.end());
	vgi::InvokeCatalogSchemaCreate(rpc_ctx, info.SchemaName().GetIdentifierName(), on_conflict, comment, tags, context);

	// Invalidate via the deferred path so bound queries' CatalogEntry* stay valid.
	vgi_tx.ClearSchemaCache();
	ClearCache(/*force=*/false);
	return nullptr;
}

VgiSchemaSet &VgiCatalog::SchemaSet(ClientContext &context) {
	// Every lookup comes through here: keep what it finds alive until the
	// transaction ends, whatever other sessions drop meanwhile.
	VgiEntryGraveyard::PinForTransaction(graveyard_, context);
	// Non-transactional and frozen metadata can use shared entries without
	// starting a transaction (and another version probe).
	if (!attach_result_ || !attach_result_->supports_transactions || attach_result_->catalog_version_frozen) {
		return schemas;
	}
	auto &transaction = VgiTransaction::Get(context, *this);
	if (auto local = transaction.SchemaCache()) {
		return *local;
	}
	return schemas;
}

void VgiCatalog::ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) {
	SchemaSet(context).Scan(context, [&](CatalogEntry &entry) {
		// A schema seeded from catalog_contents decodes its SchemaInfo lazily;
		// scans (duckdb_schemas() & co.) read its comment and tags.
		auto &schema = entry.Cast<VgiSchemaEntry>();
		schema.EnsureSchemaInfo();
		callback(schema);
	});
}

optional_ptr<SchemaCatalogEntry> VgiCatalog::LookupSchema(CatalogTransaction transaction,
                                                          const EntryLookupInfo &schema_lookup,
                                                          OnEntryNotFound if_not_found) {
	return LookupSchemaPath(
	    transaction, schema_lookup, if_not_found, [&](const EntryLookupInfo &root) -> optional_ptr<CatalogEntry> {
		    return SchemaSet(transaction.GetContext()).GetEntry(transaction.GetContext(), root.GetEntryName());
	    });
}

//! Whether `plan` scans anything served by `worker_path`. Every VGI scan of the
//! worker counts, not just the target by name: another attach alias, a view or a
//! table function can read the same table.
static bool ScansWorker(const PhysicalOperator &plan, const std::string &worker_path) {
	if (plan.type == PhysicalOperatorType::TABLE_SCAN) {
		auto *scan = dynamic_cast<const vgi::VgiTableFunctionBindData *>(plan.Cast<PhysicalTableScan>().bind_data.get());
		if (scan && scan->worker_path() == worker_path) {
			return true;
		}
	}
	for (auto &child : plan.GetChildren()) {
		if (ScansWorker(child.get(), worker_path)) {
			return true;
		}
	}
	return false;
}

PhysicalOperator &VgiCatalog::PlanCreateTableAs(ClientContext &context, PhysicalPlanGenerator &planner,
                                                LogicalCreateTable &op, PhysicalOperator &plan) {
	// CTAS: the table is created at execution time (inside the transaction),
	// then the SELECT results are inserted. A replace whose SELECT may read the
	// table being replaced first collects the results, then does both.
	const bool reads_replaced_table = op.info->Base().on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT &&
	                                  ScansWorker(plan, attach_parameters_->worker_path());
	auto &insert = planner.Make<VgiPhysicalInsert>(op, op.schema, std::move(op.info), reads_replaced_table);
	insert.children.push_back(plan);
	return insert;
}

PhysicalOperator &VgiCatalog::PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner, LogicalInsert &op,
                                         optional_ptr<PhysicalOperator> plan) {
	auto &table = op.table.Cast<VgiTableEntry>();
	RequireWriteResultMode(table, "insert", op.return_chunk);
	// DuckDB's default resolution projection fills omitted columns, so Sink
	// always receives full-width rows.
	if (plan && !op.column_index_map.empty()) {
		plan = planner.ResolveDefaultsProjection(op, *plan);
	}
	// DuckDB's binder turns every INSERT ... ON CONFLICT / INSERT OR REPLACE into
	// a MERGE (Binder::GenerateMergeInto), so a bound INSERT always
	// throws on conflict. A deserialized plan could still carry another
	// action: refuse it before any row reaches the worker.
	if (op.on_conflict_info.action_type != OnConflictAction::THROW) {
		throw NotImplementedException(vgi::ErrorInfo(vgi::error_subtype::kUnsupported)
		                                  .Set(vgi::error_key::kTable, table.name.GetIdentifierName())
		                                  .Set(vgi::error_key::kOperation, "INSERT ON CONFLICT"),
		                              "INSERT ... ON CONFLICT on VGI table '%s' must be planned as a MERGE",
		                              table.name.GetIdentifierName());
	}
	auto &insert = planner.Make<VgiPhysicalInsert>(op, table, op.return_chunk);
	if (plan) {
		insert.children.push_back(*plan);
	}
	return insert;
}

PhysicalOperator &VgiCatalog::PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op,
                                         PhysicalOperator &plan) {
	auto &table = op.table.Cast<VgiTableEntry>();
	RequireWriteResultMode(table, "delete", op.return_chunk);
	RequireDeleteReturningLayout(table, op.return_chunk);
	auto &bound_ref = op.expressions[0]->Cast<BoundReferenceExpression>();
	auto &del = planner.Make<VgiPhysicalDelete>(op, table, op.return_chunk, bound_ref.Index());
	del.children.push_back(plan);
	return del;
}

PhysicalOperator &VgiCatalog::PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner, LogicalUpdate &op,
                                         PhysicalOperator &plan) {
	// Trigger OLD capture adds a second row image to the engine output. VGI
	// does not support triggers and its UPDATE response contains only NEW rows.
	if (op.capture_old_rows) {
		throw NotImplementedException("VGI UPDATE does not support returning the OLD row image");
	}
	auto &table = op.table.Cast<VgiTableEntry>();
	RequireWriteResultMode(table, "update", op.return_chunk);
	auto &upd = planner.Make<VgiPhysicalUpdate>(op, table, op.return_chunk, op.columns, std::move(op.expressions),
	                                            op.bound_defaults);
	upd.children.push_back(plan);
	return upd;
}

// MERGE INTO (and INSERT ... ON CONFLICT, which Binder::GenerateMergeInto
// rewrites to a MERGE before any catalog hook runs).
//
// VGI emulates MERGE with the table's ordinary write functions: every
// INSERT/UPDATE/DELETE action becomes one write call fed by PhysicalMergeInto.
// Each action operator must receive exactly the rows a plain INSERT/UPDATE/
// DELETE of the same table receives, so the action's own expressions are
// evaluated (and cast to the column types) in the action's projection
// (MergeIntoOperator::expressions), and the write operators reference the
// projected columns. This replicates DuckDB's PlanGenericMergeIntoAction
// (plan_merge_into.cpp); it is copied rather than called because those helpers
// are file-static and the generic Catalog::PlanMergeInto refuses RETURNING,
// which VGI supports.

//! An UPDATE action's `SET col = DEFAULT` arrives as a BoundDefaultExpression,
//! which a projection cannot execute: substitute the column's bound default.
static unique_ptr<Expression> ResolveMergeDefault(LogicalMergeInto &op, PhysicalIndex column,
                                                  unique_ptr<Expression> expr) {
	if (expr->GetExpressionType() != ExpressionType::VALUE_DEFAULT) {
		return expr;
	}
	auto &col = op.table.GetColumns().GetColumn(column);
	auto storage_idx = col.StorageOid();
	if (storage_idx < op.bound_defaults.size() && op.bound_defaults[storage_idx]) {
		return op.bound_defaults[storage_idx]->Copy();
	}
	return make_uniq<BoundConstantExpression>(Value(col.Type()));
}

//! Upstream CastActionExpressionsToColumnTypes: the operators of a regular
//! INSERT/UPDATE read values in the table's column types.
static void CastMergeExpressionsToColumnTypes(ClientContext &context, TableCatalogEntry &table,
                                              vector<unique_ptr<Expression>> &expressions,
                                              const vector<PhysicalIndex> &columns) {
	auto &table_columns = table.GetColumns();
	for (idx_t i = 0; i < expressions.size(); i++) {
		auto &target_type = columns.empty() ? table_columns.GetColumn(PhysicalIndex(i)).Type()
		                                    : table_columns.GetColumn(columns[i]).Type();
		if (expressions[i]->GetReturnType() == target_type) {
			continue;
		}
		expressions[i] = BoundCastExpression::AddCastToType(context, std::move(expressions[i]), target_type);
	}
}

static unique_ptr<MergeIntoOperator> VgiPlanMergeIntoAction(ClientContext &context, LogicalMergeInto &op,
                                                            PhysicalPlanGenerator &planner, PhysicalOperator &plan,
                                                            BoundMergeIntoAction &action) {
	auto result = make_uniq<MergeIntoOperator>();
	result->action_type = action.action_type;
	result->condition = std::move(action.condition);

	auto &table = op.table.Cast<VgiTableEntry>();

	switch (action.action_type) {
	case MergeActionType::MERGE_UPDATE: {
		// A regular UPDATE reads [new values..., rowid]: project the action's
		// rows into that layout and give the operator references into it.
		for (idx_t i = 0; i < action.expressions.size(); i++) {
			action.expressions[i] = ResolveMergeDefault(op, action.columns[i], std::move(action.expressions[i]));
		}
		CastMergeExpressionsToColumnTypes(context, op.table, action.expressions, action.columns);
		vector<unique_ptr<Expression>> select_list;
		vector<unique_ptr<Expression>> update_expressions;
		for (auto &expr : action.expressions) {
			update_expressions.push_back(make_uniq<BoundReferenceExpression>(expr->GetReturnType(), select_list.size()));
			select_list.push_back(std::move(expr));
		}
		// The row id columns are the trailing columns of the merge input.
		for (idx_t i = op.row_id_start; i < plan.types.size(); i++) {
			select_list.push_back(make_uniq<BoundReferenceExpression>(plan.types[i], i));
		}
		result->expressions = std::move(select_list);
		auto &upd = planner.Make<VgiPhysicalUpdate>(op, table, op.return_chunk, std::move(action.columns),
		                                            std::move(update_expressions), op.bound_defaults);
		result->op = upd;
		break;
	}
	case MergeActionType::MERGE_DELETE: {
		// A regular DELETE reads the row id; reference it in the merge input.
		auto &del = planner.Make<VgiPhysicalDelete>(op, table, op.return_chunk, op.row_id_start);
		result->op = del;
		break;
	}
	case MergeActionType::MERGE_INSERT: {
		// The action's expressions generate the full row a regular INSERT reads.
		if (!action.column_index_map.empty()) {
			vector<unique_ptr<Expression>> new_expressions;
			for (auto &col : op.table.GetColumns().Physical()) {
				auto storage_idx = col.StorageOid();
				auto mapped_index = action.column_index_map[col.Physical()];
				if (mapped_index == DConstants::INVALID_INDEX) {
					new_expressions.push_back(op.bound_defaults[storage_idx]->Copy());
				} else {
					new_expressions.push_back(std::move(action.expressions[mapped_index]));
				}
			}
			action.expressions = std::move(new_expressions);
		}
		for (idx_t i = 0; i < action.expressions.size(); i++) {
			action.expressions[i] = ResolveMergeDefault(op, PhysicalIndex(i), std::move(action.expressions[i]));
		}
		CastMergeExpressionsToColumnTypes(context, op.table, action.expressions, vector<PhysicalIndex>());
		result->expressions = std::move(action.expressions);
		auto &ins = planner.Make<VgiPhysicalInsert>(op, table, op.return_chunk);
		result->op = ins;
		break;
	}
	case MergeActionType::MERGE_ERROR:
		result->expressions = std::move(action.expressions);
		break;
	case MergeActionType::MERGE_DO_NOTHING:
		break;
	default:
		throw InternalException("Unsupported merge action");
	}
	return result;
}

PhysicalOperator &VgiCatalog::PlanMergeInto(ClientContext &context, PhysicalPlanGenerator &planner,
                                            LogicalMergeInto &op, PhysicalOperator &plan) {
	auto &table_for_returning = op.table.Cast<VgiTableEntry>();

	// Refuse MERGE on multi-branch tables whatever its clauses: an INSERT-only
	// MERGE would otherwise pass, since the INSERT refusal permits a writable
	// arm (docs/multi_branch.md). The single-branch hint skips the RPC.
	if (!table_for_returning.IsKnownSingleBranchNoAT()) {
		auto branches_result = table_for_returning.FetchScanBranches(context, /*at_unit=*/"", /*at_value=*/"");
		if (branches_result.branches.size() > 1) {
			throw BinderException(
			    vgi::ErrorInfo(vgi::error_subtype::kUnsupported)
			        .Set(vgi::error_key::kTable, table_for_returning.ParentSchema().name.GetIdentifierName() + "." +
			                                         table_for_returning.name.GetIdentifierName())
			        .Set(vgi::error_key::kOperation, "MERGE"),
			    StringUtil::Format("MERGE is not supported on multi-branch VGI table '%s.%s' (%d branches). "
			                       "Issue the MERGE directly against the writable arm's underlying VGI table "
			                       "(declare it as a single-branch VGI table for write access). "
			                       "(MERGE on multi-branch tables is not supported pending concrete "
			                       "customer requirements for cross-arm semantics — see "
			                       "docs/multi_branch.md.)",
			                       table_for_returning.ParentSchema().name.GetIdentifierName(),
			                       table_for_returning.name, static_cast<int>(branches_result.branches.size())));
		}
	}

	// The operations the MERGE needs, before anything else: an undeclared
	// operation reports "does not support INSERT/UPDATE/DELETE" (also for
	// INSERT ... ON CONFLICT on a read-only table).
	for (auto &entry : op.actions) {
		for (auto &action : entry.second) {
			switch (action->action_type) {
			case MergeActionType::MERGE_UPDATE:
				RequireWriteResultMode(table_for_returning, "update", op.return_chunk);
				break;
			case MergeActionType::MERGE_DELETE:
				RequireWriteResultMode(table_for_returning, "delete", op.return_chunk);
				break;
			case MergeActionType::MERGE_INSERT:
				RequireWriteResultMode(table_for_returning, "insert", op.return_chunk);
				break;
			default:
				break;
			}
		}
	}

	// PhysicalMergeInto matches target rows by their row id (the trailing
	// columns of the merge input). A table without one would reach
	// PhysicalMergeInto's InternalException("MERGE row ID index is out of
	// range") at execution, which invalidates the database: refuse here.
	if (table_for_returning.GetRowIdColumns().empty() || op.row_id_start >= plan.types.size()) {
		throw BinderException(
		    vgi::ErrorInfo(vgi::error_subtype::kUnsupported)
		        .Set(vgi::error_key::kTable, table_for_returning.ParentSchema().name.GetIdentifierName() + "." +
		                                         table_for_returning.name.GetIdentifierName())
		        .Set(vgi::error_key::kOperation, "MERGE"),
		    StringUtil::Format("MERGE INTO (and INSERT ... ON CONFLICT / INSERT OR REPLACE, which DuckDB runs as a "
		                       "MERGE) is not supported on VGI table '%s.%s': the table has no row id. VGI emulates "
		                       "MERGE with the table's write functions and matches target rows by row id; the worker "
		                       "must declare a row-id column for the table.",
		                       table_for_returning.ParentSchema().name.GetIdentifierName(),
		                       table_for_returning.name.GetIdentifierName()));
	}

	map<MergeActionCondition, vector<unique_ptr<MergeIntoOperator>>> actions;

	idx_t append_count = 0;
	for (auto &entry : op.actions) {
		vector<unique_ptr<MergeIntoOperator>> planned_actions;
		for (auto &action : entry.second) {
			if (action->action_type == MergeActionType::MERGE_INSERT) {
				append_count++;
			}
			if (action->action_type == MergeActionType::MERGE_UPDATE && action->update_is_del_and_insert) {
				append_count++;
			}
			planned_actions.push_back(VgiPlanMergeIntoAction(context, op, planner, plan, *action));
		}
		actions.emplace(entry.first, std::move(planned_actions));
	}

	bool parallel = append_count <= 1 && !op.return_chunk;

	auto &result = planner.Make<PhysicalMergeInto>(op.types, plan, std::move(actions), op.row_id_start, op.source_marker,
	                                               parallel, op.return_chunk, append_count > 1);
	return result;
}

DatabaseSize VgiCatalog::GetDatabaseSize(ClientContext &context) {
	DatabaseSize size;
	size.free_blocks = 0;
	size.total_blocks = 0;
	size.used_blocks = 0;
	size.wal_size = 0;
	size.block_size = 0;
	return size;
}

bool VgiCatalog::InMemory() {
	return true;
}

std::string VgiCatalog::GetDBPath() {
	return attach_parameters_ ? attach_parameters_->worker_path() : "";
}

void VgiCatalog::ClearCache(bool force) {
	// Every clear (version bump, DDL, vgi_clear_cache()) also drops this
	// catalog's result-cache entries.
	if (attach_parameters_) {
		// The identity scope (catalog name + auth fingerprint) selects this
		// identity's disk shard, so only its on-disk entries are dropped.
		auto identity = vgi::BuildCatalogIdentityScope(attach_parameters_->catalog_name(), attach_parameters_->auth());
		vgi::GetResultCache(GetDatabase()).FlushCatalog(attach_parameters_->catalog_name(), identity);
		// Per-value memo arenas carry no catalog name, only a key fingerprint, so
		// this drops every catalog's: another catalog's cost is a recompute.
		vgi::GetMemoArenaRegistry(GetDatabase()).FlushAll();
	}
	{
		// A revalidation snapshot not yet taken predates whatever this clear is
		// for (DDL, a version bump, vgi_clear_cache()); the reload fetches anew.
		std::lock_guard<std::mutex> lk(contents_mutex_);
		pending_contents_.reset();
	}
	AbsorbDroppedEntries(schemas.HarvestEntries());
	if (force) {
		graveyard_->Purge();
	}
}

void VgiCatalog::AbsorbDroppedEntry(unique_ptr<CatalogEntry> entry) {
	std::vector<unique_ptr<CatalogEntry>> entries;
	entries.push_back(std::move(entry));
	graveyard_->Bury(std::move(entries));
}

void VgiCatalog::AbsorbDroppedEntries(std::vector<unique_ptr<CatalogEntry>> entries) {
	graveyard_->Bury(std::move(entries));
}

bool VgiCatalog::CheckAndInvalidateCache(ClientContext &context, const std::vector<uint8_t> &transaction_opaque_data) {
	// Without a completed catalog_attach there is no attach_opaque_data to
	// address the worker with.
	if (!attach_result_) {
		VGI_LOG(context, "catalog.invalidate.skip", {{"reason", "no_attach_result"}});
		return false;
	}
	if (attach_result_->catalog_version_frozen) {
		VGI_LOG(context, "catalog.invalidate.skip", {{"reason", "frozen"}});
		return false;
	}

	vgi::CatalogRpcContext rpc_ctx {attach_parameters_, attach_result_->attach_opaque_data, transaction_opaque_data};

	// Conditional revalidation replaces the catalog_version poll when the
	// caches were built from a catalog_contents snapshot that carried an etag.
	std::optional<std::string> etag;
	{
		std::lock_guard<std::mutex> lk(contents_mutex_);
		etag = contents_etag_;
	}
	if (etag && attach_result_->supports_catalog_contents && vgi::UseCatalogContents(context)) {
		if (!schemas.Loaded()) {
			// Nothing is cached (cleared by DDL / vgi_clear_cache()): the next
			// schema-set load fetches a fresh snapshot anyway, so a conditional
			// call now could only cost a second catalog_contents.
			VGI_LOG(context, "catalog.invalidate.skip", {{"reason", "not_loaded"}});
			return false;
		}
		if (auto cleared = RevalidateContents(context, rpc_ctx, *etag)) {
			return *cleared;
		}
	}

	int64_t current_version = vgi::InvokeCatalogVersion(rpc_ctx, context);
	int64_t last_version = last_known_catalog_version_.load();

	// Version 0 means unimplemented/unknown: always clear.
	if (current_version == 0) {
		VGI_LOG(context, "catalog.invalidate",
		        {{"current_version", std::to_string(current_version)},
		         {"last_version", std::to_string(last_version)},
		         {"action", "clear_unknown"}});
		ClearCache();
		return true;
	}

	if (current_version != last_version) {
		VGI_LOG(context, "catalog.invalidate",
		        {{"current_version", std::to_string(current_version)},
		         {"last_version", std::to_string(last_version)},
		         {"action", "clear_changed"}});
		last_known_catalog_version_.store(current_version);
		ClearCache();
		return true;
	}

	VGI_LOG(context, "catalog.invalidate",
	        {{"current_version", std::to_string(current_version)},
	         {"last_version", std::to_string(last_version)},
	         {"action", "noop"}});
	return false;
}

bool VgiCatalog::AdoptCatalogVersion(int64_t version) {
	// Versions are monotonic within a session: keep the larger of the two, and
	// report a snapshot older than what is already known.
	int64_t known = last_known_catalog_version_.load(std::memory_order_acquire);
	while (version >= known) {
		if (version == known ||
		    last_known_catalog_version_.compare_exchange_weak(known, version, std::memory_order_acq_rel)) {
			return true;
		}
	}
	return false;
}

// A failed catalog_contents falls back to the per-schema RPCs only when the
// worker itself could not answer (it advertised the call but raised, or
// answered nothing usable). A snapshot that arrived damaged must fail the
// statement: a corrupted or missing externalized object (checksum, size, 404
// on the pointer's URL), a body over a client size bound, or an interrupt.
// Falling back there would hide storage corruption behind a slower load.
static bool CatalogContentsFailureIsFatal(const std::exception &e) {
	ErrorData data(e);
	if (data.Type() == ExceptionType::INTERRUPT) {
		return true;
	}
	const auto &info = data.ExtraInfo();
	auto delivery = info.find(vgi::error_key::kDelivery);
	if (delivery != info.end() && delivery->second == "external_location") {
		return true;
	}
	auto subtype = info.find(vgi::error_key::kErrorSubtype);
	if (subtype != info.end() &&
	    (subtype->second == vgi::error_subtype::kChecksumMismatch ||
	     subtype->second == vgi::error_subtype::kResponseTooLarge)) {
		return true;
	}
	return false;
}

bool VgiCatalog::ReloadUsesCatalogContents() {
	if (attach_result_->catalog_version_frozen || GetKnownCatalogVersion() != 0) {
		return true;
	}
	std::lock_guard<std::mutex> lk(contents_mutex_);
	return contents_etag_.has_value();
}

std::shared_ptr<vgi::VgiCatalogContents> VgiCatalog::TakeCatalogContents(ClientContext &context,
                                                                         const vgi::CatalogRpcContext &rpc_ctx) {
	// catalog_contents has no transaction argument. Its committed snapshot
	// cannot seed mutable transaction metadata, even before the first mutation.
	// Frozen catalogs promise schema/object information never changes.
	if (!rpc_ctx.transaction_opaque_data.empty() && (!attach_result_ || !attach_result_->catalog_version_frozen)) {
		return nullptr;
	}
	if (!attach_result_ || !attach_result_->supports_catalog_contents) {
		return nullptr;
	}
	std::shared_ptr<vgi::VgiCatalogContents> pending;
	bool reload;
	{
		std::lock_guard<std::mutex> lk(contents_mutex_);
		pending = std::move(pending_contents_);
		reload = contents_loaded_once_;
		contents_loaded_once_ = true;
	}
	const auto forget_etag = [&]() {
		// Caches about to be built without catalog_contents have no etag:
		// the next transaction start polls catalog_version instead.
		std::lock_guard<std::mutex> lk(contents_mutex_);
		contents_etag_.reset();
	};
	if (!vgi::UseCatalogContents(context)) {
		forget_etag();
		return nullptr;
	}
	if (pending) {
		VGI_LOG(context, "catalog.contents",
		        {{"outcome", "loaded"},
		         {"source", "revalidation"},
		         {"schemas", std::to_string(pending->schemas.size())},
		         {"catalog_version", std::to_string(pending->catalog_version)}});
		return pending;
	}
	// Version-0 rule: a non-frozen worker reporting version 0 without an etag
	// has its cache cleared at every transaction start; reloading the whole
	// catalog each time would download it per statement, so reload lazily.
	if (reload && !ReloadUsesCatalogContents()) {
		VGI_LOG(context, "catalog.contents", {{"outcome", "skipped"}, {"reason", "unversioned_reload"}});
		return nullptr;
	}
	// Version adoption: a snapshot at least as new as the known version is
	// current, and its version becomes the known one (so the next
	// transaction-start check does not clear it as "changed"). An older one
	// (a lagging replica / reordered response) is retried once, then the
	// per-schema RPCs are used. A snapshot version of 0 means "unknown", as
	// for catalog_version, and is accepted without adopting it.
	for (int attempt = 1; attempt <= 2; attempt++) {
		std::shared_ptr<vgi::VgiCatalogContents> snapshot;
		try {
			snapshot = std::make_shared<vgi::VgiCatalogContents>(vgi::InvokeCatalogContents(rpc_ctx, context));
		} catch (std::exception &e) {
			forget_etag();
			if (CatalogContentsFailureIsFatal(e)) {
				VGI_LOG(context, "catalog.contents", {{"outcome", "error"}, {"error_message", e.what()}});
				throw;
			}
			VGI_LOG(context, "catalog.contents", {{"outcome", "fallback"}, {"error_message", e.what()}});
			return nullptr;
		}
		const int64_t known = GetKnownCatalogVersion();
		if (snapshot->catalog_version == 0 || AdoptCatalogVersion(snapshot->catalog_version)) {
			{
				std::lock_guard<std::mutex> lk(contents_mutex_);
				contents_etag_ = snapshot->etag;
			}
			VGI_LOG(context, "catalog.contents",
			        {{"outcome", "loaded"},
			         {"schemas", std::to_string(snapshot->schemas.size())},
			         {"catalog_version", std::to_string(snapshot->catalog_version)},
			         {"etag", snapshot->etag.value_or("")}});
			return snapshot;
		}
		VGI_LOG(context, "catalog.contents",
		        {{"outcome", "stale"},
		         {"attempt", std::to_string(attempt)},
		         {"catalog_version", std::to_string(snapshot->catalog_version)},
		         {"known_version", std::to_string(known)}});
	}
	VGI_LOG(context, "catalog.contents",
	        {{"outcome", "fallback"}, {"error_message", "snapshot older than known catalog_version"}});
	forget_etag();
	return nullptr;
}

std::optional<bool> VgiCatalog::RevalidateContents(ClientContext &context, const vgi::CatalogRpcContext &rpc_ctx,
                                                   const std::string &etag) {
	std::shared_ptr<vgi::VgiCatalogContents> snapshot;
	try {
		snapshot = std::make_shared<vgi::VgiCatalogContents>(vgi::InvokeCatalogContents(rpc_ctx, context, etag));
	} catch (std::exception &e) {
		{
			std::lock_guard<std::mutex> lk(contents_mutex_);
			contents_etag_.reset();
		}
		if (CatalogContentsFailureIsFatal(e)) {
			VGI_LOG(context, "catalog.invalidate",
			        {{"via", "catalog_contents"}, {"action", "revalidate_error"}, {"error_message", e.what()}});
			throw;
		}
		VGI_LOG(context, "catalog.invalidate",
		        {{"via", "catalog_contents"}, {"action", "revalidate_failed"}, {"error_message", e.what()}});
		return std::nullopt;
	}
	const int64_t last_version = GetKnownCatalogVersion();
	const auto log = [&](const char *action) {
		VGI_LOG(context, "catalog.invalidate",
		        {{"via", "catalog_contents"},
		         {"current_version", std::to_string(snapshot->catalog_version)},
		         {"last_version", std::to_string(last_version)},
		         {"etag", snapshot->etag.value_or("")},
		         {"action", action}});
	};
	if (snapshot->not_modified) {
		// Same contents: keep every cache. The version may still have moved
		// (e.g. a DDL that was undone); record it.
		if (snapshot->catalog_version != 0) {
			AdoptCatalogVersion(snapshot->catalog_version);
		}
		log("not_modified");
		return false;
	}
	// The catalog changed (or the worker stopped revalidating). Replace the
	// snapshot: clear the sets, then hand the fresh contents to the next
	// schema-set load. An older snapshot (version went backwards) is not
	// reused; the reload fetches its own, under the adoption rule.
	const bool current = snapshot->catalog_version == 0 || AdoptCatalogVersion(snapshot->catalog_version);
	log(current ? "clear_modified" : "clear_stale");
	ClearCache();
	std::lock_guard<std::mutex> lk(contents_mutex_);
	contents_etag_ = current ? snapshot->etag : std::nullopt;
	if (current) {
		pending_contents_ = std::move(snapshot);
	}
	return true;
}

void VgiCatalog::DropSchema(ClientContext &context, DropInfo &info) {
	if (info.GetQualifiedName().Path().size() > 2)
		throw NotImplementedException("Nested VGI schema deletion is not yet qualified");
	if (access_mode_ == AccessMode::READ_ONLY) {
		throw BinderException(vgi::ErrorInfo(vgi::error_subtype::kReadOnly)
		                          .Set(vgi::error_key::kCatalog, GetName().GetIdentifierName())
		                          .Set(vgi::error_key::kOperation, "DROP SCHEMA"),
		                      StringUtil::Format("Cannot DROP SCHEMA in read-only VGI catalog '%s'", GetName()));
	}

	bool ignore_not_found = (info.if_not_found == OnEntryNotFound::RETURN_NULL);
	bool cascade = (info.cascade);

	if (!attach_result_) {
		throw IOException("VGI DROP SCHEMA: catalog '%s' has no attach_result_", GetName());
	}
	auto &vgi_tx = VgiTransaction::Get(context, *this);

	vgi::CatalogRpcContext rpc_ctx {attach_parameters_, attach_result_->attach_opaque_data,
	                                vgi_tx.GetTransactionOpaqueData()};
	vgi::InvokeCatalogSchemaDrop(rpc_ctx, info.GetQualifiedName().Name().GetIdentifierName(), ignore_not_found, cascade,
	                             context);

	// Invalidate schema cache via the deferred path so any bound query
	// holding a CatalogEntry* doesn't dangle.
	vgi_tx.ClearSchemaCache();
	ClearCache(/*force=*/false);
}

} // namespace duckdb
