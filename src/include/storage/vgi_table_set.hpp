// © Copyright 2025, 2026 Query Farm LLC - https://query.farm
#pragma once

#include "duckdb/common/types.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "storage/vgi_catalog_set.hpp"
#include "vgi_catalog_metadata.hpp"

namespace duckdb {

class VgiSchemaEntry;

class VgiTableSet : public VgiCatalogSet {
public:
	VgiTableSet(Catalog &catalog, VgiSchemaEntry &schema);

	// Hides VgiCatalogSet::GetEntry: loads a single table on demand.
	optional_ptr<CatalogEntry> GetEntry(ClientContext &context, const std::string &name);
	//! One attempt; `raced` means the set changed meanwhile and the null result is no answer.
	optional_ptr<CatalogEntry> GetEntryOnce(ClientContext &context, const std::string &name, bool &raced);

	// AT clause (time travel): fetched per call, owned by the transaction, not cached.
	optional_ptr<CatalogEntry> GetEntry(ClientContext &context, const EntryLookupInfo &lookup_info);

protected:
	void LoadEntries(ClientContext &context,
	                  const std::lock_guard<std::mutex> &_load_lock) override;

	std::string CacheKindName() const override {
		return "table";
	}

private:
	VgiSchemaEntry &schema_;
};

} // namespace duckdb
