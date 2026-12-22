// © Copyright 2026 Query Farm LLC - https://query.farm
#pragma once

#include "duckdb/catalog/catalog_entry.hpp"

#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <set>
#include <utility>
#include <vector>

namespace duckdb {

class ClientContext;

//! Entries dropped from a VgiCatalog's caches. DuckDB's binder and plans keep raw
//! CatalogEntry pointers, so an entry must outlive every transaction that may have
//! looked it up. Each such transaction holds a pin; an entry is freed only once
//! every pin taken before it was dropped is gone. (A prepared statement keeps none
//! across transactions: VGI catalogs report no version, so DuckDB rebinds it.)
class VgiEntryGraveyard {
public:
	//! Past this many, unpinned entries are freed, oldest first.
	static constexpr size_t kLimit = 1024;

	//! Pin until the context's current transaction ends. Call before any lookup.
	static void PinForTransaction(const std::shared_ptr<VgiEntryGraveyard> &graveyard, ClientContext &context);

	void Bury(std::vector<unique_ptr<CatalogEntry>> entries);
	//! Free everything buried so far, as soon as no pin protects it.
	void Purge();
	//! The catalog is going away: free everything now.
	void Close();

	uint64_t Pin();
	void Unpin(uint64_t pin);

private:
	using Buried = std::vector<unique_ptr<CatalogEntry>>;
	//! Entries to destroy, after releasing mutex_.
	Buried TakeFreeableLocked();

	std::mutex mutex_;
	uint64_t next_pin_ = 0;
	std::set<uint64_t> pins_;
	//! (next_pin_ when buried, entry), oldest first: pins below that number protect it.
	std::deque<std::pair<uint64_t, unique_ptr<CatalogEntry>>> buried_;
	uint64_t purge_below_ = 0;
};

} // namespace duckdb
