// © Copyright 2026, Query.Farm LLC - https://query.farm
// SPDX-License-Identifier: Apache-2.0
//
// Catalog cache lifetimes under concurrency, with no worker: a listing that was
// invalidated while it loaded, and dropped entries a transaction still points at.

#include "catch.hpp"

#include "duckdb.hpp"
#include "duckdb/catalog/catalog_entry.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database_manager.hpp"
#include "storage/vgi_catalog.hpp"
#include "storage/vgi_catalog_set.hpp"
#include "vgi_attach_parameters.hpp"
#include "vgi_catalog_metadata.hpp"

#include <functional>
#include <memory>

using namespace duckdb;

namespace {

class ProbeEntry : public CatalogEntry {
public:
	ProbeEntry(Catalog &catalog, const string &name, std::shared_ptr<int> destroyed = nullptr)
	    : CatalogEntry(CatalogType::SCHEMA_ENTRY, catalog, Identifier(name)), destroyed_(std::move(destroyed)) {
	}
	~ProbeEntry() override {
		if (destroyed_) {
			++*destroyed_;
		}
	}

private:
	std::shared_ptr<int> destroyed_;
};

struct Fixture {
	Fixture() : db(nullptr), con(db) {
		con.BeginTransaction();
		auto attached = DatabaseManager::Get(*con.context).GetDatabase(*con.context, "memory");
		REQUIRE(attached);
		catalog = make_uniq<VgiCatalog>(*attached, "probe", AccessMode::READ_WRITE, nullptr, nullptr, VgiObjectCounts());
		con.Commit();
	}
	unique_ptr<CatalogEntry> Probe(const string &name, std::shared_ptr<int> destroyed = nullptr) {
		return make_uniq<ProbeEntry>(*catalog, name, std::move(destroyed));
	}
	// What any statement on the catalog does first.
	void Use() {
		catalog->ScanSchemas(*con.context, [](SchemaCatalogEntry &) {});
	}
	void DropMany() {
		for (int i = 0; i < 3000; i++) {
			catalog->AbsorbDroppedEntry(Probe("filler"));
		}
	}
	DuckDB db;
	Connection con;
	unique_ptr<VgiCatalog> catalog;
};

// A worker's listing: `during` runs after the listing is read, before it is published.
class ListingSet : public VgiCatalogSet {
public:
	explicit ListingSet(Catalog &catalog) : VgiCatalogSet(catalog, nullptr) {
	}
	std::vector<string> remote;
	std::function<void()> during;
	int loads = 0;

protected:
	void LoadEntries(ClientContext &context, const std::lock_guard<std::mutex> &) override {
		loads++;
		auto listing = remote;
		if (during) {
			auto hook = std::move(during);
			during = nullptr;
			hook();
		}
		for (auto &name : listing) {
			std::lock_guard<std::mutex> lock(entry_lock_);
			PublishLoadedLocked(make_uniq<ProbeEntry>(catalog_, name));
		}
	}
};

} // namespace

TEST_CASE("a listing invalidated while it loads is not published", "[catalog-lifetime]") {
	Fixture f;
	ListingSet set(*f.catalog);
	set.remote = {"kept", "dropped"};
	// Another session's DDL lands between the worker's answer and its publication.
	set.during = [&] {
		set.remote = {"kept", "created"};
		set.HarvestEntries();
	};
	f.con.BeginTransaction();
	auto &context = *f.con.context;
	CHECK(set.GetEntry(context, "created"));
	CHECK_FALSE(set.GetEntry(context, "dropped"));
	CHECK(set.GetEntry(context, "kept"));
	CHECK(set.loads == 2);
	f.con.Commit();
}

TEST_CASE("a listing nobody invalidated loads once", "[catalog-lifetime]") {
	Fixture f;
	ListingSet set(*f.catalog);
	set.remote = {"kept"};
	f.con.BeginTransaction();
	CHECK(set.GetEntry(*f.con.context, "kept"));
	CHECK_FALSE(set.GetEntry(*f.con.context, "absent"));
	CHECK(set.loads == 1);
	f.con.Commit();
}

TEST_CASE("a dropped entry outlives every transaction that could hold it", "[catalog-lifetime]") {
	Fixture f;
	auto destroyed = std::make_shared<int>(0);
	f.con.BeginTransaction();
	f.Use();
	// Dropped by other sessions while this transaction runs, then buried under
	// far more drops than are kept.
	f.catalog->AbsorbDroppedEntry(f.Probe("held", destroyed));
	f.DropMany();
	CHECK(*destroyed == 0);
	f.con.Commit();
	f.DropMany();
	CHECK(*destroyed == 1);
}

TEST_CASE("vgi_clear_cache does not free entries under a running transaction", "[catalog-lifetime]") {
	Fixture f;
	auto destroyed = std::make_shared<int>(0);
	f.con.BeginTransaction();
	f.Use();
	f.catalog->AbsorbDroppedEntry(f.Probe("held", destroyed));
	f.catalog->ClearCache(/*force=*/true);
	CHECK(*destroyed == 0);
	f.con.Rollback();
	CHECK(*destroyed == 1);
}

TEST_CASE("dropped entries are bounded when no transaction holds them", "[catalog-lifetime]") {
	Fixture f;
	auto destroyed = std::make_shared<int>(0);
	f.catalog->AbsorbDroppedEntry(f.Probe("old", destroyed));
	f.DropMany();
	CHECK(*destroyed == 1);
}
