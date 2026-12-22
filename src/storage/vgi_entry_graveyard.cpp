// © Copyright 2026 Query Farm LLC - https://query.farm
#include "storage/vgi_entry_graveyard.hpp"

#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"

#include <map>

namespace duckdb {

namespace {

//! The pins of one session's current transaction, one per VGI catalog it used.
class VgiEntryPins : public ClientContextState {
public:
	static constexpr const char *kKey = "vgi_entry_pins";

	~VgiEntryPins() override {
		Release();
	}
	void Add(const std::shared_ptr<VgiEntryGraveyard> &graveyard) {
		std::lock_guard<std::mutex> lock(mutex_);
		if (pins_.find(graveyard) == pins_.end()) {
			pins_.emplace(graveyard, graveyard->Pin());
		}
	}
	void TransactionCommit(MetaTransaction &, ClientContext &) override {
		Release();
	}
	void TransactionRollback(MetaTransaction &, ClientContext &) override {
		Release();
	}

private:
	void Release() {
		std::map<std::shared_ptr<VgiEntryGraveyard>, uint64_t> pins;
		{
			std::lock_guard<std::mutex> lock(mutex_);
			pins.swap(pins_);
		}
		for (auto &pin : pins) {
			pin.first->Unpin(pin.second);
		}
	}

	std::mutex mutex_;
	std::map<std::shared_ptr<VgiEntryGraveyard>, uint64_t> pins_;
};

} // namespace

void VgiEntryGraveyard::PinForTransaction(const std::shared_ptr<VgiEntryGraveyard> &graveyard,
                                          ClientContext &context) {
	context.registered_state->GetOrCreate<VgiEntryPins>(VgiEntryPins::kKey)->Add(graveyard);
}

uint64_t VgiEntryGraveyard::Pin() {
	std::lock_guard<std::mutex> lock(mutex_);
	pins_.insert(next_pin_);
	return next_pin_++;
}

void VgiEntryGraveyard::Unpin(uint64_t pin) {
	Buried freed;
	std::lock_guard<std::mutex> lock(mutex_);
	pins_.erase(pin);
	freed = TakeFreeableLocked();
}

void VgiEntryGraveyard::Bury(std::vector<unique_ptr<CatalogEntry>> entries) {
	Buried freed;
	std::lock_guard<std::mutex> lock(mutex_);
	for (auto &entry : entries) {
		if (entry) {
			buried_.emplace_back(next_pin_, std::move(entry));
		}
	}
	freed = TakeFreeableLocked();
}

void VgiEntryGraveyard::Purge() {
	Buried freed;
	std::lock_guard<std::mutex> lock(mutex_);
	purge_below_ = next_pin_ + 1;
	freed = TakeFreeableLocked();
}

void VgiEntryGraveyard::Close() {
	std::deque<std::pair<uint64_t, unique_ptr<CatalogEntry>>> freed;
	std::lock_guard<std::mutex> lock(mutex_);
	freed.swap(buried_);
}

VgiEntryGraveyard::Buried VgiEntryGraveyard::TakeFreeableLocked() {
	Buried freed;
	while (!buried_.empty()) {
		const auto buried_at = buried_.front().first;
		if (!pins_.empty() && *pins_.begin() < buried_at) {
			break; // so is everything behind it
		}
		if (buried_.size() <= kLimit && buried_at >= purge_below_) {
			break;
		}
		freed.push_back(std::move(buried_.front().second));
		buried_.pop_front();
	}
	return freed;
}

} // namespace duckdb
