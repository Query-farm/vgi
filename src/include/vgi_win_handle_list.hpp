// © Copyright 2026 Query Farm LLC - https://query.farm
#pragma once

#if defined(_WIN32)

#include <windows.h>

#include <algorithm>
#include <initializer_list>
#include <vector>

namespace duckdb {
namespace vgi {

// The handles a CreateProcess call lets its child inherit, and no others. Plain
// bInheritHandles=TRUE passes on every inheritable handle in the process,
// including the pipe ends another thread is creating for a different worker; that
// worker's death would then never show up as EOF. Assign Get() to
// STARTUPINFOEX::lpAttributeList and pass EXTENDED_STARTUPINFO_PRESENT.
class InheritedHandleList {
public:
	explicit InheritedHandleList(std::initializer_list<HANDLE> handles) {
		for (HANDLE handle : handles) {
			DWORD flags = 0;
			// CreateProcess rejects a list naming a handle twice or one that is not inheritable.
			if (handle && handle != INVALID_HANDLE_VALUE && GetHandleInformation(handle, &flags) &&
			    (flags & HANDLE_FLAG_INHERIT) &&
			    std::find(handles_.begin(), handles_.end(), handle) == handles_.end()) {
				handles_.push_back(handle);
			}
		}
		SIZE_T size = 0;
		InitializeProcThreadAttributeList(nullptr, 1, 0, &size);
		storage_.resize(size);
		auto *list = reinterpret_cast<LPPROC_THREAD_ATTRIBUTE_LIST>(storage_.data());
		if (handles_.empty() || !InitializeProcThreadAttributeList(list, 1, 0, &size)) {
			return;
		}
		list_ = list;
		if (!UpdateProcThreadAttribute(list_, 0, PROC_THREAD_ATTRIBUTE_HANDLE_LIST, handles_.data(),
		                               handles_.size() * sizeof(HANDLE), nullptr, nullptr)) {
			DeleteProcThreadAttributeList(list_);
			list_ = nullptr;
		}
	}
	~InheritedHandleList() {
		if (list_) {
			DeleteProcThreadAttributeList(list_);
		}
	}
	InheritedHandleList(const InheritedHandleList &) = delete;
	InheritedHandleList &operator=(const InheritedHandleList &) = delete;

	// Null if the list could not be built; the child then inherits as before.
	LPPROC_THREAD_ATTRIBUTE_LIST Get() const {
		return list_;
	}

private:
	std::vector<HANDLE> handles_; // UpdateProcThreadAttribute keeps a pointer to it
	std::vector<char> storage_;
	LPPROC_THREAD_ATTRIBUTE_LIST list_ = nullptr;
};

} // namespace vgi
} // namespace duckdb

#endif // _WIN32
