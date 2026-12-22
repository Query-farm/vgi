// © Copyright 2025, 2026 Query Farm LLC - https://query.farm
#include "vgi_arrow_ipc.hpp"

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cstring>

#include "nanoarrow/nanoarrow.h"

#if VGI_POSIX_TRANSPORT
#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>
#elif defined(_WIN32)
#include <io.h> // _read, _write
#endif

#include "duckdb/common/exception.hpp"
#include "duckdb/main/client_context.hpp" // ClientContext::interrupted
#include "vgi_exception.hpp"
#include "vgi_logging.hpp" // VGI_STDERR_DEBUG (one-shot codec-fallback warning)
#include "vgi_subprocess.hpp"

#if defined(_WIN32)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h> // overlapped ReadFile / WaitForSingleObject
#endif

namespace duckdb {
namespace vgi {

// Largest byte count handed to a single read()/write()/ReadFile()/_write().
// Darwin's read(2)/write(2) reject a count above INT_MAX with EINVAL, and
// Windows' _write takes an unsigned int (a 4 GiB count truncates to zero and the
// loop never advances). The loops already handle short transfers, so the clamp
// changes only the syscall count, never the bytes moved.
static constexpr int64_t kMaxIoChunkBytes = 1LL << 30; // 1 GiB

std::string ResolveDiskCompressionCodec(const std::string &requested) {
	std::string c;
	c.reserve(requested.size());
	for (char ch : requested) {
		c.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(ch))));
	}
	if (c.empty() || c == "none") {
		return "none";
	}
	if (c != "zstd" && c != "lz4") {
		static std::atomic<bool> warned {false};
		if (!warned.exchange(true)) {
			VGI_STDERR_DEBUG("[VGI] result cache: unknown disk compression codec '%s' → uncompressed\n",
			                 requested.c_str());
		}
		return "none";
	}
	return c;
}

VgiBufferPtr TranscodeIpcWithCodec(const VgiBufferPtr &ipc, const std::string &codec, uint64_t level) {
	if (!ipc || codec.empty() || codec == "none") {
		return ipc;
	}
	try {
		auto batch = DeserializeBatch(ipc);
		if (!batch) {
			return ipc;
		}
		// Cache batches are single-batch streams with no per-batch custom_metadata
		// (vgi_meta lives in the blob framing), so none needs preserving.
		VgiMetadata none;
		auto out = SerializeRecordBatch(*batch, &none, codec, level);
		return out ? out : ipc;
	} catch (...) {
		return ipc; // best-effort: compression must never break caching
	}
}

VgiBufferPtr SerializeRecordBatch(const VgiBatch &batch, const VgiMetadata *custom_metadata, const std::string &codec,
                                  uint64_t level) {
	VgiIpcWriteOptions options;
	options.codec = ResolveIpcCodec(codec);
	options.level = static_cast<int>(level == 0 ? 1 : level);
	VgiMetadata none;
	return SerializeBatch(batch, custom_metadata ? custom_metadata : &none, options);
}

// Fd-based stream I/O: the subprocess/AF_UNIX data path. Compiled wherever
// VGI_SUBPROCESS_TRANSPORT is set (POSIX and Windows); see vgi_platform.hpp.
#if VGI_SUBPROCESS_TRANSPORT

FdInputStream::FdInputStream(int fd, ClientContext *context, bool require_complete_reads)
    : fd_(fd), position_(0), is_open_(true), context_(context), require_complete_reads_(require_complete_reads)
#if defined(_WIN32)
      ,
      read_event_(::CreateEvent(nullptr, TRUE, FALSE, nullptr))
#endif
{
}

FdInputStream::~FdInputStream() {
#if defined(_WIN32)
	if (read_event_) {
		::CloseHandle(read_event_);
		read_event_ = nullptr;
	}
#endif
}

void FdInputStream::Close() {
	is_open_ = false;
}

bool FdInputStream::closed() const {
	return !is_open_;
}

int64_t FdInputStream::Read(int64_t nbytes, void *out) {
	if (!is_open_) {
		throw IOException("Stream is closed");
	}

	// Pipes may return partial reads: loop until nbytes or EOF.
	uint8_t *buffer = static_cast<uint8_t *>(out);
	int64_t total_bytes_read = 0;

	while (total_bytes_read < nbytes) {
		// Clamped per-syscall count; see kMaxIoChunkBytes.
		const int64_t chunk = std::min<int64_t>(nbytes - total_bytes_read, kMaxIoChunkBytes);
#if VGI_POSIX_TRANSPORT
		ssize_t bytes_read = read(fd_, buffer + total_bytes_read, static_cast<size_t>(chunk));
#else
		// Windows: overlapped ReadFile so the engine thread blocks instead of
		// busy-spinning and stealing a core from the worker. A non-overlapped
		// handle (e.g. a socket) completes synchronously. Cancellation is
		// re-checked (RpcInterrupted) every 250ms.
		int bytes_read;
		{
			DWORD want = static_cast<DWORD>(chunk);
			DWORD got = 0;
			HANDLE h = reinterpret_cast<HANDLE>(_get_osfhandle(fd_));
			OVERLAPPED ov = {};
			if (read_event_) {
				::ResetEvent(read_event_);
			}
			ov.hEvent = read_event_;
			if (::ReadFile(h, buffer + total_bytes_read, want, &got, &ov)) {
				bytes_read = static_cast<int>(got); // synchronous completion
			} else {
				DWORD e = ::GetLastError();
				if (e == ERROR_IO_PENDING) {
					// Brief syscall-free spin on the OVERLAPPED flag for the common
					// already-in-flight case, then a blocking wait so a slow worker
					// gets the core.
					bool completed = false;
					for (int spin = 0; spin < 8192; ++spin) {
						if (HasOverlappedIoCompleted(&ov)) {
							completed = true;
							break;
						}
						YieldProcessor();
					}
					bool cancelled = false;
					bool wait_failed = false;
					while (!completed) {
						DWORD w = ::WaitForSingleObject(read_event_, 250);
						if (w == WAIT_OBJECT_0) {
							break;
						}
						if (w == WAIT_TIMEOUT) {
							if (RpcInterrupted(context_)) {
								::CancelIoEx(h, &ov);
								cancelled = true;
								break;
							}
							continue;
						}
						::CancelIoEx(h, &ov); // wait failed
						wait_failed = true;
						break;
					}
					if (cancelled || wait_failed) {
						// CancelIoEx only asks. Until the read has really ended the kernel
						// may still write to `ov` and to the caller's buffer, both of which
						// the throw below releases.
						::GetOverlappedResult(h, &ov, &got, TRUE);
					}
					if (cancelled) {
						// Not an IOException: those are retried on a fresh worker.
						throw InterruptException();
					}
					if (::GetOverlappedResult(h, &ov, &got, FALSE)) {
						bytes_read = static_cast<int>(got);
					} else {
						DWORD ge = ::GetLastError();
						if (ge == ERROR_BROKEN_PIPE || ge == ERROR_HANDLE_EOF) {
							bytes_read = 0;
						} else {
							throw IOException("Overlapped read failed: " + std::to_string(ge));
						}
					}
				} else if (e == ERROR_BROKEN_PIPE || e == ERROR_HANDLE_EOF) {
					bytes_read = 0;
				} else {
					throw IOException("ReadFile failed: " + std::to_string(e));
				}
			}
		}
#endif
		if (bytes_read == -1) {
			if (errno == EINTR) {
				continue;
			}
			throw IOException(std::string("Read error: ") + strerror(errno));
		}
		if (bytes_read == 0) {
			// EOF partway through: return the bytes read. Returning 0 would
			// discard them and later reads would start mid-frame.
			break;
		}
		total_bytes_read += bytes_read;
	}

	position_ += total_bytes_read;
	if (require_complete_reads_ && total_bytes_read != nbytes) {
		throw IOException("Unexpected transport EOF before Arrow EOS marker: read %lld of %lld bytes",
		                  static_cast<long long>(total_bytes_read), static_cast<long long>(nbytes));
	}
	return total_bytes_read;
}

FdOutputStream::FdOutputStream(int fd, ClientContext *context)
    : fd_(fd), position_(0), is_open_(true), context_(context) {
#if VGI_POSIX_TRANSPORT
	struct stat st;
	is_socket_ = ::fstat(fd, &st) == 0 && S_ISSOCK(st.st_mode);
	if (!is_socket_) {
		// The flag belongs to our end of the pipe only. A socket's fd is also read
		// from, so it uses MSG_DONTWAIT per call instead.
		const int flags = ::fcntl(fd, F_GETFL, 0);
		if (flags >= 0 && !(flags & O_NONBLOCK)) {
			::fcntl(fd, F_SETFL, flags | O_NONBLOCK);
		}
	}
#elif defined(_WIN32)
	write_event_ = ::CreateEvent(nullptr, TRUE, FALSE, nullptr);
#endif
}

FdOutputStream::~FdOutputStream() {
#if defined(_WIN32)
	if (write_event_) {
		::CloseHandle(write_event_);
	}
#endif
}

void FdOutputStream::Close() {
	is_open_ = false;
}

bool FdOutputStream::closed() const {
	return !is_open_;
}

void FdOutputStream::Write(const void *data, int64_t nbytes) {
	if (!is_open_) {
		throw IOException("Stream is closed");
	}

	const uint8_t *bytes = static_cast<const uint8_t *>(data);
	int64_t total_written = 0;

#if VGI_POSIX_TRANSPORT
	// No deadline: a worker may legitimately accept nothing for a long time while
	// it computes. The wait ends when the worker dies (EPIPE / ECONNRESET) or the
	// query is cancelled. The fd must not block: write() of more than the buffer's
	// free space would otherwise sleep in the kernel, out of Ctrl-C's reach.
	while (total_written < nbytes) {
		// Clamped per-syscall count; see kMaxIoChunkBytes.
		const auto chunk = static_cast<size_t>(std::min<int64_t>(nbytes - total_written, kMaxIoChunkBytes));
		ssize_t written = is_socket_ ? ::send(fd_, bytes + total_written, chunk, MSG_DONTWAIT)
		                             : ::write(fd_, bytes + total_written, chunk);
		if (written >= 0) {
			total_written += written;
			continue;
		}
		if (errno == EINTR) {
			continue;
		}
		if (errno == EPIPE) {
			throw IOException("Broken pipe writing to worker");
		}
		if (errno != EAGAIN && errno != EWOULDBLOCK) {
			throw IOException(std::string("Write error: ") + strerror(errno));
		}
		if (never_wait_) {
			throw IOException("Worker is not reading its input");
		}
		// Only once blocked: a small request (a rollback) still goes out after a
		// cancel, and RpcInterrupted() is false throughout a CleanupRpcScope.
		if (RpcInterrupted(context_)) {
			throw InterruptException();
		}
		// poll(), not select(): select() is undefined for an fd >= FD_SETSIZE.
		struct pollfd writable = {fd_, POLLOUT, 0};
		if (::poll(&writable, 1, 100) < 0 && errno != EINTR) {
			throw IOException(std::string("poll() error during write: ") + strerror(errno));
		}
	}
#else // _WIN32
	// The same contract. An overlapped write does not complete until the worker has
	// taken what the pipe cannot hold. (On a handle opened without
	// FILE_FLAG_OVERLAPPED, i.e. a socket, it completes synchronously.)
	HANDLE h = reinterpret_cast<HANDLE>(_get_osfhandle(fd_));
	while (total_written < nbytes) {
		// Clamped per-syscall count; see kMaxIoChunkBytes.
		const auto chunk = static_cast<DWORD>(std::min<int64_t>(nbytes - total_written, kMaxIoChunkBytes));
		OVERLAPPED ov = {};
		ov.hEvent = write_event_;
		DWORD written = 0;
		DWORD error = ERROR_SUCCESS;
		if (!::WriteFile(h, bytes + total_written, chunk, nullptr, &ov)) {
			error = ::GetLastError();
		}
		bool interrupted = false;
		bool gave_up = false;
		if (error == ERROR_IO_PENDING) {
			while (!interrupted && !gave_up) {
				const DWORD w = ::WaitForSingleObject(write_event_, never_wait_ ? 0 : 100);
				if (w == WAIT_OBJECT_0) {
					break;
				}
				// As on POSIX, only once blocked.
				interrupted = w == WAIT_TIMEOUT && RpcInterrupted(context_);
				gave_up = w != WAIT_TIMEOUT || never_wait_;
			}
			if (interrupted || gave_up) {
				::CancelIoEx(h, &ov);
			}
			error = ERROR_SUCCESS;
		}
		// Waits for a cancelled write too: until it has ended the kernel still uses
		// `ov` and the caller's bytes.
		if (error == ERROR_SUCCESS && !::GetOverlappedResult(h, &ov, &written, TRUE)) {
			error = ::GetLastError();
		}
		if (interrupted) {
			throw InterruptException();
		}
		if (gave_up) {
			throw IOException("Worker is not reading its input");
		}
		if (error == ERROR_BROKEN_PIPE || error == ERROR_NO_DATA || error == ERROR_PIPE_NOT_CONNECTED) {
			throw IOException("Broken pipe writing to worker");
		}
		if (error != ERROR_SUCCESS) {
			throw IOException("Write error: " + std::to_string(error));
		}
		total_written += written;
	}
#endif

	position_ += total_written;
}

#endif // VGI_SUBPROCESS_TRANSPORT

std::vector<std::string> ExtractStringColumn(const VgiBatchPtr &batch, const std::string &column_name) {
	std::vector<std::string> values;
	if (!batch || batch->num_rows() == 0) {
		return values;
	}
	auto column = batch->GetColumnByName(column_name);
	if (!column) {
		throw IOException("Column '%s' not found in result batch. Available columns: %s", column_name,
		                  batch->schema()->ToString());
	}
	if (column.is_dictionary() || column.type().type != NANOARROW_TYPE_STRING) {
		throw IOException("Expected string array for column '%s', got %s", column_name, column.type_string());
	}
	for (int64_t i = 0; i < column.length(); i++) {
		if (!column.IsNull(i)) {
			values.push_back(column.GetString(i));
		}
	}
	return values;
}

namespace {

// Replace every dictionary-encoded node with its value type (keeping the node's name,
// flags and metadata). Returns whether anything changed.
bool ResolveDictionaryNode(ArrowSchema *node) {
	bool changed = false;
	if (node->dictionary) {
		ArrowSchema values;
		if (ArrowSchemaDeepCopy(node->dictionary, &values) != NANOARROW_OK) {
			throw InternalException("vgi: schema copy failed");
		}
		std::string name = node->name ? node->name : "";
		int64_t flags = node->flags & ~ARROW_FLAG_DICTIONARY_ORDERED;
		auto metadata = VgiMetadata::FromC(node->metadata).ToC();
		node->release(node);
		*node = values;
		ArrowSchemaSetName(node, name.c_str());
		node->flags = flags;
		ArrowSchemaSetMetadata(node, metadata.empty() ? nullptr : metadata.data());
		ResolveDictionaryNode(node);
		changed = true;
	}
	for (int64_t i = 0; i < node->n_children; i++) {
		changed = ResolveDictionaryNode(node->children[i]) || changed;
	}
	return changed;
}

bool HasDictionary(const ArrowSchema &node) {
	if (node.dictionary) {
		return true;
	}
	for (int64_t i = 0; i < node.n_children; i++) {
		if (HasDictionary(*node.children[i])) {
			return true;
		}
	}
	return false;
}

} // namespace

VgiSchemaPtr ResolveDictionaryTypes(const VgiSchemaPtr &schema) {
	if (!schema || !HasDictionary(schema->c_schema())) {
		return schema;
	}
	ArrowSchema copy;
	schema->ExportTo(&copy);
	ResolveDictionaryNode(&copy);
	return VgiSchema::Adopt(&copy);
}

VgiSchemaPtr DeserializeSchema(const void *data, int64_t size) {
	if (size == 0) {
		return nullptr;
	}
	VgiSchemaPtr schema;
	try {
		schema = ReadSchemaBytes(data, size);
	} catch (const std::exception &e) {
		throw IOException(std::string("Failed to deserialize Arrow schema: ") + e.what());
	}
	return ResolveDictionaryTypes(schema);
}

VgiSchemaPtr DeserializeSchema(const std::vector<uint8_t> &data) {
	return DeserializeSchema(data.data(), static_cast<int64_t>(data.size()));
}

} // namespace vgi
} // namespace duckdb
