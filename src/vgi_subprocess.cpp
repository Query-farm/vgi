// © Copyright 2025, 2026 Query Farm LLC - https://query.farm
#include "vgi_subprocess.hpp"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <climits>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <thread>
#include <vector>

#if VGI_POSIX_TRANSPORT
#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>
#elif defined(_WIN32)
#include <fcntl.h> // _O_BINARY / _O_RDONLY / _O_WRONLY
#include <io.h>     // _open_osfhandle, _get_osfhandle, _read, _write, _close
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN // keep <windows.h> from dragging in legacy <winsock.h>
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <winsock2.h> // SOCKET, WSAPoll, getsockopt — MUST precede <windows.h>
#include <ws2tcpip.h> // inet_pton
#pragma comment(lib, "ws2_32")
#include <windows.h>
#include "duckdb/common/windows_util.hpp"
#include "vgi_win_handle_list.hpp"
#endif

#include "duckdb/common/exception.hpp"
#include "duckdb/main/client_context.hpp"
#include "vgi_errno_name.hpp"
#include "vgi_exception.hpp"

namespace duckdb {
namespace vgi {

#if VGI_POSIX_TRANSPORT

void ResetChildSignalDispositions() {
	// sigaction() fails harmlessly on SIGKILL / SIGSTOP; errors are ignored.
	for (int sig = 1; sig < NSIG; ++sig) {
		struct sigaction sa;
		std::memset(&sa, 0, sizeof(sa));
		sa.sa_handler = SIG_DFL;
		sigemptyset(&sa.sa_mask);
		// Preserve the process-wide SIGPIPE ignore (see header).
		if (sig == SIGPIPE) {
			continue;
		}
		(void)::sigaction(sig, &sa, nullptr);
	}
	// exec() preserves the inherited (fully blocked) mask; clear it.
	sigset_t empty;
	sigemptyset(&empty);
	(void)::sigprocmask(SIG_SETMASK, &empty, nullptr);
}

#if defined(__linux__)
int CreateCloexecPipe(int fds[2]) {
	return ::pipe2(fds, O_CLOEXEC);
}

int CreateCloexecSocket(int family, int type, int protocol) {
	return ::socket(family, type | SOCK_CLOEXEC, protocol);
}
#else
// No atomic form here, so no fork may happen between creating and flagging. Leaked:
// background threads may fork during static destruction.
static std::mutex &ForkMutex() {
	static auto *mutex = new std::mutex();
	return *mutex;
}

int CreateCloexecPipe(int fds[2]) {
	std::lock_guard<std::mutex> lock(ForkMutex());
	if (::pipe(fds) != 0) {
		return -1;
	}
	if (::fcntl(fds[0], F_SETFD, FD_CLOEXEC) != 0 || ::fcntl(fds[1], F_SETFD, FD_CLOEXEC) != 0) {
		const int saved = errno;
		::close(fds[0]);
		::close(fds[1]);
		errno = saved;
		return -1;
	}
	return 0;
}

int CreateCloexecSocket(int family, int type, int protocol) {
	std::lock_guard<std::mutex> lock(ForkMutex());
	const int fd = ::socket(family, type, protocol);
	if (fd >= 0) {
		(void)::fcntl(fd, F_SETFD, FD_CLOEXEC);
	}
	return fd;
}
#endif

ScopedForkSignalBlock::ScopedForkSignalBlock() {
#if !defined(__linux__)
	ForkMutex().lock();
	locked_ = true;
#endif
	sigset_t all;
	sigfillset(&all);
	// SIGKILL/SIGSTOP are silently unblockable (neither runs a handler).
	if (::pthread_sigmask(SIG_SETMASK, &all, &saved_) == 0) {
		active_ = true;
	}
}

void ScopedForkSignalBlock::Restore() noexcept {
#if !defined(__linux__)
	if (locked_) {
		ForkMutex().unlock();
		locked_ = false;
	}
#endif
	if (active_) {
		(void)::pthread_sigmask(SIG_SETMASK, &saved_, nullptr);
		active_ = false;
	}
}

ScopedForkSignalBlock::~ScopedForkSignalBlock() {
	Restore();
}

Pipe::Pipe() {
	int fds[2];
	// Close-on-exec, or later-spawned workers inherit earlier workers' stdin
	// write ends; if DuckDB then dies, no orphaned worker ever sees stdin EOF
	// and they live forever. dup2() onto fds 0-2 clears the flag, so the
	// worker's own stdio survives exec.
	if (CreateCloexecPipe(fds) != 0) {
		const int err = errno;
		throw IOException(ErrorInfo(error_subtype::kLocalResource).Set(error_key::kErrno, ErrnoName(err)),
		                  "Failed to create pipe: %s", std::strerror(err));
	}
	read_fd = fds[0];
	write_fd = fds[1];
}

Pipe::~Pipe() {
	CloseRead();
	CloseWrite();
}

void Pipe::CloseRead() {
	if (read_fd >= 0) {
		close(read_fd);
		read_fd = -1;
	}
}

void Pipe::CloseWrite() {
	if (write_fd >= 0) {
		close(write_fd);
		write_fd = -1;
	}
}

SubProcess::SubProcess(const std::string &command, bool stderr_passthrough)
    : SubProcess(command, stderr_passthrough, false, nullptr) {
}

SubProcess::SubProcess(DirectExecutable executable, bool stderr_passthrough)
    : SubProcess(executable.path, stderr_passthrough, true, std::move(executable.lifetime_anchor)) {
}

SubProcess::SubProcess(const std::string &command, bool stderr_passthrough, bool direct_executable,
                       std::shared_ptr<void> lifetime_anchor)
    : lifetime_anchor_(std::move(lifetime_anchor)) {
	if (!stderr_passthrough) {
		const char *passthrough_env = std::getenv("VGI_WORKER_STDERR_PASSTHROUGH");
		stderr_passthrough = passthrough_env && std::string(passthrough_env) == "1";
	}
	if (!stderr_passthrough) {
		const char *debug_env = std::getenv("VGI_WORKER_DEBUG");
		stderr_passthrough = debug_env && std::string(debug_env) == "1";
	}

	// VGI_IPC_DEBUG=1 goes into the command text, not setenv() in the child:
	// setenv() is not async-signal-safe, and a peer thread holding the environ /
	// allocator lock at fork time would deadlock the child. The child path must
	// stay async-signal-safe (dup2/close/execl/_exit).
	std::string shell_command =
	    stderr_passthrough ? ("export VGI_IPC_DEBUG=1; " + command) : command;

	Pipe stdin_pipe;
	Pipe stdout_pipe;
	Pipe stderr_pipe; // unused with passthrough

	ScopedForkSignalBlock fork_signal_block;
	pid_ = fork();
	if (pid_ < 0) {
		const int err = errno;
		throw IOException(ErrorInfo(error_subtype::kLocalResource).Set(error_key::kErrno, ErrnoName(err)),
		                  "Failed to fork process");
	}

	if (pid_ == 0) {
		// Child: disarm the host's signal handlers before anything else.
		ResetChildSignalDispositions();

		if (dup2(stdin_pipe.read_fd, STDIN_FILENO) < 0) {
			_exit(126);
		}
		stdin_pipe.CloseRead();
		stdin_pipe.CloseWrite();

		if (dup2(stdout_pipe.write_fd, STDOUT_FILENO) < 0) {
			_exit(126);
		}
		stdout_pipe.CloseRead();
		stdout_pipe.CloseWrite();

		if (!stderr_passthrough) {
			if (dup2(stderr_pipe.write_fd, STDERR_FILENO) < 0) {
				_exit(126);
			}
			stderr_pipe.CloseRead();
			stderr_pipe.CloseWrite();
		}

		if (direct_executable) {
			// Archive-controlled paths are data, never shell command text.
			if (stderr_passthrough) {
				execl("/usr/bin/env", "env", "VGI_IPC_DEBUG=1", command.c_str(), nullptr);
			} else {
				execl(command.c_str(), command.c_str(), nullptr);
			}
		} else {
			// Legacy bare-command LOCATIONs intentionally retain shell semantics.
			execl("/bin/sh", "sh", "-c", shell_command.c_str(), nullptr);
		}
		_exit(127); // exec failed
	}

	fork_signal_block.Restore();
	stdin_fd_ = stdin_pipe.write_fd;
	stdin_pipe.write_fd = -1;

	stdout_fd_ = stdout_pipe.read_fd;
	stdout_pipe.read_fd = -1;

	if (!stderr_passthrough) {
		stderr_fd_ = stderr_pipe.read_fd;
		stderr_pipe.read_fd = -1;
	} else {
		stderr_fd_ = -1;
	}

	stdin_pipe.CloseRead();
	stdout_pipe.CloseWrite();
	if (!stderr_passthrough) {
		stderr_pipe.CloseWrite();
	}
}

SubProcess::~SubProcess() {
	if (stdin_fd_ >= 0) {
		close(stdin_fd_);
	}
	if (stdout_fd_ >= 0) {
		close(stdout_fd_);
	}
	if (stderr_fd_ >= 0) {
		close(stderr_fd_);
	}
	if (pid_ > 0) {
		int status;
		pid_t result = waitpid(pid_, &status, WNOHANG);
		if (result != 0) {
			// result > 0: already reaped. result < 0: gone (errno=ECHILD).
			return;
		}

		// SIGTERM, a 2 s grace, then SIGKILL: the destructor must stay bounded
		// even for a worker that ignores SIGTERM.
		kill(pid_, SIGTERM);
		constexpr auto kSigtermGrace = std::chrono::milliseconds(2000);
		constexpr auto kPollInterval = std::chrono::milliseconds(50);
		auto deadline = std::chrono::steady_clock::now() + kSigtermGrace;
		while (std::chrono::steady_clock::now() < deadline) {
			result = waitpid(pid_, &status, WNOHANG);
			if (result != 0) {
				return; // exited (>0) or already gone (<0)
			}
			std::this_thread::sleep_for(kPollInterval);
		}

		kill(pid_, SIGKILL);
		waitpid(pid_, &status, 0);
	}
}

void SubProcess::CloseStdin() {
	if (stdin_fd_ >= 0) {
		close(stdin_fd_);
		stdin_fd_ = -1;
	}
}

void SubProcess::CloseStderr() {
	if (stderr_fd_ >= 0) {
		close(stderr_fd_);
		stderr_fd_ = -1;
	}
}

int SubProcess::Wait(bool *exited_normally) {
	if (pid_ <= 0) {
		if (exited_normally) {
			*exited_normally = true;
		}
		return 0;
	}

	int status;
	pid_t result;
	while (true) {
		result = waitpid(pid_, &status, 0);
		if (result >= 0) {
			break;
		}
		if (errno == EINTR) {
			continue; // Interrupted by signal, retry
		}
		// Error waiting for process
		if (exited_normally) {
			*exited_normally = false;
		}
		return -1;
	}

	pid_ = -1; // Mark as waited

	if (WIFEXITED(status)) {
		if (exited_normally) {
			*exited_normally = true;
		}
		return WEXITSTATUS(status);
	} else if (WIFSIGNALED(status)) {
		if (exited_normally) {
			*exited_normally = false;
		}
		return -WTERMSIG(status);
	}

	if (exited_normally) {
		*exited_normally = false;
	}
	return -1;
}

bool SubProcess::TryWait(int *exit_status) {
	if (pid_ <= 0) {
		return true; // Already waited or invalid
	}

	int status;
	pid_t result = waitpid(pid_, &status, WNOHANG);

	if (result == 0) {
		// Process still running
		return false;
	}

	if (result < 0) {
		// Error (process doesn't exist)
		return true;
	}

	// Process has exited
	pid_ = -1; // Mark as waited

	if (exit_status) {
		if (WIFEXITED(status)) {
			*exit_status = WEXITSTATUS(status);
		} else if (WIFSIGNALED(status)) {
			*exit_status = -WTERMSIG(status); // Negative to indicate signal
		} else {
			*exit_status = -1;
		}
	}

	return true;
}

void WriteAll(int fd, const uint8_t *data, size_t len) {
	size_t written = 0;
	while (written < len) {
		ssize_t result = write(fd, data + written, len - written);
		if (result < 0) {
			if (errno == EINTR) {
				continue; // Interrupted by signal, retry
			}
			if (errno == EPIPE) {
				// Worker closed its stdin - it likely crashed or exited early
				throw IOException(ErrorInfo(error_subtype::kTransportFailure).Set(error_key::kErrno, ErrnoName(EPIPE)),
				                  "Worker closed pipe (EPIPE). Worker may have crashed - "
				                  "use VGI_WORKER_STDERR_PASSTHROUGH=1 for diagnostics");
			}
			const int err = errno;
			throw IOException(ErrorInfo(error_subtype::kTransportFailure).Set(error_key::kErrno, ErrnoName(err)),
			                  "Failed to write to pipe: %s", strerror(err));
		}
		written += result;
	}
}

#elif defined(_WIN32)

// Windows backend: same int-fd model via the CRT (_open_osfhandle wraps the
// parent pipe ends); the child runs under `cmd.exe /c <command>`.

// Pipe is fork-oriented (FD_CLOEXEC); the Windows SubProcess manages its pipes
// inline, so this type is never instantiated here. Throwing stubs keep it linkable.
Pipe::Pipe() {
	throw NotImplementedException("vgi: Pipe is not used by the Windows subprocess backend");
}
Pipe::~Pipe() {
}

// Create a data pipe whose parent end is OVERLAPPED, which an anonymous pipe's
// cannot be: FdInputStream / FdOutputStream then block at 0% CPU, wake at once, and
// can be cancelled. The MyCreatePipeEx pattern.
// parent_end: overlapped, not inheritable. child_end: synchronous, inheritable
// (becomes the child's stdin or stdout).
static BOOL CreateOverlappedPipe(bool child_reads, HANDLE *parent_end, HANDLE *child_end, DWORD bufsize) {
	static volatile LONG serial = 0;
	char name[80];
	_snprintf_s(name, sizeof(name), _TRUNCATE, "\\\\.\\pipe\\vgi-data-%lu-%lu",
	            (unsigned long)::GetCurrentProcessId(), (unsigned long)::InterlockedIncrement(&serial));
	HANDLE parent = ::CreateNamedPipeA(
	    name,
	    (child_reads ? PIPE_ACCESS_OUTBOUND : PIPE_ACCESS_INBOUND) | FILE_FLAG_OVERLAPPED |
	        FILE_FLAG_FIRST_PIPE_INSTANCE,
	    PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT, 1, bufsize, bufsize, 0, nullptr);
	if (parent == INVALID_HANDLE_VALUE) {
		return FALSE;
	}
	SECURITY_ATTRIBUTES sa = {};
	sa.nLength = sizeof(sa);
	sa.bInheritHandle = TRUE;
	// FILE_WRITE_ATTRIBUTES: some runtimes (libuv) set the pipe mode of their stdin.
	const DWORD access = child_reads ? GENERIC_READ | FILE_WRITE_ATTRIBUTES : GENERIC_WRITE;
	HANDLE child = ::CreateFileA(name, access, 0, &sa, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, nullptr);
	if (child == INVALID_HANDLE_VALUE) {
		const DWORD error = ::GetLastError();
		::CloseHandle(parent);
		::SetLastError(error);
		return FALSE;
	}
	*parent_end = parent;
	*child_end = child;
	return TRUE;
}
void Pipe::CloseRead() {
}
void Pipe::CloseWrite() {
}

SubProcess::SubProcess(const std::string &command, bool stderr_passthrough)
    : SubProcess(command, stderr_passthrough, false, nullptr) {
}

SubProcess::SubProcess(DirectExecutable executable, bool stderr_passthrough)
    : SubProcess(executable.path, stderr_passthrough, true, std::move(executable.lifetime_anchor)) {
}

SubProcess::SubProcess(const std::string &command, bool stderr_passthrough, bool direct_executable,
                       std::shared_ptr<void> lifetime_anchor)
    : lifetime_anchor_(std::move(lifetime_anchor)) {
	if (!stderr_passthrough) {
		const char *passthrough_env = std::getenv("VGI_WORKER_STDERR_PASSTHROUGH");
		stderr_passthrough = passthrough_env && std::string(passthrough_env) == "1";
	}
	if (!stderr_passthrough) {
		const char *debug_env = std::getenv("VGI_WORKER_DEBUG");
		stderr_passthrough = debug_env && std::string(debug_env) == "1";
	}

	SECURITY_ATTRIBUTES sa {};
	sa.nLength = sizeof(sa);
	sa.bInheritHandle = TRUE;
	sa.lpSecurityDescriptor = nullptr;

	HANDLE child_stdin_rd = nullptr, parent_stdin_wr = nullptr;
	HANDLE parent_stdout_rd = nullptr, child_stdout_wr = nullptr;
	HANDLE parent_stderr_rd = nullptr, child_stderr_wr = nullptr;

	auto fail = [&](const char *what) -> IOException {
		DWORD e = GetLastError();
		for (HANDLE h : {child_stdin_rd, parent_stdin_wr, parent_stdout_rd, child_stdout_wr,
		                 parent_stderr_rd, child_stderr_wr}) {
			if (h) {
				CloseHandle(h);
			}
		}
		return IOException("vgi: %s failed (GetLastError=%lu)", what, (unsigned long)e);
	};

	// Buffer hint for the stdin/stdout data pipes: the ~4 KiB default makes
	// every Arrow batch write ping-pong with the reader. 256 KiB fits typical
	// batches while bounding nonpaged pool across pooled workers (advisory).
	// stderr keeps the default.
	constexpr DWORD kDataPipeBufferBytes = 1u << 18; // 256 KiB
	if (!CreateOverlappedPipe(true, &parent_stdin_wr, &child_stdin_rd, kDataPipeBufferBytes)) {
		throw fail("CreateOverlappedPipe(stdin)");
	}
	if (!CreateOverlappedPipe(false, &parent_stdout_rd, &child_stdout_wr, kDataPipeBufferBytes)) {
		throw fail("CreateOverlappedPipe(stdout)");
	}
	if (!stderr_passthrough) {
		if (!CreatePipe(&parent_stderr_rd, &child_stderr_wr, &sa, 0)) {
			throw fail("CreatePipe(stderr)");
		}
		SetHandleInformation(parent_stderr_rd, HANDLE_FLAG_INHERIT, 0);
	}

	STARTUPINFOEXW six {};
	auto &si = six.StartupInfo;
	si.cb = sizeof(si);
	si.dwFlags = STARTF_USESTDHANDLES;
	si.hStdInput = child_stdin_rd;
	si.hStdOutput = child_stdout_wr;
	si.hStdError = stderr_passthrough ? GetStdHandle(STD_ERROR_HANDLE) : child_stderr_wr;

	// Resolved packages bypass cmd.exe. application_name fixes the executable
	// independently of command-line parsing, including paths with spaces.
	std::string cmdline = direct_executable ? ("\"" + command + "\"") : ("cmd.exe /c " + command);
	auto wide_cmdline = WindowsUtil::UTF8ToUnicode(cmdline.c_str());
	std::vector<wchar_t> mutable_cmd(wide_cmdline.begin(), wide_cmdline.end());
	mutable_cmd.push_back(L'\0');
	auto wide_application = direct_executable ? WindowsUtil::UTF8ToUnicode(command.c_str()) : std::wstring();

	InheritedHandleList inherited({si.hStdInput, si.hStdOutput, si.hStdError});
	DWORD creation_flags = 0;
	if (inherited.Get()) {
		six.lpAttributeList = inherited.Get();
		si.cb = sizeof(six);
		creation_flags |= EXTENDED_STARTUPINFO_PRESENT;
	}

	PROCESS_INFORMATION pi {};
	BOOL ok = CreateProcessW(direct_executable ? wide_application.c_str() : nullptr, mutable_cmd.data(), nullptr, nullptr,
	                         /*bInheritHandles=*/TRUE,
	                         creation_flags, nullptr, nullptr, &si, &pi);

	// The child's ends are now owned by the child; close our copies regardless.
	CloseHandle(child_stdin_rd);
	child_stdin_rd = nullptr;
	CloseHandle(child_stdout_wr);
	child_stdout_wr = nullptr;
	if (child_stderr_wr) {
		CloseHandle(child_stderr_wr);
		child_stderr_wr = nullptr;
	}

	if (!ok) {
		throw fail("CreateProcess");
	}
	CloseHandle(pi.hThread);
	process_handle_ = pi.hProcess;
	pid_ = static_cast<pid_t>(GetProcessId(pi.hProcess));

	// Wrap the parent ends as CRT fds. After a successful _open_osfhandle the fd
	// owns the HANDLE (closing the fd closes the HANDLE).
	stdin_fd_ = _open_osfhandle(reinterpret_cast<intptr_t>(parent_stdin_wr), _O_BINARY | _O_WRONLY);
	stdout_fd_ = _open_osfhandle(reinterpret_cast<intptr_t>(parent_stdout_rd), _O_BINARY | _O_RDONLY);
	stderr_fd_ =
	    stderr_passthrough ? -1 : _open_osfhandle(reinterpret_cast<intptr_t>(parent_stderr_rd), _O_BINARY | _O_RDONLY);
}

SubProcess::~SubProcess() {
	if (stdin_fd_ >= 0) {
		_close(stdin_fd_);
	}
	if (stdout_fd_ >= 0) {
		_close(stdout_fd_);
	}
	if (stderr_fd_ >= 0) {
		_close(stderr_fd_);
	}
	if (process_handle_) {
		HANDLE h = static_cast<HANDLE>(process_handle_);
		if (WaitForSingleObject(h, 0) != WAIT_OBJECT_0) {
			TerminateProcess(h, 1);
			WaitForSingleObject(h, 2000);
		}
		CloseHandle(h);
		process_handle_ = nullptr;
	}
}

void SubProcess::CloseStdin() {
	if (stdin_fd_ >= 0) {
		_close(stdin_fd_);
		stdin_fd_ = -1;
	}
}

void SubProcess::CloseStderr() {
	if (stderr_fd_ >= 0) {
		_close(stderr_fd_);
		stderr_fd_ = -1;
	}
}

int SubProcess::Wait(bool *exited_normally) {
	if (!process_handle_) {
		if (exited_normally) {
			*exited_normally = true;
		}
		return 0;
	}
	HANDLE h = static_cast<HANDLE>(process_handle_);
	WaitForSingleObject(h, INFINITE);
	DWORD code = 0;
	GetExitCodeProcess(h, &code);
	CloseHandle(h);
	process_handle_ = nullptr;
	pid_ = -1;
	if (exited_normally) {
		*exited_normally = true; // Windows has no signal-vs-exit distinction here
	}
	return static_cast<int>(code);
}

bool SubProcess::TryWait(int *exit_status) {
	if (!process_handle_) {
		return true;
	}
	HANDLE h = static_cast<HANDLE>(process_handle_);
	if (WaitForSingleObject(h, 0) == WAIT_TIMEOUT) {
		return false; // still running
	}
	DWORD code = 0;
	GetExitCodeProcess(h, &code);
	if (exit_status) {
		*exit_status = static_cast<int>(code);
	}
	CloseHandle(h);
	process_handle_ = nullptr;
	pid_ = -1;
	return true;
}

void WriteAll(int fd, const uint8_t *data, size_t len) {
	size_t written = 0;
	while (written < len) {
		int result = _write(fd, data + written, static_cast<unsigned int>(len - written));
		if (result < 0) {
			if (errno == EINTR) {
				continue;
			}
			if (errno == EPIPE) {
				throw IOException(ErrorInfo(error_subtype::kTransportFailure).Set(error_key::kErrno, ErrnoName(EPIPE)),
				                  "Worker closed pipe (EPIPE). Worker may have crashed - "
				                  "check worker stderr output");
			}
			const int err = errno;
			throw IOException(ErrorInfo(error_subtype::kTransportFailure).Set(error_key::kErrno, ErrnoName(err)),
			                  "Failed to write to worker: %s", std::strerror(err));
		}
		written += static_cast<size_t>(result);
	}
}

#else // Emscripten (HTTP-only): throwing stubs so worker pool / FunctionConnection link

Pipe::Pipe() {
	throw NotImplementedException("vgi: subprocess transport unavailable in this build");
}
Pipe::~Pipe() {
}
void Pipe::CloseRead() {
}
void Pipe::CloseWrite() {
}
SubProcess::SubProcess(const std::string &, bool) {
	throw InvalidInputException("vgi: subprocess (bare command) LOCATIONs require fork() and are "
	                            "not available in this build; use http://… instead");
}
SubProcess::SubProcess(DirectExecutable, bool) {
	throw InvalidInputException("vgi: resolved executable workers are not available in this build");
}
SubProcess::SubProcess(const std::string &, bool, bool, std::shared_ptr<void>) {
	throw InvalidInputException("vgi: resolved executable workers are not available in this build");
}
SubProcess::~SubProcess() {
}
void SubProcess::CloseStdin() {
}
void SubProcess::CloseStderr() {
}
int SubProcess::Wait(bool *exited_normally) {
	if (exited_normally) {
		*exited_normally = true;
	}
	return 0;
}
bool SubProcess::TryWait(int *exit_status) {
	if (exit_status) {
		*exit_status = 0;
	}
	return true;
}
void WriteAll(int, const uint8_t *, size_t) {
	throw NotImplementedException("vgi: subprocess transport unavailable in this build");
}

#endif // VGI_POSIX_TRANSPORT / _WIN32 / emscripten

static thread_local int cleanup_rpc_depth = 0;

CleanupRpcScope::CleanupRpcScope() {
	cleanup_rpc_depth++;
}

CleanupRpcScope::~CleanupRpcScope() {
	cleanup_rpc_depth--;
}

bool CleanupRpcScope::Active() {
	return cleanup_rpc_depth > 0;
}

bool RpcInterrupted(const ClientContext *context) {
	return context && !CleanupRpcScope::Active() && context->IsInterrupted();
}

#if VGI_POSIX_TRANSPORT
void WaitForReadableUntilCancel(int fd, ClientContext *context) {
	constexpr int kPollIntervalMs = 250;

	while (true) {
		if (RpcInterrupted(context)) {
			// InterruptException, not IOException: the pool retries
			// IOException on a fresh worker, and a cancel must not be retried.
			throw InterruptException();
		}

		// poll() (not select()) so high-numbered fds don't overrun fd_set.
		struct pollfd pfd;
		pfd.fd = fd;
		pfd.events = POLLIN;

		int result = poll(&pfd, 1, kPollIntervalMs);
		if (result < 0) {
			if (errno == EINTR) {
				continue;
			}
			const int err = errno;
			throw IOException(ErrorInfo(error_subtype::kTransportFailure).Set(error_key::kErrno, ErrnoName(err)),
			                  "VGI operation failed: poll error: %s", strerror(err));
		}
		if (result == 0) {
			// Quantum elapsed without data — loop to re-poll interrupted.
			continue;
		}
		return;
	}
}
#elif defined(_WIN32)
// Render Winsock and getaddrinfo errors without making callers interpret a
// platform-specific integer. FormatMessage text usually ends in CRLF; trim it
// so the diagnostic embeds cleanly in DuckDB's IOException.
static std::string WindowsSocketErrorMessage(int error) {
	LPSTR buffer = nullptr;
	const DWORD length = ::FormatMessageA(FORMAT_MESSAGE_ALLOCATE_BUFFER | FORMAT_MESSAGE_FROM_SYSTEM |
	                                        FORMAT_MESSAGE_IGNORE_INSERTS,
	                                      nullptr, static_cast<DWORD>(error), 0,
	                                      reinterpret_cast<LPSTR>(&buffer), 0, nullptr);
	std::string message = length != 0 && buffer ? std::string(buffer, length)
	                                             : "Winsock error " + std::to_string(error);
	if (buffer) {
		::LocalFree(buffer);
	}
	while (!message.empty() && (message.back() == '\r' || message.back() == '\n' || message.back() == ' ')) {
		message.pop_back();
	}
	return message;
}

// Windows equivalent of the POSIX resolver/dial loop in
// vgi_container_runtime.cpp. WSASocketW is deliberately non-overlapped so the
// connected socket can be owned and driven synchronously through a CRT fd.
static bool ParseWindowsSocks5hProxy(const std::string &uri, std::string &host, int &port, std::string &error) {
	const std::string prefix = "socks5h://";
	if (uri.rfind(prefix, 0) != 0 || uri.find('@') != std::string::npos) {
		error = "tcp_proxy must be a credential-free socks5h://host:port URI";
		return false;
	}
	const std::string authority = uri.substr(prefix.size());
	if (authority.empty() || authority.find_first_of("/?#") != std::string::npos) {
		error = "tcp_proxy URI must contain only host and port";
		return false;
	}
	std::string port_text;
	if (authority.front() == '[') {
		auto close = authority.find(']');
		if (close == std::string::npos || close == 1 || close + 1 >= authority.size() || authority[close + 1] != ':') {
			error = "invalid bracketed IPv6 tcp_proxy URI";
			return false;
		}
		host = authority.substr(1, close - 1);
		port_text = authority.substr(close + 2);
	} else {
		auto colon = authority.rfind(':');
		if (colon == std::string::npos || colon == 0 || authority.find(':') != colon) {
			error = "tcp_proxy must be socks5h://host:port";
			return false;
		}
		host = authority.substr(0, colon);
		port_text = authority.substr(colon + 1);
	}
	try {
		size_t consumed = 0;
		port = std::stoi(port_text, &consumed);
		if (consumed != port_text.size() || port <= 0 || port > 65535) throw std::invalid_argument("port");
	} catch (...) {
		error = "tcp_proxy port must be numeric and in [1, 65535]";
		return false;
	}
	return true;
}

static bool IsWindowsAsciiDnsALabelName(const std::string &host) {
	if (host.empty() || host.size() > 253) return false;
	size_t label_start = 0;
	for (size_t i = 0; i <= host.size(); ++i) {
		if (i != host.size() && host[i] != '.') {
			const auto byte = static_cast<unsigned char>(host[i]);
			const bool alnum = (byte >= 'a' && byte <= 'z') || (byte >= 'A' && byte <= 'Z') ||
			                   (byte >= '0' && byte <= '9');
			if (!alnum && byte != '-') return false;
			continue;
		}
		const size_t label_size = i - label_start;
		if (label_size == 0 || label_size > 63 || host[label_start] == '-' || host[i - 1] == '-') return false;
		label_start = i + 1;
	}
	return true;
}

static bool PerformWindowsSocks5hHandshake(SOCKET socket, const std::string &host, int port,
	                                        std::chrono::steady_clock::time_point deadline, int &last_error,
	                                        std::string &error) {
	auto wait_for = [&](bool write) {
		for (;;) {
			auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(
			                     deadline - std::chrono::steady_clock::now()).count();
			if (remaining <= 0) { last_error = WSAETIMEDOUT; return false; }
			timeval timeout {static_cast<long>(remaining / 1000), static_cast<long>((remaining % 1000) * 1000)};
			fd_set descriptors;
			FD_ZERO(&descriptors);
			FD_SET(socket, &descriptors);
			int rc = write ? ::select(0, nullptr, &descriptors, nullptr, &timeout)
			               : ::select(0, &descriptors, nullptr, nullptr, &timeout);
			if (rc == SOCKET_ERROR && ::WSAGetLastError() == WSAEINTR) continue;
			if (rc <= 0) { last_error = rc == 0 ? WSAETIMEDOUT : ::WSAGetLastError(); return false; }
			return true;
		}
	};
	auto write_all = [&](const std::vector<uint8_t> &bytes) {
		size_t offset = 0;
		while (offset < bytes.size()) {
			if (!wait_for(true)) return false;
			int count = ::send(socket, reinterpret_cast<const char *>(bytes.data() + offset),
			                   static_cast<int>(std::min<size_t>(bytes.size() - offset, INT_MAX)), 0);
			if (count > 0) offset += static_cast<size_t>(count);
			else if (count == SOCKET_ERROR && ::WSAGetLastError() == WSAEWOULDBLOCK) continue;
			else { last_error = count == 0 ? WSAECONNRESET : ::WSAGetLastError(); return false; }
		}
		return true;
	};
	auto read_exact = [&](uint8_t *bytes, size_t size) {
		size_t offset = 0;
		while (offset < size) {
			if (!wait_for(false)) return false;
			int count = ::recv(socket, reinterpret_cast<char *>(bytes + offset),
			                   static_cast<int>(std::min<size_t>(size - offset, INT_MAX)), 0);
			if (count > 0) offset += static_cast<size_t>(count);
			else if (count == SOCKET_ERROR && ::WSAGetLastError() == WSAEWOULDBLOCK) continue;
			else { last_error = count == 0 ? WSAECONNRESET : ::WSAGetLastError(); return false; }
		}
		return true;
	};
	std::vector<uint8_t> request {5, 1, 0};
	uint8_t reply[4] = {};
	if (!write_all(request) || !read_exact(reply, 2) || reply[0] != 5 || reply[1] != 0) {
		error = "SOCKS5h proxy did not accept NO AUTH";
		return false;
	}
	request = {5, 1, 0};
	uint8_t address[16];
	if (::InetPtonA(AF_INET, host.c_str(), address) == 1) {
		request.push_back(1);
		request.insert(request.end(), address, address + 4);
	} else if (::InetPtonA(AF_INET6, host.c_str(), address) == 1) {
		request.push_back(4);
		request.insert(request.end(), address, address + 16);
	} else if (IsWindowsAsciiDnsALabelName(host)) {
		request.push_back(3);
		request.push_back(static_cast<uint8_t>(host.size()));
		request.insert(request.end(), host.begin(), host.end());
	} else {
		error = "SOCKS5h target must be an ASCII DNS A-label; encode Unicode with IDNA first";
		return false;
	}
	request.push_back(static_cast<uint8_t>(port >> 8));
	request.push_back(static_cast<uint8_t>(port));
	if (!write_all(request) || !read_exact(reply, 4) || reply[0] != 5 || reply[2] != 0) {
		error = "malformed SOCKS5h connect reply";
		return false;
	}
	if (reply[1] != 0) {
		error = "SOCKS5h proxy rejected target (reply " + std::to_string(reply[1]) + ")";
		return false;
	}
	size_t tail = reply[3] == 1 ? 6 : (reply[3] == 4 ? 18 : 0);
	if (reply[3] == 3) {
		uint8_t length = 0;
		if (!read_exact(&length, 1)) return false;
		tail = length + 2;
	}
	if (tail == 0) { error = "unknown SOCKS5h reply address type"; return false; }
	std::vector<uint8_t> discard(tail);
	return read_exact(discard.data(), discard.size());
}

int TcpConnect(const std::string &host, int port, int timeout_ms, std::string *error_message,
               const std::string &socks5h_proxy) {
	if (error_message) {
		error_message->clear();
	}
	if (host.empty() || port <= 0 || port > 65535) {
		if (error_message) {
			*error_message = "invalid TCP endpoint " + host + ":" + std::to_string(port);
		}
		return -1;
	}
	static const int wsa_startup_error = []() {
		WSADATA w;
		return ::WSAStartup(MAKEWORD(2, 2), &w);
	}();
	if (wsa_startup_error != 0) {
		if (error_message) {
			*error_message = "Winsock initialization failed: " + WindowsSocketErrorMessage(wsa_startup_error);
		}
		return -1;
	}

	const int effective_timeout_ms = std::max(timeout_ms, 0);
	const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(effective_timeout_ms);
	std::string dial_host = host;
	int dial_port = port;
	std::string socks_error;
	if (!socks5h_proxy.empty()) {
		for (unsigned char byte : host) {
			if (byte < 0x20 || byte == 0x7f) {
				if (error_message) *error_message = "SOCKS5h target contains a control character";
				return -1;
			}
		}
		uint8_t address[16];
		if (::InetPtonA(AF_INET, host.c_str(), address) != 1 && ::InetPtonA(AF_INET6, host.c_str(), address) != 1 &&
		    !IsWindowsAsciiDnsALabelName(host)) {
			if (error_message) {
				*error_message = "SOCKS5h target must be an ASCII DNS A-label; encode Unicode with IDNA first";
			}
			return -1;
		}
		if (!ParseWindowsSocks5hProxy(socks5h_proxy, dial_host, dial_port, socks_error)) {
			if (error_message) *error_message = socks_error;
			return -1;
		}
	}
	struct addrinfo hints;
	ZeroMemory(&hints, sizeof(hints));
	hints.ai_family = AF_UNSPEC;
	hints.ai_socktype = SOCK_STREAM;
	hints.ai_protocol = IPPROTO_TCP;
	struct addrinfo *addresses = nullptr;
	const std::string service = std::to_string(dial_port);
	const int resolve_error = ::getaddrinfo(dial_host.c_str(), service.c_str(), &hints, &addresses);
	if (resolve_error != 0) {
		if (error_message) {
			*error_message = "cannot resolve TCP host '" + dial_host + "': " +
			                 WindowsSocketErrorMessage(resolve_error);
		}
		return -1;
	}

	int last_error = 0;
	int attempted = 0;
	for (auto *address = addresses; address != nullptr; address = address->ai_next) {
		if (address->ai_family != AF_INET && address->ai_family != AF_INET6) {
			continue;
		}
		attempted++;
		SOCKET socket = ::WSASocketW(address->ai_family, address->ai_socktype, address->ai_protocol,
		                              nullptr, 0, 0);
		if (socket == INVALID_SOCKET) {
			last_error = ::WSAGetLastError();
			continue;
		}
		u_long nonblocking = 1;
		if (::ioctlsocket(socket, FIONBIO, &nonblocking) != 0) {
			last_error = ::WSAGetLastError();
			::closesocket(socket);
			continue;
		}

		bool connected = false;
		if (::connect(socket, address->ai_addr, static_cast<int>(address->ai_addrlen)) == 0) {
			connected = true;
		} else {
			last_error = ::WSAGetLastError();
			if (last_error == WSAEWOULDBLOCK || last_error == WSAEINPROGRESS || last_error == WSAEALREADY) {
				for (;;) {
					const auto now = std::chrono::steady_clock::now();
					if (now >= deadline) {
						last_error = WSAETIMEDOUT;
						break;
					}
					auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count();
					const auto wait_ms = std::max<int64_t>(remaining, 1);
					timeval timeout;
					timeout.tv_sec = static_cast<long>(wait_ms / 1000);
					timeout.tv_usec = static_cast<long>((wait_ms % 1000) * 1000);
					fd_set writable;
					FD_ZERO(&writable);
					FD_SET(socket, &writable);
					const int select_rc = ::select(0, nullptr, &writable, nullptr, &timeout);
					if (select_rc == SOCKET_ERROR && ::WSAGetLastError() == WSAEINTR) {
						continue;
					}
					if (select_rc <= 0) {
						last_error = select_rc == 0 ? WSAETIMEDOUT : ::WSAGetLastError();
						break;
					}
					int socket_error = 0;
					int error_len = static_cast<int>(sizeof(socket_error));
					if (::getsockopt(socket, SOL_SOCKET, SO_ERROR, reinterpret_cast<char *>(&socket_error),
					                 &error_len) != 0) {
						last_error = ::WSAGetLastError();
					} else if (socket_error != 0) {
						last_error = socket_error;
					} else {
						connected = true;
					}
					break;
				}
			}
		}

		if (connected && !socks5h_proxy.empty() &&
		    !PerformWindowsSocks5hHandshake(socket, host, port, deadline, last_error, socks_error)) {
			connected = false;
		}
		if (connected) {
			nonblocking = 0;
			if (::ioctlsocket(socket, FIONBIO, &nonblocking) == 0) {
				BOOL nodelay = TRUE;
				(void)::setsockopt(socket, IPPROTO_TCP, TCP_NODELAY,
				                   reinterpret_cast<const char *>(&nodelay), sizeof(nodelay));
				int fd = _open_osfhandle(static_cast<intptr_t>(socket), _O_BINARY);
				if (fd >= 0) {
					::freeaddrinfo(addresses);
					return fd;
				}
				if (error_message) {
					*error_message = "connected to " + host + ":" + std::to_string(port) +
					                 " but could not create a CRT file descriptor: " + std::strerror(errno);
				}
				::closesocket(socket);
				::freeaddrinfo(addresses);
				return -1;
			}
			last_error = ::WSAGetLastError();
		}
		::closesocket(socket);
		if (std::chrono::steady_clock::now() >= deadline) {
			last_error = WSAETIMEDOUT;
			break;
		}
	}
	::freeaddrinfo(addresses);
	if (error_message) {
		if (!socks_error.empty()) {
			*error_message = socks_error;
			return -1;
		}
		const std::string endpoint = host + ":" + std::to_string(port);
		if (attempted == 0) {
			*error_message = "TCP host '" + host + "' resolved without any usable IPv4/IPv6 addresses";
		} else if (last_error == WSAETIMEDOUT) {
			*error_message = "connect to " + endpoint + " timed out after " +
			                 std::to_string(effective_timeout_ms) + "ms (tried " + std::to_string(attempted) +
			                 " resolved address" + (attempted == 1 ? ")" : "es)");
		} else {
			*error_message = "connect to " + endpoint + " failed after trying " + std::to_string(attempted) +
			                 " resolved address" + (attempted == 1 ? ": " : "es: ") +
			                 WindowsSocketErrorMessage(last_error != 0 ? last_error : WSAECONNREFUSED);
		}
	}
	return -1;
}

void WaitForReadableUntilCancel(int fd, ClientContext *context) {
	HANDLE h = reinterpret_cast<HANDLE>(_get_osfhandle(fd));
	if (h == INVALID_HANDLE_VALUE) {
		throw IOException("VGI WaitForReadableUntilCancel: invalid file descriptor");
	}
	// A tcp:// worker's fd is a socket; getsockopt fails (WSAENOTSOCK /
	// WSANOTINITIALISED) on a pipe handle, which falls through to the pipe path.
	{
		SOCKET sock = reinterpret_cast<SOCKET>(h);
		int sotype = 0;
		int slen = static_cast<int>(sizeof(sotype));
		if (::getsockopt(sock, SOL_SOCKET, SO_TYPE, reinterpret_cast<char *>(&sotype), &slen) == 0) {
			// Adaptive ladder: FIONREAD peek, then spin (YieldProcessor) ->
			// SwitchToThread -> WSAPoll(1ms), re-checking the interrupt each
			// iteration. WSAPoll also wakes on EOF/hangup (recv observes it).
			for (unsigned attempt = 0;; attempt++) {
				if (RpcInterrupted(context)) {
					throw InterruptException(); // not IOException: never retried
				}
				u_long avail = 0;
				if (::ioctlsocket(sock, FIONREAD, &avail) == 0 && avail > 0) {
					return; // data ready
				}
				if (attempt < 64) {
					YieldProcessor();
				} else if (attempt < 4096) {
					SwitchToThread();
				} else {
					WSAPOLLFD pfd;
					pfd.fd = sock;
					pfd.events = POLLRDNORM;
					pfd.revents = 0;
					if (::WSAPoll(&pfd, 1, 1) > 0) {
						return; // readable (data or EOF — recv observes which)
					}
				}
			}
		}
	}
	// Pipe path: stdout is an OVERLAPPED pipe, so FdInputStream::Read itself
	// waits (overlapped ReadFile + wait) and handles cancellation.
	return;
}
#else // Emscripten
void WaitForReadableUntilCancel(int, ClientContext *) {
	throw NotImplementedException("vgi: subprocess transport unavailable in this build");
}
#endif // VGI_POSIX_TRANSPORT / _WIN32 / emscripten

} // namespace vgi
} // namespace duckdb
