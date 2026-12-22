// © Copyright 2026 Query Farm LLC - https://query.farm
//
// The Win32 half of the subprocess transport: which handles a worker inherits, and
// how a blocked read ends. (vgi_unit_tests covers the POSIX half.)

#include "catch.hpp"

#include "duckdb.hpp"
#include "vgi_arrow_ipc.hpp"
#include "vgi_subprocess.hpp"

#include <fcntl.h>
#include <io.h>
#include <windows.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <vector>

using duckdb::vgi::FdInputStream;
using duckdb::vgi::FdOutputStream;
using duckdb::vgi::SubProcess;
using Clock = std::chrono::steady_clock;

namespace {

// An overlapped read end and a plain write end, as SubProcess makes for stdout.
struct OverlappedPipe {
	OverlappedPipe() {
		static std::atomic<int> serial {0};
		const auto name = "\\\\.\\pipe\\vgi-test-" + std::to_string(GetCurrentProcessId()) + "-" +
		                  std::to_string(serial++);
		HANDLE read_end = CreateNamedPipeA(name.c_str(), PIPE_ACCESS_INBOUND | FILE_FLAG_OVERLAPPED,
		                                   PIPE_TYPE_BYTE | PIPE_WAIT, 1, 65536, 65536, 0, nullptr);
		write_end = CreateFileA(name.c_str(), GENERIC_WRITE, 0, nullptr, OPEN_EXISTING, 0, nullptr);
		ok = read_end != INVALID_HANDLE_VALUE && write_end != INVALID_HANDLE_VALUE;
		read_fd = _open_osfhandle(reinterpret_cast<intptr_t>(read_end), _O_BINARY | _O_RDONLY);
	}
	~OverlappedPipe() {
		_close(read_fd);
		CloseHandle(write_end);
	}
	HANDLE write_end;
	int read_fd;
	bool ok;
};

// A worker that prints nothing until its stdin ends. Run without cmd.exe, so that
// ending the SubProcess ends it.
std::unique_ptr<SubProcess> SilentWorker() {
	return std::make_unique<SubProcess>(duckdb::vgi::DirectExecutable {"C:\\Windows\\System32\\sort.exe", nullptr});
}

} // namespace

TEST_CASE("a worker does not hold another worker's pipes open", "[windows-transport]") {
	// Workers that exit at once, started alongside ones that stay. If a lasting one
	// inherits a brief one's stdout, the brief one's end of file never arrives.
	std::atomic<bool> stop {false};
	std::vector<std::thread> starters;
	for (int i = 0; i < 3; i++) {
		starters.emplace_back([&] {
			std::vector<std::unique_ptr<SubProcess>> lasting;
			while (!stop) {
				lasting.push_back(SilentWorker());
				if (lasting.size() == 60) { // each outlasts the check below
					lasting.erase(lasting.begin());
				}
			}
		});
	}
	int stuck = 0;
	const int kWorkers = 200;
	for (int i = 0; i < kWorkers; i++) {
		SubProcess brief("exit 0");
		brief.Wait();
		HANDLE out = reinterpret_cast<HANDLE>(_get_osfhandle(brief.GetStdoutFd()));
		DWORD available = 0;
		bool ended = false;
		for (int wait = 0; wait < 4 && !ended; wait++) {
			ended = !PeekNamedPipe(out, nullptr, 0, nullptr, &available, nullptr) &&
			        GetLastError() == ERROR_BROKEN_PIPE;
			if (!ended) {
				Sleep(5);
			}
		}
		stuck += !ended;
	}
	stop = true;
	for (auto &starter : starters) {
		starter.join();
	}
	INFO(stuck << " of " << kWorkers << " exited workers looked alive");
	CHECK(stuck == 0);
}

TEST_CASE("cancelling a query ends a read from a silent worker", "[windows-transport]") {
	duckdb::DuckDB db(nullptr);
	duckdb::Connection con(db);
	auto worker = SilentWorker();
	FdInputStream in(worker->GetStdoutFd(), con.context.get());
	std::thread canceller([&] {
		Sleep(300);
		con.Interrupt();
	});
	char byte;
	const auto start = Clock::now();
	// Not an IOException: those are retried on a fresh worker.
	CHECK_THROWS_AS(in.Read(1, &byte), duckdb::InterruptException);
	CHECK(Clock::now() - start < std::chrono::seconds(5));
	canceller.join();
}

TEST_CASE("a cancelled read never writes to its buffer afterwards", "[windows-transport]") {
	duckdb::DuckDB db(nullptr);
	duckdb::Connection con(db);
	con.Interrupt();
	std::atomic<int> late {0}, cancelled {0}, broken {0};
	std::vector<std::thread> threads;
	for (int t = 0; t < 48; t++) {
		threads.emplace_back([&, t] {
			for (int i = 0; i < 30; i++) {
				OverlappedPipe pipe;
				if (!pipe.ok) {
					broken++;
					continue;
				}
				std::vector<char> buffer(4096, 'A');
				// The read gives up at its first 250 ms check: write right then.
				std::thread writer([&] {
					const auto at = Clock::now() + std::chrono::microseconds(245000 + (t * 30 + i) * 11);
					Sleep(235);
					while (Clock::now() < at) {
						YieldProcessor();
					}
					const std::vector<char> data(4096, 'B');
					DWORD written = 0;
					WriteFile(pipe.write_end, data.data(), static_cast<DWORD>(data.size()), &written, nullptr);
				});
				FdInputStream in(pipe.read_fd, con.context.get());
				bool threw = false;
				try {
					in.Read(static_cast<int64_t>(buffer.size()), buffer.data());
				} catch (const std::exception &) {
					threw = true;
				}
				if (threw) {
					const auto then = buffer;
					cancelled++;
					writer.join();
					Sleep(2);
					late += then != buffer;
				} else {
					writer.join();
				}
			}
		});
	}
	for (auto &thread : threads) {
		thread.join();
	}
	INFO(cancelled << " reads cancelled");
	CHECK(broken == 0);
	CHECK(cancelled > 100);
	CHECK(late == 0);
}

// Far more than a pipe holds.
static const std::vector<char> kBig(4 << 20, 'x');

TEST_CASE("cancelling a query ends a write to a worker that is not reading", "[windows-transport][write]") {
	duckdb::DuckDB db(nullptr);
	duckdb::Connection con(db);
	SubProcess worker("ping -n 6 127.0.0.1 >nul");
	FdOutputStream out(worker.GetStdinFd(), con.context.get());
	std::thread canceller([&] {
		Sleep(300);
		con.Interrupt();
	});
	const auto start = Clock::now();
	CHECK_THROWS_AS(out.Write(kBig.data(), static_cast<int64_t>(kBig.size())), duckdb::InterruptException);
	CHECK(Clock::now() - start < std::chrono::seconds(5));
	canceller.join();
	// Teardown must not wait for it either.
	out.DetachForTeardown();
	CHECK_THROWS_AS(out.Write(kBig.data(), static_cast<int64_t>(kBig.size())), duckdb::IOException);
}

TEST_CASE("a write to a worker that exits fails", "[windows-transport][write]") {
	SubProcess worker("ping -n 2 127.0.0.1 >nul");
	FdOutputStream out(worker.GetStdinFd());
	CHECK_THROWS_AS(out.Write(kBig.data(), static_cast<int64_t>(kBig.size())), duckdb::IOException);
}

TEST_CASE("a worker that starts reading late still gets every byte", "[windows-transport][write]") {
	SubProcess worker("ping -n 3 127.0.0.1 >nul & findstr x");
	FdOutputStream out(worker.GetStdinFd());
	std::string sent;
	while (sent.size() < (1u << 20)) {
		sent += std::string(98, 'x') + "\r\n";
	}
	size_t received = 0;
	std::thread reader([&] {
		FdInputStream in(worker.GetStdoutFd());
		char buffer[65536];
		int64_t n;
		while ((n = in.Read(sizeof(buffer), buffer)) > 0) {
			received += static_cast<size_t>(n);
		}
	});
	CHECK_NOTHROW(out.Write(sent.data(), static_cast<int64_t>(sent.size())));
	worker.CloseStdin();
	reader.join();
	CHECK(received == sent.size());
}
