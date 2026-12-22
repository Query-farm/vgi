// © Copyright 2026, Query.Farm LLC - https://query.farm
// SPDX-License-Identifier: Apache-2.0
//
// FdOutputStream: descriptors past FD_SETSIZE (where select() is undefined), and
// what ends a write to a worker that is not reading.

#include "catch.hpp"

#include "duckdb.hpp"
#include "duckdb/main/client_context.hpp"
#include "vgi_arrow_ipc.hpp"
#include "vgi_platform.hpp"
#include "vgi_subprocess.hpp"

#if VGI_POSIX_TRANSPORT
#include <fcntl.h>
#include <sys/resource.h>
#include <sys/select.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <string>
#include <thread>
#include <vector>

using duckdb::vgi::FdOutputStream;

TEST_CASE("FdOutputStream writes to a descriptor above FD_SETSIZE", "[fd-stream]") {
	struct rlimit limit;
	REQUIRE(getrlimit(RLIMIT_NOFILE, &limit) == 0);
	const auto old_limit = limit;
	limit.rlim_cur = FD_SETSIZE + 64;
	REQUIRE(setrlimit(RLIMIT_NOFILE, &limit) == 0);

	int fds[2];
	REQUIRE(pipe(fds) == 0);
	const int high = fcntl(fds[1], F_DUPFD, FD_SETSIZE + 8);
	REQUIRE(high >= FD_SETSIZE);

	FdOutputStream out(high);
	const std::string sent = "hello";
	REQUIRE_NOTHROW(out.Write(sent.data(), static_cast<int64_t>(sent.size())));
	char got[16] = {};
	CHECK(read(fds[0], got, sizeof(got)) == static_cast<ssize_t>(sent.size()));
	CHECK(std::string(got) == sent);

	close(high);
	close(fds[0]);
	close(fds[1]);
	setrlimit(RLIMIT_NOFILE, &old_limit);
}

namespace {
struct TestPipe {
	TestPipe() {
		REQUIRE(pipe(fds) == 0);
	}
	~TestPipe() {
		CloseRead();
		close(fds[1]);
	}
	void CloseRead() {
		if (fds[0] >= 0) {
			close(fds[0]);
			fds[0] = -1;
		}
	}
	int fds[2];
};

// Far more than any pipe buffers.
const std::vector<char> kBig(4 << 20, 'x');

void WriteBig(FdOutputStream &out) {
	out.Write(kBig.data(), static_cast<int64_t>(kBig.size()));
}
} // namespace

TEST_CASE("a blocked write waits for a slow worker, then delivers every byte", "[fd-stream]") {
	TestPipe p;
	size_t got = 0;
	std::thread reader([&] {
		std::this_thread::sleep_for(std::chrono::seconds(1));
		std::vector<char> buf(1 << 16);
		while (got < kBig.size()) {
			const auto n = read(p.fds[0], buf.data(), buf.size());
			if (n <= 0) {
				break;
			}
			got += static_cast<size_t>(n);
		}
	});
	FdOutputStream out(p.fds[1]);
	CHECK_NOTHROW(WriteBig(out));
	reader.join();
	CHECK(got == kBig.size());
}

TEST_CASE("Ctrl-C ends a blocked write as an interrupt, not a retryable IO error", "[fd-stream]") {
	duckdb::DuckDB db(nullptr);
	duckdb::Connection con(db);
	TestPipe p;
	FdOutputStream out(p.fds[1], con.context.get());
	std::thread interrupter([&] {
		std::this_thread::sleep_for(std::chrono::milliseconds(300));
		con.Interrupt();
	});
	const auto start = std::chrono::steady_clock::now();
	CHECK_THROWS_AS(WriteBig(out), duckdb::InterruptException);
	CHECK(std::chrono::steady_clock::now() - start < std::chrono::seconds(5));
	interrupter.join();
}

TEST_CASE("the death of the worker ends a blocked write", "[fd-stream]") {
	const auto old_handler = std::signal(SIGPIPE, SIG_IGN);
	TestPipe p;
	FdOutputStream out(p.fds[1]);
	std::thread killer([&] {
		std::this_thread::sleep_for(std::chrono::milliseconds(300));
		p.CloseRead();
	});
	CHECK_THROWS_AS(WriteBig(out), duckdb::IOException);
	killer.join();
	std::signal(SIGPIPE, old_handler);
}

TEST_CASE("a teardown write never waits and never touches the query's context", "[fd-stream]") {
	TestPipe p;
	// Dereferencing this would crash: the off-thread cancel can outlive the context.
	auto *destroyed = reinterpret_cast<duckdb::ClientContext *>(8);
	FdOutputStream out(p.fds[1], destroyed);
	out.DetachForTeardown();
	const auto start = std::chrono::steady_clock::now();
	CHECK_THROWS_AS(WriteBig(out), duckdb::IOException);
	CHECK(std::chrono::steady_clock::now() - start < std::chrono::seconds(1));
}

#if defined(__linux__)
TEST_CASE("a worker never inherits another thread's half-made pipe", "[fd-stream]") {
	// The descriptors open in a freshly spawned worker.
	auto open_fds = [] {
		duckdb::vgi::SubProcess worker("exec ls /proc/self/fd | tr '\\n' ' '");
		std::string text;
		char buf[256];
		ssize_t n;
		while ((n = read(worker.GetStdoutFd(), buf, sizeof(buf))) > 0) {
			text.append(buf, static_cast<size_t>(n));
		}
		worker.Wait();
		return text;
	};
	const auto quiet = open_fds();
	std::atomic<bool> stop {false};
	std::vector<std::thread> makers;
	for (int i = 0; i < 4; i++) {
		makers.emplace_back([&] {
			while (!stop) {
				duckdb::vgi::Pipe pipe;
			}
		});
	}
	int leaked = 0;
	std::string example;
	for (int i = 0; i < 1000; i++) {
		const auto fds = open_fds();
		if (fds != quiet) {
			leaked++;
			example = fds;
		}
	}
	stop = true;
	for (auto &maker : makers) {
		maker.join();
	}
	INFO("expected " << quiet << "e.g. " << example);
	CHECK(leaked == 0);
}
#endif
#endif
