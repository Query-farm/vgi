#!/usr/bin/env python3
"""Parallel test runner for the VGI DuckDB extension.

Discovers ``.test`` / ``.test_slow`` files matching DuckDB-unittest-style glob patterns and
runs each one in its own ``./build/<build>/test/unittest <file>`` subprocess,
N at a time. Designed for workloads where unittest is mostly waiting on
external I/O (Cloudflare DO storage, HTTP transport) so serial execution
wastes wall-clock time.

Pattern semantics match the way the Makefile targets pass arguments to
``unittest``:

  - ``test/*`` and ``test/sql/foo/*`` are recursive — ``*`` matches any
    characters including ``/``.
  - A leading ``~`` excludes any path matching that pattern. Excludes
    are applied after includes.
  - Matching files must end in ``.test`` or ``.test_slow``.

Env vars (``VGI_TEST_WORKER``, ``VGI_WORKER_SHARED_STORAGE``,
``VGI_CF_DO_URL``, ``VGI_CF_DO_TOKEN``, etc.) are read from the current
process environment and propagated to every child unittest. The runner
itself does not interpret them.

Exit code is 0 iff every test passed.
"""

from __future__ import annotations

import argparse
import atexit
import concurrent.futures
import csv
import os
import re
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Iterable
from pathlib import Path


# --- ANSI colours (auto-disabled when stdout is not a terminal) ---

_USE_COLOR = sys.stdout.isatty() and os.environ.get("NO_COLOR") is None


def _c(code: str, text: str) -> str:
    return f"\033[{code}m{text}\033[0m" if _USE_COLOR else text


GREEN = lambda s: _c("32", s)  # noqa: E731
RED = lambda s: _c("31", s)  # noqa: E731
YELLOW = lambda s: _c("33", s)  # noqa: E731
DIM = lambda s: _c("2", s)  # noqa: E731


# --- Pattern matching ---


def _pattern_to_regex(pattern: str) -> re.Pattern[str]:
    """Convert a DuckDB-unittest-style glob to a regex.

    ``*`` matches any character sequence *including* path separators.
    Everything else is literal. ``test/*`` therefore matches every
    descendant under ``test/``, the way the Makefile targets expect.
    """
    return re.compile("^" + re.escape(pattern).replace(r"\*", ".*") + "$")


def discover(patterns: list[str], root: Path) -> list[Path]:
    """Walk ``root`` for ``.test`` / ``.test_slow`` files matching the patterns.

    ``.test_slow`` files are part of the suite (unittest runs them for
    ``test/*``); discovering only ``*.test`` silently dropped the stress tests
    from every run_tests.py lane.
    """
    includes = [p for p in patterns if not p.startswith("~")]
    excludes = [p[1:] for p in patterns if p.startswith("~")]

    if not includes:
        raise SystemExit("at least one include pattern is required")

    include_rxs = [_pattern_to_regex(p) for p in includes]
    exclude_rxs = [_pattern_to_regex(p) for p in excludes]

    matched: set[Path] = set()
    for p in (*root.rglob("*.test"), *root.rglob("*.test_slow")):
        rel = str(p.relative_to(root))
        if not any(rx.match(rel) for rx in include_rxs):
            continue
        if any(rx.match(rel) for rx in exclude_rxs):
            continue
        matched.add(p.relative_to(root))
    return sorted(matched)


# A test file that writes a fixed-name file other tests also write (fixtures
# read a fixed path under $VGI_TEST_BRANCH_DIR) declares
# `# serial-group: <name>` in its header; files in one group never run at the
# same time. Without it, two files racing on the same COPY ... TO fail on the
# file lock.
_SERIAL_GROUP_RE = re.compile(r"^#\s*serial-group:\s*(\S+)", re.MULTILINE)


_SERVER_ENV_RE = re.compile(r"^#\s*server-env:\s*([A-Za-z_][A-Za-z0-9_]*)=(\S*)\s*$", re.MULTILINE)


def server_env(path: Path) -> dict[str, str]:
    """The `# server-env: NAME=VALUE` lines a test file declares in its first lines.

    With --server-per-test they are added to that file's own worker server's
    environment (and nothing else's), e.g. a tiny object cache for a test that
    needs a cold one. Without --server-per-test they have no effect.
    """
    try:
        with open(path, encoding="utf-8", errors="replace") as fh:
            head = "".join(fh.readline() for _ in range(40))
    except OSError:
        return {}
    return dict(_SERVER_ENV_RE.findall(head))


def serial_group(path: Path) -> str | None:
    """The `# serial-group:` a test file declares in its first lines, if any."""
    try:
        with open(path, encoding="utf-8", errors="replace") as fh:
            head = "".join(fh.readline() for _ in range(40))
    except OSError:
        return None
    m = _SERIAL_GROUP_RE.search(head)
    return m.group(1) if m else None


# --- Execution ---


# Running unittest process groups. Each test gets its own session (so a timeout
# can kill its workers too), which also means a Ctrl-C to the runner no longer
# reaches them: main() kills whatever is still here on the way out.
_LIVE: set[int] = set()


# Set once the run is stopping. A process started after it is set (a pool thread
# racing the shutdown) kills itself at once, so nothing outlives the runner.
_STOPPING = threading.Event()


def _track(proc: subprocess.Popen) -> None:
    _LIVE.add(proc.pid)
    if _STOPPING.is_set():
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass


def _kill_live() -> None:
    _STOPPING.set()
    for pgid in list(_LIVE):
        try:
            os.killpg(pgid, signal.SIGKILL)
        except ProcessLookupError:
            pass


def _thread_stacks(pid: int) -> str:
    """Every thread's backtrace of a hung unittest -- the evidence a hang leaves."""
    if shutil.which("gdb") is None:
        return "(gdb not installed: no stacks)"
    try:
        out = subprocess.run(
            ["gdb", "-p", str(pid), "-batch", "-ex", "thread apply all bt"],
            capture_output=True, text=True, timeout=120, check=False,
        )
        return out.stdout
    except (OSError, subprocess.SubprocessError) as exc:
        return f"(gdb failed: {exc!r})"


# A whole line: the log is read while the server writes it, so an unterminated
# "PORT:12" may be the first half of "PORT:12345".
_PORT_RE = re.compile(r"PORT:(\d+)\r?\n")


def _start_server(
    cmd: str, log_path: Path, startup_timeout: float, env: dict[str, str] | None = None
) -> tuple[subprocess.Popen, int]:
    """Start one test's own worker server and wait for it to print ``PORT:<n>``."""
    with open(log_path, "w") as log:
        proc = subprocess.Popen(
            cmd,
            shell=True,
            env=env,
            executable="/bin/bash",  # the command may use bash quoting (printf %q)
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
    _track(proc)
    deadline = time.monotonic() + startup_timeout
    while time.monotonic() < deadline:
        m = _PORT_RE.search(log_path.read_text(errors="replace"))
        if m:
            return proc, int(m.group(1))
        if proc.poll() is not None:
            break
        time.sleep(0.05)
    _stop_server(proc)
    raise RuntimeError(
        f"worker server did not report a port within {startup_timeout:.0f}s "
        f"(exit {proc.returncode}); log: {log_path}"
    )


def needed_extra_servers(test_path: Path, extra_servers: dict[str, str]) -> dict[str, str]:
    """The --extra-server entries whose variable this file gates on."""
    if not extra_servers:
        return {}
    gates = set(re.findall(r"^require-env\s+(\w+)", Path(test_path).read_text(), re.MULTILINE))
    return {var: cmd for var, cmd in extra_servers.items() if var in gates}


def _stop_server(proc: subprocess.Popen) -> None:
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    proc.wait()
    _LIVE.discard(proc.pid)


def run_one(
    test_path: Path,
    unittest: Path,
    env: dict[str, str],
    extra_args: list[str],
    timeout: float | None,
    server_cmd: str | None = None,
    log_dir: Path | None = None,
    isolate_launcher: bool = False,
    test_name: str | None = None,
    extra_servers: dict[str, str] | None = None,
) -> dict:
    """Invoke ``unittest [extra_args] <test_path>`` and capture everything.

    A file still running after ``timeout`` seconds is a hang: its thread stacks
    are captured, then its whole process group (unittest and any worker it
    spawned) is killed, and it fails -- rather than stalling the lane forever.

    With ``server_cmd``, the file gets its own worker server: started before the
    test (``VGI_TEST_WORKER`` points at it), killed after. Its startup time is
    reported apart from the test's ``duration``.
    """
    if _STOPPING.is_set():
        return {
            "path": test_path,
            "exit": -1,
            "stdout": "",
            "stderr": "",
            "duration": 0.0,
            "server_startup": 0.0,
            "error": "the run was stopped before this file started",
            "skip_reasons": {},
        }
    servers: list[subprocess.Popen] = []
    server_startup = 0.0
    server_log = None
    if server_cmd is not None:
        assert log_dir is not None
        stem = str(test_path).replace("/", "__")
        server_log = log_dir / (stem + ".server.log")
        s0 = time.monotonic()
        try:
            extra = server_env(test_path)
            server, port = _start_server(
                server_cmd, server_log, startup_timeout=120, env={**env, **extra} if extra else None
            )
            servers.append(server)
            env = {**env, "VGI_TEST_WORKER": f"http://localhost:{port}"}
            for var, cmd in needed_extra_servers(test_path, extra_servers or {}).items():
                server, port = _start_server(cmd, log_dir / f"{stem}.{var}.log", startup_timeout=120)
                servers.append(server)
                env = {**env, var: f"http://localhost:{port}"}
        except RuntimeError as exc:
            for server in servers:
                _stop_server(server)
            return {
                "path": test_path,
                "exit": -1,
                "stdout": "",
                "stderr": "",
                "duration": time.monotonic() - s0,
                "server_startup": time.monotonic() - s0,
                "error": str(exc),
                "skip_reasons": {},
            }
        server_startup = time.monotonic() - s0
    try:
        result = _run_unittest(test_path, unittest, env, extra_args, timeout, isolate_launcher, test_name)
    finally:
        for server in servers:
            _stop_server(server)
    result["server_startup"] = server_startup
    if result["exit"] != 0 and server_log is not None:
        result["stderr"] += f"\n--- worker server log: {server_log} ---\n"
    return result


def _run_unittest(
    test_path: Path,
    unittest: Path,
    env: dict[str, str],
    extra_args: list[str],
    timeout: float | None,
    isolate_launcher: bool = False,
    test_name: str | None = None,
) -> dict:
    t0 = time.monotonic()
    if isolate_launcher:
        # launch: workers are pooled by a hash of (command, cwd, VGI_RPC_* env), so
        # a value unique to this file gives it a warm pool of its own instead of
        # queueing on the one every parallel file would otherwise share.
        env = {**env, "VGI_RPC_TEST_POOL": f"{os.getpid()}:{test_path}"}
    try:
        proc = subprocess.Popen(
            # A file can be registered under both relative and absolute names.
            # Select one exact registration so stateful tests execute once.
            [str(unittest), *extra_args, test_name or str(test_path)],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
        )
        _track(proc)
        error = None
        try:
            stdout, stderr = proc.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            stacks = _thread_stacks(proc.pid)
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            stdout, stderr = proc.communicate()
            stderr = f"{stderr}\n--- thread stacks at timeout ---\n{stacks}"
            error = f"TIMEOUT: still running after {timeout:.0f}s (stacks below)"
        finally:
            if isolate_launcher:
                # The launcher does not detach its workers: they stay in this
                # file's process group after unittest exits. Nothing else uses
                # them, so end the pool now rather than at its idle timeout.
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            _LIVE.discard(proc.pid)
        exit_code = proc.returncode
        if exit_code == 0 and ("No test cases matched" in stdout or "No tests ran" in stdout):
            exit_code = 1
            error = "the runner matched no test cases for this file"
    except (OSError, subprocess.SubprocessError) as exc:
        # Treat infrastructural failures (binary missing, exec failure, etc.)
        # as test failures so we surface them in the summary rather than
        # crashing the runner.
        exit_code = -1
        stdout = ""
        stderr = ""
        error = repr(exc)
    return {
        "path": test_path,
        "exit": exit_code,
        "stdout": stdout,
        "stderr": stderr,
        "duration": time.monotonic() - t0,
        "error": error,
        "skip_reasons": _parse_skips(stdout, stderr),
    }


# Catch2's end-of-run banner, e.g.
#     Skipped tests for the following reasons:
#     require-env VGI_VERSIONED_WORKER: 1
_SKIP_BANNER = "Skipped tests for the following reasons:"
_SKIP_LINE = re.compile(r"^(.+): (\d+)$")


def _parse_skips(stdout: str, stderr: str = "") -> dict[str, int]:
    """Skip reasons and counts from one file's Catch2 output.

    A skipped .test file EXITS 0, so classifying purely on exit code reports it
    as a pass. That is not a cosmetic difference: it is how eleven files' worth
    of fixture-gated behaviour sat unrun in the Rust and Java lanes while both
    reported "326 passed", and how a `require httpfs` omission can delete a file
    from a suite without anyone noticing. The runner has the output already —
    the only thing missing was reading it.
    """
    reasons: dict[str, int] = {}
    # DuckDB 2 reports skip reasons on stderr; older runners use stdout.
    # Read both so a missing extension cannot satisfy a coverage floor.
    for output in (stdout, stderr):
        if _SKIP_BANNER not in output:
            continue
        for line in output.split(_SKIP_BANNER, 1)[1].splitlines():
            line = line.strip()
            if not line:
                continue
            m = _SKIP_LINE.match(line)
            if not m:
                break  # past the banner block
            reasons[m.group(1)] = reasons.get(m.group(1), 0) + int(m.group(2))
    return reasons


def _format_result_line(idx: int, total: int, result: dict) -> str:
    """One-line live progress message."""
    if result["exit"] != 0:
        status = RED("FAIL")
    elif result["skip_reasons"]:
        status = YELLOW("SKIP")
    else:
        status = GREEN("PASS")
    dur = f"{result['duration']:6.2f}s"
    return f"[{idx:>3}/{total}] {status} {result['path']} {DIM(f'({dur})')}"


def _print_failure(result: dict, idx: int, total: int) -> None:
    """Full inline output for a failed test."""
    print()
    print(RED("=" * 70))
    print(RED(f"FAIL [{idx}/{total}]: {result['path']} "
              f"(exit={result['exit']}, {result['duration']:.2f}s)"))
    if result.get("error"):
        print(RED(f"runner error: {result['error']}"))
    print(RED("=" * 70))
    if result["stdout"]:
        print(DIM("--- stdout ---"))
        print(result["stdout"].rstrip())
    if result["stderr"]:
        print(DIM("--- stderr ---"))
        print(result["stderr"].rstrip())
    print()


# --- Summary ---


def _print_summary(
    results: list[dict],
    elapsed: float,
    total_serial: float,
    *,
    top_n: int,
    show_all_timings: bool,
) -> None:
    """Pass/fail counts, slowest tests, duration distribution, speedup ratio."""
    passes = [r for r in results if r["exit"] == 0]
    fails = [r for r in results if r["exit"] != 0]
    durations = [r["duration"] for r in results]

    print()
    print("─" * 70)
    speedup = total_serial / elapsed if elapsed > 0 else 0.0
    print(
        f"Ran {len(results)} tests in {elapsed:.2f}s "
        f"(serial would be ~{total_serial:.2f}s, speedup {speedup:.1f}×)"
    )
    # A file whose every test skipped exits 0 but ran nothing; counting it as a
    # pass is how a silently-empty lane reports green. Split them out.
    skipped = [r for r in results if r["exit"] == 0 and r["skip_reasons"]]
    executed = len(passes) - len(skipped)
    print(f"  {GREEN(f'passed: {executed}')}")
    if skipped:
        print(f"  {YELLOW(f'skipped: {len(skipped)}')} "
              f"{DIM('(exited 0 but ran nothing — not a pass)')}")
    if fails:
        print(f"  {RED(f'failed: {len(fails)}')}")

    if skipped:
        totals: dict[str, int] = {}
        for r in skipped:
            for reason, n in r["skip_reasons"].items():
                totals[reason] = totals.get(reason, 0) + n
        print()
        print(DIM("  skipped for:"))
        for reason, n in sorted(totals.items()):
            print(DIM(f"    {reason}: {n}"))

    # Duration distribution — picks up patterns (one slow outlier vs the
    # whole suite being slow) at a glance.
    if durations:
        ds = sorted(durations)
        n = len(ds)
        p50 = statistics.median(ds)
        p95 = ds[min(int(n * 0.95), n - 1)]
        p99 = ds[min(int(n * 0.99), n - 1)]
        mean = statistics.fmean(ds)
        total_cpu = sum(ds)
        print(
            f"  {DIM(f'duration: mean={mean:.2f}s p50={p50:.2f}s '
                     f'p95={p95:.2f}s p99={p99:.2f}s max={ds[-1]:.2f}s '
                     f'sum={total_cpu:.1f}s')}"
        )

    # Slowest tests — what to attack to shrink wall-clock. With per-test
    # cold-start in the hundreds of ms, the long tail usually dominates.
    if show_all_timings:
        ordered = sorted(results, key=lambda r: -r["duration"])
        print()
        print(DIM(f"all tests by duration ({len(ordered)}):"))
        for r in ordered:
            mark = GREEN("✓") if r["exit"] == 0 else RED("✗")
            print(DIM(f"  {mark} {r['duration']:6.2f}s  {r['path']}"))
    elif results:
        slowest = sorted(results, key=lambda r: -r["duration"])[:top_n]
        print()
        print(DIM(f"top {len(slowest)} slowest:"))
        for r in slowest:
            mark = GREEN("✓") if r["exit"] == 0 else RED("✗")
            print(DIM(f"  {mark} {r['duration']:6.2f}s  {r['path']}"))


def _write_timings_csv(results: list[dict], path: Path) -> None:
    """Dump every test's duration + status to CSV for trend analysis."""
    with path.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["test_path", "duration_seconds", "exit_code", "status"])
        for r in results:
            w.writerow([
                str(r["path"]),
                f"{r['duration']:.6f}",
                r["exit"],
                # SKIP, not PASS: a skipped file exits 0 and ran nothing, and a
                # trend line that counts it as a pass hides a lane going quiet.
                ("SKIP" if r["skip_reasons"] else "PASS") if r["exit"] == 0 else "FAIL",
            ])


# --- CLI ---


def _select_test_names(tests: list[Path], registered: Iterable[str]) -> dict[Path, str]:
    names = set(registered)
    selected = {}
    for test in tests:
        relative = test.as_posix()
        if relative in names:
            selected[test] = relative
            continue
        matches = sorted(name for name in names if name.endswith("/" + relative))
        if len(matches) != 1:
            raise ValueError(f"{test}: expected one registration, found {len(matches)}")
        selected[test] = matches[0]
    return selected


def _registered_test_names(unittest: Path, tests: list[Path]) -> dict[Path, str]:
    listing = subprocess.run(
        [str(unittest), "--list-test-names-only", "*test/*"],
        capture_output=True, text=True, timeout=30,
    )
    # Catch returns the number of listed tests (modulo 256), not zero on success.
    if listing.returncode < 0:
        raise ValueError(f"test registration listing failed: {listing.stderr}")
    return _select_test_names(tests, listing.stdout.splitlines())


def _find_unittest(root: Path, build: str) -> Path:
    p = root / "build" / build / "test" / "unittest"
    if not p.exists():
        raise SystemExit(
            f"unittest binary not found at {p}\n"
            f"Run `make {build}` first."
        )
    return p


def main(argv: Iterable[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "patterns",
        nargs="+",
        help="DuckDB-unittest-style glob patterns. Prefix with ~ to exclude.",
    )
    parser.add_argument(
        "-j", "--jobs",
        type=int,
        default=int(os.environ.get("VGI_RUN_TESTS_JOBS", "8")),
        help="Number of tests to run concurrently (default: 8, "
        "override with VGI_RUN_TESTS_JOBS).",
    )
    parser.add_argument(
        "--build",
        default=os.environ.get("VGI_RUN_TESTS_BUILD", "release"),
        choices=("release", "debug"),
        help="Which build's unittest binary to invoke (default: release).",
    )
    parser.add_argument(
        "--root",
        type=Path,
        default=Path(__file__).resolve().parent.parent,
        help="Project root (defaults to the repo containing this script).",
    )
    parser.add_argument(
        "--show-passes",
        action="store_true",
        help="Print live PASS lines as tests complete (default: on).",
    )
    parser.add_argument(
        "--no-show-passes",
        dest="show_passes",
        action="store_false",
        help="Suppress PASS lines; only show FAILs and the summary.",
    )
    # On by default, TTY or not: a log with one line per finished file is how a
    # lane's progress (or its stall) is visible from outside.
    parser.set_defaults(show_passes=True)
    parser.add_argument(
        "--top",
        type=int,
        default=15,
        help="How many slowest tests to list in the summary (default: 15).",
    )
    parser.add_argument(
        "--all-timings",
        action="store_true",
        help="List every test sorted by duration, not just the top N.",
    )
    parser.add_argument(
        "--timings-csv",
        type=Path,
        default=None,
        help="Also write all per-test durations to this CSV file "
        "(columns: test_path, duration_seconds, exit_code, status).",
    )
    parser.add_argument(
        "--min-executed",
        type=int,
        default=None,
        metavar="N",
        help="Fail unless at least N test files actually EXECUTED (skips excluded). "
        "A coverage floor: a lane whose fixture workers stop being wired goes quiet "
        "rather than red, and every gap found in this suite so far hid behind exactly "
        "that. Set it just below the lane's current count.",
    )
    parser.add_argument(
        "--isolate-launcher",
        action="store_true",
        help="Give every test file its own pool of launch: workers (a per-file "
        "VGI_RPC_TEST_POOL, which the launcher hashes into its pool key), and end that "
        "pool when the file finishes. Without it every parallel file queues on one "
        "shared pool per worker command.",
    )
    parser.add_argument(
        "--server-per-test",
        default=None,
        metavar="CMD",
        help="Give every test file its own worker server: a shell command that serves "
        "the fixture worker over HTTP and prints PORT:<n> once listening. The runner "
        "starts it before the file, sets VGI_TEST_WORKER=http://localhost:<n>, and kills "
        "it after. Without it every file shares whatever VGI_TEST_WORKER names.",
    )
    parser.add_argument(
        "--extra-server",
        action="append",
        default=[],
        metavar="VAR=CMD",
        help="With --server-per-test: a second server for the files that say "
        "`require-env VAR`, started like the first, with VAR set to its URL. Repeatable.",
    )
    parser.add_argument(
        "--allow-skip",
        action="append",
        default=[],
        metavar="REASON",
        help="A skip reason this lane expects, e.g. 'require-env VGI_TEST_ICEBERG'. "
        "Repeatable. When any --allow-skip is given, an UNLISTED skip reason fails the "
        "run — so a test that silently stops executing is a failure, not a quieter "
        "green. Match is on the reason text the runner prints.",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=float(os.environ.get("VGI_RUN_TESTS_TIMEOUT", "900")),
        metavar="SECONDS",
        help="Per-file limit (default: 900, override with VGI_RUN_TESTS_TIMEOUT; 0 = none). "
        "A file past it is a hang: its thread stacks are printed, its process group is "
        "killed, and it fails.",
    )
    parser.add_argument(
        "--test-config",
        default=None,
        metavar="PATH",
        help="sqllogictest --test-config for every unittest. Defaults to "
        "test/configs/no_error_skip.json: without a config the runner turns any error "
        "containing 'HTTP' or 'Unable to connect' into a SKIP, hiding real failures. "
        "Pass '' for the runner's default.",
    )
    args = parser.parse_args(argv)

    unittest = _find_unittest(args.root, args.build)
    test_config = args.test_config
    if test_config is None:
        default_config = args.root / "test" / "configs" / "no_error_skip.json"
        test_config = str(default_config) if default_config.exists() else ""
    extra_args = ["--test-config", test_config] if test_config else []
    tests = discover(args.patterns, args.root)
    if not tests:
        print(YELLOW("no tests matched the given patterns"), file=sys.stderr)
        return 1
    try:
        test_names = _registered_test_names(unittest, tests)
    except (ValueError, subprocess.TimeoutExpired) as exc:
        print(RED(str(exc)), file=sys.stderr)
        return 1

    extra_servers = {}
    for item in args.extra_server:
        var, sep, cmd = item.partition("=")
        if not sep or not args.server_per_test:
            parser.error("--extra-server takes VAR=CMD and needs --server-per-test")
        extra_servers[var] = cmd

    env = os.environ.copy()

    # Test files and their servers run in their own sessions, so a signal to the
    # runner never reaches them: kill them on any exit, including a CI cancel
    # (SIGTERM), not only on Ctrl-C.
    atexit.register(_kill_live)

    def _on_sigterm(signum: int, frame: object) -> None:
        # The Ctrl-C path: cancel the queued files, kill the running ones.
        _STOPPING.set()
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, _on_sigterm)



    print(
        f"Discovered {len(tests)} tests under {args.root} — "
        f"running with -j{args.jobs} against {unittest.name} ({args.build})",
        file=sys.stderr,
    )

    results: list[dict] = []
    total_serial = 0.0  # sum of per-test durations — what a serial run would take

    t0 = time.monotonic()
    log_dir = Path(tempfile.mkdtemp(prefix="vgi-test-servers-")) if args.server_per_test else None
    if log_dir is not None:
        print(f"a worker server per test file; server logs: {log_dir}", file=sys.stderr)
    group_locks: dict[str, threading.Lock] = {}
    test_groups: dict[Path, str | None] = {}
    for t in tests:
        test_groups[t] = serial_group(args.root / t)
        if test_groups[t] is not None:
            group_locks.setdefault(test_groups[t], threading.Lock())

    def run_grouped(t: Path, *run_args: object) -> dict:
        group = test_groups[t]
        if group is None:
            return run_one(t, *run_args)
        with group_locks[group]:
            return run_one(t, *run_args)

    with concurrent.futures.ThreadPoolExecutor(max_workers=args.jobs) as pool:
        timeout = args.timeout if args.timeout > 0 else None
        futures = {
            pool.submit(
                run_grouped, t, unittest, env, extra_args, timeout, args.server_per_test, log_dir,
                args.isolate_launcher, test_names[t], extra_servers
            ): t
            for t in tests
        }
        completed = 0
        try:
            for fut in concurrent.futures.as_completed(futures):
                r = fut.result()
                results.append(r)
                total_serial += r["duration"]
                completed += 1
                if r["exit"] == 0:
                    if args.show_passes:
                        print(_format_result_line(completed, len(tests), r))
                else:
                    _print_failure(r, completed, len(tests))
                    print(_format_result_line(completed, len(tests), r))
        except KeyboardInterrupt:
            # Before the pool's exit waits on threads blocked in communicate().
            for f in futures:
                f.cancel()
            _kill_live()
            raise

    _print_summary(
        results,
        time.monotonic() - t0,
        total_serial,
        top_n=args.top,
        show_all_timings=args.all_timings,
    )
    startups = [r["server_startup"] for r in results if r.get("server_startup")]
    if startups:
        print(DIM(f"worker server startup: {sum(startups):.1f}s total, "
                  f"median {statistics.median(startups):.2f}s, max {max(startups):.2f}s "
                  f"over {len(startups)} servers"))
    if args.timings_csv is not None:
        _write_timings_csv(results, args.timings_csv)
        print(DIM(f"wrote timings to {args.timings_csv}"), file=sys.stderr)
    failed = any(r["exit"] != 0 for r in results)

    # Coverage gates. These run even when every test passed, because "passed"
    # is exactly what a lane that stopped running things reports.
    skipped_results = [r for r in results if r["exit"] == 0 and r["skip_reasons"]]
    executed = len(results) - len(skipped_results) - sum(1 for r in results if r["exit"] != 0)
    gate_failed = False

    if args.allow_skip:
        seen: set[str] = set()
        for r in skipped_results:
            seen.update(r["skip_reasons"])
        unexpected = sorted(seen - set(args.allow_skip))
        if unexpected:
            gate_failed = True
            print()
            print(RED("unexpected skip reasons (not in --allow-skip):"))
            for reason in unexpected:
                print(RED(f"    {reason}"))
            print(DIM("  A skip this lane did not declare means a test stopped running. "
                      "Either wire the fixture it needs, or add --allow-skip with the reason."))

    if args.min_executed is not None and executed < args.min_executed:
        gate_failed = True
        print()
        print(RED(f"coverage floor: {executed} tests executed, expected at least "
                  f"{args.min_executed}"))
        print(DIM("  Fixture workers this lane used to wire may have stopped resolving. "
                  "If the drop is intentional, lower --min-executed in the same commit."))

    return 1 if (failed or gate_failed) else 0


if __name__ == "__main__":
    # Line-buffered even into a file or pipe, so a lane's log shows each
    # finished test as it happens instead of all at once at the end.
    sys.stdout.reconfigure(line_buffering=True)
    sys.exit(main())
