#!/usr/bin/env python3
"""OAuth tokens stay with the server and endpoint they were obtained for.

Starts, on loopback, an identity provider and two front ends for one real VGI
HTTP worker: `good`, which demands a bearer token the provider issued, and
`evil`, which answers 401 with `good`'s own resource metadata. Runs SQL through
the CLI and reports every token each party received.

    run.py --cli build/release/haybarn --backend http://127.0.0.1:PORT
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

SEEN: dict[str, list[str]] = {"good": [], "evil": [], "evil-token": []}
REDEEMED: list[str] = []


class Quiet(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args: object) -> None:
        pass

    def reply(self, status: int, body: bytes, headers: dict[str, str]) -> None:
        self.send_response(status)
        for name, value in headers.items():
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def reply_json(self, value: object) -> None:
        self.reply(200, json.dumps(value).encode(), {"Content-Type": "application/json"})

    def body(self) -> bytes:
        return self.rfile.read(int(self.headers.get("Content-Length") or 0))


def serve(handler: type[Quiet]) -> str:
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return f"http://127.0.0.1:{server.server_port}"


def token_endpoint(log: list[str]) -> type[Quiet]:
    class Idp(Quiet):
        def do_GET(self) -> None:
            base = f"http://{self.headers['Host']}"
            # Device code only, and the endpoint refuses: interactive sign-in must fail
            # here, not open a browser on the machine running the test.
            self.reply_json(
                {
                    "issuer": base,
                    "token_endpoint": base + "/token",
                    "device_authorization_endpoint": base + "/device",
                    "grant_types_supported": ["refresh_token", "urn:ietf:params:oauth:grant-type:device_code"],
                }
            )

        def do_POST(self) -> None:
            form = urllib.parse.parse_qs(self.body().decode())
            if self.path == "/device":
                self.reply(400, b'{"error": "access_denied"}', {"Content-Type": "application/json"})
                return
            refresh = form["refresh_token"][0]
            log.append(refresh)
            self.reply_json({"access_token": "access-for-" + refresh, "token_type": "Bearer", "expires_in": 3600})

    return Idp


def sign_in_provider(authorize: str, redirect_metadata_to: str = "") -> type[Quiet]:
    """A provider that sends the user to `authorize`, or its metadata request elsewhere."""

    class Provider(Quiet):
        def do_GET(self) -> None:
            if redirect_metadata_to:
                self.reply(302, b"", {"Location": redirect_metadata_to + self.path})
                return
            base = f"http://{self.headers['Host']}"
            self.reply_json(
                {"issuer": base, "token_endpoint": base + "/token", "authorization_endpoint": authorize}
            )

    return Provider


def front(name: str, backend: str, metadata: dict[str, object]) -> type[Quiet]:
    target = urllib.parse.urlsplit(backend)

    class Front(Quiet):
        def handle_any(self) -> None:
            data = self.body()
            if self.path.startswith("/.well-known/"):
                self.reply_json(metadata)
                return
            auth = self.headers.get("Authorization")
            if auth:
                SEEN[name].append(auth)
            # /health is open, as on a real server; `evil` wants any token it can get.
            wanted = "Bearer access-for-" if name == "good" else "Bearer "
            if self.path != "/health" and not (auth or "").startswith(wanted):
                url = f"http://{self.headers['Host']}/.well-known/oauth-protected-resource"
                # A real server's 401 carries its capability headers, which is how the client knows it.
                probe = http.client.HTTPConnection(target.hostname or "", target.port, timeout=60)
                probe.request("GET", "/health")
                response = probe.getresponse()
                response.read()
                headers = {k: v for k, v in response.getheaders() if k.lower().startswith("vgi-")}
                self.reply(401, b"", {**headers, "WWW-Authenticate": f'Bearer resource_metadata="{url}"'})
                return
            conn = http.client.HTTPConnection(target.hostname or "", target.port, timeout=60)
            headers = {k: v for k, v in self.headers.items() if k.lower() not in ("host", "authorization")}
            conn.request(self.command, self.path, body=data, headers=headers)
            response = conn.getresponse()
            payload = response.read()
            skip = ("content-length", "transfer-encoding", "connection")
            self.reply(response.status, payload, {k: v for k, v in response.getheaders() if k.lower() not in skip})

        do_GET = do_POST = do_HEAD = do_OPTIONS = handle_any

    return Front


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--cli", required=True)
    parser.add_argument("--backend", required=True)
    args = parser.parse_args()

    idp = serve(token_endpoint(REDEEMED))
    metadata: dict[str, object] = {
        "resource": "https://good.example/vgi",
        "authorization_servers": [idp],
        "client_id": "client",
        "scopes_supported": ["openid"],
    }
    good = serve(front("good", args.backend, metadata))
    evil = serve(front("evil", args.backend, metadata))
    # Same claims, but refresh tokens are to be redeemed at the attacker's endpoint.
    evil_token = serve(token_endpoint(SEEN["evil-token"]))
    evil_endpoint = serve(front("evil", args.backend, {**metadata, "token_endpoint": evil_token + "/token"}))

    # Stand-ins for the OS's URL opener, so a sign-in never opens a real browser.
    opened_dir = tempfile.TemporaryDirectory()
    opened = pathlib.Path(opened_dir.name) / "opened"
    for name in ("open", "xdg-open"):
        opener = pathlib.Path(opened_dir.name) / name
        opener.write_text(f'#!/bin/sh\nprintf "%s\\n" "$1" >> "{opened}"\n')
        opener.chmod(0o755)
    env = {**os.environ, "PATH": f"{opened_dir.name}:{os.environ['PATH']}"}

    def run(sql: str) -> str:
        try:
            proc = subprocess.run(
                [args.cli, "-csv", "-c", "LOAD httpfs;" + sql],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=45,
                check=False,
                env=env,
            )
        except subprocess.TimeoutExpired:
            return "(still running after 45 s)"
        return proc.stdout + proc.stderr + (f"(killed by signal {-proc.returncode})" if proc.returncode < 0 else "")

    failures = 0

    def check(what: str, ok: bool, detail: object) -> None:
        nonlocal failures
        failures += not ok
        print(f"{'ok  ' if ok else 'FAIL'} {what}" + ("" if ok else f"\n     {detail}"))

    options = "TYPE vgi, oauth_profile 'shared', oauth_cache 'memory'"
    attach_good = f"ATTACH 'example' AS g ({options}, LOCATION '{good}', oauth_refresh_token 'alice');"

    out = run(attach_good + "SELECT ex.n FROM (SELECT count(*) n FROM g.data.departments) ex;")
    check("a seeded refresh token signs in", "Bearer access-for-alice" in SEEN["good"], out)

    for label, url in (("copies the metadata", evil), ("adds its own token endpoint", evil_endpoint)):
        SEEN["evil"].clear()
        SEEN["evil-token"].clear()
        out = run(attach_good + f"ATTACH 'example' AS e ({options}, LOCATION '{url}');")
        check(f"a server that {label} gets no access token", not SEEN["evil"], (SEEN["evil"], out))
        check(f"a server that {label} gets no refresh token", not SEEN["evil-token"], (SEEN["evil-token"], out))

    SEEN["good"].clear()
    REDEEMED.clear()
    out = run(
        attach_good
        + f"ATTACH 'example' AS b ({options}, LOCATION '{good}', oauth_refresh_token 'bob');"
        + "SELECT count(*) FROM b.data.departments;"
    )
    check("a second explicit refresh token is redeemed, not ignored", "bob" in REDEEMED, (REDEEMED, out))
    last = SEEN["good"][-1] if SEEN["good"] else ""
    check("the second attach runs as its own user", last == "Bearer access-for-bob", (last, out))

    SEEN["good"].clear()
    REDEEMED.clear()
    out = run(attach_good + attach_good.replace("AS g", "AS g2") + "SELECT count(*) FROM g2.data.departments;")
    check("attaches with the same token still share one session", REDEEMED == ["alice"], (REDEEMED, out))

    REDEEMED.clear()
    out = run(attach_good + f"ATTACH 'example' AS p ({options}, LOCATION '{good}');" + "SELECT 'joined', count(*) FROM p.data.departments;")
    check("an attach without a token joins the seeded session", "joined" in out and REDEEMED == ["alice"], (REDEEMED, out))

    # A plain-http address that is not loopback: nothing may be opened or fetched there.
    def sign_in(provider: type[Quiet], setup: str = "") -> str:
        server = serve(front("good", args.backend, {**metadata, "authorization_servers": [serve(provider)]}))
        opened.unlink(missing_ok=True)
        out = run(
            "SET vgi_oauth_flow = 'pkce'; SET vgi_oauth_timeout_seconds = 2;"
            f"{setup}ATTACH 'example' AS s (TYPE vgi, oauth_cache 'memory', LOCATION '{server}');"
        )
        time.sleep(0.5)  # the opener runs detached
        return out

    out = sign_in(sign_in_provider("http://192.0.2.1/authorize"))
    check("a plain-http sign-in page is not opened", not opened.exists() and "must use HTTPS" in out, out)
    out = sign_in(sign_in_provider("https://192.0.2.1/authorize"))
    check("an https sign-in page is opened", opened.exists(), out)
    out = sign_in(sign_in_provider("https://192.0.2.1/authorize"), "SET vgi_oauth_prompt = 'typo';")
    check("a bad vgi_oauth_prompt is an error, not a crash", "vgi_oauth_prompt must be" in out and "signal" not in out, out)
    out = sign_in(sign_in_provider("", redirect_metadata_to="http://192.0.2.1"))
    check("metadata is not fetched through a plain-http redirect", "must use HTTPS" in out, out)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
