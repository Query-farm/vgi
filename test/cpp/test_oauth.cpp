// © Copyright 2025-2026, Query.Farm LLC - https://query.farm
// SPDX-License-Identifier: Apache-2.0
//
// Layer-1 unit tests for the dependency-free OAuth env/URL helpers in
// vgi_oauth_env.cpp: Colab detection and the loopback-http allow-list used by
// EnforceHttpsUrl. Pure functions — no network, no DuckDB context.

#include "catch.hpp"

#include "vgi_oauth.hpp"
#include "vgi_cache_identity.hpp"
#include "vgi_secret_storage.hpp"

#include <chrono>
#include <cstdlib>
#include <map>
#include <string>

using duckdb::vgi::IsColabEnvironment;
using duckdb::vgi::IsLoopbackHttpUrl;

namespace {

// RAII guard: save the three Colab env vars on construction, clear them, and
// restore the originals on destruction so the test never leaks env state.
struct ColabEnvGuard {
	const char *vars[3] = {"COLAB_RELEASE_TAG", "COLAB_GPU", "COLAB_JUPYTER_IP"};
	std::string saved[3];
	bool had[3] = {false, false, false};

	ColabEnvGuard() {
		for (int i = 0; i < 3; i++) {
			if (const char *v = std::getenv(vars[i])) {
				saved[i] = v;
				had[i] = true;
			}
			unsetenv(vars[i]);
		}
	}
	~ColabEnvGuard() {
		for (int i = 0; i < 3; i++) {
			if (had[i]) {
				setenv(vars[i], saved[i].c_str(), 1);
			} else {
				unsetenv(vars[i]);
			}
		}
	}
};

} // namespace

TEST_CASE("IsColabEnvironment detects Colab signals", "[oauth]") {
	ColabEnvGuard guard;

	CHECK_FALSE(IsColabEnvironment()); // all cleared by the guard

	setenv("COLAB_RELEASE_TAG", "release-2026", 1);
	CHECK(IsColabEnvironment());
	unsetenv("COLAB_RELEASE_TAG");
	CHECK_FALSE(IsColabEnvironment());

	setenv("COLAB_GPU", "0", 1);
	CHECK(IsColabEnvironment());
	unsetenv("COLAB_GPU");

	setenv("COLAB_JUPYTER_IP", "172.28.0.1", 1);
	CHECK(IsColabEnvironment());
	unsetenv("COLAB_JUPYTER_IP");
	CHECK_FALSE(IsColabEnvironment());
}

TEST_CASE("IsLoopbackHttpUrl accepts genuine loopback hosts", "[oauth]") {
	CHECK(IsLoopbackHttpUrl("http://127.0.0.1"));
	CHECK(IsLoopbackHttpUrl("http://127.0.0.1:8080"));
	CHECK(IsLoopbackHttpUrl("http://127.0.0.1/callback"));
	CHECK(IsLoopbackHttpUrl("http://localhost"));
	CHECK(IsLoopbackHttpUrl("http://localhost:9000/cb"));
	CHECK(IsLoopbackHttpUrl("http://[::1]"));
	CHECK(IsLoopbackHttpUrl("http://[::1]:9000"));
}

TEST_CASE("IsLoopbackHttpUrl rejects look-alike and remote hosts", "[oauth]") {
	// Host-boundary attacks that a naive prefix match would wrongly accept.
	CHECK_FALSE(IsLoopbackHttpUrl("http://127.0.0.1.evil.com"));
	CHECK_FALSE(IsLoopbackHttpUrl("http://127.0.0.1.evil.com/token"));
	CHECK_FALSE(IsLoopbackHttpUrl("http://localhost.evil.com"));
	CHECK_FALSE(IsLoopbackHttpUrl("http://localhostx"));
	// Plain remote / non-loopback.
	CHECK_FALSE(IsLoopbackHttpUrl("http://evil.com"));
	CHECK_FALSE(IsLoopbackHttpUrl("https://127.0.0.1")); // https handled separately
	CHECK_FALSE(IsLoopbackHttpUrl(""));
}

TEST_CASE("IsLoopbackHttpUrl parses the authority strictly", "[oauth]") {
	CHECK(IsLoopbackHttpUrl("http://localhost:8080/x"));
	CHECK(IsLoopbackHttpUrl("http://[::1]:9/"));
	CHECK(IsLoopbackHttpUrl("http://LOCALHOST:8080/x"));
	CHECK(IsLoopbackHttpUrl("HTTP://LocalHost"));
	CHECK(IsLoopbackHttpUrl("http://localhost?x=1"));
	CHECK(IsLoopbackHttpUrl("http://127.0.0.1#frag"));
	// Userinfo makes the host after '@' the real destination.
	CHECK_FALSE(IsLoopbackHttpUrl("http://127.0.0.1:x@evil.com/"));
	CHECK_FALSE(IsLoopbackHttpUrl("http://localhost@evil.com"));
	CHECK_FALSE(IsLoopbackHttpUrl("http://localhost:80@evil.com/"));
	CHECK_FALSE(IsLoopbackHttpUrl("http://user@localhost.evil.com"));
	CHECK_FALSE(IsLoopbackHttpUrl("http://[::1]@evil.com"));
	CHECK_FALSE(IsLoopbackHttpUrl("http://localhost\\@evil.com"));
	// Non-numeric, empty or oversized ports.
	CHECK_FALSE(IsLoopbackHttpUrl("http://localhost:80abc"));
	CHECK_FALSE(IsLoopbackHttpUrl("http://localhost:"));
	CHECK_FALSE(IsLoopbackHttpUrl("http://localhost:123456"));
	CHECK_FALSE(IsLoopbackHttpUrl("http://[::1]x"));
	CHECK_FALSE(IsLoopbackHttpUrl("http://[::1"));
	// Not http:// at all.
	CHECK_FALSE(IsLoopbackHttpUrl("localhost"));
	CHECK_FALSE(IsLoopbackHttpUrl("http:/localhost"));
	CHECK_FALSE(IsLoopbackHttpUrl("ftp://localhost"));
	CHECK_FALSE(IsLoopbackHttpUrl("http://"));
}

//===--------------------------------------------------------------------===//
// SelectDeviceCodeClient — which client the device-code flow presents
//===--------------------------------------------------------------------===//

TEST_CASE("SelectDeviceCodeClient prefers the dedicated device client", "[oauth]") {
	// Google registers a separate "TV/device" client; when the resource
	// metadata advertises one it must win, secret and all.
	auto c = duckdb::vgi::SelectDeviceCodeClient("tv-client", "tv-secret", "web-client",
	                                             "web-secret", "challenge-client");
	REQUIRE(c.client_id == "tv-client");
	REQUIRE(c.client_secret == "tv-secret");
}

TEST_CASE("SelectDeviceCodeClient does not pair a device id with the web secret", "[oauth]") {
	// A device client with no secret keeps no secret. Splicing the web client's
	// secret onto a device client id is rejected just as surely as the wrong id.
	auto c = duckdb::vgi::SelectDeviceCodeClient("tv-client", "", "web-client", "web-secret",
	                                             "challenge-client");
	REQUIRE(c.client_id == "tv-client");
	REQUIRE(c.client_secret.empty());
}

TEST_CASE("SelectDeviceCodeClient falls back to the ordinary client", "[oauth]") {
	auto c = duckdb::vgi::SelectDeviceCodeClient("", "", "web-client", "web-secret",
	                                             "challenge-client");
	REQUIRE(c.client_id == "web-client");
	REQUIRE(c.client_secret == "web-secret");
}

TEST_CASE("SelectDeviceCodeClient falls back to the challenge client last", "[oauth]") {
	auto c = duckdb::vgi::SelectDeviceCodeClient("", "", "", "", "challenge-client");
	REQUIRE(c.client_id == "challenge-client");
}

TEST_CASE("SelectDeviceCodeClient reports nothing when nothing is configured", "[oauth]") {
	// The caller turns this into an actionable error; the selector's job is to
	// say honestly that it found no client rather than invent one.
	auto c = duckdb::vgi::SelectDeviceCodeClient("", "", "", "", "");
	REQUIRE(c.client_id.empty());
}

//===--------------------------------------------------------------------===//
// Persisted refresh-token record binding
//===--------------------------------------------------------------------===//

namespace {

// What DiscoverRefreshContext yields for a resource advertising a separate
// device-code client: the ordinary client, plus the device client on the side.
duckdb::vgi::OAuthRefreshContext DiscoveredWithDeviceClient() {
	duckdb::vgi::OAuthRefreshContext ctx;
	ctx.token_endpoint = "https://oauth2.example.invalid/token";
	ctx.issuer = "https://accounts.example.invalid";
	ctx.resource = "https://worker.example.invalid/vgi";
	ctx.client_id = "web-client";
	ctx.client_secret = "web-secret";
	ctx.scope = "openid email";
	ctx.device_client_id = "tv-client";
	ctx.device_client_secret = "tv-secret";
	return ctx;
}

} // namespace

TEST_CASE("OAuth refresh record round-trips for the ordinary client", "[oauth][oauth-store]") {
	auto discovered = DiscoveredWithDeviceClient();
	auto data = duckdb::vgi::EncodeOAuthRefreshRecord(discovered, "rt-web");
	std::string token;
	duckdb::vgi::OAuthRefreshContext issued;
	REQUIRE(duckdb::vgi::DecodeOAuthRefreshRecord(data, discovered, token, issued));
	CHECK(token == "rt-web");
	CHECK(issued.client_id == "web-client");
	CHECK(issued.client_secret == "web-secret");
}

TEST_CASE("OAuth refresh record issued to the device client is reused with that client", "[oauth][oauth-store]") {
	// The device-code flow stores its token bound to the device client; a later
	// process discovers the ordinary client. The record must still match, and
	// the refresh must present the device client it was issued to.
	auto discovered = DiscoveredWithDeviceClient();
	auto device_ctx = discovered;
	device_ctx.client_id = "tv-client";
	device_ctx.client_secret = "tv-secret";
	auto data = duckdb::vgi::EncodeOAuthRefreshRecord(device_ctx, "rt-tv");
	std::string token;
	duckdb::vgi::OAuthRefreshContext issued;
	REQUIRE(duckdb::vgi::DecodeOAuthRefreshRecord(data, discovered, token, issued));
	CHECK(token == "rt-tv");
	CHECK(issued.client_id == "tv-client");
	CHECK(issued.client_secret == "tv-secret");
	CHECK(issued.token_endpoint == discovered.token_endpoint);
}

TEST_CASE("OAuth refresh record rejects a foreign client or session", "[oauth][oauth-store]") {
	auto discovered = DiscoveredWithDeviceClient();
	std::string token;
	duckdb::vgi::OAuthRefreshContext issued;

	auto other_client = discovered;
	other_client.client_id = "someone-else";
	CHECK_FALSE(duckdb::vgi::DecodeOAuthRefreshRecord(duckdb::vgi::EncodeOAuthRefreshRecord(other_client, "rt"),
	                                                  discovered, token, issued));

	// Without an advertised device client, a device-bound record is rebound.
	auto device_ctx = discovered;
	device_ctx.client_id = "tv-client";
	auto no_device = discovered;
	no_device.device_client_id.clear();
	CHECK_FALSE(duckdb::vgi::DecodeOAuthRefreshRecord(duckdb::vgi::EncodeOAuthRefreshRecord(device_ctx, "rt"),
	                                                  no_device, token, issued));

	auto other_scope = discovered;
	other_scope.scope = "openid";
	CHECK_FALSE(duckdb::vgi::DecodeOAuthRefreshRecord(duckdb::vgi::EncodeOAuthRefreshRecord(other_scope, "rt"),
	                                                  discovered, token, issued));

	CHECK_FALSE(duckdb::vgi::DecodeOAuthRefreshRecord("VGI1garbage", discovered, token, issued));
}

//===--------------------------------------------------------------------===//
// TokenStillFresh — the refresh skew margin
//===--------------------------------------------------------------------===//

TEST_CASE("TokenStillFresh treats a zero deadline as never expiring", "[oauth]") {
	const auto now = std::chrono::steady_clock::now();
	REQUIRE(duckdb::vgi::TokenStillFresh(std::chrono::steady_clock::time_point {}, now,
	                                     std::chrono::seconds(45)));
}

TEST_CASE("TokenStillFresh refreshes inside the skew window", "[oauth]") {
	// The point of the margin: a token with 20s left is treated as stale, so it
	// is refreshed before a request can go out unauthenticated and cost a
	// full-body re-send.
	const auto now = std::chrono::steady_clock::now();
	const auto expires = now + std::chrono::seconds(20);
	REQUIRE_FALSE(duckdb::vgi::TokenStillFresh(expires, now, std::chrono::seconds(45)));
	// With no margin the same token would still read as usable.
	REQUIRE(duckdb::vgi::TokenStillFresh(expires, now, std::chrono::seconds(0)));
}

TEST_CASE("TokenStillFresh keeps a token comfortably ahead of expiry", "[oauth]") {
	const auto now = std::chrono::steady_clock::now();
	REQUIRE(duckdb::vgi::TokenStillFresh(now + std::chrono::seconds(3600), now,
	                                     std::chrono::seconds(45)));
}

TEST_CASE("TokenStillFresh rejects an already-expired token", "[oauth]") {
	const auto now = std::chrono::steady_clock::now();
	REQUIRE_FALSE(duckdb::vgi::TokenStillFresh(now - std::chrono::seconds(1), now,
	                                           std::chrono::seconds(45)));
}

//===--------------------------------------------------------------------===//
// Cache credential fingerprint — security boundary for result isolation
//===--------------------------------------------------------------------===//

TEST_CASE("credential cache fingerprints are opaque and domain separated", "[oauth][cache]") {
	const std::string token = "header.payload.signature";
	const auto oauth = duckdb::vgi::ComputeCredentialCacheFingerprint("oauth", token);
	const auto bearer = duckdb::vgi::ComputeCredentialCacheFingerprint("bearer", token);

	REQUIRE(oauth.size() == std::string("oauth:").size() + 64);
	REQUIRE(bearer.size() == std::string("bearer:").size() + 64);
	CHECK(oauth != bearer);
	CHECK(oauth.find(token) == std::string::npos);
	CHECK(bearer.find(token) == std::string::npos);
}

TEST_CASE("credential cache fingerprints isolate distinct JWTs with identical claims", "[oauth][cache]") {
	// These stand in for two signed JWTs whose decoded payload/iss/sub are the
	// same but whose exact presented credentials differ. Claim-based scoping
	// would merge them; credential-based scoping must not.
	const auto first = duckdb::vgi::ComputeCredentialCacheFingerprint(
	    "oauth", "header.same-claims.signature-a");
	const auto second = duckdb::vgi::ComputeCredentialCacheFingerprint(
	    "oauth", "header.same-claims.signature-b");

	CHECK(first != second);
	CHECK(first == duckdb::vgi::ComputeCredentialCacheFingerprint(
	                   "oauth", "header.same-claims.signature-a"));
}

TEST_CASE("credential cache fingerprints fail closed on empty inputs", "[oauth][cache]") {
	CHECK(duckdb::vgi::ComputeCredentialCacheFingerprint("oauth", "").empty());
	CHECK(duckdb::vgi::ComputeCredentialCacheFingerprint("", "token").empty());
}

//===--------------------------------------------------------------------===//
// Secret cache fingerprint — keys a secret-dependent cached result
//===--------------------------------------------------------------------===//

namespace {
using ResolvedSecrets = std::map<std::string, std::map<std::string, duckdb::Value>>;

ResolvedSecrets OneSecret(const std::string &secret_string, const std::string &api_key) {
	return {{"s", {{"type", duckdb::Value("vgi_example")},
	               {"secret_string", duckdb::Value(secret_string)},
	               {"api_key", duckdb::Value(api_key)},
	               {"port", duckdb::Value::INTEGER(1001)}}}};
}
} // namespace

TEST_CASE("secret cache fingerprints are opaque and stable", "[oauth][cache]") {
	const auto fp = duckdb::vgi::ComputeSecretCacheFingerprint(OneSecret("sekrit", "key-1"));
	REQUIRE(fp.size() == std::string("secrets:").size() + 64);
	CHECK(fp.find("sekrit") == std::string::npos);
	CHECK(fp.find("key-1") == std::string::npos);
	CHECK(fp == duckdb::vgi::ComputeSecretCacheFingerprint(OneSecret("sekrit", "key-1")));
}

TEST_CASE("secret cache fingerprints change with every field", "[oauth][cache]") {
	const auto base = duckdb::vgi::ComputeSecretCacheFingerprint(OneSecret("sekrit", "key-1"));
	// A rotation of the value a worker reads, and of one it does not.
	CHECK(base != duckdb::vgi::ComputeSecretCacheFingerprint(OneSecret("other", "key-1")));
	CHECK(base != duckdb::vgi::ComputeSecretCacheFingerprint(OneSecret("sekrit", "key-2")));
	// The same fields under another secret name are another secret.
	auto renamed = OneSecret("sekrit", "key-1");
	renamed["t"] = renamed["s"];
	renamed.erase("s");
	CHECK(base != duckdb::vgi::ComputeSecretCacheFingerprint(renamed));
	// '1001' the VARCHAR is not 1001 the INTEGER.
	auto retyped = OneSecret("sekrit", "key-1");
	retyped["s"]["port"] = duckdb::Value("1001");
	CHECK(base != duckdb::vgi::ComputeSecretCacheFingerprint(retyped));
	// A NULL field is not the string "N" nor an absent field.
	auto nulled = OneSecret("sekrit", "key-1");
	nulled["s"]["api_key"] = duckdb::Value(duckdb::LogicalType::VARCHAR);
	auto literal_n = OneSecret("sekrit", "N");
	auto absent = OneSecret("sekrit", "key-1");
	absent["s"].erase("api_key");
	const auto fp_null = duckdb::vgi::ComputeSecretCacheFingerprint(nulled);
	CHECK(fp_null != duckdb::vgi::ComputeSecretCacheFingerprint(literal_n));
	CHECK(fp_null != duckdb::vgi::ComputeSecretCacheFingerprint(absent));
}

TEST_CASE("secret cache fingerprints ignore resolution order", "[oauth][cache]") {
	// Two secrets resolved in either order are the same set.
	ResolvedSecrets ab = OneSecret("a", "k");
	ab["z"] = OneSecret("b", "k")["s"];
	ResolvedSecrets ba;
	ba["z"] = OneSecret("b", "k")["s"];
	ba["s"] = OneSecret("a", "k")["s"];
	CHECK(duckdb::vgi::ComputeSecretCacheFingerprint(ab) == duckdb::vgi::ComputeSecretCacheFingerprint(ba));
}

TEST_CASE("an unresolved secret still has a fingerprint of its own", "[oauth][cache]") {
	// A declared secret that resolves to nothing must key its result apart from
	// every resolved one — never fall back to "" (which callers treat as "do not
	// cache") and never collide with a populated set.
	const auto none = duckdb::vgi::ComputeSecretCacheFingerprint({});
	REQUIRE_FALSE(none.empty());
	CHECK(none != duckdb::vgi::ComputeSecretCacheFingerprint(OneSecret("sekrit", "key-1")));
	CHECK(none != duckdb::vgi::ComputeSecretCacheFingerprint({{"s", {}}}));
}

//===--------------------------------------------------------------------===//
// ParseAuthParams — the WWW-Authenticate challenge parser
//===--------------------------------------------------------------------===//

TEST_CASE("ParseAuthParams does not confuse client_id with device_code_client_id", "[oauth]") {
	// The regression that motivated the rewrite. `device_code_client_id="`
	// CONTAINS `client_id="` as a substring at offset 12, so a `find()`-based
	// parser reading whichever comes first would report the device client as
	// the ordinary one — and the ordinary client is what the browser flow
	// presents, so the wrong client would be used for the wrong flow.
	const std::string params =
	    R"( resource_metadata="https://x/rm", device_code_client_id="tv-client", client_id="web-client")";
	auto p = duckdb::vgi::ParseAuthParams(params);
	REQUIRE(p["client_id"] == "web-client");
	REQUIRE(p["device_code_client_id"] == "tv-client");
}

TEST_CASE("ParseAuthParams is insensitive to parameter order", "[oauth]") {
	auto a = duckdb::vgi::ParseAuthParams(R"( client_id="c", resource_metadata="https://x")");
	auto b = duckdb::vgi::ParseAuthParams(R"( resource_metadata="https://x", client_id="c")");
	REQUIRE(a == b);
}

TEST_CASE("ParseAuthParams keeps commas and equals inside a quoted value", "[oauth]") {
	// Exactly what splitting on ',' gets wrong.
	auto p = duckdb::vgi::ParseAuthParams(R"( resource_metadata="https://x/rm?a=1,b=2")");
	REQUIRE(p["resource_metadata"] == "https://x/rm?a=1,b=2");
}

TEST_CASE("ParseAuthParams unescapes backslash escapes", "[oauth]") {
	auto p = duckdb::vgi::ParseAuthParams(R"( client_id="say \"hi\"")");
	REQUIRE(p["client_id"] == "say \"hi\"");
}

TEST_CASE("ParseAuthParams accepts unquoted values", "[oauth]") {
	auto p = duckdb::vgi::ParseAuthParams(" resource_metadata=https://x/rm, client_id=abc");
	REQUIRE(p["resource_metadata"] == "https://x/rm");
	REQUIRE(p["client_id"] == "abc");
}

TEST_CASE("ParseAuthParams lowercases parameter names", "[oauth]") {
	auto p = duckdb::vgi::ParseAuthParams(R"( Resource_Metadata="https://x")");
	REQUIRE(p["resource_metadata"] == "https://x");
}

TEST_CASE("ParseAuthParams tolerates extra whitespace", "[oauth]") {
	auto p = duckdb::vgi::ParseAuthParams("  resource_metadata = \"https://x\"  ,  client_id = \"c\"  ");
	REQUIRE(p["resource_metadata"] == "https://x");
	REQUIRE(p["client_id"] == "c");
}

TEST_CASE("a fetched secret's lifetime is bounded", "[oauth][secret-ttl]") {
	using duckdb::vgi::SecretCacheTtlSeconds;
	constexpr int64_t kDay = duckdb::vgi::kMaxSecretTtlSeconds;
	constexpr int64_t kForever = INT64_MAX;
	const int64_t now = 1800000000;
	CHECK(SecretCacheTtlSeconds(600, 300, 0, now) == 600);
	CHECK(SecretCacheTtlSeconds(0, 300, 0, now) == 300);
	// Unbounded, this would overflow the clock it is added to.
	CHECK(SecretCacheTtlSeconds(kForever, 300, 0, now) == kDay);
	// A session that asked for longer than the cap keeps what it asked for.
	CHECK(SecretCacheTtlSeconds(kForever, 3 * kDay, 0, now) == 3 * kDay);
	CHECK(SecretCacheTtlSeconds(600, 300, now + 60, now) == 60);
	CHECK(SecretCacheTtlSeconds(600, 300, now - 60, now) == 0);
	CHECK(SecretCacheTtlSeconds(600, 300, kForever, now) == 600);
}
