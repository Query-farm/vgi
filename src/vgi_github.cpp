// © Copyright 2025, 2026 Query Farm LLC - https://query.farm
//
// github:// and github-auto:// LOCATION schemes. See vgi_github.hpp.
//
// File I/O goes through DuckDB's LocalFileSystem; only the executable bit,
// archive symlinks and the macOS ad-hoc codesign are POSIX-gated. The module
// needs VGI_SUBPROCESS_TRANSPORT; other builds get throwing stubs at the end.

#include "vgi_settings_defaults.hpp"
#include "vgi_github.hpp"
#include "vgi_worker_archive.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/database.hpp"
#include "vgi_exception.hpp"
#include "vgi_platform.hpp"
#include "vgi_subprocess.hpp" // ResetChildSignalDispositions
#include "vgi_transport.hpp"

#include <algorithm>
#include <cctype>
#include <stdexcept>
#include <string>

#if VGI_SUBPROCESS_TRANSPORT
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/http_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "mbedtls_wrapper.hpp"
#include "miniz.hpp"
#include "vgi_http_client.hpp"
#include "vgi_http_params.hpp"
#include "vgi_http_compression.hpp"
#include "vgi_logging.hpp"
#include "duckdb/logging/logger.hpp"
#include "yyjson.hpp"

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <map>
#include <mutex>
#include <random>
#include <thread>
#include <unordered_map>
#include <unordered_set>

#if VGI_POSIX_TRANSPORT
// Executable bit, archive symlinks, codesign subprocess.
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
#endif
#endif // VGI_SUBPROCESS_TRANSPORT

namespace duckdb {
namespace vgi {

std::string ResolveWorkerPath(const std::string &location, ClientContext &context) {
	if (IsGithubLocation(location) || IsGithubAutoLocation(location)) {
		return ResolveGithubWorker(location, context);
	}
	return location;
}

#if VGI_SUBPROCESS_TRANSPORT

namespace {

// extra_info for a github:// / github-auto:// failure.
ErrorInfo GithubInfo(const char *subtype, const GithubCoords &c) {
	ErrorInfo info(subtype);
	info.Set(error_key::kTransport, "github")
	    .Set(error_key::kGithubRepo, c.owner + "/" + c.repo)
	    .Set(error_key::kGithubTag, c.tag)
	    .Set(error_key::kGithubAsset, c.asset);
	return info;
}

// Always the real local filesystem: the cached binary must be a real path for
// the child-process spawn, never a virtual FS.
FileSystem &LocalFs() {
	static unique_ptr<FileSystem> fs = FileSystem::CreateLocal();
	return *fs;
}

std::string Sha256Hex(const std::string &bytes) {
	auto raw = duckdb_mbedtls::MbedTlsWrapper::ComputeSha256Hash(bytes);
	char hex[duckdb_mbedtls::MbedTlsWrapper::SHA256_HASH_LENGTH_TEXT + 1];
	duckdb_mbedtls::MbedTlsWrapper::ToBase16(const_cast<char *>(raw.data()), hex,
	                                         duckdb_mbedtls::MbedTlsWrapper::SHA256_HASH_LENGTH_BYTES);
	hex[duckdb_mbedtls::MbedTlsWrapper::SHA256_HASH_LENGTH_TEXT] = '\0';
	return std::string(hex, duckdb_mbedtls::MbedTlsWrapper::SHA256_HASH_LENGTH_TEXT);
}

int64_t GetIntSetting(ClientContext &context, const char *name, int64_t dflt) {
	Value v;
	if (context.TryGetCurrentSetting(name, v) && !v.IsNull()) {
		try {
			return v.GetValue<int64_t>();
		} catch (...) {
		}
	}
	return dflt;
}

bool GetBoolSetting(ClientContext &context, const char *name, bool dflt) {
	Value v;
	if (context.TryGetCurrentSetting(name, v) && !v.IsNull()) {
		try {
			return v.GetValue<bool>();
		} catch (...) {
		}
	}
	return dflt;
}

std::string CacheDir(ClientContext &context) {
	Value v;
	if (context.TryGetCurrentSetting("vgi_github_cache_dir", v) && !v.IsNull()) {
		auto s = v.ToString();
		if (!s.empty()) {
			return LocalFs().ExpandPath(s);
		}
	}
	const char *xdg = std::getenv("XDG_CACHE_HOME");
	std::string base;
	if (xdg && *xdg) {
		base = xdg;
	} else {
		auto home = LocalFs().GetHomeDirectory();
		if (!home.empty()) {
			base = home + "/.cache";
		} else {
#if defined(_WIN32)
			base = LocalFs().GetWorkingDirectory() + "/.vgi";
#else
			base = "/tmp";
#endif
		}
	}
	return base + "/vgi/releases";
}

void MkdirP(const std::string &path) {
	auto &fs = LocalFs();
	std::string cur;
	size_t i = 0;
	if (!path.empty() && path[0] == '/') {
		cur = "/";
		i = 1;
	}
	while (i <= path.size()) {
		if (i == path.size() || path[i] == '/') {
			if (cur.size() > 1 || (cur.size() == 1 && cur[0] != '/')) {
				if (!fs.DirectoryExists(cur)) {
					try {
						fs.CreateDirectory(cur);
					} catch (...) {
						if (!fs.DirectoryExists(cur)) {
							throw;
						}
					}
				}
			}
			if (i == path.size()) {
				break;
			}
			cur += '/';
		} else {
			cur += path[i];
		}
		i++;
	}
}

void RmRf(const std::string &path) {
	auto &fs = LocalFs();
	if (fs.DirectoryExists(path)) {
		fs.RemoveDirectory(path); // LocalFileSystem removes recursively
	} else if (fs.FileExists(path)) {
		fs.RemoveFile(path);
	}
}

void WriteFileBytes(const std::string &path, const char *data, size_t size) {
	auto &fs = LocalFs();
	auto h = fs.OpenFile(path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE);
	size_t off = 0;
	while (off < size) {
		int64_t w = h->Write(const_cast<char *>(data + off), static_cast<idx_t>(size - off));
		if (w <= 0) {
			throw IOException("github: write failed for %s", path.c_str());
		}
		off += static_cast<size_t>(w);
	}
	h->Sync();
}

std::string ReadFileBytes(const std::string &path) {
	auto &fs = LocalFs();
	if (!fs.FileExists(path)) {
		return "";
	}
	auto h = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ);
	idx_t sz = static_cast<idx_t>(h->GetFileSize());
	std::string out;
	out.resize(sz);
	size_t off = 0;
	while (off < sz) {
		int64_t r = h->Read(&out[off], sz - off);
		if (r <= 0) {
			break;
		}
		off += static_cast<size_t>(r);
	}
	out.resize(off);
	return out;
}

// FileSystem has no portable chmod.
void MakeExecutable(const std::string &path) {
#if VGI_POSIX_TRANSPORT
	::chmod(path.c_str(), 0755);
#else
	(void)path; // Windows: executability is by extension (.exe), no mode bit.
#endif
}

#if VGI_POSIX_TRANSPORT
int RunArgvSilent(const std::vector<std::string> &argv) {
	// See ScopedForkSignalBlock: closes the fork()->reset window.
	ScopedForkSignalBlock fork_signal_block;
	pid_t pid = ::fork();
	if (pid < 0) {
		return -1;
	}
	if (pid == 0) {
		ResetChildSignalDispositions();
		int devnull = ::open("/dev/null", O_WRONLY);
		if (devnull >= 0) {
			::dup2(devnull, STDOUT_FILENO);
			::dup2(devnull, STDERR_FILENO);
		}
		std::vector<char *> c;
		c.reserve(argv.size() + 1);
		for (auto &a : argv) {
			c.push_back(const_cast<char *>(a.c_str()));
		}
		c.push_back(nullptr);
		::execv(argv[0].c_str(), c.data());
		_exit(127);
	}
	// Unblock before waiting: the child can run for an arbitrary time and the
	// host must stay interruptible (Ctrl-C) while it does.
	fork_signal_block.Restore();
	int status = 0;
	::waitpid(pid, &status, 0);
	return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
}
#endif // VGI_POSIX_TRANSPORT

// GitHub *API* GET with a bearer token from $GITHUB_TOKEN/$GH_TOKEN when set
// (raises the 60 req/hr limit; reaches private repos). Asset/sidecar downloads
// use HttpGetBytes() instead: their pre-signed CDN URLs break if an
// Authorization header is attached.
std::string GithubApiGet(ClientContext &context, const std::string &url) {
	auto &db = *context.db;
	auto &http_util = HTTPUtil::Get(db);
	auto params = InitHttpParamsWithSecrets(context, url);
	params->timeout = static_cast<uint64_t>(GetIntSetting(context, "vgi_http_timeout_seconds", defaults::HTTP_TIMEOUT_SECONDS));

	HTTPHeaders headers;
	headers.Insert("Accept", "application/vnd.github+json");
	headers.Insert("X-GitHub-Api-Version", "2022-11-28");
	const char *tok = std::getenv("GITHUB_TOKEN");
	if (!tok || !*tok) {
		tok = std::getenv("GH_TOKEN");
	}
	if (tok && *tok) {
		headers.Insert("Authorization", std::string("Bearer ") + tok);
	}

	std::string body;
	// Runs once per attempt: drop what a failed attempt already delivered.
	auto response_handler = [&body](const HTTPResponse &) {
		body.clear();
		return true;
	};
	auto content_handler = [&body](const_data_ptr_t data, idx_t len) {
		body.append(reinterpret_cast<const char *>(data), len);
		return true;
	};
	GetRequestInfo get(url, headers, *params, response_handler, content_handler);
	auto response = http_util.Request(get);
	if (!response) {
		throw IOException(BuildHttpExtraInfo(error_subtype::kTransportFailure, url).Set(error_key::kTransport, "github"),
		                  "github: no response (transport failure) [url: %s]", url);
	}
	if (!response->Success()) {
		throw IOException(BuildHttpExtraInfo(error_subtype::kHttpError, url, static_cast<int>(response->status))
		                      .Set(error_key::kTransport, "github"),
		                  "github: HTTP %d [url: %s]", static_cast<int>(response->status), url);
	}
	return body;
}

std::string FindAssetUrl(const std::string &json, const std::string &asset_name,
                         std::vector<std::string> &all_names) {
	using namespace duckdb_yyjson;
	yyjson_doc *doc = yyjson_read(json.c_str(), json.size(), 0);
	if (!doc) {
		throw IOException(ErrorInfo(error_subtype::kProtocolViolation).Set(error_key::kTransport, "github"),
		                  "github: releases API returned unparseable JSON");
	}
	struct DocGuard {
		yyjson_doc *d;
		~DocGuard() {
			if (d) {
				yyjson_doc_free(d);
			}
		}
	} guard {doc};
	yyjson_val *root = yyjson_doc_get_root(doc);
	if (!root || !yyjson_is_obj(root)) {
		throw IOException(ErrorInfo(error_subtype::kProtocolViolation).Set(error_key::kTransport, "github"),
		                  "github: releases API JSON is not an object");
	}
	yyjson_val *assets = yyjson_obj_get(root, "assets");
	if (!assets || !yyjson_is_arr(assets)) {
		throw IOException(ErrorInfo(error_subtype::kProtocolViolation).Set(error_key::kTransport, "github"),
		                  "github: release has no assets array");
	}
	std::string found;
	size_t idx, max;
	yyjson_val *item;
	yyjson_arr_foreach(assets, idx, max, item) {
		yyjson_val *name = yyjson_obj_get(item, "name");
		yyjson_val *url = yyjson_obj_get(item, "browser_download_url");
		if (name && yyjson_is_str(name)) {
			std::string n = yyjson_get_str(name);
			all_names.push_back(n);
			if (n == asset_name && url && yyjson_is_str(url) && found.empty()) {
				found = yyjson_get_str(url);
			}
		}
	}
	return found;
}

std::string SanitizeMember(const std::string &name) {
	if (name.empty()) {
		throw IOException("github: archive entry with empty name");
	}
	if (name[0] == '/' || name[0] == '\\' || name.find('\\') != std::string::npos) {
		throw IOException("github: archive entry has an absolute path: %s", name.c_str());
	}
	if (name.find('\0') != std::string::npos) {
		throw IOException("github: archive entry contains NUL");
	}
	size_t start = 0;
	while (start < name.size()) {
		size_t slash = name.find('/', start);
		std::string comp =
		    name.substr(start, slash == std::string::npos ? std::string::npos : slash - start);
		if (comp.empty() || comp == "." || comp == ".." ||
		    (start == 0 && comp.size() >= 2 && std::isalpha(static_cast<unsigned char>(comp[0])) &&
		     comp[1] == ':')) {
			throw IOException("github: archive entry has an unsafe path: %s", name.c_str());
		}
		if (slash == std::string::npos) {
			break;
		}
		start = slash + 1;
	}
	return name;
}

uint64_t ReadTarNumeric(const char *p, size_t n) {
	if (n > 0 && (static_cast<unsigned char>(p[0]) & 0x80)) {
		uint64_t v = 0;
		for (size_t i = 0; i < n; i++) {
			unsigned char b = static_cast<unsigned char>(p[i]);
			if (i == 0) {
				b &= 0x7f;
			}
			v = (v << 8) | b;
		}
		return v;
	}
	uint64_t v = 0;
	for (size_t i = 0; i < n; i++) {
		char ch = p[i];
		if (ch == ' ' || ch == '\0') {
			continue;
		}
		if (ch < '0' || ch > '7') {
			break;
		}
		v = v * 8 + static_cast<uint64_t>(ch - '0');
	}
	return v;
}

// Extract a USTAR/GNU tar into `dest`, returning the absolute path of the chosen
// entrypoint (`member_hint`, else the single executable-bit regular file).
std::string WalkTar(const std::string &tar, const std::string &dest, const std::string &member_hint,
                    uint64_t max_entries, bool allow_symlinks) {
	auto &fs = LocalFs();
	const size_t BS = 512;
	size_t off = 0;
	std::string pending_long_name;
	std::vector<std::string> exec_files;
	std::unordered_set<std::string> extracted_paths;
	size_t entry_count = 0;

	while (off + BS <= tar.size()) {
		const char *h = tar.data() + off;
		bool all_zero = true;
		for (size_t i = 0; i < BS; i++) {
			if (h[i] != 0) {
				all_zero = false;
				break;
			}
		}
		if (all_zero) {
			break;
		}
		if (++entry_count > max_entries) {
			throw IOException("github: archive has too many entries (>%llu)",
			                  static_cast<unsigned long long>(max_entries));
		}
		char typeflag = h[156];
		uint64_t size = ReadTarNumeric(h + 124, 12);
		size_t data_off = off + BS;
		if (size > tar.size() - data_off) {
			throw IOException("github: truncated archive (entry data past end)");
		}
		size_t data_blocks = (size + BS - 1) / BS;

		std::string name;
		if (!pending_long_name.empty()) {
			name = pending_long_name;
			pending_long_name.clear();
		} else {
			std::string prefix(h + 345, ::strnlen(h + 345, 155));
			std::string nm(h + 0, ::strnlen(h + 0, 100));
			name = prefix.empty() ? nm : prefix + "/" + nm;
		}

		if (typeflag == 'L') { // GNU long name: payload names the next entry
			pending_long_name.assign(tar.data() + data_off, ::strnlen(tar.data() + data_off, size));
			off = data_off + data_blocks * BS;
			continue;
		}
		if (typeflag == 'x' || typeflag == 'g' || typeflag == 'K') { // pax / GNU long link: skip
			off = data_off + data_blocks * BS;
			continue;
		}

		uint64_t mode = ReadTarNumeric(h + 100, 8);
		std::string rel = SanitizeMember(name);
		if (!allow_symlinks && !extracted_paths.insert(rel).second) {
			throw IOException("vgi: database worker archive repeats path %s", rel.c_str());
		}
		std::string full = dest + "/" + rel;

		if (typeflag == '5') {
			MkdirP(full);
		} else if (typeflag == '0' || typeflag == '\0') {
			auto sl = full.rfind('/');
			if (sl != std::string::npos) {
				MkdirP(full.substr(0, sl));
			}
			WriteFileBytes(full, tar.data() + data_off, size);
			if (mode & 0111) {
				MakeExecutable(full);
				exec_files.push_back(rel);
			}
		} else if (typeflag == '2') {
			if (!allow_symlinks) {
				throw IOException("vgi: database worker archives cannot contain symlinks (%s)", rel.c_str());
			}
			// Symlink (no FileSystem API). Reject escapes.
			std::string target(h + 157, ::strnlen(h + 157, 100));
			if (target.empty() || target[0] == '/' || target.find("..") != std::string::npos) {
				throw IOException("github: unsafe symlink %s -> %s", rel.c_str(), target.c_str());
			}
#if VGI_POSIX_TRANSPORT
			auto sl = full.rfind('/');
			if (sl != std::string::npos) {
				MkdirP(full.substr(0, sl));
			}
			::unlink(full.c_str());
			if (::symlink(target.c_str(), full.c_str()) != 0) {
				throw IOException("github: symlink failed for %s: %s", full.c_str(), strerror(errno));
			}
#else
			throw IOException("github: symlinks in tar archives are not supported on this platform "
			                  "(%s); publish a .zip for this platform",
			                  rel.c_str());
#endif
		} else if (typeflag == '1') {
			throw IOException("github: hardlinks in release archives are not supported (%s)", rel.c_str());
		}
		off = data_off + data_blocks * BS;
	}

	if (!member_hint.empty()) {
		std::string ep = dest + "/" + SanitizeMember(member_hint);
		if (!fs.FileExists(ep)) {
			throw IOException("github: #path=%s not found in archive", member_hint.c_str());
		}
		MakeExecutable(ep);
		return ep;
	}
	if (exec_files.empty()) {
		throw IOException("github: no executable file found in archive; pin one with #path=<member>");
	}
	if (exec_files.size() > 1) {
		std::string list;
		for (auto &e : exec_files) {
			list += "\n  " + e;
		}
		throw IOException("github: multiple executable files in archive; pin one with #path=<member>:%s",
		                  list.c_str());
	}
	return dest + "/" + exec_files[0];
}

bool EndsWith(const std::string &s, const std::string &suf) {
	return s.size() >= suf.size() && s.compare(s.size() - suf.size(), suf.size(), suf) == 0;
}

std::string ArchiveStem(const std::string &asset) {
	static const char *suffixes[] = {".tar.gz", ".tgz", ".tar.zst", ".tar", ".gz", ".zst", ".zip"};
	for (const char *suf : suffixes) {
		if (EndsWith(asset, suf)) {
			return asset.substr(0, asset.size() - std::strlen(suf));
		}
	}
	return asset;
}

void WriteSingleFile(const std::string &dest, const std::string &name, const std::string &bytes) {
	std::string full = dest + "/" + SanitizeMember(name);
	auto slash = full.rfind('/');
	if (slash != std::string::npos) {
		MkdirP(full.substr(0, slash));
	}
	WriteFileBytes(full, bytes.data(), bytes.size());
	MakeExecutable(full);
}

// Extract a .zip (Windows release assets) into `dest` via the vendored miniz,
// returning the absolute entrypoint path. Entrypoint = `member_hint`, else the
// single .exe member, else the single regular file.
std::string WalkZip(const std::string &zipbytes, const std::string &dest, const std::string &member_hint,
                    uint64_t max_extracted_bytes, uint64_t max_entries) {
	using namespace duckdb_miniz;
	mz_zip_archive zip;
	memset(&zip, 0, sizeof(zip));
	if (!mz_zip_reader_init_mem(&zip, zipbytes.data(), zipbytes.size(), 0)) {
		throw IOException("github: failed to open .zip archive");
	}
	struct ZipGuard {
		mz_zip_archive *z;
		~ZipGuard() {
			mz_zip_reader_end(z);
		}
	} zg {&zip};

	std::vector<std::string> regular_files;
	std::vector<std::string> exe_files;
	std::unordered_set<std::string> extracted_paths;
	mz_uint n = mz_zip_reader_get_num_files(&zip);
	if (n > max_entries) {
		throw IOException("github: archive has too many entries (>%llu)",
		                  static_cast<unsigned long long>(max_entries));
	}
	uint64_t extracted_bytes = 0;
	for (mz_uint i = 0; i < n; i++) {
		mz_zip_archive_file_stat st;
		if (!mz_zip_reader_file_stat(&zip, i, &st)) {
			continue;
		}
		std::string rel = SanitizeMember(st.m_filename);
		if (!extracted_paths.insert(rel).second) {
			throw IOException("vgi: worker archive repeats path %s", rel.c_str());
		}
		std::string full = dest + "/" + rel;
		if (mz_zip_reader_is_file_a_directory(&zip, i)) {
			MkdirP(full);
			continue;
		}
		auto sl = full.rfind('/');
		if (sl != std::string::npos) {
			MkdirP(full.substr(0, sl));
		}
		uint64_t usize64 = static_cast<uint64_t>(st.m_uncomp_size);
		if (usize64 > max_extracted_bytes || extracted_bytes > max_extracted_bytes - usize64) {
			throw IOException("vgi: worker archive expands beyond %llu bytes",
			                  static_cast<unsigned long long>(max_extracted_bytes));
		}
		extracted_bytes += usize64;
		size_t usize = static_cast<size_t>(usize64);
		std::string buf;
		buf.resize(usize);
		if (usize > 0 && !mz_zip_reader_extract_to_mem(&zip, i, &buf[0], usize, 0)) {
			throw IOException("github: failed to extract %s from .zip", rel.c_str());
		}
		WriteFileBytes(full, buf.data(), usize);
		regular_files.push_back(rel);
		if (rel.size() >= 4 && rel.compare(rel.size() - 4, 4, ".exe") == 0) {
			exe_files.push_back(rel);
		}
	}

	std::string chosen;
	if (!member_hint.empty()) {
		chosen = SanitizeMember(member_hint);
		if (!LocalFs().FileExists(dest + "/" + chosen)) {
			throw IOException("github: #path=%s not found in archive", member_hint.c_str());
		}
	} else if (exe_files.size() == 1) {
		chosen = exe_files[0];
	} else if (exe_files.empty() && regular_files.size() == 1) {
		chosen = regular_files[0];
	} else {
		throw IOException("github: ambiguous entrypoint in .zip; pin one with #path=<member>");
	}
	std::string ep = dest + "/" + chosen;
	MakeExecutable(ep);
	return ep;
}

// Extract the downloaded asset into `dest` and return the absolute entrypoint
// path. The asset's extension picks the format and the single-file name.
std::string ExtractFullTree(const std::string &bytes, const std::string &asset, const std::string &dest,
                            const std::string &member_hint,
                            uint64_t max_extracted_bytes = kDefaultMaxDecompressedBytes,
                            uint64_t max_entries = 100000, bool allow_symlinks = true) {
	if (EndsWith(asset, ".tar.gz") || EndsWith(asset, ".tgz")) {
		std::string tar = Decompress(HttpEncoding::GZIP, bytes.data(), bytes.size(), max_extracted_bytes);
		return WalkTar(tar, dest, member_hint, max_entries, allow_symlinks);
	}
	if (EndsWith(asset, ".tar.zst")) {
		std::string tar = Decompress(HttpEncoding::ZSTD, bytes.data(), bytes.size(), max_extracted_bytes);
		return WalkTar(tar, dest, member_hint, max_entries, allow_symlinks);
	}
	if (EndsWith(asset, ".tar")) {
		if (bytes.size() > max_extracted_bytes) {
			throw IOException("vgi: worker archive expands beyond %llu bytes",
			                  static_cast<unsigned long long>(max_extracted_bytes));
		}
		return WalkTar(bytes, dest, member_hint, max_entries, allow_symlinks);
	}
	if (EndsWith(asset, ".gz")) {
		std::string bin = Decompress(HttpEncoding::GZIP, bytes.data(), bytes.size(), max_extracted_bytes);
		std::string name = asset.substr(0, asset.size() - 3);
		WriteSingleFile(dest, name, bin);
		return dest + "/" + name;
	}
	if (EndsWith(asset, ".zst")) {
		std::string bin = Decompress(HttpEncoding::ZSTD, bytes.data(), bytes.size(), max_extracted_bytes);
		std::string name = asset.substr(0, asset.size() - 4);
		WriteSingleFile(dest, name, bin);
		return dest + "/" + name;
	}
	if (EndsWith(asset, ".zip")) {
		return WalkZip(bytes, dest, member_hint, max_extracted_bytes, max_entries);
	}
	if (bytes.size() > max_extracted_bytes) {
		throw IOException("vgi: worker package exceeds %llu extracted bytes",
		                  static_cast<unsigned long long>(max_extracted_bytes));
	}
	WriteSingleFile(dest, asset, bytes);
	return dest + "/" + asset;
}

void CodesignAdHoc(const std::string &entrypoint) {
#ifdef __APPLE__
	// Ad-hoc sign the whole bundle so nested unsigned dylibs aren't SIGKILLed on
	// arm64. Best-effort: a failure surfaces later as a spawn error.
	int rc = RunArgvSilent({"/usr/bin/codesign", "-s", "-", "--force", "--deep", entrypoint});
	if (rc != 0) {
		fprintf(stderr, "[VGI] github: codesign of %s returned %d (worker may fail to start on arm64)\n",
		        entrypoint.c_str(), rc);
	}
#else
	(void)entrypoint;
#endif
}

// Cross-process lock via FileSystem's write lock. DuckDB's lock throws on
// contention, so poll (100ms, ~60s) so a second process waits for the first
// download instead of racing it.
struct FsLockGuard {
	unique_ptr<FileHandle> handle;
	explicit FsLockGuard(const std::string &path) {
		auto &fs = LocalFs();
		FileOpenFlags flags = FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE;
		flags |= FileOpenFlags(FileLockType::WRITE_LOCK);
		for (int attempt = 0;; attempt++) {
			try {
				handle = fs.OpenFile(path, flags);
				return;
			} catch (const std::exception &e) {
				if (attempt >= 600) { // ~60s at 100ms
					// Keep the message; carry the last OpenFile error (a
					// permission problem looks like contention otherwise).
					throw IOException(ErrorInfo(error_subtype::kLocalResource)
					                      .Set(error_key::kTransport, "github")
					                      .Set(error_key::kActual, RawMessageOf(e)),
					                  "github: timed out acquiring lock %s", path.c_str());
				}
				std::this_thread::sleep_for(std::chrono::milliseconds(100));
			}
		}
	}
	FsLockGuard(const FsLockGuard &) = delete;
	FsLockGuard &operator=(const FsLockGuard &) = delete;
};

std::string MetaEscape(const std::string &s) {
	std::string out;
	for (char c : s) {
		if (c == '\n' || c == '\r') {
			continue;
		}
		out += c;
	}
	return out;
}

void WriteMeta(const std::string &meta_path, const GithubCoords &c, const std::string &digest,
               const std::string &entrypoint, const std::string &manifest_sha256, const std::string &installed_at) {
	std::string body;
	body += "owner=" + MetaEscape(c.owner) + "\n";
	body += "repo=" + MetaEscape(c.repo) + "\n";
	body += "tag=" + MetaEscape(c.tag) + "\n";
	body += "asset=" + MetaEscape(c.asset) + "\n";
	body += "digest=" + MetaEscape(digest) + "\n";
	body += "entrypoint=" + MetaEscape(entrypoint) + "\n";
	body += "manifest=" + manifest_sha256 + "\n";
	body += "installed_at=" + installed_at + "\n";
	std::string tmp = meta_path + ".tmp";
	try {
		WriteFileBytes(tmp, body.data(), body.size());
		LocalFs().MoveFile(tmp, meta_path);
	} catch (...) {
		// meta is advisory — ignore failures
	}
}

std::map<std::string, std::string> ReadMeta(const std::string &meta_path) {
	std::map<std::string, std::string> kv;
	std::string buf = ReadFileBytes(meta_path);
	size_t pos = 0;
	while (pos < buf.size()) {
		size_t nl = buf.find('\n', pos);
		std::string line = buf.substr(pos, nl == std::string::npos ? std::string::npos : nl - pos);
		pos = (nl == std::string::npos) ? buf.size() : nl + 1;
		auto eq = line.find('=');
		if (eq != std::string::npos) {
			kv[line.substr(0, eq)] = line.substr(eq + 1);
		}
	}
	return kv;
}

std::mutex g_resolved_mu;
std::unordered_map<std::string, std::string> g_resolved; // location -> entrypoint

// ---- @latest resolution I/O ----

ErrorInfo GithubLatestInfo(const char *subtype, const std::string &owner, const std::string &repo) {
	ErrorInfo info(subtype);
	info.Set(error_key::kTransport, "github")
	    .Set(error_key::kGithubRepo, owner + "/" + repo)
	    .Set(error_key::kGithubTag, kGithubLatestTag);
	return info;
}

std::string LatestRecordPath(const std::string &cache, const std::string &owner, const std::string &repo) {
	return cache + "/" + Sha256Hex(GithubLatestCacheKey(owner, repo)).substr(0, 32) + ".latest";
}

bool IsLatestRecordName(const std::string &name) {
	return name.size() == 39 && name.compare(32, 7, ".latest") == 0 &&
	       name.find_first_not_of("0123456789abcdef") == 32;
}

bool ReadLatestRecord(const std::string &path, GithubLatestRecord &out) {
	try {
		return ParseGithubLatestRecord(ReadFileBytes(path), out);
	} catch (...) {
		return false;
	}
}

// Advisory: a failed write only costs a network lookup next time. Written to a
// unique temp name and moved into place so concurrent processes never see (or
// produce) a torn record.
void WriteLatestRecord(const std::string &path, const GithubLatestRecord &record) {
	static std::mutex rng_mu;
	static std::mt19937_64 rng {std::random_device {}()};
	uint64_t nonce;
	{
		std::lock_guard<std::mutex> lk(rng_mu);
		nonce = rng();
	}
	std::string tmp = path + ".tmp-" + std::to_string(nonce);
	try {
		auto body = SerializeGithubLatestRecord(record);
		{
			auto h = LocalFs().OpenFile(tmp, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
			h->Write(const_cast<char *>(body.data()), static_cast<idx_t>(body.size()));
			h->Sync();
		}
		LocalFs().MoveFile(tmp, path);
	} catch (...) {
		try {
			RmRf(tmp);
		} catch (...) {
		}
	}
}

// HEAD https://github.com/{o}/{r}/releases/latest without following the
// redirect: GitHub answers 302 → /{o}/{r}/releases/tag/{tag}. Unauthenticated
// and outside the REST API rate limit. Returns the tag or throws.
std::string LatestTagViaRedirect(ClientContext &context, const std::string &owner, const std::string &repo) {
	const std::string url = "https://github.com/" + owner + "/" + repo + "/releases/latest";
	auto &http_util = HTTPUtil::Get(*context.db);
	auto params = InitHttpParamsWithSecrets(context, url);
	params->timeout =
	    static_cast<uint64_t>(GetIntSetting(context, "vgi_http_timeout_seconds", defaults::HTTP_TIMEOUT_SECONDS));
	params->follow_location = false;
	HTTPHeaders headers;
	HeadRequestInfo head(url, headers, *params);
	head.try_request = true; // a 302 is the answer, not a failure
	auto response = http_util.Request(head);
	if (!response) {
		throw IOException("no response from %s", url);
	}
	const int status = static_cast<int>(response->status);
	std::string target;
	if (status >= 300 && status < 400) {
		target = response->GetHeaderValue("Location");
	} else if (status >= 200 && status < 300) {
		target = response->url; // a client that followed the redirect anyway
	} else {
		auto err = response->GetError();
		throw IOException("HTTP %d from %s%s", status, url, err.empty() ? std::string() : " (" + err + ")");
	}
	auto tag = ParseLatestReleaseRedirect(target);
	if (tag.empty()) {
		throw IOException("%s/%s has no published (non-draft, non-prerelease) release: %s redirected to '%s'", owner,
		                  repo, url, target);
	}
	return tag;
}

std::string LatestTagViaApi(ClientContext &context, const std::string &owner, const std::string &repo) {
	auto json = GithubApiGet(context, "https://api.github.com/repos/" + owner + "/" + repo + "/releases/latest");
	try {
		return ParseLatestReleaseJson(json);
	} catch (const std::invalid_argument &e) {
		throw IOException(GithubLatestInfo(error_subtype::kProtocolViolation, owner, repo), "%s", e.what());
	}
}

GithubLatestRecord FetchLatestRecord(ClientContext &context, const GithubCoords &c) {
	GithubLatestRecord r;
	r.owner = c.owner;
	r.repo = c.repo;
	std::string redirect_error;
	try {
		r.tag = LatestTagViaRedirect(context, c.owner, c.repo);
		r.source = "redirect";
	} catch (const std::exception &e) {
		redirect_error = RawMessageOf(e);
		try {
			r.tag = LatestTagViaApi(context, c.owner, c.repo);
			r.source = "api";
		} catch (const std::exception &e2) {
			throw IOException(GithubLatestInfo(error_subtype::kWorkerNotFound, c.owner, c.repo),
			                  "github-auto: could not resolve the latest release of %s/%s: redirect lookup failed "
			                  "(%s); API lookup failed (%s)",
			                  c.owner, c.repo, redirect_error, RawMessageOf(e2));
		}
	}
	try {
		ValidateResolvedTag(r.tag);
	} catch (const std::invalid_argument &e) {
		throw IOException(GithubLatestInfo(error_subtype::kProtocolViolation, c.owner, c.repo), "%s", e.what());
	}
	r.resolved_at = static_cast<int64_t>(::time(nullptr));
	return r;
}

const char *LatestOriginName(GithubLatestOrigin origin) {
	switch (origin) {
	case GithubLatestOrigin::FRESH_CACHE:
		return "cache";
	case GithubLatestOrigin::STALE_CACHE:
		return "stale_cache";
	default:
		return "network";
	}
}

} // namespace

GithubLatestResolution ResolveGithubLatest(const std::string &location, ClientContext &context) {
	GithubCoords c;
	try {
		c = ParseGithubAutoLocation(location, DuckDB::Platform());
	} catch (const std::invalid_argument &e) {
		throw InvalidInputException("%s", e.what());
	}
	if (!c.is_latest) {
		throw InvalidInputException("vgi: '%s' does not name a latest release", location);
	}
	if (!GetBoolSetting(context, "vgi_github_allow_latest", defaults::GITHUB_ALLOW_LATEST)) {
		throw Exception(GithubLatestInfo(error_subtype::kTransportNotAllowed, c.owner, c.repo),
		                ExceptionType::PERMISSION,
		                StringUtil::Format("vgi: github-auto:// latest-release LOCATIONs are disabled "
		                                   "(vgi_github_allow_latest = false); pin a release tag instead: "
		                                   "github-auto://%s/%s@<tag>",
		                                   c.owner, c.repo));
	}
	int64_t ttl = GetIntSetting(context, "vgi_github_latest_ttl_seconds", defaults::GITHUB_LATEST_TTL_SECONDS);
	std::string cache = CacheDir(context);
	MkdirP(cache);
	std::string record_path = LatestRecordPath(cache, c.owner, c.repo);

	GithubLatestRecord cached;
	bool have_cached = ReadLatestRecord(record_path, cached) &&
	                   GithubLatestCacheKey(cached.owner, cached.repo) == GithubLatestCacheKey(c.owner, c.repo);
	auto fetch = [&]() {
		try {
			return FetchLatestRecord(context, c);
		} catch (const std::exception &e) {
			// With a cached record to fall back on, keep just the message for the
			// stale-cache warning; otherwise the error propagates as-is.
			if (!have_cached) {
				throw;
			}
			throw std::runtime_error(RawMessageOf(e));
		}
	};
	auto decision =
	    DecideGithubLatest(have_cached ? &cached : nullptr, static_cast<int64_t>(::time(nullptr)), ttl, fetch);
	if (decision.origin == GithubLatestOrigin::NETWORK) {
		WriteLatestRecord(record_path, decision.record);
	} else if (decision.origin == GithubLatestOrigin::STALE_CACHE) {
		auto age = static_cast<int64_t>(::time(nullptr)) - decision.record.resolved_at;
		auto msg = StringUtil::Format("vgi: github-auto://%s/%s: could not reach GitHub to resolve the latest release "
		                              "(%s); using the previously resolved tag %s from %lld seconds ago",
		                              c.owner, c.repo, decision.fetch_error, decision.record.tag,
		                              static_cast<long long>(age));
		DUCKDB_LOG_WARNING(context, msg);
	}

	GithubLatestResolution out;
	out.record = decision.record;
	out.origin = decision.origin;
	out.pinned_location = BuildPinnedGithubAutoLocation(c, decision.record.tag);
	VGI_LOG(context, "github.latest_resolved",
	        {{"location", location},
	         {"repo", c.owner + "/" + c.repo},
	         {"tag", decision.record.tag},
	         {"source", decision.record.source},
	         {"origin", LatestOriginName(decision.origin)},
	         {"pinned_location", out.pinned_location}});
	return out;
}

std::string PinGithubLatestLocation(const std::string &location, ClientContext &context) {
	if (!IsGithubAutoLocation(location)) {
		return location;
	}
	bool latest;
	try {
		latest = ParseGithubAutoLocation(location, DuckDB::Platform()).is_latest;
	} catch (const std::invalid_argument &e) {
		throw InvalidInputException("%s", e.what());
	}
	return latest ? ResolveGithubLatest(location, context).pinned_location : location;
}

std::vector<GithubLatestCacheEntry> ListGithubLatestCache(ClientContext &context) {
	std::vector<GithubLatestCacheEntry> out;
	try {
		auto &fs = LocalFs();
		std::string cache = CacheDir(context);
		if (!fs.DirectoryExists(cache)) {
			return out;
		}
		int64_t ttl = GetIntSetting(context, "vgi_github_latest_ttl_seconds", defaults::GITHUB_LATEST_TTL_SECONDS);
		int64_t now = static_cast<int64_t>(::time(nullptr));
		std::vector<std::string> names;
		fs.ListFiles(cache, [&](const std::string &name, bool is_dir) {
			if (!is_dir && IsLatestRecordName(name)) {
				names.push_back(name);
			}
		});
		std::sort(names.begin(), names.end());
		for (auto &n : names) {
			GithubLatestCacheEntry e;
			if (!ReadLatestRecord(cache + "/" + n, e.record)) {
				continue;
			}
			e.age_seconds = now - e.record.resolved_at;
			e.fresh = ttl > 0 && e.age_seconds >= 0 && e.age_seconds < ttl;
			out.push_back(std::move(e));
		}
	} catch (...) {
	}
	return out;
}


std::string NormalizeWorkerPackageFormat(const std::string &package_format) {
	auto format = StringUtil::Lower(package_format);
	if (format == "raw" || format == "binary") {
		format = "executable";
	} else if (format == "tgz") {
		format = "tar.gz";
	} else if (format == "gz") {
		format = "gzip";
	} else if (format == "zst") {
		format = "zstd";
	}
	if (format != "executable" && format != "zip" && format != "tar" && format != "tar.gz" &&
	    format != "tar.zst" && format != "gzip" && format != "zstd") {
		throw InvalidInputException("vgi: unsupported worker package format '%s'", package_format);
	}
	return format;
}

std::string ExtractWorkerPackage(const std::string &contents, const std::string &package_format,
                                 const std::string &entrypoint, const std::string &dest,
                                 uint64_t max_extracted_bytes, uint64_t max_entries) {
	auto format = NormalizeWorkerPackageFormat(package_format);
	std::string asset;
	std::string member_hint = entrypoint;
	if (format == "executable") {
		if (entrypoint.empty()) {
			throw InvalidInputException("vgi: executable worker package requires a non-empty entrypoint");
		}
		asset = entrypoint;
		member_hint.clear();
	} else if (format == "gzip") {
		if (entrypoint.empty()) {
			throw InvalidInputException("vgi: gzip worker package requires a non-empty entrypoint");
		}
		asset = entrypoint + ".gz";
		member_hint.clear();
	} else if (format == "zstd") {
		if (entrypoint.empty()) {
			throw InvalidInputException("vgi: zstd worker package requires a non-empty entrypoint");
		}
		asset = entrypoint + ".zst";
		member_hint.clear();
	} else if (format == "zip") {
		asset = "package.zip";
	} else if (format == "tar") {
		asset = "package.tar";
	} else if (format == "tar.gz") {
		asset = "package.tar.gz";
	} else {
		asset = "package.tar.zst";
	}
	if (format != "executable" && format != "gzip" && format != "zstd" && entrypoint.empty()) {
		throw InvalidInputException("vgi: archive worker package requires an explicit entrypoint");
	}
	auto result = ExtractFullTree(contents, asset, dest, member_hint, max_extracted_bytes, max_entries,
	                              false);
	CodesignAdHoc(result);
	return result;
}

std::string GithubCacheKey(const GithubCoords &c) {
	std::string key = c.owner + "/" + c.repo + "@" + c.tag + "/" + c.asset;
	if (!c.member_hint.empty()) {
		key += "#path=" + c.member_hint; // one archive, another executable
	}
	return key;
}

// Inside the install directory, so it is shared by every location that resolves to it
// and goes when it goes.
static const char *const kManifestName = ".vgi-manifest";

std::string BuildInstallManifest(const std::string &dir) {
	namespace stdfs = std::filesystem;
	std::vector<std::string> lines;
	const auto root = stdfs::u8path(dir);
	for (auto &entry : stdfs::recursive_directory_iterator(root)) { // does not follow symlinks
		const auto rel = entry.path().lexically_relative(root).generic_u8string();
		if (rel == kManifestName) {
			continue;
		}
		if (entry.is_symlink()) {
			lines.push_back(rel + "\tlink\t" + stdfs::read_symlink(entry.path()).generic_u8string());
		} else if (entry.is_regular_file()) {
			lines.push_back(rel + "\tsha256\t" + Sha256Hex(ReadFileBytes(dir + "/" + rel)));
		}
	}
	std::sort(lines.begin(), lines.end());
	std::string manifest;
	for (auto &line : lines) {
		manifest += line + "\n";
	}
	return manifest;
}

bool InstallMatchesManifest(const std::string &dir, const std::string &manifest) {
	std::unordered_set<std::string> present;
	try {
		for (auto &line : StringUtil::Split(BuildInstallManifest(dir), '\n')) {
			present.insert(line);
		}
	} catch (const std::exception &) {
		return false; // unreadable
	}
	for (auto &line : StringUtil::Split(manifest, '\n')) {
		if (!line.empty() && present.find(line) == present.end()) {
			return false;
		}
	}
	return true;
}

// Whether the install `meta` describes may run. One made before manifests existed is
// recorded as it stands, so upgrading does not need the network.
static bool CachedInstallIntact(const std::string &meta_path, const GithubCoords &c, const std::string &dir,
                                std::map<std::string, std::string> &meta) {
	const auto manifest_path = dir + "/" + kManifestName;
	auto manifest = ReadFileBytes(manifest_path);
	if (meta["manifest"].empty()) {
		if (manifest.empty()) {
			try {
				manifest = BuildInstallManifest(dir);
				WriteFileBytes(manifest_path, manifest.data(), manifest.size());
			} catch (const std::exception &) {
				return true; // a read-only cache: nothing to check against
			}
			WriteMeta(meta_path, c, meta["digest"], meta["entrypoint"], Sha256Hex(manifest), meta["installed_at"]);
			return true;
		}
	} else if (Sha256Hex(manifest) != meta["manifest"]) {
		return false;
	}
	return InstallMatchesManifest(dir, manifest);
}

std::string ResolveGithubWorker(const std::string &location, ClientContext &context) {
	auto &fs = LocalFs();

	// A latest location resolves (TTL-cached) to its pinned form, which then
	// takes exactly the pinned path below. ATTACH pins before it gets here, so
	// this serves vgi_catalogs() / vgi_protocols() and other direct callers.
	if (IsGithubAutoLocation(location) && IsGithubLatestLocation(location)) {
		return ResolveGithubWorker(ResolveGithubLatest(location, context).pinned_location, context);
	}

	{
		std::lock_guard<std::mutex> lk(g_resolved_mu);
		auto it = g_resolved.find(location);
		if (it != g_resolved.end()) {
			if (fs.FileExists(it->second)) {
				return it->second;
			}
			g_resolved.erase(it);
		}
	}

	GithubCoords c = IsGithubAutoLocation(location)
	                     ? ParseGithubAutoLocation(location, DuckDB::Platform())
	                     : ParseGithubLocation(location);

	std::string cache = CacheDir(context);
	MkdirP(cache);

	std::string coord_key = GithubCacheKey(c);
	std::string coord_hash = Sha256Hex(coord_key).substr(0, 32);
	std::string lock_path = cache + "/" + coord_hash + ".lock";
	std::string meta_path = cache + "/" + coord_hash + ".meta";

	FsLockGuard guard(lock_path);

	// Cache hit: meta records an entrypoint that still exists. A caller-supplied
	// pin must match the cached digest — otherwise fall through to re-download,
	// which re-verifies and throws a clear mismatch (the pin is never ignored).
	{
		auto meta = ReadMeta(meta_path);
		auto ep_it = meta.find("entrypoint");
		bool pin_ok = c.expected_sha256.empty() || meta["digest"] == c.expected_sha256;
		if (pin_ok && ep_it != meta.end() && !ep_it->second.empty() && fs.FileExists(ep_it->second)) {
			const auto entrypoint = ep_it->second;
			if (CachedInstallIntact(meta_path, c, cache + "/" + meta["digest"], meta)) {
				std::lock_guard<std::mutex> lk(g_resolved_mu);
				g_resolved[location] = entrypoint;
				return entrypoint;
			}
			VGI_LOG(context, "github.cache_damaged", {{"location", location}, {"entrypoint", entrypoint}});
		}
	}

	std::string api =
	    "https://api.github.com/repos/" + c.owner + "/" + c.repo + "/releases/tags/" + c.tag;
	std::string json = GithubApiGet(context, api);
	std::vector<std::string> names;
	std::string dl = FindAssetUrl(json, c.asset, names);
	if (dl.empty()) {
		std::string list;
		for (auto &n : names) {
			list += "\n  " + n;
		}
		throw IOException(GithubInfo(error_subtype::kWorkerNotFound, c),
		                  "github: asset '%s' not found in %s/%s@%s. Available assets:%s", c.asset.c_str(),
		                  c.owner.c_str(), c.repo.c_str(), c.tag.c_str(), list.c_str());
	}

	// Expected digest: explicit pin, or (auto) the .sha256 sidecar.
	std::string expected = c.expected_sha256;
	if (expected.empty() && c.is_auto) {
		std::vector<std::string> candidates = {ArchiveStem(c.asset) + ".sha256", c.asset + ".sha256"};
		std::string sidecar_url;
		std::vector<std::string> tmp_names;
		for (auto &cand : candidates) {
			sidecar_url = FindAssetUrl(json, cand, tmp_names);
			if (!sidecar_url.empty()) {
				break;
			}
		}
		if (sidecar_url.empty()) {
			throw IOException(GithubInfo(error_subtype::kProtocolViolation, c),
			                  "github-auto: no .sha256 sidecar (tried '%s' and '%s') to verify integrity; "
			                  "add #sha256= or publish the sidecar",
			                  candidates[0].c_str(), candidates[1].c_str());
		}
		std::string sha_body = HttpGetBytes(context, sidecar_url, nullptr, HttpSecrets::LOOKUP);
		std::string token;
		for (char ch : sha_body) {
			if (std::isxdigit(static_cast<unsigned char>(ch))) {
				token += static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
			} else if (!token.empty()) {
				break;
			}
		}
		if (token.size() != 64) {
			throw IOException(GithubInfo(error_subtype::kProtocolViolation, c).Url(sidecar_url),
			                  "github-auto: malformed .sha256 sidecar (no 64-hex digest)");
		}
		expected = token;
	}

	// Verify BEFORE extracting so the archive parser only sees trusted bytes
	// (unverified when a github:// location carries no #sha256= pin).
	std::string bytes = HttpGetBytes(context, dl, nullptr, HttpSecrets::LOOKUP);
	if (bytes.empty()) {
		throw IOException(GithubInfo(error_subtype::kProtocolViolation, c),
		                  "github: empty download for asset '%s'", c.asset.c_str());
	}
	std::string digest = Sha256Hex(bytes);
	if (!expected.empty() && digest != expected) {
		throw IOException(GithubInfo(error_subtype::kChecksumMismatch, c).ExpectedActual(expected, digest),
		                  "github: SHA256 mismatch for '%s': expected %s, got %s", c.asset.c_str(),
		                  expected.c_str(), digest.c_str());
	}

	std::string final_dir = cache + "/" + digest;

	// Extract into a per-coordinate temp dir (safe: we hold the coord lock), then
	// atomically move into <digest>/.
	std::string tmpdir = cache + "/.tmp-" + coord_hash;
	RmRf(tmpdir); // clear any stale temp from a crashed run
	MkdirP(tmpdir);

	std::string entrypoint;
	std::string manifest;
	try {
		std::string ep_in_tmp = ExtractFullTree(bytes, c.asset, tmpdir, c.member_hint);
		CodesignAdHoc(ep_in_tmp);
		std::string rel = ep_in_tmp.substr(tmpdir.size()); // "/<member>"
		manifest = BuildInstallManifest(tmpdir);
		WriteFileBytes(tmpdir + "/" + kManifestName, manifest.data(), manifest.size());
		if (fs.DirectoryExists(final_dir) && !InstallMatchesManifest(final_dir, manifest)) {
			RmRf(final_dir); // a damaged install of this same archive
		}
		try {
			fs.MoveFile(tmpdir, final_dir);
		} catch (...) {
			// Another process installed the same digest first → use theirs.
			RmRf(tmpdir);
			if (!fs.DirectoryExists(final_dir)) {
				throw;
			}
		}
		entrypoint = final_dir + rel;
	} catch (...) {
		RmRf(tmpdir);
		throw;
	}

	WriteMeta(meta_path, c, digest, entrypoint, Sha256Hex(manifest),
	          std::to_string(static_cast<int64_t>(::time(nullptr))));
	{
		std::lock_guard<std::mutex> lk(g_resolved_mu);
		g_resolved[location] = entrypoint;
	}
	return entrypoint;
}

std::vector<GithubCacheEntry> ListGithubCache(ClientContext &context) {
	std::vector<GithubCacheEntry> out;
	auto &fs = LocalFs();
	std::string cache = CacheDir(context);
	if (!fs.DirectoryExists(cache)) {
		return out;
	}
	int64_t now = static_cast<int64_t>(::time(nullptr));
	std::vector<std::string> meta_files;
	fs.ListFiles(cache, [&](const std::string &name, bool /*is_dir*/) {
		if (name.size() >= 5 && name.compare(name.size() - 5, 5, ".meta") == 0) {
			meta_files.push_back(name);
		}
	});
	for (auto &n : meta_files) {
		auto meta = ReadMeta(cache + "/" + n);
		auto ep_it = meta.find("entrypoint");
		if (ep_it == meta.end() || !fs.FileExists(ep_it->second)) {
			continue; // stale meta; entrypoint gone
		}
		GithubCacheEntry ce;
		ce.owner = meta["owner"];
		ce.repo = meta["repo"];
		ce.tag = meta["tag"];
		ce.asset = meta["asset"];
		ce.digest = meta["digest"];
		ce.entrypoint = ep_it->second;
		ce.dir = cache + "/" + ce.digest;
		int64_t installed = 0;
		try {
			installed = std::stoll(meta["installed_at"]);
		} catch (...) {
		}
		ce.age_seconds = installed > 0 ? (now - installed) : 0;
		out.push_back(std::move(ce));
	}
	return out;
}

int64_t FlushGithubCache(ClientContext &context) {
	auto &fs = LocalFs();
	std::string cache = CacheDir(context);
	int64_t count = 0;
	if (fs.DirectoryExists(cache)) {
		std::vector<std::string> owned_entries;
		fs.ListFiles(cache, [&](const std::string &name, bool is_dir) {
			// A digest dir is 64 lowercase hex chars.
			bool digest_dir = is_dir && name.size() == 64 &&
			                  name.find_first_not_of("0123456789abcdef") == std::string::npos;
			bool coordinate_file = !is_dir &&
			                       ((name.size() == 37 && name.compare(32, 5, ".meta") == 0) ||
			                        (name.size() == 37 && name.compare(32, 5, ".lock") == 0));
			bool staging_dir = is_dir && StringUtil::StartsWith(name, ".tmp-");
			// Cached @latest resolutions and their (crash-orphaned) temp files.
			bool latest_file = !is_dir && name.size() >= 39 && IsLatestRecordName(name.substr(0, 39)) &&
			                   (name.size() == 39 || name.compare(39, 5, ".tmp-") == 0);
			if (digest_dir) {
				count++;
			}
			if (digest_dir || coordinate_file || staging_dir || latest_file) {
				owned_entries.push_back(cache + "/" + name);
			}
		});
		for (auto &entry : owned_entries) {
			RmRf(entry);
		}
	}
	{
		std::lock_guard<std::mutex> lk(g_resolved_mu);
		g_resolved.clear();
	}
	return count;
}

#else // !VGI_SUBPROCESS_TRANSPORT (e.g. Emscripten — no child-process transport)

std::string NormalizeWorkerPackageFormat(const std::string &package_format) {
	auto format = StringUtil::Lower(package_format);
	if (format == "raw" || format == "binary") {
		return "executable";
	}
	if (format == "tgz") return "tar.gz";
	if (format == "gz") return "gzip";
	if (format == "zst") return "zstd";
	if (format == "executable" || format == "zip" || format == "tar" || format == "tar.gz" ||
	    format == "tar.zst" || format == "gzip" || format == "zstd") {
		return format;
	}
	throw InvalidInputException("vgi: unsupported worker package format '%s'", package_format);
}

std::string ExtractWorkerPackage(const std::string &, const std::string &, const std::string &,
                                 const std::string &, uint64_t, uint64_t) {
	throw InvalidInputException("vgi: database worker packages require a child-process transport");
}

std::string ResolveGithubWorker(const std::string &location, ClientContext &) {
	// Parse first so malformed-LOCATION errors are identical on every platform;
	// only a well-formed location reaches the unsupported-transport error.
	if (IsGithubAutoLocation(location)) {
		(void)ParseGithubAutoLocation(location, DuckDB::Platform());
	} else {
		(void)ParseGithubLocation(location);
	}
	throw InvalidInputException(
	    "vgi: github:// / github-auto:// LOCATIONs require a child-process transport not available in "
	    "this build (location=%s)",
	    location);
}
std::vector<GithubCacheEntry> ListGithubCache(ClientContext &) {
	return {};
}
GithubLatestResolution ResolveGithubLatest(const std::string &location, ClientContext &) {
	(void)ParseGithubAutoLocation(location, DuckDB::Platform());
	throw InvalidInputException("vgi: github-auto:// LOCATIONs require a child-process transport not available in "
	                            "this build (location=%s)",
	                            location);
}
std::string PinGithubLatestLocation(const std::string &location, ClientContext &) {
	return location; // ResolveGithubWorker reports the unsupported transport
}
std::vector<GithubLatestCacheEntry> ListGithubLatestCache(ClientContext &) {
	return {};
}
int64_t FlushGithubCache(ClientContext &) {
	return 0;
}

#endif // VGI_SUBPROCESS_TRANSPORT

} // namespace vgi
} // namespace duckdb
