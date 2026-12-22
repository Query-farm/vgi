# This file is included by DuckDB's build system. It specifies which extension to load

# Extension from this repo
duckdb_extension_load(vgi
    SOURCE_DIR ${CMAKE_CURRENT_LIST_DIR}
    LOAD_TESTS
)
# DuckDB 2.0's duckdb_extension_load() only builds an extension; link it into
# the shell and unittest as 1.5 did, so scripts can SET vgi_* settings before
# the first ATTACH. Distribution builds pass STATICALLY_LINK_EXTENSIONS, which
# overrides this list.
duckdb_extension_statically_link(vgi)

# The v2.0 branch builds against either Haybarn's DuckDB 2.0 engine (the `duckdb`
# submodule) or upstream DuckDB v2.0.1 (DUCKDB_SRCDIR pointing at an upstream
# checkout; see docs/upstream-duckdb-build.md). Only Haybarn ships
# duckdb/haybarn.h, so its presence selects the flavor. Pin the matching HTTP
# stack so the extension and httpfs share the same engine APIs.
if(EXISTS "${CMAKE_SOURCE_DIR}/src/include/duckdb/haybarn.h")
    set(VGI_ENGINE_FLAVOR haybarn)
    # haybarn-httpfs haybarn-2.0 (built against engine haybarn-v2.0.1-rc3): the
    # rc3 engine's own pin (e0d2876, .github/config/haybarn/extensions/httpfs.cmake)
    # plus the fix that joins the curl multi dispatcher thread at exit. Detached,
    # its OpenSSL thread-exit destructor raced OPENSSL_cleanup: "double free or
    # corruption" / SIGSEGV after all tests passed, in this statically linked
    # unittest (published builds load httpfs from Haybarn core instead).
    set(HTTPFS_GIT_URL https://github.com/Query-farm-haybarn/haybarn-httpfs)
    set(HTTPFS_GIT_TAG fd8b426b87b6a7c74a3106fb9f8066798f342be5)
else()
    set(VGI_ENGINE_FLAVOR duckdb)
    # The httpfs revision upstream v2.0.1 pins in
    # .github/config/extensions/httpfs.cmake.
    set(HTTPFS_GIT_URL https://github.com/duckdb/duckdb-httpfs)
    set(HTTPFS_GIT_TAG f71cfdb4bff85b9e15b1f3b842d9aa395aff0167)
endif()
message(STATUS "VGI: building against the ${VGI_ENGINE_FLAVOR} engine (httpfs ${HTTPFS_GIT_TAG})")
# vgi_engine_compat.hpp checks its own duckdb/haybarn.h detection against this.
if(VGI_ENGINE_FLAVOR STREQUAL "haybarn")
    add_compile_definitions(VGI_ENGINE_FLAVOR_HAYBARN=1)
else()
    add_compile_definitions(VGI_ENGINE_FLAVOR_HAYBARN=0)
endif()

# httpfs is curl-based. On the MinGW toolchain
# (x64-mingw-static, rtools GCC) it fails to link against static curl with
# `undefined reference to __imp_curl_*` — curl's headers emit DLL-import symbols
# unless CURL_STATICLIB is defined when httpfs compiles, and that flag can't be
# injected into httpfs's separate CMake subtree from here. MSVC / Linux / WASM
# link fine. So skip httpfs on MinGW; the `require httpfs` tests simply skip there.
if(NOT MINGW)
    duckdb_extension_load(httpfs
        LOAD_TESTS
        GIT_URL ${HTTPFS_GIT_URL}
        GIT_TAG ${HTTPFS_GIT_TAG}
    )
    duckdb_extension_statically_link(httpfs)

    # This test reads one object from Overture Maps' public bucket, which keeps only
    # recent releases: that object is gone (404), and the test opts out of HTTP-error
    # skipping, so it can only fail. Drop it once httpfs no longer names the 2025-03
    # release. A DUCKDB_HTTPFS_DIRECTORY checkout is never fetched, so never touched.
    include(FetchContent)
    FetchContent_GetProperties(httpfs_extension_fc SOURCE_DIR VGI_HTTPFS_FETCHED_DIR)
    if(VGI_HTTPFS_FETCHED_DIR)
        file(REMOVE "${VGI_HTTPFS_FETCHED_DIR}/test/sql/s3/connection_caching_s3.test")
    endif()
endif()

# Any extra extensions that should be built
duckdb_extension_load(json)
#duckdb_extension_load(icu)


#duckdb_extension_load(ducklake
#    GIT_URL https://github.com/Query-farm/ducklake
#    GIT_TAG e2ee16d580403eb2fd23ca277566776f27bdbf68
#    INCLUDE_DIR src/ducklake
#    LOAD_TESTS
#)



#duckdb_extension_load(spatial
#    GIT_URL https://github.com/duckdb/duckdb_spatial
#    GIT_TAG 4295b9b9a1b5a16b0a6c07880356ff3c4a21e676
#    INCLUDE_DIR src/spatial
#    LOAD_TESTS
#)
