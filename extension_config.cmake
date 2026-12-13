# This file is included by DuckDB's build system. It specifies which extension to load

# Extension from this repo
duckdb_extension_load(openivm
    SOURCE_DIR ${CMAKE_CURRENT_LIST_DIR}
    LOAD_TESTS
)

# ICU is linked into the test binary so `require icu` time zone tests
# (refresh_timezone*.test) run in CI instead of being silently skipped.
duckdb_extension_load(icu)
duckdb_extension_statically_link(icu)

# DuckLake tests install from this build's repository, including in CI where
# no previously installed extension is available. Only vcpkg-enabled builds
# have DuckLake's roaring dependency; the PostgreSQL and tidy jobs do not.
if(VCPKG_BUILD AND NOT CLANG_TIDY)
    if(DUCKDB_VERSION_NUMBER VERSION_GREATER_EQUAL "2.0.1")
        # DuckDB 2.0.1 can plan a batch COPY for DuckLake writes. Use the
        # matching DuckLake revision, which handles both COPY operators.
        duckdb_extension_load(ducklake
            GIT_URL https://github.com/duckdb/ducklake.git
            GIT_TAG 1f386d5185002281360be5b51771da273a72f1d5
        )
    else()
        duckdb_extension_load(ducklake
            SOURCE_DIR ${CMAKE_CURRENT_LIST_DIR}/third_party/lpts/third_party/ducklake
        )
    endif()
endif()

# Any extra extensions that should be built
# e.g.: duckdb_extension_load(json)
# DuckDB 2.0 builds extensions without linking them unless explicitly requested.
duckdb_extension_statically_link(openivm)
