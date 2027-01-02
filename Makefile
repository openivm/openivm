PROJ_DIR := $(dir $(abspath $(lastword $(MAKEFILE_LIST))))

# Configuration of extension
EXT_NAME=openivm
EXT_CONFIG=${PROJ_DIR}extension_config.cmake
OVERRIDE_GIT_DESCRIBE?=v2.0.1

# Include the Makefile from extension-ci-tools
include extension-ci-tools/makefiles/duckdb_extension.Makefile

# The deep-expression regression exceeds the default macOS process stack.
ifeq ($(shell uname -s),Darwin)
test_release: TEST_RUNNER := sh -c 'ulimit -s 32768 && exec "$$@"' sh $(TEST_RUNNER)
endif

.PHONY: test_regular_nterm_compiled

test_release_internal: test_regular_nterm_compiled

test_regular_nterm_compiled:
	python3 test/integration/test_regular_nterm_compiled.py ./build/release/duckdb

.PHONY: test_documented_demo

ifneq ($(SKIP_TESTS),1)
test_release: test_documented_demo
endif

test_documented_demo:
	@dir=$$(mktemp -d) && trap 'rm -rf "$$dir"' EXIT && \
		mkdir "$$dir/openivm_generated_sql" && cd "$$dir" && \
		"$(PROJ_DIR)build/release/duckdb" -batch -bail < "$(PROJ_DIR)docs/build/demo.sql"

.PHONY: test_window_cascade_compiled

# Skipped when the build has no DuckLake extension (it is built only with vcpkg).
test_release_internal: test_window_cascade_compiled

test_window_cascade_compiled:
	python3 test/integration/test_window_cascade_compiled.py ./build/release/duckdb

.PHONY: test_spark_compiled_programs

test_release_internal: test_spark_compiled_programs

test_spark_compiled_programs:
	python3 test/integration/test_spark_compiled_programs.py ./build/release/duckdb

.PHONY: test_scheduler_catalog

test_release_internal: test_scheduler_catalog

test_scheduler_catalog:
	cmake --build build/release --target scheduler_catalog_test
	python3 test/integration/test_scheduler_catalog.py ./build/release/extension/openivm/scheduler_catalog_test

.PHONY: test_benchmark_metadata

test_release_internal: test_benchmark_metadata

test_benchmark_metadata:
	cmake --build build/release --target benchmark_metadata_test
	dir=$$(mktemp -d) && ./build/release/extension/openivm/benchmark_metadata_test $$dir | grep -qx PASS; status=$$?; rm -rf $$dir; exit $$status

.PHONY: test_remote_metadata

# Skipped unless OPENIVM_POSTGRES_DSN names a disposable local PostgreSQL database
# (see docs/build/testing.md). CI runs it with --require against a service container.
test_release_internal: test_remote_metadata

test_remote_metadata:
	python3 test/integration/test_remote_metadata.py ./build/release/duckdb

.PHONY: test_source_delta_publication

test_release_internal: test_source_delta_publication

test_source_delta_publication:
	cmake --build build/release --target source_delta_publication_test
	python3 test/integration/test_source_delta_publication.py ./build/release/extension/openivm/source_delta_publication_test

.PHONY: test_concurrency

test_release_internal: test_concurrency

test_concurrency:
	cmake --build build/release --target concurrency_test
	python3 test/integration/test_concurrency.py ./build/release/extension/openivm/concurrency_test

.PHONY: test_daemon_lifetime

test_release_internal: test_daemon_lifetime

test_daemon_lifetime:
	cmake --build build/release --target daemon_lifetime_test
	python3 test/integration/test_daemon_lifetime.py ./build/release/extension/openivm/daemon_lifetime_test

.PHONY: test_stored_query

test_release_internal: test_stored_query

test_stored_query:
	cmake --build build/release --target stored_query_test
	./build/release/extension/openivm/stored_query_test | grep -qx PASS
