BUILD_DIR ?= build
BUILD_TYPE ?= RelWithDebInfo
JOBS ?= $(shell sysctl -n hw.ncpu 2>/dev/null || nproc 2>/dev/null || echo 4)
CLANG_FORMAT ?= $(shell command -v clang-format 2>/dev/null || echo /opt/homebrew/opt/llvm/bin/clang-format)
CLANG_TIDY ?= $(shell command -v clang-tidy 2>/dev/null || echo /opt/homebrew/opt/llvm/bin/clang-tidy)
SRC_FILES := $(shell find src tests -type f \( -name '*.h' -o -name '*.cpp' \) | sort)

.PHONY: all configure test test-redis verify-repl format lint test-asan test-ubsan test-tsan clean

configure:
	cmake -S . -B $(BUILD_DIR) -DCMAKE_BUILD_TYPE=$(BUILD_TYPE)

all: configure
	cmake --build $(BUILD_DIR) -j$(JOBS)

test: all
	ctest --test-dir $(BUILD_DIR) --output-on-failure

test-redis: all
	bash tests/redis/run_local_unit_tests.sh $(BUILD_DIR)/kvstore_server

verify-repl: all
	python3 tests/verify_replication_consistency.py --server $(BUILD_DIR)/kvstore_server

format:
	$(CLANG_FORMAT) -i $(SRC_FILES)

lint: configure
	$(CLANG_FORMAT) --dry-run --Werror $(SRC_FILES)
	$(CLANG_TIDY) -p $(BUILD_DIR) $(filter %.cpp,$(SRC_FILES))

test-asan:
	cmake -S . -B build-asan -DCMAKE_BUILD_TYPE=RelWithDebInfo -DKVSTORE_SANITIZER=asan_ubsan
	cmake --build build-asan -j$(JOBS)
	ctest --test-dir build-asan --output-on-failure

test-ubsan:
	cmake -S . -B build-ubsan -DCMAKE_BUILD_TYPE=RelWithDebInfo -DKVSTORE_SANITIZER=ubsan
	cmake --build build-ubsan -j$(JOBS)
	ctest --test-dir build-ubsan --output-on-failure

test-tsan:
	cmake -S . -B build-tsan -DCMAKE_BUILD_TYPE=RelWithDebInfo -DKVSTORE_SANITIZER=tsan
	cmake --build build-tsan -j$(JOBS)
	ctest --test-dir build-tsan --output-on-failure

clean:
	rm -rf build build-asan build-ubsan build-tsan
