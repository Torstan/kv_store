BUILD_DIR ?= build
BUILD_TYPE ?= RelWithDebInfo
JOBS ?= $(shell sysctl -n hw.ncpu 2>/dev/null || nproc 2>/dev/null || echo 4)
CLANG_FORMAT ?= $(shell command -v clang-format 2>/dev/null || echo /opt/homebrew/opt/llvm/bin/clang-format)
CLANG_TIDY ?= $(shell command -v clang-tidy 2>/dev/null || echo /opt/homebrew/opt/llvm/bin/clang-tidy)
FUZZ_CXX ?= $(shell if [ -x /opt/homebrew/opt/llvm/bin/clang++ ]; then echo /opt/homebrew/opt/llvm/bin/clang++; else echo clang++; fi)
FUZZ_TIME ?= 20
REDIS_DIFF_IMAGE ?= redis:7.0-alpine
REDIS_DIFF_STEPS ?= 3000
FORMAT_FILES := $(shell find src tests -type f \( -name '*.h' -o -name '*.cpp' -o -name '*.c' \) | sort)
TIDY_FILES := $(shell find src tests -type f -name '*.cpp' ! -path 'tests/formal/*' | sort)

.PHONY: all configure test test-redis verify-repl format lint test-asan test-ubsan test-tsan spec-proof spec-genmc spec-fuzz spec-diff-redis clean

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
	$(CLANG_FORMAT) -i $(FORMAT_FILES)

lint: configure
	$(CLANG_FORMAT) --dry-run --Werror $(FORMAT_FILES)
	$(CLANG_TIDY) -p $(BUILD_DIR) $(TIDY_FILES)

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

spec-proof:
	lean spec/lean/ReplSpec.lean

spec-genmc:
	docker run --rm --platform linux/amd64 -v "$(CURDIR):/repo" genmc/genmc \
		genmc --rc11 --disable-estimation /repo/tests/formal/genmc_ioworker_wakeup_test.c
	docker run --rm --platform linux/amd64 -v "$(CURDIR):/repo" genmc/genmc \
		genmc --arm8 --disable-estimation /repo/tests/formal/genmc_ioworker_wakeup_test.c

spec-fuzz:
	$(FUZZ_CXX) -std=c++17 -O1 -g -fno-omit-frame-pointer \
		-fsanitize=fuzzer,address,undefined -fno-sanitize-recover=all -Isrc \
		tests/formal/fuzz_protocol_parsers.cpp \
		src/protocol/resp.cpp src/storage/encoding.cpp src/storage/wal_op.cpp \
		src/replication/repl_codec.cpp \
		-o /tmp/kvstore_fuzz
	ASAN_OPTIONS="halt_on_error=1:abort_on_error=0:detect_stack_use_after_return=0" \
		UBSAN_OPTIONS="print_stacktrace=1:halt_on_error=1" \
		/tmp/kvstore_fuzz -max_total_time=$(FUZZ_TIME) -print_final_stats=1
	rm -f /tmp/kvstore_fuzz

spec-diff-redis: all
	python3 -B tests/formal/diff_redis.py --server ./$(BUILD_DIR)/kvstore_server \
		--redis-image $(REDIS_DIFF_IMAGE) --steps $(REDIS_DIFF_STEPS)

clean:
	rm -rf $(BUILD_DIR) build-asan build-ubsan build-tsan
