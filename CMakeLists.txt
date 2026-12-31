cmake_minimum_required(VERSION 3.16)
project(kvstore_server LANGUAGES C CXX ASM)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(KVSTORE_WERROR "Treat compiler warnings as errors on kvstore targets" ON)
option(KVSTORE_BUILD_TESTS "Build kvstore unit and integration tests" ON)
set(LIBCO_DIR "/Users/ginobili/code/self/libco" CACHE PATH "Path to libco repository")
set(KVSTORE_SANITIZER "none" CACHE STRING
    "Sanitizer mode: none, asan, ubsan, asan_ubsan, tsan")
set_property(CACHE KVSTORE_SANITIZER PROPERTY STRINGS
    none asan ubsan asan_ubsan tsan)

if(NOT KVSTORE_SANITIZER STREQUAL "none")
  if(NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
    message(FATAL_ERROR "KVSTORE_SANITIZER=${KVSTORE_SANITIZER} requires Clang or GCC.")
  endif()
  if(KVSTORE_SANITIZER STREQUAL "asan")
    set(KVSTORE_SANITIZER_FLAGS -fsanitize=address -fno-omit-frame-pointer)
  elseif(KVSTORE_SANITIZER STREQUAL "ubsan")
    set(KVSTORE_SANITIZER_FLAGS -fsanitize=undefined -fno-sanitize-recover=all -fno-omit-frame-pointer)
  elseif(KVSTORE_SANITIZER STREQUAL "asan_ubsan")
    set(KVSTORE_SANITIZER_FLAGS -fsanitize=address,undefined -fno-sanitize-recover=all -fno-omit-frame-pointer)
  elseif(KVSTORE_SANITIZER STREQUAL "tsan")
    set(KVSTORE_SANITIZER_FLAGS -fsanitize=thread -fno-omit-frame-pointer)
  else()
    message(FATAL_ERROR "Unsupported KVSTORE_SANITIZER='${KVSTORE_SANITIZER}'")
  endif()
endif()

add_library(kvstore_warnings INTERFACE)
if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
  target_compile_options(kvstore_warnings INTERFACE
      -Wall
      -Wextra
      -Wpedantic
      -Wshadow
      -Wnon-virtual-dtor
      -Woverloaded-virtual
      -Wformat=2
      -Wimplicit-fallthrough
      -Wnull-dereference
      -Wundef)
  if(KVSTORE_WERROR)
    target_compile_options(kvstore_warnings INTERFACE -Werror)
  endif()
endif()

add_library(kvstore_sanitizer_flags INTERFACE)
if(KVSTORE_SANITIZER_FLAGS)
  target_compile_options(kvstore_sanitizer_flags INTERFACE ${KVSTORE_SANITIZER_FLAGS})
  target_link_options(kvstore_sanitizer_flags INTERFACE ${KVSTORE_SANITIZER_FLAGS})
endif()

find_package(Threads REQUIRED)

# --- External dependency: libco (core coroutine + kqueue/epoll runtime without syscall hooks) ---
if(NOT EXISTS "${LIBCO_DIR}/co_routine.cpp")
  message(FATAL_ERROR "libco not found at LIBCO_DIR='${LIBCO_DIR}'")
endif()
set(LIBCO_CORE_SOURCES
    "${LIBCO_DIR}/internal/io_backend.cpp"
    "${LIBCO_DIR}/internal/poll.cpp"
    "${LIBCO_DIR}/co_cond.cpp"
    "${LIBCO_DIR}/thread_worker.cpp"
    "${LIBCO_DIR}/internal/context.cpp"
    "${LIBCO_DIR}/co_routine.cpp"
    src/server/libco_nohook_stub.cpp)
set(LIBCO_USE_UCONTEXT OFF)
if(NOT CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|amd64|i386|i686|arm64|aarch64)$")
  set(LIBCO_USE_UCONTEXT ON)
endif()
if(NOT LIBCO_USE_UCONTEXT)
  list(APPEND LIBCO_CORE_SOURCES
      "${LIBCO_DIR}/internal/coctx.cpp"
      "${LIBCO_DIR}/internal/coctx_swap.S")
endif()
add_library(libco_runtime STATIC ${LIBCO_CORE_SOURCES})
target_include_directories(libco_runtime SYSTEM PUBLIC "${LIBCO_DIR}")
target_compile_definitions(libco_runtime PRIVATE _REENTRANT)
if(LIBCO_USE_UCONTEXT)
  target_compile_definitions(libco_runtime PRIVATE USE_UCONTEXT)
  if(APPLE)
    target_compile_definitions(libco_runtime PRIVATE _XOPEN_SOURCE)
  endif()
endif()
if(NOT APPLE)
  target_compile_definitions(libco_runtime PRIVATE _GNU_SOURCE)
endif()
target_compile_options(libco_runtime PRIVATE -fno-strict-aliasing -fPIC)
target_link_libraries(libco_runtime PUBLIC Threads::Threads PRIVATE kvstore_sanitizer_flags)

# --- Vendored dependency: RocksDB ---
if(NOT EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/third_party/rocksdb/CMakeLists.txt")
  message(FATAL_ERROR
      "Vendored RocksDB source tree not found at third_party/rocksdb/CMakeLists.txt.")
endif()
set(WITH_TESTS OFF CACHE BOOL "" FORCE)
set(WITH_BENCHMARK_TOOLS OFF CACHE BOOL "" FORCE)
set(WITH_TOOLS OFF CACHE BOOL "" FORCE)
set(WITH_CORE_TOOLS OFF CACHE BOOL "" FORCE)
set(WITH_TRACE_TOOLS OFF CACHE BOOL "" FORCE)
set(WITH_GFLAGS OFF CACHE BOOL "" FORCE)
set(WITH_SNAPPY OFF CACHE BOOL "" FORCE)
set(WITH_LZ4 OFF CACHE BOOL "" FORCE)
set(WITH_ZSTD OFF CACHE BOOL "" FORCE)
set(WITH_ZLIB OFF CACHE BOOL "" FORCE)
set(WITH_BZ2 OFF CACHE BOOL "" FORCE)
set(WITH_JNI OFF CACHE BOOL "" FORCE)
set(ROCKSDB_BUILD_SHARED OFF CACHE BOOL "" FORCE)
set(FAIL_ON_WARNINGS OFF CACHE BOOL "" FORCE)
set(PORTABLE 1 CACHE STRING "" FORCE)
set(USE_RTTI 1 CACHE BOOL "" FORCE)
# RocksDB v11.x requires C++20 for its own translation units; keep kvstore strictly C++17.
set(CMAKE_CXX_STANDARD 20)
add_subdirectory("${CMAKE_CURRENT_SOURCE_DIR}/third_party/rocksdb"
                 "${CMAKE_BINARY_DIR}/third_party_rocksdb" EXCLUDE_FROM_ALL)
set(CMAKE_CXX_STANDARD 17)

# --- Project Libraries ---

add_library(kvstore_protocol STATIC
    src/protocol/resp.cpp)
target_include_directories(kvstore_protocol PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/src")
target_link_libraries(kvstore_protocol PRIVATE kvstore_warnings kvstore_sanitizer_flags)

add_library(kvstore_runtime STATIC
    src/runtime/shard_executor.cpp)
target_include_directories(kvstore_runtime PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/src")
target_link_libraries(kvstore_runtime
    PUBLIC Threads::Threads
    PRIVATE kvstore_warnings kvstore_sanitizer_flags)

add_library(kvstore_encoding STATIC
    src/storage/encoding.cpp)
target_include_directories(kvstore_encoding PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/src")
target_link_libraries(kvstore_encoding PRIVATE kvstore_warnings kvstore_sanitizer_flags)

add_library(kvstore_storage STATIC
    src/storage/replication_storage.cpp
    src/storage/rocksdb_store.cpp
    src/storage/storage_engine.cpp
    src/storage/type_generic.cpp
    src/storage/type_string.cpp
    src/storage/type_hash.cpp
    src/storage/type_list.cpp
    src/storage/type_set.cpp
    src/storage/type_zset.cpp
    src/storage/wal_op.cpp)
target_include_directories(kvstore_storage PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/src")
target_include_directories(kvstore_storage SYSTEM PRIVATE
    "${CMAKE_CURRENT_SOURCE_DIR}/third_party/rocksdb/include")
target_link_libraries(kvstore_storage
    PUBLIC kvstore_encoding
    PRIVATE rocksdb kvstore_warnings kvstore_sanitizer_flags)

add_library(kvstore_command STATIC
    src/command/dispatcher.cpp)
target_include_directories(kvstore_command PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/src")
target_link_libraries(kvstore_command
    PUBLIC kvstore_protocol kvstore_storage
    PRIVATE kvstore_warnings kvstore_sanitizer_flags)

add_library(kvstore_replication STATIC
    src/replication/repl_codec.cpp
    src/replication/repl_transport.cpp
    src/replication/replication_manager.cpp)
target_include_directories(kvstore_replication PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/src")
target_link_libraries(kvstore_replication
    PUBLIC kvstore_protocol kvstore_storage kvstore_runtime
    PRIVATE Threads::Threads kvstore_warnings kvstore_sanitizer_flags)

add_library(kvstore_server_lib STATIC
    src/server/server.cpp)
target_include_directories(kvstore_server_lib PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/src")
target_link_libraries(kvstore_server_lib
    PUBLIC kvstore_command kvstore_replication kvstore_runtime
    PRIVATE libco_runtime Threads::Threads kvstore_warnings kvstore_sanitizer_flags)

add_executable(kvstore_server src/main.cpp)
target_link_libraries(kvstore_server
    PRIVATE kvstore_server_lib kvstore_warnings kvstore_sanitizer_flags)

# --- Tests ---
if(KVSTORE_BUILD_TESTS)
  enable_testing()

  function(add_kvstore_test TARGET_NAME SOURCE_FILE)
    add_executable("${TARGET_NAME}" "${SOURCE_FILE}")
    target_include_directories("${TARGET_NAME}" PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/tests")
    target_link_libraries("${TARGET_NAME}" PRIVATE ${ARGN} kvstore_warnings kvstore_sanitizer_flags)
    add_test(NAME "${TARGET_NAME}" COMMAND "${TARGET_NAME}")
  endfunction()

  add_kvstore_test(test_encoding tests/test_encoding.cpp kvstore_encoding)
  add_kvstore_test(test_mpsc_queue tests/test_mpsc_queue.cpp kvstore_runtime)
  add_kvstore_test(test_resp tests/test_resp.cpp kvstore_protocol)
  add_kvstore_test(test_storage tests/test_storage.cpp kvstore_storage)
  add_kvstore_test(test_wal_op tests/test_wal_op.cpp kvstore_storage)
  add_kvstore_test(test_repl_protocol tests/test_repl_protocol.cpp kvstore_replication)
  add_kvstore_test(test_shard_executor tests/test_shard_executor.cpp kvstore_runtime kvstore_command)
  add_kvstore_test(test_server_e2e tests/test_server_e2e.cpp kvstore_server_lib)
  add_kvstore_test(test_replication_e2e tests/test_replication_e2e.cpp kvstore_server_lib)

  find_program(BASH_EXECUTABLE bash)
  find_program(TCLSH_EXECUTABLE tclsh)
  if(NOT BASH_EXECUTABLE)
    message(FATAL_ERROR "bash is required to run Redis unit tests")
  endif()
  if(NOT TCLSH_EXECUTABLE)
    message(FATAL_ERROR "tclsh is required to run Redis unit tests")
  endif()
  add_test(NAME redis_unit_tests
           COMMAND "${BASH_EXECUTABLE}"
                   "${CMAKE_CURRENT_SOURCE_DIR}/tests/redis/run_local_unit_tests.sh"
                   "$<TARGET_FILE:kvstore_server>")
endif()
