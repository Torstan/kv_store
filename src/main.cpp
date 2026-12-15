#include <charconv>
#include <chrono>
#include <csignal>
#include <iostream>
#include <memory>
#include <string>
#include <string_view>
#include <thread>

#include "runtime/shard_executor.h"
#include "server/server.h"
#include "storage/storage_engine.h"

namespace {

volatile std::sig_atomic_t g_stop_requested = 0;

void HandleSignal(int /*signum*/) { g_stop_requested = 1; }

void PrintUsage(const char* prog) {
  std::cout << "Usage: " << prog << " [options]\n"
            << "  --host <addr>            Listen IPv4 address (default: 127.0.0.1)\n"
            << "  --port <port>            Listen TCP port (default: 6379)\n"
            << "  --db-path <path>         RocksDB directory path (default: ./data)\n"
            << "  --io-threads <n>         libco I/O worker threads (default: 2)\n"
            << "  --rocksdb-threads <n>    RocksDB shard worker threads (default: 4)\n"
            << "  --help                   Show this help message\n";
}

bool ParseUnsigned(const char* s, size_t* out) {
  if (!s || *s == '\0' || !out) return false;
  std::string_view sv(s);
  size_t v = 0;
  auto res = std::from_chars(sv.data(), sv.data() + sv.size(), v);
  if (res.ec != std::errc{} || res.ptr != sv.data() + sv.size()) return false;
  *out = v;
  return true;
}

}  // namespace

int RunMain(int argc, char* argv[]) {
  std::signal(SIGPIPE, SIG_IGN);
  std::signal(SIGINT, HandleSignal);
  std::signal(SIGTERM, HandleSignal);

  kvstore::server::ServerConfig server_cfg;
  std::string db_path = "./data";
  size_t rocksdb_threads = 4;

  for (int i = 1; i < argc; ++i) {
    std::string_view arg(argv[i]);
    if (arg == "--help" || arg == "-h") {
      PrintUsage(argv[0]);
      return 0;
    }
    if (i + 1 >= argc) {
      std::cerr << "Missing value for option: " << arg << "\n";
      PrintUsage(argv[0]);
      return 1;
    }
    const char* val = argv[++i];
    if (arg == "--host") {
      server_cfg.host = val;
    } else if (arg == "--port") {
      size_t p = 0;
      if (!ParseUnsigned(val, &p) || p > 65535) {
        std::cerr << "Invalid --port: " << val << "\n";
        return 1;
      }
      server_cfg.port = static_cast<uint16_t>(p);
    } else if (arg == "--db-path") {
      db_path = val;
    } else if (arg == "--io-threads") {
      size_t n = 0;
      if (!ParseUnsigned(val, &n) || n == 0) {
        std::cerr << "Invalid --io-threads: " << val << "\n";
        return 1;
      }
      server_cfg.io_threads = n;
    } else if (arg == "--rocksdb-threads") {
      size_t n = 0;
      if (!ParseUnsigned(val, &n) || n == 0) {
        std::cerr << "Invalid --rocksdb-threads: " << val << "\n";
        return 1;
      }
      rocksdb_threads = n;
    } else {
      std::cerr << "Unknown option: " << arg << "\n";
      PrintUsage(argv[0]);
      return 1;
    }
  }

  kvstore::storage::StorageOptions storage_opts;
  storage_opts.db_path = db_path;
  std::unique_ptr<kvstore::storage::StorageEngine> storage;
  auto status = kvstore::storage::StorageEngine::Open(storage_opts, &storage);
  if (!status.ok()) {
    std::cerr << "Failed to open RocksDB at '" << db_path << "': " << status.message << "\n";
    return 1;
  }

  kvstore::runtime::ShardExecutor executor(rocksdb_threads, server_cfg.io_threads);
  executor.Start();

  kvstore::server::KvStoreServer server(server_cfg, *storage, executor);
  std::string err;
  if (!server.Start(&err)) {
    std::cerr << "Failed to start kvstore_server: " << err << "\n";
    executor.Stop();
    return 1;
  }

  std::cout << "kvstore_server listening on " << server_cfg.host << ":" << server.BoundPort()
            << " (db=" << db_path << ", io_threads=" << server_cfg.io_threads
            << ", rocksdb_threads=" << rocksdb_threads << ")\n"
            << std::flush;

  while (!g_stop_requested) {
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }

  std::cout << "Shutting down kvstore_server...\n" << std::flush;
  server.Stop();
  executor.Stop();
  storage.reset();
  return 0;
}

int main(int argc, char* argv[]) {
  try {
    return RunMain(argc, argv);
  } catch (const std::exception& e) {
    std::cerr << "Fatal error: " << e.what() << "\n";
    return 1;
  } catch (...) {
    std::cerr << "Fatal unknown error\n";
    return 1;
  }
}
