#include <charconv>
#include <chrono>
#include <csignal>
#include <iostream>
#include <memory>
#include <string>
#include <string_view>
#include <thread>

#include "replication/replication_manager.h"
#include "runtime/shard_executor.h"
#include "server/server.h"
#include "storage/storage_engine.h"

namespace {

volatile std::sig_atomic_t g_stop_requested = 0;

void HandleSignal(int /*signum*/) { g_stop_requested = 1; }

void PrintUsage(const char* prog) {
  std::cout
      << "Usage: " << prog << " [options]\n"
      << "  --host <addr>               Listen IPv4 address (default: 127.0.0.1)\n"
      << "  --port <port>               Listen TCP port (default: 6379)\n"
      << "  --db-path <path>            RocksDB directory path (default: ./data)\n"
      << "  --io-threads <n>            libco I/O worker threads (default: 4)\n"
      << "  --rocksdb-threads <n>       RocksDB shard worker threads (default: 4)\n"
      << "  --replicaof <host> <port>   Start as replica of <host>:<port>\n"
      << "  --wal-ttl-seconds <sec>     Archived WAL retention TTL in seconds (default: 3600)\n"
      << "  --wal-size-limit-mb <mb>    Archived WAL size limit in MB (default: 512)\n"
      << "  --block-cache-mb <mb>       Shared RocksDB block cache in MB (default: 256, "
         "0=default)\n"
      << "  --help                      Show this help message\n";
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
  kvstore::storage::StorageOptions storage_opts;
  storage_opts.db_path = "./data";
  size_t rocksdb_threads = 4;
  std::string replica_host;
  uint16_t replica_port = 0;

  for (int i = 1; i < argc; ++i) {
    std::string_view arg(argv[i]);
    if (arg == "--help" || arg == "-h") {
      PrintUsage(argv[0]);
      return 0;
    }
    if (arg == "--replicaof" || arg == "--slaveof") {
      if (i + 2 >= argc) {
        std::cerr << "Missing <host> <port> for option: " << arg << "\n";
        PrintUsage(argv[0]);
        return 1;
      }
      replica_host = argv[++i];
      size_t p = 0;
      if (!ParseUnsigned(argv[++i], &p) || p == 0 || p > 65535) {
        std::cerr << "Invalid --replicaof port: " << argv[i] << "\n";
        return 1;
      }
      replica_port = static_cast<uint16_t>(p);
      continue;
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
      storage_opts.db_path = val;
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
    } else if (arg == "--wal-ttl-seconds") {
      size_t v = 0;
      if (!ParseUnsigned(val, &v)) {
        std::cerr << "Invalid --wal-ttl-seconds: " << val << "\n";
        return 1;
      }
      storage_opts.wal_ttl_seconds = v;
    } else if (arg == "--wal-size-limit-mb") {
      size_t v = 0;
      if (!ParseUnsigned(val, &v)) {
        std::cerr << "Invalid --wal-size-limit-mb: " << val << "\n";
        return 1;
      }
      storage_opts.wal_size_limit_mb = v;
    } else if (arg == "--block-cache-mb") {
      size_t v = 0;
      if (!ParseUnsigned(val, &v)) {
        std::cerr << "Invalid --block-cache-mb: " << val << "\n";
        return 1;
      }
      storage_opts.block_cache_mb = v;
    } else {
      std::cerr << "Unknown option: " << arg << "\n";
      PrintUsage(argv[0]);
      return 1;
    }
  }

  std::unique_ptr<kvstore::storage::StorageEngine> storage;
  auto status = kvstore::storage::StorageEngine::Open(storage_opts, &storage);
  if (!status.ok()) {
    std::cerr << "Failed to open RocksDB at '" << storage_opts.db_path << "': " << status.message
              << "\n";
    return 1;
  }

  // Reserve producer slot `server_cfg.io_threads` exclusively for ReplicationManager.
  kvstore::runtime::ShardExecutor executor(rocksdb_threads, server_cfg.io_threads + 1);
  executor.Start();

  kvstore::replication::ReplicationConfig repl_cfg;
  repl_cfg.db_path = storage_opts.db_path;
  repl_cfg.replica_producer_id = server_cfg.io_threads;
  repl_cfg.initial_master_host = replica_host;
  repl_cfg.initial_master_port = replica_port;
  kvstore::replication::ReplicationManager replication(repl_cfg, *storage, executor);

  kvstore::server::KvStoreServer server(server_cfg, *storage, executor, &replication);
  std::string err;
  if (!server.Start(&err)) {
    std::cerr << "Failed to start kvstore_server: " << err << "\n";
    executor.Stop();
    return 1;
  }
  replication.SetListeningPort(server.BoundPort());
  replication.Start();

  std::cout << "kvstore_server listening on " << server_cfg.host << ":" << server.BoundPort()
            << " (db=" << storage_opts.db_path << ", io_threads=" << server_cfg.io_threads
            << ", rocksdb_threads=" << rocksdb_threads;
  if (!replica_host.empty()) {
    std::cout << ", replicaof=" << replica_host << ":" << replica_port;
  }
  std::cout << ")\n" << std::flush;

  while (!g_stop_requested) {
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }

  std::cout << "Shutting down kvstore_server...\n" << std::flush;
  server.Stop();
  replication.Stop();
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
