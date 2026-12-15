#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>

#include "runtime/shard_executor.h"
#include "storage/storage_engine.h"

namespace kvstore::replication {
class ReplicationManager;
}  // namespace kvstore::replication

namespace kvstore::server {

struct ServerConfig {
  std::string host{"127.0.0.1"};
  uint16_t port{6379};
  size_t io_threads{4};
  size_t max_connections{4096};
};

// Libco-backed Redis protocol TCP server.
// Lifetime contract: `storage`, `executor`, and optional `replication` must outlive KvStoreServer,
// and executor.Start() must be called before Start() (and executor.Stop() after Stop()).
class KvStoreServer {
 public:
  KvStoreServer(ServerConfig config, storage::StorageEngine& storage,
                runtime::ShardExecutor& executor,
                replication::ReplicationManager* replication = nullptr);
  ~KvStoreServer();

  KvStoreServer(const KvStoreServer&) = delete;
  KvStoreServer& operator=(const KvStoreServer&) = delete;

  bool Start(std::string* error_msg = nullptr);
  void Stop();
  uint16_t BoundPort() const noexcept;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace kvstore::server
