#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "runtime/shard_executor.h"
#include "storage/status.h"
#include "storage/storage_engine.h"

namespace kvstore::replication {

struct ReplicationConfig {
  size_t replica_producer_id{0};
  size_t max_replicas{64};
  std::string initial_master_host;
  uint16_t initial_master_port{0};
};

struct ReplicaPeerInfo {
  std::string ip;
  uint16_t port{0};
  uint64_t offset{0};
};

struct RoleInfo {
  bool is_replica{false};
  uint64_t master_repl_offset{0};
  std::vector<ReplicaPeerInfo> replicas;
  std::string master_host;
  uint16_t master_port{0};
  std::string link_state;
  uint64_t slave_repl_offset{0};
};

// Coordinates asynchronous master-slave replication (full Checkpoint sync + incremental WAL op
// streaming) for a kvstore_server instance.
// Lifetime contract: `storage` and `executor` must outlive ReplicationManager.
// Shutdown order: KvStoreServer::Stop() -> ReplicationManager::Stop() -> ShardExecutor::Stop().
class ReplicationManager {
 public:
  ReplicationManager(ReplicationConfig config, storage::StorageEngine& storage,
                     runtime::ShardExecutor& executor);
  ~ReplicationManager();

  ReplicationManager(const ReplicationManager&) = delete;
  ReplicationManager& operator=(const ReplicationManager&) = delete;

  bool Start();
  void Stop();

  void SetListeningPort(uint16_t port) noexcept;
  bool IsReplica() const noexcept;

  storage::StorageStatus ReplicaOf(std::string_view host, uint16_t port);
  storage::StorageStatus PromoteToMaster();

  // Takes ownership of `fd` when returning true. On false, caller retains ownership of `fd`.
  bool AcceptReplicaConnection(int fd, std::string peer_ip, std::string slave_repl_id,
                               uint64_t requested_next_seq, uint16_t slave_port,
                               std::string* err_out);

  std::string FormatInfoReplication() const;
  RoleInfo GetRoleInfo() const;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace kvstore::replication
