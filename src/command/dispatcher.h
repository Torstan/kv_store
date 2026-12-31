#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "protocol/resp.h"
#include "storage/status.h"
#include "storage/storage_engine.h"

namespace kvstore::command {

struct PsyncHandoff {
  std::string repl_id;
  uint64_t next_seq{0};
  uint16_t slave_port{0};
};

struct PipelineResult {
  bool hit_incomplete{false};
  bool protocol_error{false};
  bool has_psync{false};
  PsyncHandoff psync;
};

struct MasterReplicaPeer {
  std::string ip;
  uint16_t port{0};
  uint64_t offset{0};
};

struct RoleSnapshot {
  bool is_replica{false};
  uint64_t master_repl_offset{0};
  std::vector<MasterReplicaPeer> replicas;
  std::string master_host;
  uint16_t master_port{0};
  std::string link_state;
  uint64_t slave_repl_offset{0};
};

// Narrow control-plane seam so kvstore_command owns all admin command semantics and RESP2
// formatting (INFO, ROLE, REPLICAOF/SLAVEOF, -READONLY) without depending on kvstore_replication.
class ReplicationControl {
 public:
  virtual ~ReplicationControl() = default;
  virtual bool IsReplica() const noexcept = 0;
  virtual std::string FormatInfoReplication() const = 0;
  virtual RoleSnapshot GetRoleSnapshot() const = 0;
  virtual storage::StorageStatus ReplicaOf(std::string_view host, uint16_t port) = 0;
  virtual storage::StorageStatus PromoteToMaster() = 0;
};

// Narrow transport seam implemented by IoWorker (libco + ShardExecutor) or in-process tests.
class ShardRunner {
 public:
  using ShardFn = void (*)(void* ctx, size_t shard_id);

  virtual ~ShardRunner() = default;
  virtual size_t ShardCount() const noexcept = 0;
  virtual size_t ShardForKey(std::string_view key) const noexcept = 0;
  // Executes fn(ctx, shard_ids[i]) on each shard concurrently and waits for all to finish.
  // Sets executed_flags[i] = 1 when dispatched, or 0 when rejected (e.g. shutting down).
  virtual void RunShards(const size_t* shard_ids, size_t count, ShardFn fn, void* ctx,
                         uint8_t* executed_flags) = 0;
  virtual bool IsStopping() const noexcept { return false; }
};

// Deep per-connection Redis 6.0 command pipeline owning classification, arity/option validation,
// -READONLY gating, admin command execution, reusable single/multi-key shard bucketing, and all
// RESP2 reply formatting.
class CommandPipeline {
 public:
  static constexpr size_t kMaxPipelineBatch = 256;

  CommandPipeline(storage::StorageEngine& storage, size_t shard_count,
                  ReplicationControl* replication = nullptr);
  ~CommandPipeline();

  CommandPipeline(const CommandPipeline&) = delete;
  CommandPipeline& operator=(const CommandPipeline&) = delete;

  // Drains up to kMaxPipelineBatch commands from `parser` (stopping immediately on PSYNC,
  // incomplete frame, or protocol error), executes all commands prior to PSYNC, and appends
  // ordered RESP2 replies to `out_buf`.
  PipelineResult Process(protocol::RespParser& parser, ShardRunner& runner, std::string* out_buf);

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace kvstore::command
