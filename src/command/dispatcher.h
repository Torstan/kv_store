#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "protocol/resp.h"
#include "storage/storage_engine.h"

namespace kvstore::command {

enum class RouteKind : uint8_t {
  kError = 0,
  kLocal = 1,
  kSingleKey = 2,
  kMultiKey = 3,
  kAdmin = 4,
  kPsync = 5,
};

enum class MultiKeyOp : uint8_t {
  kNone = 0,
  kMGet = 1,
  kDel = 2,
  kExists = 3,
};

enum class CommandOp : uint8_t {
  kUnknown = 0,
  kPing,
  kInfo,
  kRole,
  kReplicaOf,
  kPsync,
  kDel,
  kExists,
  kMGet,
  kType,
  kExpire,
  kTtl,
  kGet,
  kSet,
  kIncrBy,
  kHSet,
  kHGet,
  kHDel,
  kHGetAll,
  kLPush,
  kRPush,
  kLPop,
  kLRange,
  kSAdd,
  kSRem,
  kSIsMember,
  kSMembers,
  kZAdd,
  kZRem,
  kZScore,
  kZRange,
};

struct CommandRoute {
  RouteKind kind{RouteKind::kError};
  MultiKeyOp multi_op{MultiKeyOp::kNone};
  CommandOp op{CommandOp::kUnknown};
  bool is_write{false};
  std::string error_resp;
};

struct ShardBatchItem {
  const protocol::CommandArgs* cmd{nullptr};
  CommandOp op{CommandOp::kUnknown};
  std::string* out_resp{nullptr};
};

struct MultiKeyShardInput {
  std::vector<size_t> arg_indices;  // 0-based index among the command's key arguments.
  std::vector<std::string_view> keys;
};

struct MultiKeyShardOutput {
  std::vector<size_t> arg_indices;
  std::vector<std::optional<std::string>> values;  // Populated for kMGet.
  int64_t count{0};                                // Populated for kDel / kExists.
  std::string error_resp;                          // Non-empty on storage I/O error.
};

// Redis 6.0 command contract owner: classification, validation, execution, and RESP formatting.
class CommandDispatcher {
 public:
  static CommandRoute Classify(const protocol::CommandArgs& cmd);

  static void ExecuteLocal(const protocol::CommandArgs& cmd, std::string* out_resp);

  static void ExecuteSingleKey(storage::StorageEngine& storage, const protocol::CommandArgs& cmd,
                               std::string* out_resp);

  static void ExecuteSingleKey(storage::StorageEngine& storage, const protocol::CommandArgs& cmd,
                               CommandOp op, std::string* out_resp);

  static void ExecuteSingleKeyShardBatch(storage::StorageEngine& storage,
                                         const std::vector<ShardBatchItem>& items);

  static void ExecuteMultiKeyShard(storage::StorageEngine& storage, MultiKeyOp op,
                                   const MultiKeyShardInput& input, MultiKeyShardOutput* out);

  static void MergeMultiKeyResults(MultiKeyOp op, size_t total_keys,
                                   const std::vector<MultiKeyShardOutput>& shard_outputs,
                                   std::string* out_resp);
};

}  // namespace kvstore::command
