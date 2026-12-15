#pragma once

#include <cstddef>
#include <functional>
#include <memory>
#include <string_view>

namespace kvstore::runtime {

using ShardTask = std::function<void()>;

// Dedicated RocksDB worker thread pool paired 1:1 with MpscBlockQueue shards.
// Every key maps deterministically to one shard via ShardForKey(key), guaranteeing
// single-owner sequential execution per key without per-key locks.
class ShardExecutor {
 public:
  ShardExecutor(size_t shard_count, size_t max_producers);
  ~ShardExecutor();

  ShardExecutor(const ShardExecutor&) = delete;
  ShardExecutor& operator=(const ShardExecutor&) = delete;

  size_t ShardCount() const noexcept;
  size_t MaxProducers() const noexcept;
  size_t ShardForKey(std::string_view key) const noexcept;

  void Start();
  // Stops accepting new tasks, drains all already-queued tasks, and joins worker threads.
  void Stop();

  bool Submit(size_t producer_id, size_t shard_id, ShardTask task);
  bool SubmitForKey(size_t producer_id, std::string_view key, ShardTask task);

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace kvstore::runtime
