#pragma once

#include <cstddef>
#include <functional>
#include <memory>
#include <string_view>

namespace kvstore::runtime {

using ShardTask = std::function<void()>;

class ShardExecutor;

// Move-only RAII handle owning an exclusive dense producer slot on a ShardExecutor.
// Lifetime contract: owning ShardExecutor must outlive ShardProducer, and all Submit() calls on a
// given handle must be serialized on one producer thread (completed before Reset() / destruction).
class ShardProducer {
 public:
  ShardProducer() = default;
  ~ShardProducer() noexcept;
  ShardProducer(const ShardProducer&) = delete;
  ShardProducer& operator=(const ShardProducer&) = delete;
  ShardProducer(ShardProducer&& other) noexcept;
  ShardProducer& operator=(ShardProducer&& other) noexcept;

  bool Valid() const noexcept { return owner_ != nullptr; }
  size_t Id() const noexcept { return id_; }
  bool Submit(size_t shard_id, ShardTask task);
  void Reset() noexcept;

 private:
  friend class ShardExecutor;
  ShardProducer(ShardExecutor* owner, size_t id) noexcept : owner_(owner), id_(id) {}

  ShardExecutor* owner_{nullptr};
  size_t id_{0};
};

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

  // Reserves an exclusive dense producer slot in [0, MaxProducers()). Returns false if exhausted.
  bool AcquireProducer(ShardProducer* out);

 private:
  friend class ShardProducer;
  bool SubmitFromProducer(size_t producer_id, size_t shard_id, ShardTask task);
  void ReleaseProducer(size_t producer_id) noexcept;

  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace kvstore::runtime
