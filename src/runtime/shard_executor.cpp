#include "runtime/shard_executor.h"

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <thread>
#include <utility>
#include <vector>

#include "runtime/mpsc_block_queue.h"

namespace kvstore::runtime {

namespace {

uint64_t Fnv1a64(std::string_view data) noexcept {
  uint64_t hash = 14695981039346656037ULL;
  for (unsigned char c : data) {
    hash ^= static_cast<uint64_t>(c);
    hash *= 1099511628211ULL;
  }
  return hash;
}

}  // namespace

ShardProducer::~ShardProducer() noexcept { Reset(); }

ShardProducer::ShardProducer(ShardProducer&& other) noexcept
    : owner_(other.owner_), id_(other.id_) {
  other.owner_ = nullptr;
  other.id_ = 0;
}

ShardProducer& ShardProducer::operator=(ShardProducer&& other) noexcept {
  if (this != &other) {
    Reset();
    owner_ = other.owner_;
    id_ = other.id_;
    other.owner_ = nullptr;
    other.id_ = 0;
  }
  return *this;
}

bool ShardProducer::Submit(size_t shard_id, ShardTask task) {
  if (!owner_) return false;
  return owner_->SubmitFromProducer(id_, shard_id, std::move(task));
}

void ShardProducer::Reset() noexcept {
  if (!owner_) return;
  ShardExecutor* owner = owner_;
  const size_t slot = id_;
  owner_ = nullptr;
  id_ = 0;
  owner->ReleaseProducer(slot);
}

struct ShardExecutor::Impl {
  struct Shard {
    explicit Shard(size_t max_producers) : queue(max_producers) {}
    MpscBlockQueue<ShardTask> queue;
    std::thread worker;
  };

  size_t shard_count{1};
  size_t max_producers{1};
  std::atomic<bool> started{false};
  std::atomic<bool> stopping{false};
  std::mutex slots_mu;
  std::vector<uint8_t> slot_in_use;
  std::vector<std::unique_ptr<Shard>> shards;

  Impl(size_t sc, size_t mp)
      : shard_count(sc > 0 ? sc : 1),
        max_producers(mp > 0 ? mp : 1),
        slot_in_use(max_producers, 0) {
    shards.reserve(shard_count);
    for (size_t i = 0; i < shard_count; ++i) {
      shards.push_back(std::make_unique<Shard>(max_producers));
    }
  }
};

ShardExecutor::ShardExecutor(size_t shard_count, size_t max_producers)
    : impl_(std::make_unique<Impl>(shard_count, max_producers)) {}

ShardExecutor::~ShardExecutor() { Stop(); }

size_t ShardExecutor::ShardCount() const noexcept { return impl_->shard_count; }

size_t ShardExecutor::MaxProducers() const noexcept { return impl_->max_producers; }

size_t ShardExecutor::ShardForKey(std::string_view key) const noexcept {
  return static_cast<size_t>(Fnv1a64(key) % impl_->shard_count);
}

void ShardExecutor::Start() {
  bool expected = false;
  if (!impl_->started.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
    return;
  }
  impl_->stopping.store(false, std::memory_order_release);
  for (auto& shard_ptr : impl_->shards) {
    auto* shard = shard_ptr.get();
    shard->worker = std::thread([this, shard]() {
      ShardTask task;
      while (shard->queue.WaitDequeue(&task, impl_->stopping)) {
        if (task) {
          task();
        }
        task = nullptr;
      }
    });
  }
}

void ShardExecutor::Stop() {
  if (!impl_->started.exchange(false, std::memory_order_acq_rel)) {
    return;
  }
  impl_->stopping.store(true, std::memory_order_release);
  for (auto& shard : impl_->shards) {
    shard->queue.NotifyConsumer();
  }
  for (auto& shard : impl_->shards) {
    if (shard->worker.joinable()) {
      shard->worker.join();
    }
  }
}

bool ShardExecutor::AcquireProducer(ShardProducer* out) {
  if (!out) return false;
  out->Reset();
  std::lock_guard<std::mutex> lk(impl_->slots_mu);
  for (size_t i = 0; i < impl_->slot_in_use.size(); ++i) {
    if (impl_->slot_in_use[i] == 0) {
      impl_->slot_in_use[i] = 1;
      *out = ShardProducer(this, i);
      return true;
    }
  }
  return false;
}

void ShardExecutor::ReleaseProducer(size_t producer_id) noexcept {
  std::lock_guard<std::mutex> lk(impl_->slots_mu);
  if (producer_id < impl_->slot_in_use.size()) {
    impl_->slot_in_use[producer_id] = 0;
  }
}

bool ShardExecutor::SubmitFromProducer(size_t producer_id, size_t shard_id, ShardTask task) {
  if (!impl_->started.load(std::memory_order_acquire) ||
      impl_->stopping.load(std::memory_order_acquire)) {
    return false;
  }
  if (shard_id >= impl_->shard_count || !task) {
    return false;
  }
  return impl_->shards[shard_id]->queue.Enqueue(producer_id, std::move(task));
}

}  // namespace kvstore::runtime
