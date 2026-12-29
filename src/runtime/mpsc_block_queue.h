#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <new>
#include <type_traits>
#include <utility>
#include <vector>

namespace kvstore::runtime {

// Lock-free per-producer block-based MPSC queue (Moodycamel-inspired).
//
// Design adaptations over cpp_util::SimpleConcurrentQueue:
// 1. Explicit dense producer_id [0, max_producers) instead of static thread_local,
//    allowing one libco I/O thread to enqueue cleanly into all M shard queues.
// 2. Exploits single-consumer ownership per shard to immediately delete drained
//    blocks at runtime (eliminating the 2M cap and preventing unbounded growth).
// 3. Zero-CAS fast paths on both Enqueue and TryDequeue, with seq_cst Dekker
//    handshake for WaitDequeue so consumer wakeups are never lost.
template <typename T>
class MpscBlockQueue {
 public:
  static constexpr size_t kBlockSize = 64;
#if defined(__aarch64__) || defined(__arm64__)
  static constexpr size_t kCacheLine = 128;
#else
  static constexpr size_t kCacheLine = 64;
#endif

  explicit MpscBlockQueue(size_t max_producers)
      : max_producers_(max_producers), producers_(max_producers) {
    for (size_t i = 0; i < max_producers_; ++i) {
      producers_[i] = std::make_unique<ProducerSubQueue>();
    }
  }

  ~MpscBlockQueue() = default;

  MpscBlockQueue(const MpscBlockQueue&) = delete;
  MpscBlockQueue& operator=(const MpscBlockQueue&) = delete;

  bool Enqueue(size_t producer_id, T item) {
    if (producer_id >= max_producers_) return false;
    ProducerSubQueue& pq = *producers_[producer_id];

    Block* blk = pq.tail_block;
    size_t slot = pq.tail_slot;
    if (slot == kBlockSize) {
      auto* next_blk = new Block();
      blk->next.store(next_blk, std::memory_order_seq_cst);
      pq.tail_block = next_blk;
      blk = next_blk;
      slot = 0;
    }

    blk->Construct(slot, std::move(item));
    pq.tail_slot = slot + 1;
    // seq_cst store pairs with consumer_sleeping_ store(seq_cst) in WaitDequeue.
    blk->committed[slot].store(1, std::memory_order_seq_cst);

    if (consumer_sleeping_.load(std::memory_order_seq_cst)) {
      std::lock_guard<std::mutex> lk(wait_mu_);
      wait_cv_.notify_one();
    }
    return true;
  }

  bool TryDequeue(T* out) {
    if (!out || max_producers_ == 0) return false;
    const size_t start = rr_cursor_;
    for (size_t i = 0; i < max_producers_; ++i) {
      const size_t idx = (start + i) % max_producers_;
      if (TryDequeueFrom(*producers_[idx], out)) {
        rr_cursor_ = (idx + 1) % max_producers_;
        return true;
      }
    }
    return false;
  }

  bool WaitDequeue(T* out, const std::atomic<bool>& stop_flag) {
    if (!out) return false;
    for (;;) {
      if (TryDequeue(out)) return true;
      if (stop_flag.load(std::memory_order_acquire)) {
        return TryDequeue(out);
      }

      // Brief spin before sleeping to avoid mutex/cv latency under active load.
      for (int spin = 0; spin < 64; ++spin) {
        if (TryDequeue(out)) return true;
        if (stop_flag.load(std::memory_order_acquire)) {
          return TryDequeue(out);
        }
#if defined(__aarch64__)
        __asm__ __volatile__("yield" ::: "memory");
#elif defined(__x86_64__) || defined(__i386__)
        __asm__ __volatile__("pause" ::: "memory");
#endif
      }

      std::unique_lock<std::mutex> lk(wait_mu_);
      consumer_sleeping_.store(true, std::memory_order_seq_cst);
      std::atomic_thread_fence(std::memory_order_seq_cst);
      if (TryDequeue(out)) {
        consumer_sleeping_.store(false, std::memory_order_relaxed);
        return true;
      }
      if (stop_flag.load(std::memory_order_acquire)) {
        consumer_sleeping_.store(false, std::memory_order_relaxed);
        return TryDequeue(out);
      }
      wait_cv_.wait(lk);
      consumer_sleeping_.store(false, std::memory_order_relaxed);
    }
  }

  void NotifyConsumer() {
    std::lock_guard<std::mutex> lk(wait_mu_);
    wait_cv_.notify_one();
  }

  size_t MaxProducers() const noexcept { return max_producers_; }

  size_t ReclaimedBlockCount() const noexcept {
    return reclaimed_blocks_.load(std::memory_order_relaxed);
  }

 private:
  struct Block {
    static_assert(!std::is_reference_v<T>, "T must not be a reference type");

    alignas(T) std::byte storage[kBlockSize][sizeof(T)];
    std::atomic<uint8_t> committed[kBlockSize];
    std::atomic<Block*> next{nullptr};

    Block() {
      for (size_t i = 0; i < kBlockSize; ++i) {
        committed[i].store(0, std::memory_order_relaxed);
      }
    }

    T* Ptr(size_t slot) noexcept { return std::launder(reinterpret_cast<T*>(&storage[slot])); }

    template <typename... Args>
    void Construct(size_t slot, Args&&... args) {
      new (&storage[slot]) T(std::forward<Args>(args)...);
    }

    void Destroy(size_t slot) noexcept {
      if constexpr (!std::is_trivially_destructible_v<T>) {
        Ptr(slot)->~T();
      }
    }
  };

  struct ProducerSubQueue {
    // Producer-owned cursor on its own cache line.
    alignas(kCacheLine) Block* tail_block{nullptr};
    size_t tail_slot{0};

    // Consumer-owned cursor on a separate cache line.
    alignas(kCacheLine) Block* head_block{nullptr};
    size_t head_slot{0};

    ProducerSubQueue() {
      auto* init = new Block();
      tail_block = init;
      head_block = init;
    }

    ~ProducerSubQueue() {
      Block* cur = head_block;
      size_t slot = head_slot;
      while (cur != nullptr) {
        while (slot < kBlockSize) {
          if (cur->committed[slot].load(std::memory_order_relaxed) != 0) {
            cur->Destroy(slot);
          }
          ++slot;
        }
        Block* next = cur->next.load(std::memory_order_relaxed);
        delete cur;
        cur = next;
        slot = 0;
      }
    }
  };

  bool TryDequeueFrom(ProducerSubQueue& pq, T* out) {
    if (pq.head_slot == kBlockSize) {
      Block* next = pq.head_block->next.load(std::memory_order_acquire);
      if (!next) return false;
      Block* drained = pq.head_block;
      pq.head_block = next;
      pq.head_slot = 0;
      delete drained;
      reclaimed_blocks_.store(reclaimed_blocks_.load(std::memory_order_relaxed) + 1,
                              std::memory_order_relaxed);
    }

    Block* blk = pq.head_block;
    const size_t slot = pq.head_slot;
    if (blk->committed[slot].load(std::memory_order_acquire) == 0) {
      return false;
    }

    T* src = blk->Ptr(slot);
    try {
      *out = std::move(*src);
    } catch (...) {
      blk->Destroy(slot);
      ++pq.head_slot;
      throw;
    }
    blk->Destroy(slot);
    ++pq.head_slot;
    return true;
  }

  // Read-mostly immutable after construction (read by all producers on Enqueue).
  size_t max_producers_{0};
  std::vector<std::unique_ptr<ProducerSubQueue>> producers_;

  // Consumer-only state on a dedicated cache line (never touched by producers).
  alignas(kCacheLine) size_t rr_cursor_{0};
  std::atomic<size_t> reclaimed_blocks_{0};

  // Cross-thread sleep/wake handshake on its own cache line.
  alignas(kCacheLine) std::atomic<bool> consumer_sleeping_{false};
  std::mutex wait_mu_;
  std::condition_variable wait_cv_;
};

}  // namespace kvstore::runtime
