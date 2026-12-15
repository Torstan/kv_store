#include <atomic>
#include <chrono>
#include <cstdint>
#include <thread>
#include <vector>

#include "runtime/mpsc_block_queue.h"
#include "test_util.h"

using namespace kvstore::runtime;

KV_TEST(SingleProducerFifoAndInvalidProducerId) {
  MpscBlockQueue<uint64_t> q(2);
  EXPECT_EQ(q.MaxProducers(), size_t{2});
  EXPECT_FALSE(q.Enqueue(2, 999));

  uint64_t out = 0;
  EXPECT_FALSE(q.TryDequeue(&out));

  constexpr uint64_t kCount = 500;
  for (uint64_t i = 0; i < kCount; ++i) {
    ASSERT_TRUE(q.Enqueue(0, i));
  }
  for (uint64_t i = 0; i < kCount; ++i) {
    ASSERT_TRUE(q.TryDequeue(&out));
    EXPECT_EQ(out, i);
  }
  EXPECT_FALSE(q.TryDequeue(&out));
}

KV_TEST(MultiProducerPerProducerFifoAndBlockReclamationBeyond2M) {
  // Explicitly exceeds SimpleConcurrentQueue's 2M cap to verify dynamic block reclamation.
  constexpr size_t kProducers = 8;
  constexpr uint64_t kPerProducer = 300000;  // 2.4M total items
  MpscBlockQueue<uint64_t> q(kProducers);

  std::atomic<bool> stop{false};
  std::vector<uint64_t> expected_seq(kProducers, 0);
  uint64_t total_consumed = 0;
  bool order_ok = true;

  std::thread consumer([&]() {
    uint64_t item = 0;
    while (q.WaitDequeue(&item, stop)) {
      const size_t pid = static_cast<size_t>(item >> 48U);
      const uint64_t seq = item & ((uint64_t{1} << 48U) - 1U);
      if (pid >= kProducers || expected_seq[pid] != seq) {
        order_ok = false;
      } else {
        ++expected_seq[pid];
      }
      ++total_consumed;
    }
  });

  std::vector<std::thread> producers;
  producers.reserve(kProducers);
  for (size_t p = 0; p < kProducers; ++p) {
    producers.emplace_back([&, p]() {
      for (uint64_t s = 0; s < kPerProducer; ++s) {
        uint64_t packed = (static_cast<uint64_t>(p) << 48U) | s;
        q.Enqueue(p, packed);
      }
    });
  }
  for (auto& t : producers) t.join();

  stop.store(true, std::memory_order_release);
  q.NotifyConsumer();
  consumer.join();

  EXPECT_TRUE(order_ok);
  EXPECT_EQ(total_consumed, kProducers * kPerProducer);
  for (size_t p = 0; p < kProducers; ++p) {
    EXPECT_EQ(expected_seq[p], kPerProducer);
  }
  // Blocks must be reclaimed during runtime rather than retained until destruction.
  EXPECT_GE(q.ReclaimedBlockCount(), size_t{1000});
}

KV_TEST(WaitDequeueSleepWakeupNoLostNotification) {
  MpscBlockQueue<int> q(2);
  std::atomic<bool> stop{false};
  std::atomic<int> received{0};

  std::thread consumer([&]() {
    int v = 0;
    while (q.WaitDequeue(&v, stop)) {
      received.fetch_add(1, std::memory_order_relaxed);
    }
  });

  // Deliberately pause between bursts so the consumer transitions into sleeping state.
  constexpr int kRounds = 40;
  for (int r = 0; r < kRounds; ++r) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
    EXPECT_TRUE(q.Enqueue(static_cast<size_t>(r % 2), r));
  }

  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (received.load(std::memory_order_relaxed) < kRounds &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }

  stop.store(true, std::memory_order_release);
  q.NotifyConsumer();
  consumer.join();

  EXPECT_EQ(received.load(), kRounds);
}

KV_TEST_MAIN()
