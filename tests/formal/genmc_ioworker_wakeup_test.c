// GenMC weak-memory model verification of IoWorker coalesced wakeup-pipe +
// completion queue handshake (src/server/server.cpp: IoWorker::Wake and
// IoWorker::DispatcherCoroutine):
//
// Producer (RocksDB shard worker posting completion):
//   1. committed[p].store(1, seq_cst)           (MpscBlockQueue::Enqueue)
//   2. if (!wakeup_pending.exchange(true, seq_cst)) -> write 1 byte to pipe
//
// Consumer (IoWorker::DispatcherCoroutine):
//   1. DrainPipe()
//   2. wakeup_pending.store(false, seq_cst)
//   3. atomic_thread_fence(seq_cst)
//   4. TryDequeue() -> committed[p].load(acquire)
//   5. if (wakeup_pending.load(seq_cst)) continue;
//   6. waitRead(pipe)  (blocks up to 50ms if pipe is empty!)
//
// Liveness invariant: If the consumer reaches waitRead(pipe) while at least one
// posted item has NOT been consumed yet, the pipe MUST be non-empty (zero lost
// wakeups / zero 50ms latency stalls).

#include <assert.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>

static _Atomic(uint8_t) g_committed[2];
static _Atomic(bool) g_wakeup_pending;

// Models the non-blocking wakeup pipe protected by kernel pipe lock.
static pthread_mutex_t g_pipe_mu = PTHREAD_MUTEX_INITIALIZER;
static int g_pipe_bytes = 0;

static int g_consumed_count = 0;
static int g_consumer_blocked_on_empty_pipe = 0;

static void signal_pipe(void) {
  pthread_mutex_lock(&g_pipe_mu);
  g_pipe_bytes++;
  pthread_mutex_unlock(&g_pipe_mu);
}

static void drain_pipe(void) {
  pthread_mutex_lock(&g_pipe_mu);
  g_pipe_bytes = 0;
  pthread_mutex_unlock(&g_pipe_mu);
}

static void wake_worker(void) {
  if (!atomic_exchange_explicit(&g_wakeup_pending, true, memory_order_seq_cst)) {
    signal_pipe();
  }
}

static void* producer0_thread(void* arg) {
  (void)arg;
  atomic_store_explicit(&g_committed[0], 1, memory_order_seq_cst);
  wake_worker();
  return NULL;
}

static void* producer1_thread(void* arg) {
  (void)arg;
  atomic_store_explicit(&g_committed[1], 1, memory_order_seq_cst);
  wake_worker();
  return NULL;
}

static void* dispatcher_thread(void* arg) {
  (void)arg;
  // Exact single iteration of IoWorker::DispatcherCoroutine leading to waitRead():
  drain_pipe();
  atomic_store_explicit(&g_wakeup_pending, false, memory_order_seq_cst);
#ifndef MUTATE_MISSING_FENCE
  atomic_thread_fence(memory_order_seq_cst);
#endif

  // Models DrainIncomingAndCompletions() -> MpscBlockQueue::TryDequeue() (acquire load).
  for (int i = 0; i < 2; ++i) {
    if (atomic_load_explicit(&g_committed[i], memory_order_acquire) != 0) {
      g_consumed_count++;
    }
  }

  // Re-check wakeup_pending_ before sleeping on pipe.
  if (atomic_load_explicit(&g_wakeup_pending, memory_order_seq_cst)) {
    return NULL;
  }

  // Entered waitRead(wakeup_fds_[0]): if g_consumed_count < 2, pipe MUST become non-empty.
  if (g_consumed_count < 2) {
    g_consumer_blocked_on_empty_pipe = 1;
  }
  return NULL;
}

int main(void) {
  atomic_init(&g_committed[0], 0);
  atomic_init(&g_committed[1], 0);
  atomic_init(&g_wakeup_pending, false);

  pthread_t t_p0, t_p1, t_disp;
  pthread_create(&t_p0, NULL, producer0_thread, NULL);
  pthread_create(&t_p1, NULL, producer1_thread, NULL);
  pthread_create(&t_disp, NULL, dispatcher_thread, NULL);

  pthread_join(t_p0, NULL);
  pthread_join(t_p1, NULL);
  pthread_join(t_disp, NULL);

  // If dispatcher went to waitRead() with unconsumed completions still pending,
  // there MUST be a wakeup byte in the pipe (otherwise dispatcher stalls for 50ms!).
  if (g_consumer_blocked_on_empty_pipe) {
    assert(g_pipe_bytes > 0);
  }
  return 0;
}
