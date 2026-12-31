#include "server/server.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <cstring>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

#include "co_cond.h"
#include "co_routine.h"
#include "command/dispatcher.h"
#include "protocol/resp.h"
#include "replication/replication_manager.h"
#include "runtime/mpsc_block_queue.h"
#include "task.h"
#include "thread_worker.h"

namespace kvstore::server {

namespace {

bool SetNonBlockAndCloexec(int fd) {
  const int fl = ::fcntl(fd, F_GETFL, 0);
  if (fl < 0) return false;
  const unsigned int new_fl = static_cast<unsigned int>(fl) | static_cast<unsigned int>(O_NONBLOCK);
  if (::fcntl(fd, F_SETFL, static_cast<int>(new_fl)) < 0) return false;

  const int fd_flags = ::fcntl(fd, F_GETFD, 0);
  if (fd_flags < 0) return false;
  const unsigned int new_fd_flags =
      static_cast<unsigned int>(fd_flags) | static_cast<unsigned int>(FD_CLOEXEC);
  return ::fcntl(fd, F_SETFD, static_cast<int>(new_fd_flags)) >= 0;
}

bool CreateWakeupPipe(int fds[2]) {
  if (::pipe(fds) != 0) return false;
  if (!SetNonBlockAndCloexec(fds[0]) || !SetNonBlockAndCloexec(fds[1])) {
    ::close(fds[0]);
    ::close(fds[1]);
    fds[0] = -1;
    fds[1] = -1;
    return false;
  }
  return true;
}

void DrainPipe(int read_fd) {
  char buf[128];
  for (;;) {
    ssize_t n = ::read(read_fd, buf, sizeof(buf));
    if (n <= 0) break;
  }
}

void SignalPipe(int write_fd) {
  char byte = 1;
  ssize_t r = ::write(write_fd, &byte, 1);
  (void)r;
}

int CreateListenSocket(const std::string& host, uint16_t port, uint16_t* bound_port,
                       std::string* err) {
  int fd = ::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
  if (fd < 0) {
    if (err) *err = std::string("socket() failed: ") + std::strerror(errno);
    return -1;
  }
  int reuse = 1;
  ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
  if (!SetNonBlockAndCloexec(fd)) {
    if (err) *err = std::string("fcntl() failed: ") + std::strerror(errno);
    ::close(fd);
    return -1;
  }

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  if (host.empty() || host == "*" || host == "0.0.0.0") {
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
  } else if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1) {
    if (err) *err = "invalid listen host: " + host;
    ::close(fd);
    return -1;
  }

  if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
    if (err) *err = std::string("bind() failed: ") + std::strerror(errno);
    ::close(fd);
    return -1;
  }
  if (::listen(fd, 1024) != 0) {
    if (err) *err = std::string("listen() failed: ") + std::strerror(errno);
    ::close(fd);
    return -1;
  }

  sockaddr_in actual{};
  socklen_t len = sizeof(actual);
  if (::getsockname(fd, reinterpret_cast<sockaddr*>(&actual), &len) == 0 && bound_port) {
    *bound_port = ntohs(actual.sin_port);
  }
  return fd;
}

// Tracks an in-flight RocksDB request (single-key or multi-key scatter-gather)
// owned by a suspended connection coroutine on one IoWorker thread.
struct PendingRequest {
  co::CoCond* cond{nullptr};
  size_t remaining{0};
};

constexpr size_t kServerCacheLine = runtime::MpscBlockQueue<PendingRequest*>::kCacheLine;

std::string GetPeerIp(int fd) {
  sockaddr_in peer{};
  socklen_t len = sizeof(peer);
  if (::getpeername(fd, reinterpret_cast<sockaddr*>(&peer), &len) == 0) {
    char ip_buf[INET_ADDRSTRLEN] = {};
    if (::inet_ntop(AF_INET, &peer.sin_addr, ip_buf, sizeof(ip_buf)) != nullptr) {
      return std::string(ip_buf);
    }
  }
  return "127.0.0.1";
}

class ReplicationControlAdapter final : public command::ReplicationControl {
 public:
  explicit ReplicationControlAdapter(replication::ReplicationManager& repl) : repl_(repl) {}

  bool IsReplica() const noexcept override { return repl_.IsReplica(); }

  std::string FormatInfoReplication() const override { return repl_.FormatInfoReplication(); }

  command::RoleSnapshot GetRoleSnapshot() const override {
    replication::RoleInfo info = repl_.GetRoleInfo();
    command::RoleSnapshot snap;
    snap.is_replica = info.is_replica;
    snap.master_repl_offset = info.master_repl_offset;
    snap.replicas.reserve(info.replicas.size());
    for (auto& peer : info.replicas) {
      snap.replicas.push_back({std::move(peer.ip), peer.port, peer.offset});
    }
    snap.master_host = std::move(info.master_host);
    snap.master_port = info.master_port;
    snap.link_state = std::move(info.link_state);
    snap.slave_repl_offset = info.slave_repl_offset;
    return snap;
  }

  storage::StorageStatus ReplicaOf(std::string_view host, uint16_t port) override {
    return repl_.ReplicaOf(host, port);
  }

  storage::StorageStatus PromoteToMaster() override { return repl_.PromoteToMaster(); }

 private:
  replication::ReplicationManager& repl_;
};

class IoWorker {
 public:
  IoWorker(size_t worker_id, storage::StorageEngine& storage, runtime::ShardExecutor& executor,
           runtime::ShardProducer producer, replication::ReplicationManager* replication,
           std::atomic<size_t>& active_conn_counter, size_t max_connections)
      : worker_id_(worker_id),
        storage_(storage),
        executor_(executor),
        producer_(std::move(producer)),
        replication_(replication),
        active_conn_counter_(active_conn_counter),
        max_connections_(max_connections),
        completions_(executor.ShardCount()) {
    if (replication_) {
      repl_adapter_.emplace(*replication_);
    }
  }

  ~IoWorker() {
    StopAndJoin();
    producer_.Reset();
    CloseWakeupPipe();
  }

  bool Start(std::string* err) {
    if (!CreateWakeupPipe(wakeup_fds_)) {
      if (err) *err = std::string("pipe() failed: ") + std::strerror(errno);
      return false;
    }
    stopping_.store(false, std::memory_order_release);
    dispatcher_done_ = false;
    thread_ = std::thread([this]() { RunThread(); });
    return true;
  }

  void EnqueueClientFd(int fd) {
    {
      std::lock_guard<std::mutex> lk(incoming_mu_);
      if (stopping_.load(std::memory_order_acquire)) {
        ::close(fd);
        return;
      }
      incoming_fds_.push_back(fd);
    }
    Wake();
  }

  // Called by RocksDB shard worker `shard_id` after finishing a task.
  void PostCompletion(size_t shard_id, PendingRequest* req) {
    completions_.Enqueue(shard_id, req);
    Wake();
  }

  void RequestStop() {
    stopping_.store(true, std::memory_order_seq_cst);
    Wake();
  }

  void StopAndJoin() {
    RequestStop();
    if (thread_.joinable()) {
      thread_.join();
    }
  }

 private:
  struct ConnHandle {
    co::FdWatcher watcher;
  };

  void CloseWakeupPipe() {
    if (wakeup_fds_[0] >= 0) {
      ::close(wakeup_fds_[0]);
      wakeup_fds_[0] = -1;
    }
    if (wakeup_fds_[1] >= 0) {
      ::close(wakeup_fds_[1]);
      wakeup_fds_[1] = -1;
    }
  }

  void Wake() {
    if (!wakeup_pending_.exchange(true, std::memory_order_seq_cst)) {
      if (wakeup_fds_[1] >= 0) {
        SignalPipe(wakeup_fds_[1]);
      }
    }
  }

  void RunThread() {
    if (!co::ThreadEnv::Init()) return;
    co::ThreadWorker tw(static_cast<int>(worker_id_));
    thread_worker_ = &tw;

    co::schedule(co::make_task([this]() { DispatcherCoroutine(); }));
    tw.run_loop(false);

    co::co_eventloop(
        [](void* arg) -> int {
          auto* self = static_cast<IoWorker*>(arg);
          self->thread_worker_->run_loop(false);
          if (self->dispatcher_done_ && self->live_conns_.empty()) {
            return -1;
          }
          return 0;
        },
        this);

    thread_worker_ = nullptr;
  }

  void DrainIncomingAndCompletions() {
    // 1. Drain completed RocksDB tasks first so suspended connections unblock immediately.
    PendingRequest* req = nullptr;
    while (completions_.TryDequeue(&req)) {
      if (req && req->remaining > 0) {
        --req->remaining;
        if (req->remaining == 0 && req->cond) {
          req->cond->Signal();
        }
      }
    }

    // 2. Drain newly accepted client fds.
    std::deque<int> accepted;
    {
      std::lock_guard<std::mutex> lk(incoming_mu_);
      accepted.swap(incoming_fds_);
    }
    const bool stopping = stopping_.load(std::memory_order_acquire);
    for (int fd : accepted) {
      if (stopping) {
        ::close(fd);
        continue;
      }
      size_t cur = active_conn_counter_.fetch_add(1, std::memory_order_relaxed) + 1;
      if (cur > max_connections_) {
        active_conn_counter_.fetch_sub(1, std::memory_order_relaxed);
        ::close(fd);
        continue;
      }
      co::schedule(co::make_task([this, fd]() { ConnectionCoroutine(fd); }));
    }

    // 3. If stopping, cancel all idle connection FdWatchers so they unwind immediately.
    if (stopping) {
      for (ConnHandle* ch : live_conns_) {
        ch->watcher.cancel();
      }
    }
  }

  void DispatcherCoroutine() {
    co::FdWatcher wakeup_watcher;
    for (;;) {
      DrainPipe(wakeup_fds_[0]);
      wakeup_pending_.store(false, std::memory_order_seq_cst);
      // Pair with MpscBlockQueue::Enqueue's seq_cst commit store + Wake()'s seq_cst exchange:
      // completions_.TryDequeue() uses acquire loads, so an explicit seq_cst fence is required
      // under C++17/RC11 to prevent StoreLoad reordering and lost wakeups.
      std::atomic_thread_fence(std::memory_order_seq_cst);
      DrainIncomingAndCompletions();

      if (stopping_.load(std::memory_order_acquire) && live_conns_.empty()) {
        // Double-check no incoming fd slipped in right before stopping.
        bool empty_incoming = false;
        {
          std::lock_guard<std::mutex> lk(incoming_mu_);
          empty_incoming = incoming_fds_.empty();
        }
        if (empty_incoming) break;
        continue;
      }

      // Re-check wakeup_pending_ after draining to avoid sleeping with pending work.
      if (wakeup_pending_.load(std::memory_order_seq_cst)) continue;

      short revents = 0;
      wakeup_watcher.waitRead(wakeup_fds_[0], 50, &revents);
    }
    wakeup_watcher.detach();
    dispatcher_done_ = true;
  }

  bool WriteAll(int fd, co::FdWatcher& watcher, const std::string& data) {
    size_t sent = 0;
    while (sent < data.size()) {
      ssize_t n = ::write(fd, data.data() + sent, data.size() - sent);
      if (n > 0) {
        sent += static_cast<size_t>(n);
        continue;
      }
      if (n < 0 && errno == EINTR) continue;
      if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
        if (stopping_.load(std::memory_order_acquire)) return false;
        short revents = 0;
        int rc = watcher.waitWrite(fd, -1, &revents);
        const unsigned int err_mask = static_cast<unsigned int>(POLLERR) |
                                      static_cast<unsigned int>(POLLHUP) |
                                      static_cast<unsigned int>(POLLNVAL);
        if (stopping_.load(std::memory_order_acquire) || rc <= 0 ||
            (static_cast<unsigned int>(revents) & err_mask) != 0U) {
          return false;
        }
        continue;
      }
      return false;
    }
    return true;
  }

  struct ShardRunTaskCtx {
    IoWorker* self{nullptr};
    size_t shard{0};
    command::ShardRunner::ShardFn fn{nullptr};
    void* fn_ctx{nullptr};
    PendingRequest* req{nullptr};
  };

  class IoWorkerShardRunner final : public command::ShardRunner {
   public:
    IoWorkerShardRunner(IoWorker& worker, co::CoCond& reply_cond,
                        std::vector<ShardRunTaskCtx>& task_ctxs)
        : worker_(worker), reply_cond_(reply_cond), task_ctxs_(task_ctxs) {}

    size_t ShardCount() const noexcept override { return worker_.executor_.ShardCount(); }

    size_t ShardForKey(std::string_view key) const noexcept override {
      return worker_.executor_.ShardForKey(key);
    }

    void RunShards(const size_t* shard_ids, size_t count, ShardFn fn, void* ctx,
                   uint8_t* executed_flags) override {
      if (count == 0) return;
      PendingRequest req{&reply_cond_, count};
      for (size_t i = 0; i < count; ++i) {
        const size_t shard = shard_ids[i];
        task_ctxs_[shard] = ShardRunTaskCtx{&worker_, shard, fn, ctx, &req};
        ShardRunTaskCtx* ctx_ptr = &task_ctxs_[shard];
        if (worker_.producer_.Submit(shard, [ctx_ptr]() {
              ctx_ptr->fn(ctx_ptr->fn_ctx, ctx_ptr->shard);
              ctx_ptr->self->PostCompletion(ctx_ptr->shard, ctx_ptr->req);
            })) {
          executed_flags[i] = 1;
        } else {
          executed_flags[i] = 0;
          --req.remaining;
        }
      }
      while (req.remaining > 0) {
        reply_cond_.Timedwait(-1);
      }
    }

    bool IsStopping() const noexcept override {
      return worker_.stopping_.load(std::memory_order_acquire);
    }

   private:
    IoWorker& worker_;
    co::CoCond& reply_cond_;
    std::vector<ShardRunTaskCtx>& task_ctxs_;
  };

  void ConnectionCoroutine(int fd) {
    ConnHandle handle;
    live_conns_.insert(&handle);

    int nodelay = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof(nodelay));

    co::CoCond reply_cond;
    protocol::RespParser parser;
    std::string out_buf;
    char read_buf[16 * 1024];

    const size_t shard_count = executor_.ShardCount();
    std::vector<ShardRunTaskCtx> task_ctxs(shard_count);
    command::CommandPipeline pipeline(storage_, shard_count,
                                      repl_adapter_ ? &*repl_adapter_ : nullptr);
    IoWorkerShardRunner shard_runner(*this, reply_cond, task_ctxs);

    while (!stopping_.load(std::memory_order_acquire)) {
      ssize_t n = ::read(fd, read_buf, sizeof(read_buf));
      if (n > 0) {
        parser.Feed(std::string_view(read_buf, static_cast<size_t>(n)));

        bool protocol_error = false;
        bool handed_off = false;
        bool write_failed = false;

        for (;;) {
          out_buf.clear();
          command::PipelineResult pr = pipeline.Process(parser, shard_runner, &out_buf);
          protocol_error = pr.protocol_error;

          if (pr.has_psync) {
            if (!out_buf.empty()) {
              if (!WriteAll(fd, handle.watcher, out_buf)) {
                write_failed = true;
                break;
              }
              out_buf.clear();
            }
            std::string handoff_err;
            std::string peer_ip = GetPeerIp(fd);
            // Detach fd from libco reactor before transferring socket ownership to FeedSession.
            handle.watcher.detach();
            if (replication_->AcceptReplicaConnection(
                    fd, std::move(peer_ip), std::move(pr.psync.repl_id), pr.psync.next_seq,
                    pr.psync.slave_port, &handoff_err)) {
              handed_off = true;
              break;
            }
            protocol::RespEncoder::AppendError(
                &out_buf, handoff_err.empty() ? "ERR PSYNC rejected" : handoff_err);
          }

          if (!out_buf.empty() && !WriteAll(fd, handle.watcher, out_buf)) {
            write_failed = true;
            break;
          }
          if (protocol_error || stopping_.load(std::memory_order_acquire) || pr.hit_incomplete) {
            break;
          }
        }

        if (handed_off) {
          live_conns_.erase(&handle);
          active_conn_counter_.fetch_sub(1, std::memory_order_relaxed);
          if (stopping_.load(std::memory_order_acquire) && live_conns_.empty()) {
            Wake();
          }
          return;
        }

        if (write_failed || protocol_error) break;
        continue;
      }
      if (n == 0) break;  // Peer closed connection.
      if (errno == EINTR) continue;
      if (errno == EAGAIN || errno == EWOULDBLOCK) {
        short revents = 0;
        int rc = handle.watcher.waitRead(fd, -1, &revents);
        if (stopping_.load(std::memory_order_acquire) || rc <= 0) break;
        const unsigned int err_mask =
            static_cast<unsigned int>(POLLERR) | static_cast<unsigned int>(POLLNVAL);
        if ((static_cast<unsigned int>(revents) & err_mask) != 0U) break;
        continue;
      }
      break;
    }

    handle.watcher.detach();
    ::close(fd);
    live_conns_.erase(&handle);
    active_conn_counter_.fetch_sub(1, std::memory_order_relaxed);
    if (stopping_.load(std::memory_order_acquire) && live_conns_.empty()) {
      Wake();
    }
  }

  // Read-mostly immutable after initialization.
  size_t worker_id_{0};
  storage::StorageEngine& storage_;
  runtime::ShardExecutor& executor_;
  runtime::ShardProducer producer_;
  replication::ReplicationManager* replication_{nullptr};
  std::optional<ReplicationControlAdapter> repl_adapter_;
  std::atomic<size_t>& active_conn_counter_;
  size_t max_connections_{4096};
  int wakeup_fds_[2]{-1, -1};

  // Cross-thread wakeup/stop atomics on dedicated cache line.
  alignas(kServerCacheLine) std::atomic<bool> wakeup_pending_{false};
  std::atomic<bool> stopping_{false};

  // Accept -> IoWorker handoff queue on dedicated cache line.
  alignas(kServerCacheLine) std::mutex incoming_mu_;
  std::deque<int> incoming_fds_;

  // Shard -> IoWorker completion queue.
  alignas(kServerCacheLine) runtime::MpscBlockQueue<PendingRequest*> completions_;

  // Single-thread owned by this IoWorker's thread.
  alignas(kServerCacheLine) co::ThreadWorker* thread_worker_{nullptr};
  bool dispatcher_done_{false};
  std::unordered_set<ConnHandle*> live_conns_;
  std::thread thread_;
};

}  // namespace

struct KvStoreServer::Impl {
  ServerConfig config;
  storage::StorageEngine& storage;
  runtime::ShardExecutor& executor;
  replication::ReplicationManager* replication{nullptr};

  std::atomic<bool> running{false};
  std::atomic<bool> accept_stopping{false};
  std::atomic<size_t> active_conns{0};

  int listen_fd{-1};
  int accept_wakeup_fds[2]{-1, -1};
  uint16_t bound_port{0};

  std::vector<std::unique_ptr<IoWorker>> workers;
  std::thread accept_thread;

  Impl(ServerConfig cfg, storage::StorageEngine& st, runtime::ShardExecutor& ex,
       replication::ReplicationManager* repl)
      : config(std::move(cfg)), storage(st), executor(ex), replication(repl) {}

  void CloseAcceptResources() {
    if (listen_fd >= 0) {
      ::close(listen_fd);
      listen_fd = -1;
    }
    if (accept_wakeup_fds[0] >= 0) {
      ::close(accept_wakeup_fds[0]);
      accept_wakeup_fds[0] = -1;
    }
    if (accept_wakeup_fds[1] >= 0) {
      ::close(accept_wakeup_fds[1]);
      accept_wakeup_fds[1] = -1;
    }
  }

  void RunAcceptThread() {
    size_t next_worker = 0;
    while (!accept_stopping.load(std::memory_order_acquire)) {
      struct pollfd pfds[2]{};
      pfds[0].fd = listen_fd;
      pfds[0].events = POLLIN;
      pfds[1].fd = accept_wakeup_fds[0];
      pfds[1].events = POLLIN;

      const int pr = ::poll(pfds, 2, -1);
      if (pr < 0) {
        if (errno == EINTR) continue;
        break;
      }
      if ((static_cast<unsigned int>(pfds[1].revents) & static_cast<unsigned int>(POLLIN)) != 0U) {
        DrainPipe(accept_wakeup_fds[0]);
      }
      if (accept_stopping.load(std::memory_order_acquire)) break;

      const unsigned int err_mask =
          static_cast<unsigned int>(POLLERR) | static_cast<unsigned int>(POLLNVAL);
      if ((static_cast<unsigned int>(pfds[0].revents) & err_mask) != 0U) break;
      if ((static_cast<unsigned int>(pfds[0].revents) & static_cast<unsigned int>(POLLIN)) == 0U) {
        continue;
      }

      while (!accept_stopping.load(std::memory_order_acquire)) {
        sockaddr_in client_addr{};
        socklen_t len = sizeof(client_addr);
        int cfd = ::accept(listen_fd, reinterpret_cast<sockaddr*>(&client_addr), &len);
        if (cfd >= 0) {
          if (!SetNonBlockAndCloexec(cfd)) {
            ::close(cfd);
            continue;
          }
          workers[next_worker]->EnqueueClientFd(cfd);
          next_worker = (next_worker + 1) % workers.size();
          continue;
        }
        if (errno == EINTR || errno == ECONNABORTED || errno == EPROTO || errno == ECONNRESET) {
          continue;
        }
        if (errno == EMFILE || errno == ENFILE) {
          // Back off briefly under fd exhaustion while remaining wakeable on stop pipe.
          struct pollfd stop_pfd{};
          stop_pfd.fd = accept_wakeup_fds[0];
          stop_pfd.events = POLLIN;
          (void)::poll(&stop_pfd, 1, 10);
          if ((static_cast<unsigned int>(stop_pfd.revents) & static_cast<unsigned int>(POLLIN)) !=
              0U) {
            DrainPipe(accept_wakeup_fds[0]);
          }
          break;
        }
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
          break;
        }
        return;
      }
    }
  }
};

KvStoreServer::KvStoreServer(ServerConfig config, storage::StorageEngine& storage,
                             runtime::ShardExecutor& executor,
                             replication::ReplicationManager* replication)
    : impl_(std::make_unique<Impl>(std::move(config), storage, executor, replication)) {}

KvStoreServer::~KvStoreServer() { Stop(); }

bool KvStoreServer::Start(std::string* error_msg) {
  bool expected = false;
  if (!impl_->running.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
    return true;
  }

  size_t io_count = impl_->config.io_threads > 0 ? impl_->config.io_threads : 1;
  std::vector<runtime::ShardProducer> producers(io_count);
  for (size_t i = 0; i < io_count; ++i) {
    if (!impl_->executor.AcquireProducer(&producers[i])) {
      impl_->running.store(false, std::memory_order_release);
      if (error_msg) {
        *error_msg = "insufficient ShardExecutor producer slots for io_threads";
      }
      return false;
    }
  }

  impl_->listen_fd =
      CreateListenSocket(impl_->config.host, impl_->config.port, &impl_->bound_port, error_msg);
  if (impl_->listen_fd < 0) {
    impl_->running.store(false, std::memory_order_release);
    return false;
  }
  if (!CreateWakeupPipe(impl_->accept_wakeup_fds)) {
    if (error_msg) *error_msg = std::string("pipe() failed: ") + std::strerror(errno);
    impl_->CloseAcceptResources();
    impl_->running.store(false, std::memory_order_release);
    return false;
  }

  impl_->workers.clear();
  impl_->workers.reserve(io_count);
  for (size_t i = 0; i < io_count; ++i) {
    auto worker = std::make_unique<IoWorker>(i, impl_->storage, impl_->executor,
                                             std::move(producers[i]), impl_->replication,
                                             impl_->active_conns, impl_->config.max_connections);
    if (!worker->Start(error_msg)) {
      for (auto& w : impl_->workers) w->StopAndJoin();
      impl_->workers.clear();
      impl_->CloseAcceptResources();
      impl_->running.store(false, std::memory_order_release);
      return false;
    }
    impl_->workers.push_back(std::move(worker));
  }

  impl_->accept_stopping.store(false, std::memory_order_release);
  impl_->accept_thread = std::thread([this]() { impl_->RunAcceptThread(); });
  return true;
}

void KvStoreServer::Stop() {
  if (!impl_->running.exchange(false, std::memory_order_acq_rel)) {
    return;
  }

  // 1. Stop accept loop first so no new connections arrive.
  impl_->accept_stopping.store(true, std::memory_order_release);
  if (impl_->accept_wakeup_fds[1] >= 0) {
    SignalPipe(impl_->accept_wakeup_fds[1]);
  }
  if (impl_->accept_thread.joinable()) {
    impl_->accept_thread.join();
  }
  impl_->CloseAcceptResources();

  // 2. Stop all IoWorkers and wait for in-flight RocksDB replies to finish before returning.
  for (auto& w : impl_->workers) {
    w->RequestStop();
  }
  for (auto& w : impl_->workers) {
    w->StopAndJoin();
  }
  impl_->workers.clear();
}

uint16_t KvStoreServer::BoundPort() const noexcept { return impl_->bound_port; }

}  // namespace kvstore::server
