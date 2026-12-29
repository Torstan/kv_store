#include "server/server.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cctype>
#include <cerrno>
#include <charconv>
#include <cstring>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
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

#if defined(__aarch64__) || defined(__arm64__)
constexpr size_t kServerCacheLine = 128;
#else
constexpr size_t kServerCacheLine = 64;
#endif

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

bool EqualsIgnoreCaseAscii(std::string_view a, std::string_view b) {
  if (a.size() != b.size()) return false;
  for (size_t i = 0; i < a.size(); ++i) {
    if (std::toupper(static_cast<unsigned char>(a[i])) !=
        std::toupper(static_cast<unsigned char>(b[i]))) {
      return false;
    }
  }
  return true;
}

bool ParseUint64Strict(std::string_view s, uint64_t* out) {
  if (s.empty() || !out) return false;
  uint64_t v = 0;
  auto res = std::from_chars(s.data(), s.data() + s.size(), v);
  if (res.ec != std::errc{} || res.ptr != s.data() + s.size()) return false;
  *out = v;
  return true;
}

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

class IoWorker {
 public:
  IoWorker(size_t worker_id, storage::StorageEngine& storage, runtime::ShardExecutor& executor,
           replication::ReplicationManager* replication, std::atomic<size_t>& active_conn_counter,
           size_t max_connections)
      : worker_id_(worker_id),
        storage_(storage),
        executor_(executor),
        replication_(replication),
        active_conn_counter_(active_conn_counter),
        max_connections_(max_connections),
        completions_(executor.ShardCount()) {}

  ~IoWorker() {
    StopAndJoin();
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

  void ExecuteAdminCommand(const protocol::CommandArgs& cmd, std::string* out_buf) {
    if (!replication_) {
      protocol::RespEncoder::AppendError(out_buf, "ERR replication is not enabled");
      return;
    }
    if (EqualsIgnoreCaseAscii(cmd.args[0], "INFO")) {
      if (cmd.args.size() == 1 || EqualsIgnoreCaseAscii(cmd.args[1], "replication") ||
          EqualsIgnoreCaseAscii(cmd.args[1], "all") ||
          EqualsIgnoreCaseAscii(cmd.args[1], "default")) {
        protocol::RespEncoder::AppendBulkString(out_buf, replication_->FormatInfoReplication());
      } else {
        protocol::RespEncoder::AppendBulkString(out_buf, "");
      }
      return;
    }
    if (EqualsIgnoreCaseAscii(cmd.args[0], "ROLE")) {
      replication_->FormatRoleReply(out_buf);
      return;
    }
    if (EqualsIgnoreCaseAscii(cmd.args[0], "REPLICAOF") ||
        EqualsIgnoreCaseAscii(cmd.args[0], "SLAVEOF")) {
      if (EqualsIgnoreCaseAscii(cmd.args[1], "NO") && EqualsIgnoreCaseAscii(cmd.args[2], "ONE")) {
        auto s = replication_->PromoteToMaster();
        if (!s.ok()) {
          protocol::RespEncoder::AppendError(out_buf, "ERR " + s.message);
        } else {
          protocol::RespEncoder::AppendSimpleString(out_buf, "OK");
        }
        return;
      }
      uint64_t port = 0;
      if (!ParseUint64Strict(cmd.args[2], &port) || port == 0 || port > 65535) {
        protocol::RespEncoder::AppendError(out_buf, "ERR invalid master port");
        return;
      }
      auto s = replication_->ReplicaOf(cmd.args[1], static_cast<uint16_t>(port));
      if (!s.ok()) {
        protocol::RespEncoder::AppendError(out_buf, "ERR " + s.message);
      } else {
        protocol::RespEncoder::AppendSimpleString(out_buf, "OK");
      }
      return;
    }
    protocol::RespEncoder::AppendError(out_buf, "ERR unsupported admin command");
  }

  struct SingleTaskCtx {
    IoWorker* self{nullptr};
    size_t shard{0};
    const protocol::CommandArgs* cmd{nullptr};
    command::CommandOp op{command::CommandOp::kUnknown};
    std::string* reply{nullptr};
    PendingRequest* req{nullptr};
  };

  struct ShardBatchTaskCtx {
    IoWorker* self{nullptr};
    size_t shard{0};
    const std::vector<command::ShardBatchItem>* items{nullptr};
    PendingRequest* req{nullptr};
  };

  void ExecuteBarrierCommand(const protocol::CommandArgs& cmd, const command::CommandRoute& route,
                             co::CoCond& reply_cond, std::string* out_buf) {
    if (route.kind == command::RouteKind::kError) {
      out_buf->append(route.error_resp);
      return;
    }
    if (route.kind == command::RouteKind::kLocal) {
      command::CommandDispatcher::ExecuteLocal(cmd, out_buf);
      return;
    }
    if (route.kind == command::RouteKind::kAdmin) {
      ExecuteAdminCommand(cmd, out_buf);
      return;
    }
    if (replication_ && replication_->IsReplica() && route.is_write) {
      protocol::RespEncoder::AppendError(out_buf,
                                         "READONLY You can't write against a read only replica.");
      return;
    }

    // Multi-key scatter-gather grouped by shard.
    std::map<size_t, command::MultiKeyShardInput> grouped;
    for (size_t i = 1; i < cmd.args.size(); ++i) {
      const size_t shard = executor_.ShardForKey(cmd.args[i]);
      auto& entry = grouped[shard];
      entry.arg_indices.push_back(i - 1);
      entry.keys.push_back(cmd.args[i]);
    }
    std::vector<command::MultiKeyShardOutput> outputs(grouped.size());
    PendingRequest req{&reply_cond, grouped.size()};
    size_t out_idx = 0;
    for (const auto& entry : grouped) {
      const size_t shard = entry.first;
      const command::MultiKeyShardInput* input_ptr = &entry.second;
      command::MultiKeyShardOutput* output_ptr = &outputs[out_idx++];
      const auto multi_op = route.multi_op;
      if (!executor_.Submit(worker_id_, shard,
                            [this, shard, multi_op, input_ptr, output_ptr, &req]() {
                              command::CommandDispatcher::ExecuteMultiKeyShard(
                                  storage_, multi_op, *input_ptr, output_ptr);
                              PostCompletion(shard, &req);
                            })) {
        --req.remaining;
        protocol::RespEncoder::AppendError(&output_ptr->error_resp, "ERR server is shutting down");
      }
    }
    while (req.remaining > 0) {
      reply_cond.Timedwait(-1);
    }
    command::CommandDispatcher::MergeMultiKeyResults(route.multi_op, cmd.args.size() - 1, outputs,
                                                     out_buf);
  }

  void ExecuteSingleKeyWindow(const std::vector<protocol::CommandArgs>& cmds,
                              const std::vector<command::CommandRoute>& routes, size_t start,
                              size_t end, co::CoCond& reply_cond, std::vector<std::string>& replies,
                              std::vector<std::vector<command::ShardBatchItem>>& shard_buckets,
                              std::vector<ShardBatchTaskCtx>& task_ctxs, std::string* out_buf) {
    const size_t shard_count = shard_buckets.size();
    for (size_t s = 0; s < shard_count; ++s) {
      shard_buckets[s].clear();
    }

    const bool is_replica = replication_ && replication_->IsReplica();
    size_t routed_count = 0;
    size_t single_idx = 0;
    size_t single_shard = 0;

    for (size_t k = start; k < end; ++k) {
      replies[k].clear();
      const auto& route = routes[k];
      if (route.kind == command::RouteKind::kError) {
        replies[k].append(route.error_resp);
        continue;
      }
      if (route.kind == command::RouteKind::kLocal) {
        command::CommandDispatcher::ExecuteLocal(cmds[k], &replies[k]);
        continue;
      }
      if (is_replica && route.is_write) {
        protocol::RespEncoder::AppendError(&replies[k],
                                           "READONLY You can't write against a read only replica.");
        continue;
      }
      const size_t shard = executor_.ShardForKey(cmds[k].args[1]);
      shard_buckets[shard].push_back(command::ShardBatchItem{&cmds[k], route.op, &replies[k]});
      single_idx = k;
      single_shard = shard;
      ++routed_count;
    }

    if (routed_count == 1) {
      PendingRequest req{&reply_cond, 1};
      SingleTaskCtx ctx{
          this, single_shard, &cmds[single_idx], routes[single_idx].op, &replies[single_idx], &req};
      bool submitted = executor_.Submit(worker_id_, single_shard, [ctx_ptr = &ctx]() {
        command::CommandDispatcher::ExecuteSingleKey(ctx_ptr->self->storage_, *ctx_ptr->cmd,
                                                     ctx_ptr->op, ctx_ptr->reply);
        ctx_ptr->self->PostCompletion(ctx_ptr->shard, ctx_ptr->req);
      });
      if (!submitted) {
        protocol::RespEncoder::AppendError(&replies[single_idx], "ERR server is shutting down");
      } else {
        while (req.remaining > 0) {
          reply_cond.Timedwait(-1);
        }
      }
    } else if (routed_count > 1) {
      size_t active_shards = 0;
      for (size_t s = 0; s < shard_count; ++s) {
        if (!shard_buckets[s].empty()) ++active_shards;
      }
      PendingRequest req{&reply_cond, active_shards};
      for (size_t s = 0; s < shard_count; ++s) {
        if (shard_buckets[s].empty()) continue;
        task_ctxs[s] = ShardBatchTaskCtx{this, s, &shard_buckets[s], &req};
        ShardBatchTaskCtx* ctx_ptr = &task_ctxs[s];
        if (!executor_.Submit(worker_id_, s, [ctx_ptr]() {
              command::CommandDispatcher::ExecuteSingleKeyShardBatch(ctx_ptr->self->storage_,
                                                                     *ctx_ptr->items);
              ctx_ptr->self->PostCompletion(ctx_ptr->shard, ctx_ptr->req);
            })) {
          --req.remaining;
          for (const auto& item : shard_buckets[s]) {
            protocol::RespEncoder::AppendError(item.out_resp, "ERR server is shutting down");
          }
        }
      }
      while (req.remaining > 0) {
        reply_cond.Timedwait(-1);
      }
    }

    size_t total_bytes = 0;
    for (size_t k = start; k < end; ++k) {
      total_bytes += replies[k].size();
    }
    if (out_buf->size() + total_bytes > out_buf->capacity()) {
      const size_t grown = out_buf->capacity() * 2;
      const size_t needed = out_buf->size() + total_bytes;
      out_buf->reserve(needed > grown ? needed : grown);
    }
    for (size_t k = start; k < end; ++k) {
      out_buf->append(replies[k]);
    }
  }

  void ConnectionCoroutine(int fd) {
    ConnHandle handle;
    live_conns_.insert(&handle);

    int nodelay = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof(nodelay));

    co::CoCond reply_cond;
    protocol::RespParser parser;
    std::string out_buf;
    char read_buf[16 * 1024];

    constexpr size_t kMaxPipelineBatch = 256;
    std::vector<protocol::CommandArgs> batch_cmds;
    std::vector<command::CommandRoute> batch_routes;
    std::vector<std::string> batch_replies;
    const size_t shard_count = executor_.ShardCount();
    std::vector<std::vector<command::ShardBatchItem>> shard_buckets(shard_count);
    std::vector<ShardBatchTaskCtx> task_ctxs(shard_count);

    while (!stopping_.load(std::memory_order_acquire)) {
      ssize_t n = ::read(fd, read_buf, sizeof(read_buf));
      if (n > 0) {
        parser.Feed(std::string_view(read_buf, static_cast<size_t>(n)));

        bool protocol_error = false;
        bool handed_off = false;
        bool write_failed = false;

        for (;;) {
          out_buf.clear();
          size_t batch_len = 0;
          bool hit_incomplete = false;
          std::string parse_err_resp;

          while (batch_len < kMaxPipelineBatch) {
            if (batch_len == batch_cmds.size()) {
              batch_cmds.emplace_back();
              batch_routes.emplace_back();
              batch_replies.emplace_back();
            }
            std::string err_msg;
            auto st = parser.TryPop(&batch_cmds[batch_len], &err_msg);
            if (st == protocol::ParseStatus::kIncomplete) {
              hit_incomplete = true;
              break;
            }
            if (st == protocol::ParseStatus::kProtocolError) {
              protocol::RespEncoder::AppendError(&parse_err_resp, "ERR " + err_msg);
              protocol_error = true;
              break;
            }
            batch_routes[batch_len] = command::CommandDispatcher::Classify(batch_cmds[batch_len]);
            const bool is_psync = (batch_routes[batch_len].kind == command::RouteKind::kPsync);
            ++batch_len;
            if (is_psync) break;
          }

          if (batch_len == 0 && parse_err_resp.empty()) break;

          size_t idx = 0;
          while (idx < batch_len) {
            const auto kind = batch_routes[idx].kind;
            if (kind == command::RouteKind::kPsync) {
              if (!out_buf.empty()) {
                if (!WriteAll(fd, handle.watcher, out_buf)) {
                  write_failed = true;
                  break;
                }
                out_buf.clear();
              }
              const auto& cmd = batch_cmds[idx];
              if (!replication_) {
                protocol::RespEncoder::AppendError(&out_buf, "ERR replication is not enabled");
                ++idx;
                continue;
              }
              uint64_t next_seq = 0;
              uint64_t slave_port = 0;
              if (!ParseUint64Strict(cmd.args[2], &next_seq) ||
                  (cmd.args.size() == 4 &&
                   (!ParseUint64Strict(cmd.args[3], &slave_port) || slave_port > 65535))) {
                protocol::RespEncoder::AppendError(&out_buf, "ERR invalid PSYNC arguments");
                ++idx;
                continue;
              }
              std::string handoff_err;
              std::string peer_ip = GetPeerIp(fd);
              // Detach fd from libco reactor before transferring socket ownership to FeedSession.
              handle.watcher.detach();
              if (replication_->AcceptReplicaConnection(fd, std::move(peer_ip), cmd.args[1],
                                                        next_seq, static_cast<uint16_t>(slave_port),
                                                        &handoff_err)) {
                handed_off = true;
                break;
              }
              protocol::RespEncoder::AppendError(
                  &out_buf, handoff_err.empty() ? "ERR PSYNC rejected" : handoff_err);
              ++idx;
              continue;
            }
            if (kind == command::RouteKind::kMultiKey || kind == command::RouteKind::kAdmin) {
              ExecuteBarrierCommand(batch_cmds[idx], batch_routes[idx], reply_cond, &out_buf);
              ++idx;
              if (stopping_.load(std::memory_order_acquire)) break;
              continue;
            }

            size_t win_end = idx + 1;
            while (win_end < batch_len) {
              const auto wk = batch_routes[win_end].kind;
              if (wk != command::RouteKind::kSingleKey && wk != command::RouteKind::kLocal &&
                  wk != command::RouteKind::kError) {
                break;
              }
              ++win_end;
            }
            ExecuteSingleKeyWindow(batch_cmds, batch_routes, idx, win_end, reply_cond,
                                   batch_replies, shard_buckets, task_ctxs, &out_buf);
            idx = win_end;
            if (stopping_.load(std::memory_order_acquire)) break;
          }

          if (handed_off || write_failed) break;
          if (!parse_err_resp.empty() && idx == batch_len) {
            out_buf.append(parse_err_resp);
          }
          if (!out_buf.empty() && !WriteAll(fd, handle.watcher, out_buf)) {
            write_failed = true;
            break;
          }
          if (protocol_error || stopping_.load(std::memory_order_acquire) || hit_incomplete) break;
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
  replication::ReplicationManager* replication_{nullptr};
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
    if (!co::ThreadEnv::Init()) return;
    struct AcceptLoopState {
      co::ThreadWorker tw{-1};
      co::FdWatcher accept_watcher;
      bool accept_done{false};
      bool wake_done{false};
    };
    AcceptLoopState state;

    // Monitor shutdown pipe in a sibling coroutine to immediately cancel accept_watcher.
    co::schedule(co::make_task([this, &state]() {
      co::FdWatcher wake_watcher;
      while (!accept_stopping.load(std::memory_order_acquire)) {
        short revents = 0;
        wake_watcher.waitRead(accept_wakeup_fds[0], 50, &revents);
        DrainPipe(accept_wakeup_fds[0]);
      }
      wake_watcher.detach();
      state.accept_watcher.cancel();
      state.wake_done = true;
    }));

    co::schedule(co::make_task([this, &state]() {
      size_t next_worker = 0;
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
          // Back off briefly under fd exhaustion instead of terminating the accept loop.
          short revents = 0;
          state.accept_watcher.waitRead(listen_fd, 10, &revents);
          continue;
        }
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
          short revents = 0;
          int rc = state.accept_watcher.waitRead(listen_fd, 50, &revents);
          if (accept_stopping.load(std::memory_order_acquire)) break;
          if (rc < 0) break;
          continue;
        }
        break;
      }
      state.accept_watcher.detach();
      state.accept_done = true;
    }));

    state.tw.run_loop(false);
    co::co_eventloop(
        [](void* arg) -> int {
          auto* st = static_cast<AcceptLoopState*>(arg);
          st->tw.run_loop(false);
          if (st->accept_done && st->wake_done) {
            return -1;
          }
          return 0;
        },
        &state);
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
  if (io_count > impl_->executor.MaxProducers()) {
    impl_->running.store(false, std::memory_order_release);
    if (error_msg) {
      *error_msg = "io_threads exceeds ShardExecutor::MaxProducers()";
    }
    return false;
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
    auto worker = std::make_unique<IoWorker>(i, impl_->storage, impl_->executor, impl_->replication,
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
