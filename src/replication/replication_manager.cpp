#include "replication/replication_manager.h"

#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "protocol/resp.h"
#include "replication/repl_protocol.h"
#include "storage/encoding.h"
#include "storage/wal_op.h"

namespace kvstore::replication {

namespace {

enum class SlaveLinkState : uint8_t {
  kConnect = 0,
  kSync = 1,
  kConnected = 2,
};

enum class FeedState : uint8_t {
  kFullSync = 0,
  kOnline = 1,
};

int64_t NowSteadyMs() noexcept {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::steady_clock::now().time_since_epoch())
      .count();
}

std::string EncodePsyncCommand(std::string_view repl_id, uint64_t next_seq,
                               uint16_t listening_port) {
  std::string out;
  protocol::RespEncoder::AppendArrayHeader(&out, 4);
  protocol::RespEncoder::AppendBulkString(&out, "PSYNC");
  protocol::RespEncoder::AppendBulkString(&out, repl_id);
  protocol::RespEncoder::AppendBulkString(&out, std::to_string(next_seq));
  protocol::RespEncoder::AppendBulkString(&out, std::to_string(listening_port));
  return out;
}

bool ParseStrictU64(std::string_view s, uint64_t* out) noexcept {
  if (s.empty() || !out) return false;
  uint64_t v = 0;
  auto res = std::from_chars(s.data(), s.data() + s.size(), v);
  if (res.ec != std::errc{} || res.ptr != s.data() + s.size()) return false;
  *out = v;
  return true;
}

std::vector<std::string> SplitSpaces(std::string_view s) {
  std::vector<std::string> parts;
  size_t i = 0;
  while (i < s.size()) {
    while (i < s.size() && s[i] == ' ') ++i;
    if (i >= s.size()) break;
    size_t start = i;
    while (i < s.size() && s[i] != ' ') ++i;
    parts.emplace_back(s.substr(start, i - start));
  }
  return parts;
}

struct ScopedDirCleanup {
  std::filesystem::path dir;
  bool active{true};
  ~ScopedDirCleanup() noexcept {
    if (!active || dir.empty()) return;
    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
  }
};

struct FeedSession {
  uint64_t id{0};
  int fd{-1};
  std::string peer_ip;
  uint16_t slave_port{0};
  std::string slave_repl_id;
  uint64_t requested_next_seq{0};

  std::atomic<bool> stop{false};
  std::atomic<bool> finished{false};
  std::atomic<uint8_t> state{static_cast<uint8_t>(FeedState::kFullSync)};
  std::atomic<uint64_t> ack_offset{0};
  std::atomic<int64_t> last_ack_ms{0};
  std::thread worker;

  ~FeedSession() {
    stop.store(true, std::memory_order_release);
    if (worker.joinable()) worker.join();
    if (fd >= 0) {
      ::close(fd);
      fd = -1;
    }
  }
};

}  // namespace

struct ReplicationManager::Impl {
  ReplicationConfig config;
  storage::StorageEngine& storage;
  runtime::ShardExecutor& executor;

  // Serializes role/lifecycle transitions (Start, Stop, ReplicaOf, PromoteToMaster).
  // Never acquired by FeedSession or RunReplicaLoop threads.
  std::mutex control_mu;

  std::atomic<bool> started{false};
  std::atomic<bool> stopping{false};
  std::atomic<uint16_t> listening_port{6379};
  std::atomic<bool> is_replica{false};

  // Master-side sessions.
  mutable std::mutex sessions_mu;
  std::vector<std::unique_ptr<FeedSession>> sessions;
  std::atomic<uint64_t> next_session_id{1};
  std::atomic<uint64_t> sync_full_count{0};
  std::atomic<uint64_t> sync_partial_ok_count{0};

  // Slave-side state and worker thread.
  mutable std::mutex replica_mu;
  std::condition_variable replica_cv;
  std::mutex apply_mu;
  std::condition_variable apply_cv;
  std::string master_host;
  uint16_t master_port{0};
  std::string connected_master_repl_id;
  std::atomic<uint8_t> link_state{static_cast<uint8_t>(SlaveLinkState::kConnect)};
  std::atomic<bool> sync_in_progress{false};
  std::atomic<uint64_t> slave_repl_offset{0};
  std::atomic<bool> replica_cancel{false};
  std::thread replica_thread;

  Impl(ReplicationConfig cfg, storage::StorageEngine& st, runtime::ShardExecutor& ex)
      : config(std::move(cfg)), storage(st), executor(ex), listening_port(config.listening_port) {
    // Enforce read-only immediately at construction if --replicaof is configured,
    // eliminating any startup write window before Start() runs.
    if (!config.initial_master_host.empty() && config.initial_master_port > 0) {
      is_replica.store(true, std::memory_order_release);
      master_host = config.initial_master_host;
      master_port = config.initial_master_port;
    }
  }

  void ReapFinishedSessionsUnlocked() {
    auto it = sessions.begin();
    while (it != sessions.end()) {
      if ((*it)->finished.load(std::memory_order_acquire)) {
        if ((*it)->worker.joinable()) {
          (*it)->worker.join();
        }
        it = sessions.erase(it);
      } else {
        ++it;
      }
    }
  }

  void StopAllFeedSessions(bool mark_as_replica) {
    std::vector<std::unique_ptr<FeedSession>> to_stop;
    {
      std::lock_guard<std::mutex> lk(sessions_mu);
      if (mark_as_replica) {
        is_replica.store(true, std::memory_order_release);
      }
      to_stop.swap(sessions);
    }
    for (auto& s : to_stop) {
      s->stop.store(true, std::memory_order_release);
    }
    to_stop.clear();
  }

  void StopReplicaThread() {
    {
      std::lock_guard<std::mutex> lk(replica_mu);
      replica_cancel.store(true, std::memory_order_release);
    }
    replica_cv.notify_all();
    if (replica_thread.joinable()) {
      replica_thread.join();
    }
    link_state.store(static_cast<uint8_t>(SlaveLinkState::kConnect), std::memory_order_release);
    sync_in_progress.store(false, std::memory_order_release);
  }

  void StartReplicaThreadLocked() {
    replica_cancel.store(false, std::memory_order_release);
    std::string host = master_host;
    const uint16_t port = master_port;
    replica_thread = std::thread(&Impl::RunReplicaLoop, this, std::move(host), port);
  }

  void WaitBackoff(int* backoff_ms) {
    std::unique_lock<std::mutex> lk(replica_mu);
    replica_cv.wait_for(lk, std::chrono::milliseconds(*backoff_ms), [this]() {
      return replica_cancel.load(std::memory_order_acquire) ||
             stopping.load(std::memory_order_acquire);
    });
    *backoff_ms = std::min(*backoff_ms * 2, 2000);
  }

  // Drain any queued ACK frames from slave without blocking the WAL sender.
  static bool DrainSlaveAcks(FeedSession* sess) {
    for (;;) {
      int pr = PollReadable(sess->fd, 0, sess->stop);
      if (pr < 0) return false;
      if (pr == 0) return true;
      uint8_t frame_type = 0;
      if (!RecvExact(sess->fd, &frame_type, 1, sess->stop, 1000)) return false;
      if (frame_type != static_cast<uint8_t>(FrameType::kAck)) return false;
      uint64_t ack_seq = 0;
      if (!RecvU64FrameBody(sess->fd, &ack_seq, sess->stop)) return false;
      sess->ack_offset.store(ack_seq, std::memory_order_release);
      sess->last_ack_ms.store(NowSteadyMs(), std::memory_order_release);
    }
  }

  bool StreamCheckpointFile(FeedSession* sess, const std::string& dir,
                            const storage::CheckpointFile& cf) {
    FileHeaderFrame hdr{cf.relative_name, cf.size_bytes, cf.crc32};
    if (!SendFileHeader(sess->fd, hdr, sess->stop)) return false;

    const std::filesystem::path full_path = std::filesystem::path(dir) / cf.relative_name;
    std::ifstream ifs(full_path, std::ios::binary);
    if (!ifs.is_open()) return false;

    char buf[64 * 1024];
    uint64_t sent = 0;
    while (sent < cf.size_bytes) {
      if (sess->stop.load(std::memory_order_acquire)) return false;
      const size_t want =
          static_cast<size_t>(std::min<uint64_t>(sizeof(buf), cf.size_bytes - sent));
      ifs.read(buf, static_cast<std::streamsize>(want));
      std::streamsize got = ifs.gcount();
      if (got <= 0) return false;
      if (!SendAll(sess->fd, buf, static_cast<size_t>(got), sess->stop, 10000)) return false;
      sent += static_cast<uint64_t>(got);
    }
    return true;
  }

  void RunFeedSession(FeedSession* sess) {
    struct FinishGuard {
      FeedSession* s;
      ~FinishGuard() noexcept {
        if (s->fd >= 0) {
          ::close(s->fd);
          s->fd = -1;
        }
        s->finished.store(true, std::memory_order_release);
      }
    } finish_guard{sess};

    ConfigureReplicationSocket(sess->fd);
    sess->last_ack_ms.store(NowSteadyMs(), std::memory_order_release);

    const std::string master_id = storage.ReplId();
    std::unique_ptr<storage::WalStream> wal_stream;
    uint64_t last_sent_seq = 0;

    bool try_incremental = (!sess->slave_repl_id.empty() && sess->slave_repl_id == master_id &&
                            sess->requested_next_seq >= 1);
    if (try_incremental) {
      bool gap = false;
      storage::StorageStatus s = storage.OpenWalStream(sess->requested_next_seq, &wal_stream, &gap);
      if (!s.ok() || gap || !wal_stream) {
        try_incremental = false;
        wal_stream.reset();
      }
    }

    if (try_incremental) {
      std::string line = "+CONTINUE " + master_id + "\r\n";
      if (!SendAll(sess->fd, line.data(), line.size(), sess->stop)) return;
      sync_partial_ok_count.fetch_add(1, std::memory_order_relaxed);
      last_sent_seq = sess->requested_next_seq - 1;
      sess->ack_offset.store(last_sent_seq, std::memory_order_release);
      sess->state.store(static_cast<uint8_t>(FeedState::kOnline), std::memory_order_release);
    } else {
      sess->state.store(static_cast<uint8_t>(FeedState::kFullSync), std::memory_order_release);
      sync_full_count.fetch_add(1, std::memory_order_relaxed);
      const std::string ckpt_dir = config.db_path + ".checkpoints/ckpt_" + std::to_string(sess->id);
      ScopedDirCleanup ckpt_cleanup{ckpt_dir, true};

      storage::CheckpointInfo ckpt_info;
      storage::StorageStatus cs = storage.CreateCheckpoint(ckpt_dir, &ckpt_info);
      if (!cs.ok()) {
        std::string err_line = "-ERR checkpoint failed: " + cs.message + "\r\n";
        (void)SendAll(sess->fd, err_line.data(), err_line.size(), sess->stop);
        return;
      }

      std::ostringstream oss;
      oss << "+FULLRESYNC " << master_id << " " << ckpt_info.exact_seq << " "
          << ckpt_info.max_version << " " << ckpt_info.files.size() << "\r\n";
      std::string hdr_line = oss.str();
      if (!SendAll(sess->fd, hdr_line.data(), hdr_line.size(), sess->stop)) return;

      for (const auto& cf : ckpt_info.files) {
        if (!StreamCheckpointFile(sess, ckpt_dir, cf)) return;
      }
      if (!SendU64Frame(sess->fd, FrameType::kFullSyncEnd, ckpt_info.exact_seq, sess->stop)) {
        return;
      }

      uint8_t ack_type = 0;
      if (!RecvExact(sess->fd, &ack_type, 1, sess->stop, 30000)) return;
      if (ack_type != static_cast<uint8_t>(FrameType::kAck)) return;
      uint64_t ack_seq = 0;
      if (!RecvU64FrameBody(sess->fd, &ack_seq, sess->stop)) return;
      if (ack_seq != ckpt_info.exact_seq) return;

      {
        std::error_code ec;
        std::filesystem::remove_all(ckpt_dir, ec);
        ckpt_cleanup.active = false;
      }

      last_sent_seq = ckpt_info.exact_seq;
      sess->ack_offset.store(last_sent_seq, std::memory_order_release);
      sess->last_ack_ms.store(NowSteadyMs(), std::memory_order_release);
      sess->state.store(static_cast<uint8_t>(FeedState::kOnline), std::memory_order_release);

      bool gap = false;
      storage::StorageStatus os = storage.OpenWalStream(ckpt_info.exact_seq + 1, &wal_stream, &gap);
      if (!os.ok() || gap || !wal_stream) {
        (void)SendResyncRequiredFrame(sess->fd, "WAL unavailable after full sync", sess->stop);
        return;
      }
    }

    int64_t last_heartbeat_ms = NowSteadyMs();
    std::string encoded_op;
    while (!sess->stop.load(std::memory_order_acquire) &&
           !stopping.load(std::memory_order_acquire)) {
      if (!DrainSlaveAcks(sess)) return;

      storage::WalEntry entry;
      bool has_entry = false;
      bool gap = false;
      storage::StorageStatus ws = wal_stream->NextBatch(&entry, &has_entry, &gap);
      if (!ws.ok()) return;
      if (gap) {
        (void)SendResyncRequiredFrame(sess->fd, "WAL gap detected", sess->stop);
        return;
      }
      if (has_entry) {
        storage::EncodeWalOp(entry.op, &encoded_op);
        if (!SendWalOpFrame(sess->fd, entry.seq_start, entry.seq_end, encoded_op, sess->stop)) {
          return;
        }
        last_sent_seq = entry.seq_end;
        continue;
      }

      const int64_t now_ms = NowSteadyMs();
      if (now_ms - last_heartbeat_ms >= 200) {
        if (!SendU64Frame(sess->fd, FrameType::kHeartbeat, storage.LatestSequenceNumber(),
                          sess->stop)) {
          return;
        }
        last_heartbeat_ms = now_ms;
      }

      (void)storage.WaitForWriteAfter(last_sent_seq, 50);
    }
  }

  storage::StorageStatus ApplyWalOpOnExecutor(const storage::WalOp& op,
                                              const std::string& master_id, uint64_t seq_end) {
    if (op.type == storage::WalOpType::kNoOp) {
      return storage.ApplyReplicatedOp(op, master_id, seq_end);
    }

    const size_t shard = executor.ShardForKey(op.key);
    bool done = false;
    storage::StorageStatus result = storage::StorageStatus::Ok();

    bool submitted = executor.Submit(config.replica_producer_id, shard,
                                     [this, &op, &master_id, seq_end, &done, &result]() {
                                       result = storage.ApplyReplicatedOp(op, master_id, seq_end);
                                       std::lock_guard<std::mutex> lk(apply_mu);
                                       done = true;
                                       apply_cv.notify_one();
                                     });
    if (!submitted) {
      return storage::StorageStatus::IoError("ShardExecutor is stopping");
    }

    std::unique_lock<std::mutex> lk(apply_mu);
    apply_cv.wait(lk, [&done]() { return done; });
    return result;
  }

  bool ReceiveFullSync(int fd, const std::string& master_id, uint64_t checkpoint_seq,
                       uint64_t master_max_version, size_t file_count) {
    static std::atomic<uint64_t> staging_seq{1};
    const uint64_t nonce = staging_seq.fetch_add(1, std::memory_order_relaxed);
    const std::string staging_dir = config.db_path + ".staging_" + std::to_string(nonce);
    ScopedDirCleanup stage_cleanup{staging_dir, true};

    std::error_code ec;
    std::filesystem::remove_all(staging_dir, ec);
    std::filesystem::create_directories(staging_dir, ec);
    if (ec) return false;

    char buf[64 * 1024];
    for (size_t i = 0; i < file_count; ++i) {
      uint8_t frame_type = 0;
      if (!RecvExact(fd, &frame_type, 1, replica_cancel, 15000)) return false;
      if (frame_type != static_cast<uint8_t>(FrameType::kFileHeader)) return false;

      FileHeaderFrame hdr;
      if (!RecvFileHeaderBody(fd, &hdr, replica_cancel)) return false;

      const std::filesystem::path dst_path = std::filesystem::path(staging_dir) / hdr.relative_name;
      std::ofstream ofs(dst_path, std::ios::binary | std::ios::trunc);
      if (!ofs.is_open()) return false;

      uint64_t remaining = hdr.file_size;
      uint32_t crc = 0;
      while (remaining > 0) {
        const size_t chunk = static_cast<size_t>(std::min<uint64_t>(sizeof(buf), remaining));
        if (!RecvExact(fd, buf, chunk, replica_cancel, 15000)) return false;
        ofs.write(buf, static_cast<std::streamsize>(chunk));
        if (!ofs.good()) return false;
        crc = storage::Crc32(std::string_view(buf, chunk), crc);
        remaining -= chunk;
      }
      ofs.flush();
      if (!ofs.good()) return false;
      ofs.close();
      if (crc != hdr.crc32) return false;
    }

    uint8_t end_type = 0;
    if (!RecvExact(fd, &end_type, 1, replica_cancel, 15000)) return false;
    if (end_type != static_cast<uint8_t>(FrameType::kFullSyncEnd)) return false;
    uint64_t end_seq = 0;
    if (!RecvU64FrameBody(fd, &end_seq, replica_cancel)) return false;
    if (end_seq != checkpoint_seq) return false;

    storage::StorageStatus ss =
        storage.SwapFromCheckpoint(staging_dir, master_id, checkpoint_seq, master_max_version);
    if (!ss.ok()) return false;
    stage_cleanup.active = false;

    {
      std::lock_guard<std::mutex> lk(replica_mu);
      connected_master_repl_id = master_id;
    }
    slave_repl_offset.store(checkpoint_seq, std::memory_order_release);
    sync_in_progress.store(false, std::memory_order_release);
    link_state.store(static_cast<uint8_t>(SlaveLinkState::kConnected), std::memory_order_release);

    return SendU64Frame(fd, FrameType::kAck, checkpoint_seq, replica_cancel);
  }

  void RunReplicaLoop(const std::string& host, uint16_t port) {
    int backoff_ms = 100;
    bool force_full_sync = false;

    while (!replica_cancel.load(std::memory_order_acquire) &&
           !stopping.load(std::memory_order_acquire)) {
      link_state.store(static_cast<uint8_t>(SlaveLinkState::kConnect), std::memory_order_release);
      sync_in_progress.store(false, std::memory_order_release);

      int fd = ConnectTcpWithCancel(host, port, 3000, replica_cancel);
      if (fd < 0) {
        WaitBackoff(&backoff_ms);
        continue;
      }

      struct FdGuard {
        int sock;
        ~FdGuard() noexcept {
          if (sock >= 0) ::close(sock);
        }
      } fd_guard{fd};

      std::string req_repl_id = "?";
      uint64_t req_next_seq = 0;
      if (!force_full_sync) {
        storage::ReplicaPersistState persisted;
        if (storage.GetReplicaState(&persisted).ok() && !persisted.master_repl_id.empty()) {
          req_repl_id = persisted.master_repl_id;
          req_next_seq = persisted.applied_master_seq + 1;
          slave_repl_offset.store(persisted.applied_master_seq, std::memory_order_release);
        }
      }
      force_full_sync = false;

      const std::string psync_wire = EncodePsyncCommand(
          req_repl_id, req_next_seq, listening_port.load(std::memory_order_acquire));
      if (!SendAll(fd, psync_wire.data(), psync_wire.size(), replica_cancel)) {
        WaitBackoff(&backoff_ms);
        continue;
      }

      std::string reply;
      if (!RecvLineCrlf(fd, &reply, 512, replica_cancel, 15000)) {
        WaitBackoff(&backoff_ms);
        continue;
      }

      std::string active_master_id;
      if (reply.rfind("+FULLRESYNC ", 0) == 0) {
        auto parts = SplitSpaces(reply.substr(12));
        if (parts.size() != 4) {
          WaitBackoff(&backoff_ms);
          continue;
        }
        active_master_id = parts[0];
        uint64_t ckpt_seq = 0;
        uint64_t max_ver = 0;
        uint64_t raw_file_count = 0;
        if (!ParseStrictU64(parts[1], &ckpt_seq) || !ParseStrictU64(parts[2], &max_ver) ||
            !ParseStrictU64(parts[3], &raw_file_count)) {
          WaitBackoff(&backoff_ms);
          continue;
        }
        const auto file_count = static_cast<size_t>(raw_file_count);
        link_state.store(static_cast<uint8_t>(SlaveLinkState::kSync), std::memory_order_release);
        sync_in_progress.store(true, std::memory_order_release);
        if (!ReceiveFullSync(fd, active_master_id, ckpt_seq, max_ver, file_count)) {
          WaitBackoff(&backoff_ms);
          continue;
        }
      } else if (reply.rfind("+CONTINUE ", 0) == 0) {
        active_master_id = reply.substr(10);
        if (active_master_id.empty()) {
          WaitBackoff(&backoff_ms);
          continue;
        }
        {
          std::lock_guard<std::mutex> lk(replica_mu);
          connected_master_repl_id = active_master_id;
        }
        sync_in_progress.store(false, std::memory_order_release);
        link_state.store(static_cast<uint8_t>(SlaveLinkState::kConnected),
                         std::memory_order_release);
      } else {
        WaitBackoff(&backoff_ms);
        continue;
      }

      backoff_ms = 100;

      while (!replica_cancel.load(std::memory_order_acquire) &&
             !stopping.load(std::memory_order_acquire)) {
        uint8_t frame_type = 0;
        if (!RecvExact(fd, &frame_type, 1, replica_cancel, 5000)) {
          break;
        }
        if (frame_type == static_cast<uint8_t>(FrameType::kWalOp)) {
          WalOpFrame wf;
          if (!RecvWalOpFrameBody(fd, &wf, replica_cancel)) break;
          storage::WalOp op;
          if (!storage::DecodeWalOp(wf.payload, &op)) break;

          const uint64_t cur_offset = slave_repl_offset.load(std::memory_order_acquire);
          if (wf.seq_end > cur_offset) {
            if (wf.seq_start == 0 || wf.seq_start - 1 != cur_offset) {
              force_full_sync = true;
              break;
            }
            storage::StorageStatus as = ApplyWalOpOnExecutor(op, active_master_id, wf.seq_end);
            if (!as.ok()) break;
            slave_repl_offset.store(wf.seq_end, std::memory_order_release);
          }
          if (!SendU64Frame(fd, FrameType::kAck, slave_repl_offset.load(std::memory_order_acquire),
                            replica_cancel)) {
            break;
          }
        } else if (frame_type == static_cast<uint8_t>(FrameType::kHeartbeat)) {
          uint64_t master_latest = 0;
          if (!RecvU64FrameBody(fd, &master_latest, replica_cancel)) break;
          if (!SendU64Frame(fd, FrameType::kAck, slave_repl_offset.load(std::memory_order_acquire),
                            replica_cancel)) {
            break;
          }
        } else if (frame_type == static_cast<uint8_t>(FrameType::kResyncRequired)) {
          std::string msg;
          (void)RecvResyncRequiredBody(fd, &msg, replica_cancel);
          force_full_sync = true;
          break;
        } else {
          break;
        }
      }
    }

    link_state.store(static_cast<uint8_t>(SlaveLinkState::kConnect), std::memory_order_release);
    sync_in_progress.store(false, std::memory_order_release);
  }
};

ReplicationManager::ReplicationManager(ReplicationConfig config, storage::StorageEngine& storage,
                                       runtime::ShardExecutor& executor)
    : impl_(std::make_unique<Impl>(std::move(config), storage, executor)) {}

ReplicationManager::~ReplicationManager() { Stop(); }

bool ReplicationManager::Start() {
  std::lock_guard<std::mutex> ctrl_lk(impl_->control_mu);
  if (impl_->started.load(std::memory_order_acquire)) {
    return true;
  }
  impl_->stopping.store(false, std::memory_order_release);
  impl_->started.store(true, std::memory_order_release);

  storage::ReplicaPersistState persisted;
  if (impl_->storage.GetReplicaState(&persisted).ok()) {
    impl_->slave_repl_offset.store(persisted.applied_master_seq, std::memory_order_release);
    std::lock_guard<std::mutex> lk(impl_->replica_mu);
    impl_->connected_master_repl_id = persisted.master_repl_id;
  }

  if (impl_->is_replica.load(std::memory_order_acquire)) {
    std::lock_guard<std::mutex> lk(impl_->replica_mu);
    if (!impl_->master_host.empty() && impl_->master_port > 0 &&
        !impl_->replica_thread.joinable()) {
      impl_->StartReplicaThreadLocked();
    }
  }
  return true;
}

void ReplicationManager::Stop() {
  std::lock_guard<std::mutex> ctrl_lk(impl_->control_mu);
  if (!impl_->started.exchange(false, std::memory_order_acq_rel)) {
    return;
  }
  {
    std::lock_guard<std::mutex> lk(impl_->sessions_mu);
    impl_->stopping.store(true, std::memory_order_release);
  }
  impl_->StopReplicaThread();
  impl_->StopAllFeedSessions(/*mark_as_replica=*/false);
}

void ReplicationManager::SetListeningPort(uint16_t port) noexcept {
  impl_->listening_port.store(port, std::memory_order_release);
}

bool ReplicationManager::IsReplica() const noexcept {
  return impl_->is_replica.load(std::memory_order_acquire);
}

storage::StorageStatus ReplicationManager::ReplicaOf(std::string_view host, uint16_t port) {
  if (host.empty() || port == 0) {
    return storage::StorageStatus::InvalidArgument("ERR invalid master host or port");
  }

  std::lock_guard<std::mutex> ctrl_lk(impl_->control_mu);
  {
    std::lock_guard<std::mutex> lk(impl_->replica_mu);
    if (impl_->is_replica.load(std::memory_order_acquire) && impl_->master_host == host &&
        impl_->master_port == port && impl_->replica_thread.joinable()) {
      return storage::StorageStatus::Ok();
    }
  }

  // Atomically mark is_replica = true under sessions_mu and stop all master feed sessions so no
  // new FeedSession can slip in while transitioning to replica.
  impl_->StopAllFeedSessions(/*mark_as_replica=*/true);
  impl_->StopReplicaThread();

  {
    std::lock_guard<std::mutex> lk(impl_->replica_mu);
    impl_->master_host.assign(host.data(), host.size());
    impl_->master_port = port;
    if (impl_->started.load(std::memory_order_acquire) &&
        !impl_->stopping.load(std::memory_order_acquire)) {
      impl_->StartReplicaThreadLocked();
    }
  }
  return storage::StorageStatus::Ok();
}

storage::StorageStatus ReplicationManager::PromoteToMaster() {
  std::lock_guard<std::mutex> ctrl_lk(impl_->control_mu);
  if (!impl_->is_replica.load(std::memory_order_acquire)) {
    // Already master; preserve active repl_id and connected replicas.
    return storage::StorageStatus::Ok();
  }

  impl_->StopReplicaThread();

  storage::StorageStatus s = impl_->storage.ResetReplId();
  if (!s.ok()) return s;

  {
    std::lock_guard<std::mutex> lk(impl_->replica_mu);
    impl_->master_host.clear();
    impl_->master_port = 0;
    impl_->connected_master_repl_id.clear();
  }
  impl_->slave_repl_offset.store(0, std::memory_order_release);
  {
    std::lock_guard<std::mutex> lk(impl_->sessions_mu);
    impl_->is_replica.store(false, std::memory_order_release);
  }
  return storage::StorageStatus::Ok();
}

bool ReplicationManager::AcceptReplicaConnection(int fd, std::string peer_ip,
                                                 std::string slave_repl_id,
                                                 uint64_t requested_next_seq, uint16_t slave_port,
                                                 std::string* err_out) {
  std::lock_guard<std::mutex> lk(impl_->sessions_mu);
  if (impl_->stopping.load(std::memory_order_acquire) ||
      !impl_->started.load(std::memory_order_acquire)) {
    if (err_out) *err_out = "ERR replication manager is not running";
    return false;
  }
  if (impl_->is_replica.load(std::memory_order_acquire)) {
    if (err_out) *err_out = "ERR cannot replicate from a replica";
    return false;
  }

  impl_->ReapFinishedSessionsUnlocked();
  if (impl_->sessions.size() >= impl_->config.max_replicas) {
    if (err_out) *err_out = "ERR max replicas limit reached";
    return false;
  }

  auto sess = std::make_unique<FeedSession>();
  sess->id = impl_->next_session_id.fetch_add(1, std::memory_order_relaxed);
  sess->fd = fd;
  sess->peer_ip = std::move(peer_ip);
  sess->slave_port = slave_port;
  sess->slave_repl_id = std::move(slave_repl_id);
  sess->requested_next_seq = requested_next_seq;

  FeedSession* raw = sess.get();
  sess->worker = std::thread(&Impl::RunFeedSession, impl_.get(), raw);
  impl_->sessions.push_back(std::move(sess));
  return true;
}

std::string ReplicationManager::FormatInfoReplication() const {
  std::ostringstream oss;
  oss << "# Replication\r\n";

  if (!impl_->is_replica.load(std::memory_order_acquire)) {
    oss << "role:master\r\n";

    std::vector<std::string> slave_lines;
    const int64_t now_ms = NowSteadyMs();
    {
      std::lock_guard<std::mutex> lk(impl_->sessions_mu);
      size_t idx = 0;
      for (const auto& s : impl_->sessions) {
        if (s->finished.load(std::memory_order_acquire)) continue;
        const auto st = static_cast<FeedState>(s->state.load(std::memory_order_acquire));
        const int64_t ack_ms = s->last_ack_ms.load(std::memory_order_acquire);
        const int64_t lag_sec = (now_ms > ack_ms) ? ((now_ms - ack_ms) / 1000) : 0;
        std::ostringstream sl;
        sl << "slave" << idx++ << ":ip=" << s->peer_ip << ",port=" << s->slave_port
           << ",state=" << (st == FeedState::kOnline ? "online" : "fullsync")
           << ",offset=" << s->ack_offset.load(std::memory_order_acquire) << ",lag=" << lag_sec
           << "\r\n";
        slave_lines.push_back(sl.str());
      }
    }

    oss << "connected_slaves:" << slave_lines.size() << "\r\n";
    for (const auto& line : slave_lines) {
      oss << line;
    }
    oss << "master_replid:" << impl_->storage.ReplId() << "\r\n";
    oss << "master_repl_offset:" << impl_->storage.LatestSequenceNumber() << "\r\n";
    oss << "sync_full:" << impl_->sync_full_count.load(std::memory_order_relaxed) << "\r\n";
    oss << "sync_partial_ok:" << impl_->sync_partial_ok_count.load(std::memory_order_relaxed)
        << "\r\n";
    return oss.str();
  }

  std::string m_host;
  uint16_t m_port = 0;
  std::string m_repl_id;
  {
    std::lock_guard<std::mutex> lk(impl_->replica_mu);
    m_host = impl_->master_host;
    m_port = impl_->master_port;
    m_repl_id = impl_->connected_master_repl_id;
  }
  const auto st = static_cast<SlaveLinkState>(impl_->link_state.load(std::memory_order_acquire));
  oss << "role:slave\r\n";
  oss << "master_host:" << m_host << "\r\n";
  oss << "master_port:" << m_port << "\r\n";
  oss << "master_link_status:" << (st == SlaveLinkState::kConnected ? "up" : "down") << "\r\n";
  oss << "master_sync_in_progress:"
      << (impl_->sync_in_progress.load(std::memory_order_acquire) ? 1 : 0) << "\r\n";
  oss << "slave_repl_offset:" << impl_->slave_repl_offset.load(std::memory_order_acquire) << "\r\n";
  oss << "slave_read_only:1\r\n";
  oss << "master_replid:" << (m_repl_id.empty() ? impl_->storage.ReplId() : m_repl_id) << "\r\n";
  return oss.str();
}

void ReplicationManager::FormatRoleReply(std::string* out_resp) const {
  if (!out_resp) return;
  if (!impl_->is_replica.load(std::memory_order_acquire)) {
    struct SlaveSnapshot {
      std::string ip;
      uint16_t port{0};
      uint64_t offset{0};
    };
    std::vector<SlaveSnapshot> slaves;
    {
      std::lock_guard<std::mutex> lk(impl_->sessions_mu);
      for (const auto& s : impl_->sessions) {
        if (s->finished.load(std::memory_order_acquire)) continue;
        slaves.push_back(
            {s->peer_ip, s->slave_port, s->ack_offset.load(std::memory_order_acquire)});
      }
    }
    protocol::RespEncoder::AppendArrayHeader(out_resp, 3);
    protocol::RespEncoder::AppendBulkString(out_resp, "master");
    protocol::RespEncoder::AppendInteger(
        out_resp, static_cast<int64_t>(impl_->storage.LatestSequenceNumber()));
    protocol::RespEncoder::AppendArrayHeader(out_resp, slaves.size());
    for (const auto& s : slaves) {
      protocol::RespEncoder::AppendArrayHeader(out_resp, 3);
      protocol::RespEncoder::AppendBulkString(out_resp, s.ip);
      protocol::RespEncoder::AppendBulkString(out_resp, std::to_string(s.port));
      protocol::RespEncoder::AppendBulkString(out_resp, std::to_string(s.offset));
    }
    return;
  }

  std::string m_host;
  uint16_t m_port = 0;
  {
    std::lock_guard<std::mutex> lk(impl_->replica_mu);
    m_host = impl_->master_host;
    m_port = impl_->master_port;
  }
  const auto st = static_cast<SlaveLinkState>(impl_->link_state.load(std::memory_order_acquire));
  const char* state_str = "connect";
  if (st == SlaveLinkState::kSync) {
    state_str = "sync";
  } else if (st == SlaveLinkState::kConnected) {
    state_str = "connected";
  }

  protocol::RespEncoder::AppendArrayHeader(out_resp, 5);
  protocol::RespEncoder::AppendBulkString(out_resp, "slave");
  protocol::RespEncoder::AppendBulkString(out_resp, m_host);
  protocol::RespEncoder::AppendInteger(out_resp, static_cast<int64_t>(m_port));
  protocol::RespEncoder::AppendBulkString(out_resp, state_str);
  protocol::RespEncoder::AppendInteger(
      out_resp, static_cast<int64_t>(impl_->slave_repl_offset.load(std::memory_order_acquire)));
}

}  // namespace kvstore::replication
