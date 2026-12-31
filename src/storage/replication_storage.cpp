#include <algorithm>
#include <chrono>
#include <deque>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <vector>

#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "rocksdb/utilities/checkpoint.h"
#include "rocksdb/wal_iterator.h"
#include "rocksdb/write_batch.h"
#include "storage/encoding.h"
#include "storage/rocksdb_store.h"
#include "storage/storage_engine.h"

namespace kvstore::storage {

namespace {

std::vector<rocksdb::ColumnFamilyDescriptor> MakeReadOnlyCfDescriptors() {
  rocksdb::ColumnFamilyOptions cf_opts;
  return {
      {rocksdb::kDefaultColumnFamilyName, cf_opts},
      {kMetadataColumnFamily, cf_opts},
      {kZSetScoreColumnFamily, cf_opts},
      {kReplicationColumnFamily, cf_opts},
  };
}

StorageStatus ReadExactCheckpointSeq(const std::string& dir, uint64_t* exact_seq) {
  rocksdb::DBOptions ro_opts;
  ro_opts.create_if_missing = false;
  auto cf_descs = MakeReadOnlyCfDescriptors();
  std::vector<rocksdb::ColumnFamilyHandle*> handles;
  std::unique_ptr<rocksdb::DB> ro_db;
  rocksdb::Status s = rocksdb::DB::OpenForReadOnly(ro_opts, dir, cf_descs, &handles, &ro_db, false);
  if (!s.ok()) {
    return StorageStatus::IoError("OpenForReadOnly failed on checkpoint: " + s.ToString());
  }
  if (exact_seq) {
    *exact_seq = ro_db->GetLatestSequenceNumber();
  }
  for (auto* h : handles) {
    ro_db->DestroyColumnFamilyHandle(h);
  }
  ro_db.reset();
  return StorageStatus::Ok();
}

bool ComputeFileCrc32(const std::filesystem::path& path, uint64_t* size_out, uint32_t* crc_out) {
  std::ifstream ifs(path, std::ios::binary);
  if (!ifs.is_open()) return false;
  char buf[64 * 1024];
  uint32_t crc = 0;
  uint64_t total = 0;
  while (ifs) {
    ifs.read(buf, sizeof(buf));
    std::streamsize n = ifs.gcount();
    if (n > 0) {
      crc = Crc32(std::string_view(buf, static_cast<size_t>(n)), crc);
      total += static_cast<uint64_t>(n);
    }
  }
  if (ifs.bad()) return false;
  if (size_out) *size_out = total;
  if (crc_out) *crc_out = crc;
  return true;
}

// Extracts ALL logical WalOps from a RocksDB WAL WriteBatch.
// Note: RocksDB WriteThread group-commits concurrent WriteBatches from multiple ShardExecutor
// threads into a single WAL BatchResult, so one WriteBatch may contain multiple PutLogData blobs.
// Because WriteBatchWithOp appends PutLogData after each logical op's Put/Delete mutations, each
// LogData cleanly delimits one logical WalOp and its exact sequence range.
class WalOpExtractorHandler final : public rocksdb::WriteBatch::Handler {
 public:
  WalOpExtractorHandler(uint64_t base_seq, uint32_t metadata_cf_id)
      : cur_seq_(base_seq), op_start_seq_(base_seq), metadata_cf_id_(metadata_cf_id) {}

  void LogData(const rocksdb::Slice& blob) override {
    const std::string_view blob_sv(blob.data(), blob.size());
    uint64_t compact_ts_ms = 0;
    if (DecodeCompactSetLogData(blob_sv, &compact_ts_ms)) {
      if (has_meta_put_ && cur_seq_ == op_start_seq_ + 1 && last_meta_put_seq_ == op_start_seq_) {
        WalEntry entry;
        if (DecodeCompactSetWalOp(
                blob_sv, std::string_view(last_meta_key_.data(), last_meta_key_.size()),
                std::string_view(last_meta_val_.data(), last_meta_val_.size()), &entry.op)) {
          entry.seq_start = op_start_seq_;
          entry.seq_end = op_start_seq_;
          entries_.push_back(std::move(entry));
          op_start_seq_ = cur_seq_;
          has_meta_put_ = false;
        }
      }
      return;
    }

    WalOp decoded;
    if (!DecodeWalOp(blob_sv, &decoded)) {
      return;
    }
    WalEntry entry;
    entry.seq_start = op_start_seq_;
    entry.seq_end = (cur_seq_ > op_start_seq_) ? (cur_seq_ - 1) : op_start_seq_;
    entry.op = std::move(decoded);
    entries_.push_back(std::move(entry));
    op_start_seq_ = cur_seq_;
    has_meta_put_ = false;
  }

  rocksdb::Status PutCF(uint32_t cf_id, const rocksdb::Slice& key,
                        const rocksdb::Slice& value) override {
    if (cf_id == metadata_cf_id_) {
      has_meta_put_ = true;
      last_meta_put_seq_ = cur_seq_;
      last_meta_key_ = key;
      last_meta_val_ = value;
    }
    ++cur_seq_;
    return rocksdb::Status::OK();
  }

  rocksdb::Status DeleteCF(uint32_t /*cf_id*/, const rocksdb::Slice& /*key*/) override {
    ++cur_seq_;
    return rocksdb::Status::OK();
  }

  rocksdb::Status SingleDeleteCF(uint32_t /*cf_id*/, const rocksdb::Slice& /*key*/) override {
    ++cur_seq_;
    return rocksdb::Status::OK();
  }

  rocksdb::Status DeleteRangeCF(uint32_t /*cf_id*/, const rocksdb::Slice& /*begin_key*/,
                                const rocksdb::Slice& /*end_key*/) override {
    ++cur_seq_;
    return rocksdb::Status::OK();
  }

  rocksdb::Status MergeCF(uint32_t /*cf_id*/, const rocksdb::Slice& /*key*/,
                          const rocksdb::Slice& /*value*/) override {
    ++cur_seq_;
    return rocksdb::Status::OK();
  }

  void Finalize(uint64_t batch_end_seq) {
    if (cur_seq_ > op_start_seq_ || entries_.empty()) {
      WalEntry noop;
      noop.seq_start = op_start_seq_;
      noop.seq_end = batch_end_seq;
      noop.op = WalOp{};
      noop.op.type = WalOpType::kNoOp;
      entries_.push_back(std::move(noop));
    }
  }

  std::vector<WalEntry>& entries() noexcept { return entries_; }

 private:
  uint64_t cur_seq_{0};
  uint64_t op_start_seq_{0};
  uint32_t metadata_cf_id_{0};
  bool has_meta_put_{false};
  uint64_t last_meta_put_seq_{0};
  rocksdb::Slice last_meta_key_;
  rocksdb::Slice last_meta_val_;
  std::vector<WalEntry> entries_;
};

}  // namespace

struct WalStream::Impl {
  const StorageEngine::Impl* store{nullptr};
  uint64_t expected_next_seq{1};
  std::deque<WalEntry> pending_entries;
  std::unique_ptr<rocksdb::TransactionLogIterator> iter;

  StorageStatus RebuildIteratorUnlocked(bool* gap_detected) {
    iter.reset();
    const uint64_t latest = store->db->GetLatestSequenceNumber();
    if (expected_next_seq > latest + 1) {
      *gap_detected = true;
      return StorageStatus::Ok();
    }
    if (expected_next_seq == latest + 1) {
      return StorageStatus::Ok();
    }

    rocksdb::Status s = store->db->GetUpdatesSince(expected_next_seq, &iter);
    if (!s.ok() || !iter || !iter->Valid()) {
      *gap_detected = true;
      iter.reset();
      return StorageStatus::Ok();
    }
    return StorageStatus::Ok();
  }

  // Pulls one contiguous RocksDB WriteBatch into `pending_entries` and advances expected_next_seq.
  StorageStatus PullNextBatchUnlocked(bool* pulled, bool* gap_detected) {
    *pulled = false;
    *gap_detected = false;

    if (!iter) {
      StorageStatus s = RebuildIteratorUnlocked(gap_detected);
      if (!s.ok() || *gap_detected || !iter) return s;
    }

    if (!iter->Valid()) {
      if (iter->status().ok()) {
        iter->Next();
      }
      if (!iter->Valid()) {
        const bool run_ended = !iter->status().ok();
        const uint64_t latest = store->db->GetLatestSequenceNumber();
        if (run_ended || latest >= expected_next_seq) {
          StorageStatus s = RebuildIteratorUnlocked(gap_detected);
          if (!s.ok() || *gap_detected || !iter) return s;
        } else {
          return StorageStatus::Ok();
        }
      }
    }

    if (!iter->Valid()) {
      if (store->db->GetLatestSequenceNumber() >= expected_next_seq) {
        *gap_detected = true;
      }
      return StorageStatus::Ok();
    }

    rocksdb::BatchResult br = iter->GetBatch();
    if (!br.writeBatchPtr) {
      return StorageStatus::IoError("null WriteBatch in WAL iterator");
    }
    // Always enforce strict sequence continuity on every batch (never silently skip WAL holes).
    if (br.sequence != expected_next_seq) {
      *gap_detected = true;
      iter.reset();
      return StorageStatus::Ok();
    }

    const uint64_t count = br.writeBatchPtr->Count();
    const uint64_t batch_end_seq = (count > 0) ? (br.sequence + count - 1) : br.sequence;
    WalOpExtractorHandler handler(br.sequence, store->metadata_cf_id);
    rocksdb::Status is = br.writeBatchPtr->Iterate(&handler);
    if (!is.ok()) {
      return StorageStatus::IoError("failed to iterate WAL WriteBatch: " + is.ToString());
    }
    handler.Finalize(batch_end_seq);

    for (auto& entry : handler.entries()) {
      pending_entries.push_back(std::move(entry));
    }
    expected_next_seq = (count > 0) ? (br.sequence + count) : (br.sequence + 1);
    iter->Next();
    *pulled = !pending_entries.empty();
    return StorageStatus::Ok();
  }
};

WalStream::WalStream(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}

WalStream::~WalStream() = default;

StorageStatus WalStream::NextBatch(WalEntry* out, bool* has_entry, bool* gap_detected) {
  if (!out || !has_entry || !gap_detected) {
    return StorageStatus::InvalidArgument("WalStream::NextBatch output pointer is null");
  }
  *has_entry = false;
  *gap_detected = false;

  if (!impl_->pending_entries.empty()) {
    *out = std::move(impl_->pending_entries.front());
    impl_->pending_entries.pop_front();
    *has_entry = true;
    return StorageStatus::Ok();
  }

  auto lk = impl_->store->db_mu.LockShared();
  if (!impl_->store->db) {
    return StorageStatus::IoError("storage engine is closed");
  }

  bool pulled = false;
  StorageStatus s = impl_->PullNextBatchUnlocked(&pulled, gap_detected);
  if (!s.ok() || *gap_detected || !pulled) return s;

  *out = std::move(impl_->pending_entries.front());
  impl_->pending_entries.pop_front();
  *has_entry = true;
  return StorageStatus::Ok();
}

std::string StorageEngine::ReplId() const {
  auto lk = impl_->db_mu.LockShared();
  return impl_->self_repl_id;
}

StorageStatus StorageEngine::ResetReplId() {
  auto lk = impl_->db_mu.LockUnique();
  if (!impl_->db) return StorageStatus::IoError("storage engine is closed");

  std::string fresh = GenerateReplId();
  rocksdb::WriteBatch batch;
  batch.Put(impl_->repl_cf, rocksdb::Slice(kReplSelfIdKey.data(), kReplSelfIdKey.size()), fresh);
  batch.Delete(impl_->repl_cf,
               rocksdb::Slice(kReplReplicaStateKey.data(), kReplReplicaStateKey.size()));

  std::string min_ver_buf;
  EncodeFixed64BE(impl_->version_gen.Current(), &min_ver_buf);
  batch.Put(impl_->repl_cf, rocksdb::Slice(kReplMinVersionKey.data(), kReplMinVersionKey.size()),
            min_ver_buf);

  rocksdb::Status s = impl_->db->Write(rocksdb::WriteOptions(), &batch);
  if (!s.ok()) return StorageStatus::IoError(s.ToString());

  impl_->self_repl_id = std::move(fresh);
  impl_->NotifyWriteCommitted();
  return StorageStatus::Ok();
}

uint64_t StorageEngine::LatestSequenceNumber() const {
  auto lk = impl_->db_mu.LockShared();
  if (!impl_->db) return 0;
  return impl_->db->GetLatestSequenceNumber();
}

StorageStatus StorageEngine::GetReplicaState(ReplicaPersistState* out) const {
  if (!out) return StorageStatus::InvalidArgument("out is null");
  *out = ReplicaPersistState{};

  auto lk = impl_->db_mu.LockShared();
  if (!impl_->db) return StorageStatus::IoError("storage engine is closed");

  std::string raw;
  rocksdb::Status s = impl_->db->Get(
      rocksdb::ReadOptions(), impl_->repl_cf,
      rocksdb::Slice(kReplReplicaStateKey.data(), kReplReplicaStateKey.size()), &raw);
  if (s.IsNotFound()) return StorageStatus::NotFound();
  if (!s.ok()) return StorageStatus::IoError(s.ToString());

  if (!DecodeReplicaPersistState(raw, out)) {
    return StorageStatus::IoError("corrupted replica_state record");
  }
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::ApplyReplicatedOp(const WalOp& op, std::string_view master_repl_id,
                                               uint64_t master_seq_end) {
  auto lk = impl_->db_mu.LockShared();
  if (!impl_->db) return StorageStatus::IoError("storage engine is closed");

  // Advance version_gen BEFORE ReadCompoundForWriteAt so newly created compound keys never
  // allocate a version below the master's timestamp floor.
  if (op.write_ts_ms > 0) {
    const uint64_t ts_us = op.write_ts_ms * 1000ULL;
    impl_->version_gen.AdvanceAtLeast((ts_us << 11U) | 1ULL);
  }

  WriteContext ctx;
  ctx.is_replica_apply = true;
  ctx.override_now_ms = op.write_ts_ms;
  ctx.replica_master_repl_id = master_repl_id;
  ctx.replica_seq_end = master_seq_end;

  StorageStatus s = StorageStatus::Ok();
  switch (op.type) {
    case WalOpType::kSet:
      s = impl_->SetWithExpireAtInternal(op.key, op.value, op.expire_at_ms, op.write_ts_ms, &ctx);
      break;
    case WalOpType::kDel: {
      bool deleted = false;
      s = impl_->DeleteInternal(op.key, &deleted, &ctx);
      break;
    }
    case WalOpType::kPExpireAt: {
      bool updated = false;
      s = impl_->PExpireAtInternal(op.key, op.expire_at_ms, &updated, &ctx);
      break;
    }
    case WalOpType::kIncrBy: {
      int64_t new_val = 0;
      s = impl_->IncrByInternal(op.key, op.delta, &new_val, &ctx);
      break;
    }
    case WalOpType::kHSet: {
      std::vector<FieldValueView> views;
      views.reserve(op.fields.size());
      for (const auto& fv : op.fields) {
        views.push_back(FieldValueView{fv.field, fv.value});
      }
      int64_t added = 0;
      s = impl_->HSetInternal(op.key, views.data(), views.size(), &added, &ctx);
      break;
    }
    case WalOpType::kHDel: {
      int64_t removed = 0;
      s = impl_->RemoveCompoundSubkeysInternal(op.key, KeyType::kHash, WalOpType::kHDel, op.items,
                                               &removed, &ctx);
      break;
    }
    case WalOpType::kLPush: {
      int64_t len = 0;
      s = impl_->LPushInternal(op.key, op.items, &len, &ctx);
      break;
    }
    case WalOpType::kRPush: {
      int64_t len = 0;
      s = impl_->RPushInternal(op.key, op.items, &len, &ctx);
      break;
    }
    case WalOpType::kLPop: {
      std::optional<std::string> popped;
      s = impl_->LPopInternal(op.key, &popped, &ctx);
      break;
    }
    case WalOpType::kSAdd: {
      std::vector<std::string_view> views;
      views.reserve(op.items.size());
      for (const auto& m : op.items) {
        views.emplace_back(m);
      }
      int64_t added = 0;
      s = impl_->SAddInternal(op.key, views.data(), views.size(), &added, &ctx);
      break;
    }
    case WalOpType::kSRem: {
      int64_t removed = 0;
      s = impl_->RemoveCompoundSubkeysInternal(op.key, KeyType::kSet, WalOpType::kSRem, op.items,
                                               &removed, &ctx);
      break;
    }
    case WalOpType::kZAdd: {
      int64_t added = 0;
      s = impl_->ZAddInternal(op.key, op.score_members, &added, &ctx);
      break;
    }
    case WalOpType::kZRem: {
      int64_t removed = 0;
      s = impl_->ZRemInternal(op.key, op.items, &removed, &ctx);
      break;
    }
    case WalOpType::kNoOp:
      break;
  }

  if (!s.ok()) return s;

  if (!ctx.batch_committed) {
    return impl_->PersistReplicaStateOnlyUnlocked(master_repl_id, master_seq_end);
  }
  return StorageStatus::Ok();
}

CheckpointSnapshot::~CheckpointSnapshot() noexcept { Reset(); }

CheckpointSnapshot::CheckpointSnapshot(CheckpointSnapshot&& other) noexcept
    : dir_(std::move(other.dir_)), info_(std::move(other.info_)) {
  other.dir_.clear();
  other.info_ = CheckpointInfo{};
}

CheckpointSnapshot& CheckpointSnapshot::operator=(CheckpointSnapshot&& other) noexcept {
  if (this != &other) {
    Reset();
    dir_ = std::move(other.dir_);
    info_ = std::move(other.info_);
    other.dir_.clear();
    other.info_ = CheckpointInfo{};
  }
  return *this;
}

namespace {

void RemoveDirBestEffort(std::string* dir) noexcept {
  if (!dir || dir->empty()) return;
  std::filesystem::path p(std::move(*dir));
  dir->clear();
  std::error_code ec;
  std::filesystem::remove_all(p, ec);
}

}  // namespace

void CheckpointSnapshot::Reset() noexcept {
  RemoveDirBestEffort(&dir_);
  info_ = CheckpointInfo{};
}

CheckpointStaging::~CheckpointStaging() noexcept { Reset(); }

CheckpointStaging::CheckpointStaging(CheckpointStaging&& other) noexcept
    : owner_(other.owner_), dir_(std::move(other.dir_)) {
  other.owner_ = nullptr;
  other.dir_.clear();
}

CheckpointStaging& CheckpointStaging::operator=(CheckpointStaging&& other) noexcept {
  if (this != &other) {
    Reset();
    owner_ = other.owner_;
    dir_ = std::move(other.dir_);
    other.owner_ = nullptr;
    other.dir_.clear();
  }
  return *this;
}

void CheckpointStaging::Reset() noexcept {
  RemoveDirBestEffort(&dir_);
  owner_ = nullptr;
}

StorageStatus CheckpointStaging::CommitSwap(std::string_view master_repl_id, uint64_t expected_seq,
                                            uint64_t master_max_version) {
  if (!Valid()) {
    return StorageStatus::InvalidArgument("invalid CheckpointStaging handle");
  }
  StorageStatus s = owner_->SwapFromStaging(dir_, master_repl_id, expected_seq, master_max_version);
  if (s.ok()) {
    // Staging directory has been atomically promoted to the live DB path; disarm cleanup.
    dir_.clear();
    owner_ = nullptr;
  }
  return s;
}

StorageStatus StorageEngine::CreateCheckpoint(CheckpointSnapshot* out) const {
  if (!out) {
    return StorageStatus::InvalidArgument("invalid CreateCheckpoint output");
  }
  out->Reset();

  auto lk = impl_->db_mu.LockShared();
  if (!impl_->db) return StorageStatus::IoError("storage engine is closed");

  const uint64_t id = impl_->next_transient_id.fetch_add(1, std::memory_order_relaxed);
  const std::string checkpoint_dir =
      impl_->options.db_path + ".checkpoints/ckpt_" + std::to_string(id);

  std::error_code ec;
  std::filesystem::path ckpt_path(checkpoint_dir);
  if (ckpt_path.has_parent_path()) {
    std::filesystem::create_directories(ckpt_path.parent_path(), ec);
    if (ec) {
      return StorageStatus::IoError("failed to create checkpoint parent dir: " + ec.message());
    }
  }
  if (std::filesystem::exists(ckpt_path, ec)) {
    std::filesystem::remove_all(ckpt_path, ec);
  }

  rocksdb::Checkpoint* raw_cp = nullptr;
  rocksdb::Status s = rocksdb::Checkpoint::Create(impl_->db.get(), &raw_cp);
  if (!s.ok()) return StorageStatus::IoError("Checkpoint::Create failed: " + s.ToString());
  std::unique_ptr<rocksdb::Checkpoint> cp(raw_cp);

  s = cp->CreateCheckpoint(checkpoint_dir, /*log_size_for_flush=*/0);
  if (!s.ok()) {
    std::filesystem::remove_all(ckpt_path, ec);
    return StorageStatus::IoError("CreateCheckpoint failed: " + s.ToString());
  }

  uint64_t exact_seq = 0;
  StorageStatus rs = ReadExactCheckpointSeq(checkpoint_dir, &exact_seq);
  if (!rs.ok()) {
    std::filesystem::remove_all(ckpt_path, ec);
    return rs;
  }

  std::vector<CheckpointFile> files;
  for (const auto& entry : std::filesystem::directory_iterator(ckpt_path, ec)) {
    if (ec) {
      std::filesystem::remove_all(ckpt_path, ec);
      return StorageStatus::IoError("failed to list checkpoint dir: " + ec.message());
    }
    if (!entry.is_regular_file()) continue;
    const std::string fname = entry.path().filename().string();
    if (fname == "LOCK" || fname == "LOG" || fname.rfind("LOG.old.", 0) == 0) {
      continue;
    }
    CheckpointFile cf;
    cf.relative_name = fname;
    if (!ComputeFileCrc32(entry.path(), &cf.size_bytes, &cf.crc32)) {
      std::filesystem::remove_all(ckpt_path, ec);
      return StorageStatus::IoError("failed to checksum checkpoint file: " + fname);
    }
    files.push_back(std::move(cf));
  }

  std::sort(files.begin(), files.end(), [](const CheckpointFile& a, const CheckpointFile& b) {
    return a.relative_name < b.relative_name;
  });

  // Floor max_version with master's current wall clock so a restarted master with no new compound
  // keys still gives a lagging replica a safe version floor.
  const uint64_t clock_floor = ((impl_->NowMs() * 1000ULL) << 11U) | 1ULL;
  CheckpointInfo info;
  info.exact_seq = exact_seq;
  info.max_version = std::max(impl_->version_gen.Current(), clock_floor);
  info.files = std::move(files);
  *out = CheckpointSnapshot(checkpoint_dir, std::move(info));
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::BeginCheckpointStaging(CheckpointStaging* out) {
  if (!out) {
    return StorageStatus::InvalidArgument("invalid BeginCheckpointStaging output");
  }
  out->Reset();

  auto lk = impl_->db_mu.LockShared();
  if (!impl_->db) return StorageStatus::IoError("storage engine is closed");

  const uint64_t id = impl_->next_transient_id.fetch_add(1, std::memory_order_relaxed);
  const std::string staging_dir = impl_->options.db_path + ".staging_" + std::to_string(id);

  std::error_code ec;
  std::filesystem::remove_all(staging_dir, ec);
  ec.clear();
  std::filesystem::create_directories(staging_dir, ec);
  if (ec) {
    return StorageStatus::IoError("failed to create staging dir: " + ec.message());
  }

  *out = CheckpointStaging(this, staging_dir);
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::SwapFromStaging(const std::string& staging_dir,
                                             std::string_view master_repl_id, uint64_t expected_seq,
                                             uint64_t master_max_version) {
  if (staging_dir.empty() || master_repl_id.empty()) {
    return StorageStatus::InvalidArgument("invalid SwapFromStaging arguments");
  }

  // Validate staging directory BEFORE touching the live DB.
  uint64_t staged_seq = 0;
  StorageStatus vs = ReadExactCheckpointSeq(staging_dir, &staged_seq);
  if (!vs.ok()) return vs;
  if (staged_seq != expected_seq) {
    return StorageStatus::IoError("checkpoint sequence mismatch: expected " +
                                  std::to_string(expected_seq) + ", got " +
                                  std::to_string(staged_seq));
  }

  const std::string old_path = impl_->options.db_path + ".old";
  std::error_code ec;

  {
    auto lk = impl_->db_mu.LockUnique();
    auto append_rollback_error = [](StorageStatus primary, const StorageStatus& rollback_status) {
      if (!rollback_status.ok()) {
        primary.message += "; rollback reopen failed: " + rollback_status.message;
      }
      return primary;
    };
    auto rollback_to_old = [&]() -> StorageStatus {
      impl_->CloseDbUnlocked();
      std::error_code r_ec;
      std::filesystem::remove_all(impl_->options.db_path, r_ec);
      std::filesystem::rename(old_path, impl_->options.db_path, r_ec);
      if (r_ec) {
        return StorageStatus::IoError("failed to restore old db dir: " + r_ec.message());
      }
      return impl_->OpenDbUnlocked();
    };

    impl_->CloseDbUnlocked();

    std::filesystem::remove_all(old_path, ec);
    ec.clear();
    std::filesystem::rename(impl_->options.db_path, old_path, ec);
    if (ec) {
      StorageStatus rs = impl_->OpenDbUnlocked();
      return append_rollback_error(
          StorageStatus::IoError("failed to move old db dir aside: " + ec.message()), rs);
    }

    std::filesystem::rename(staging_dir, impl_->options.db_path, ec);
    if (ec) {
      std::error_code r_ec;
      std::filesystem::rename(old_path, impl_->options.db_path, r_ec);
      StorageStatus rs =
          r_ec ? StorageStatus::IoError("failed to restore old db dir: " + r_ec.message())
               : impl_->OpenDbUnlocked();
      return append_rollback_error(
          StorageStatus::IoError("failed to install staging db dir: " + ec.message()), rs);
    }

    StorageStatus os = impl_->OpenDbUnlocked();
    if (!os.ok()) {
      StorageStatus rs = rollback_to_old();
      return append_rollback_error(std::move(os), rs);
    }

    if (impl_->db->GetLatestSequenceNumber() != expected_seq) {
      StorageStatus rs = rollback_to_old();
      return append_rollback_error(StorageStatus::IoError("reopened checkpoint sequence mismatch"),
                                   rs);
    }

    impl_->version_gen.AdvanceAtLeast(master_max_version);

    std::string replica_self_id = GenerateReplId();
    ReplicaPersistState st{std::string(master_repl_id), expected_seq};
    std::string encoded_state = EncodeReplicaPersistState(st);
    std::string min_ver_buf;
    EncodeFixed64BE(impl_->version_gen.Current(), &min_ver_buf);

    rocksdb::WriteBatch batch;
    batch.Put(impl_->repl_cf, rocksdb::Slice(kReplSelfIdKey.data(), kReplSelfIdKey.size()),
              replica_self_id);
    batch.Put(impl_->repl_cf,
              rocksdb::Slice(kReplReplicaStateKey.data(), kReplReplicaStateKey.size()),
              encoded_state);
    batch.Put(impl_->repl_cf, rocksdb::Slice(kReplMinVersionKey.data(), kReplMinVersionKey.size()),
              min_ver_buf);

    rocksdb::Status ws = impl_->db->Write(rocksdb::WriteOptions(), &batch);
    if (!ws.ok()) {
      StorageStatus rs = rollback_to_old();
      return append_rollback_error(StorageStatus::IoError(ws.ToString()), rs);
    }
    impl_->self_repl_id = std::move(replica_self_id);
    impl_->last_committed_seq.store(impl_->db->GetLatestSequenceNumber(),
                                    std::memory_order_release);
  }

  std::filesystem::remove_all(old_path, ec);
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::OpenWalStream(uint64_t start_seq, std::unique_ptr<WalStream>* out,
                                           bool* gap_detected) const {
  if (!out || !gap_detected) {
    return StorageStatus::InvalidArgument("OpenWalStream output pointer is null");
  }
  out->reset();
  *gap_detected = false;

  if (start_seq == 0) {
    *gap_detected = true;
    return StorageStatus::Ok();
  }

  auto lk = impl_->db_mu.LockShared();
  if (!impl_->db) return StorageStatus::IoError("storage engine is closed");

  auto stream_impl = std::make_unique<WalStream::Impl>();
  stream_impl->store = impl_.get();
  stream_impl->expected_next_seq = start_seq;

  const uint64_t latest = impl_->db->GetLatestSequenceNumber();
  if (start_seq > latest + 1) {
    *gap_detected = true;
    return StorageStatus::Ok();
  }

  if (start_seq <= latest) {
    bool pulled = false;
    StorageStatus s = stream_impl->PullNextBatchUnlocked(&pulled, gap_detected);
    if (!s.ok() || *gap_detected) return s;
    if (!pulled) {
      *gap_detected = true;
      return StorageStatus::Ok();
    }
  }

  out->reset(new WalStream(std::move(stream_impl)));
  return StorageStatus::Ok();
}

bool StorageEngine::WaitForWriteAfter(uint64_t seq, uint32_t timeout_ms) const {
  if (impl_->last_committed_seq.load(std::memory_order_acquire) > seq) {
    return true;
  }
  struct WaiterGuard {
    std::atomic<uint32_t>& count;
    explicit WaiterGuard(std::atomic<uint32_t>& c) noexcept : count(c) {
      count.fetch_add(1, std::memory_order_seq_cst);
    }
    ~WaiterGuard() noexcept { count.fetch_sub(1, std::memory_order_release); }
  } guard(impl_->write_waiters);

  // Never acquire db_mu inside write_mu (eliminates AB-BA deadlock with CommitWriteBatch).
  // Pair an explicit seq_cst fence with NotifyWriteCommitted's seq_cst fence so Dekker ordering
  // against RocksDB's release/acquire last_published_sequence_ holds under C++17 [atomics.fences].
  std::atomic_thread_fence(std::memory_order_seq_cst);
  if (LatestSequenceNumber() > seq) {
    return true;
  }
  std::unique_lock<std::mutex> lk(impl_->write_mu);
  return impl_->write_cv.wait_for(lk, std::chrono::milliseconds(timeout_ms), [this, seq]() {
    return impl_->last_committed_seq.load(std::memory_order_acquire) > seq;
  });
}

StorageStatus StorageEngine::FlushAll() {
  auto lk = impl_->db_mu.LockShared();
  if (!impl_->db) return StorageStatus::IoError("storage engine is closed");

  rocksdb::FlushOptions fopts;
  fopts.wait = true;
  std::vector<rocksdb::ColumnFamilyHandle*> cfs = {
      impl_->default_cf,
      impl_->metadata_cf,
      impl_->zset_score_cf,
      impl_->repl_cf,
  };
  rocksdb::Status s = impl_->db->Flush(fopts, cfs);
  if (!s.ok()) return StorageStatus::IoError(s.ToString());
  return StorageStatus::Ok();
}

}  // namespace kvstore::storage
