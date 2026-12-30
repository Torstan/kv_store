#include "storage/rocksdb_store.h"

#include <sys/stat.h>

#include <algorithm>
#include <chrono>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <random>
#include <unordered_set>
#include <vector>

#include "rocksdb/cache.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/iterator.h"
#include "rocksdb/listener.h"
#include "rocksdb/options.h"
#include "rocksdb/table.h"
#include "rocksdb/write_batch.h"

namespace kvstore::storage {

namespace {

void CleanupTransientDirs(const std::string& db_path) {
  std::error_code ec;
  const std::filesystem::path p(db_path);
  const std::filesystem::path parent = p.has_parent_path() ? p.parent_path() : ".";
  const std::string base = p.filename().string();

  // Crash recovery: if db_path is missing while db_path.old exists, restore db_path.old.
  const std::filesystem::path old_path(db_path + ".old");
  if (!std::filesystem::exists(p, ec) && std::filesystem::exists(old_path, ec)) {
    std::filesystem::rename(old_path, p, ec);
  }
  if (std::filesystem::exists(old_path, ec)) {
    std::filesystem::remove_all(old_path, ec);
  }

  // Clean leftover checkpoint / staging directories from prior runs.
  const std::filesystem::path ckpts_path(db_path + ".checkpoints");
  if (std::filesystem::exists(ckpts_path, ec)) {
    std::filesystem::remove_all(ckpts_path, ec);
  }
  const std::string staging_prefix = base + ".staging_";
  if (std::filesystem::exists(parent, ec) && std::filesystem::is_directory(parent, ec)) {
    for (const auto& entry : std::filesystem::directory_iterator(parent, ec)) {
      if (ec) break;
      const std::string name = entry.path().filename().string();
      if (name.rfind(staging_prefix, 0) == 0) {
        std::filesystem::remove_all(entry.path(), ec);
      }
    }
  }
}

bool ParseWalLogNumber(std::string_view fname, uint64_t* num_out) {
  if (!num_out || fname.size() <= 4) return false;
  if (fname.substr(fname.size() - 4) != ".log") return false;
  return ParseStrictUint64(fname.substr(0, fname.size() - 4), num_out);
}

}  // namespace

// Enforces archived WAL size and TTL budgets immediately after every flush, avoiding
// RocksDB's internal 600-second PurgeObsoleteWALFiles() throttle under write bursts.
class ArchivedWalTrimmer final : public rocksdb::EventListener {
 public:
  ArchivedWalTrimmer(std::string archive_dir, uint64_t wal_ttl_seconds,
                     uint64_t wal_size_limit_bytes)
      : archive_dir_(std::move(archive_dir)),
        wal_ttl_seconds_(wal_ttl_seconds),
        wal_size_limit_bytes_(wal_size_limit_bytes) {}

  void OnFlushCompleted(rocksdb::DB* /*db*/, const rocksdb::FlushJobInfo& /*info*/) override {
    Trim();
  }

  void Trim() {
    if (wal_ttl_seconds_ == 0 && wal_size_limit_bytes_ == 0) return;

    std::lock_guard<std::mutex> lk(mu_);
    std::error_code ec;
    if (!std::filesystem::exists(archive_dir_, ec) ||
        !std::filesystem::is_directory(archive_dir_, ec)) {
      return;
    }

    struct ArchivedLog {
      uint64_t number{0};
      uint64_t size_bytes{0};
      int64_t mtime_sec{0};
      std::filesystem::path path;
    };

    std::vector<ArchivedLog> logs;
    for (const auto& entry : std::filesystem::directory_iterator(archive_dir_, ec)) {
      if (ec) break;
      const std::string fname = entry.path().filename().string();
      uint64_t wal_num = 0;
      if (!ParseWalLogNumber(fname, &wal_num)) continue;
      struct stat st{};
      if (::stat(entry.path().c_str(), &st) != 0 || !S_ISREG(st.st_mode)) continue;
      logs.push_back(ArchivedLog{wal_num, static_cast<uint64_t>(st.st_size),
                                 static_cast<int64_t>(st.st_mtime), entry.path()});
    }
    if (logs.empty()) return;

    std::sort(logs.begin(), logs.end(),
              [](const ArchivedLog& a, const ArchivedLog& b) { return a.number < b.number; });

    const int64_t now_sec = static_cast<int64_t>(std::time(nullptr));
    std::vector<ArchivedLog> surviving;
    surviving.reserve(logs.size());
    uint64_t total_bytes = 0;

    for (auto& log : logs) {
      if (wal_ttl_seconds_ > 0 && now_sec > log.mtime_sec &&
          static_cast<uint64_t>(now_sec - log.mtime_sec) > wal_ttl_seconds_) {
        std::filesystem::remove(log.path, ec);
        ec.clear();
        continue;
      }
      total_bytes += log.size_bytes;
      surviving.push_back(std::move(log));
    }

    if (wal_size_limit_bytes_ == 0 || total_bytes <= wal_size_limit_bytes_) return;

    for (const auto& log : surviving) {
      if (total_bytes <= wal_size_limit_bytes_) break;
      std::filesystem::remove(log.path, ec);
      ec.clear();
      total_bytes = (total_bytes > log.size_bytes) ? (total_bytes - log.size_bytes) : 0;
    }
  }

 private:
  std::string archive_dir_;
  uint64_t wal_ttl_seconds_{0};
  uint64_t wal_size_limit_bytes_{0};
  std::mutex mu_;
};

void EncodeCompactSetLogData(uint64_t write_ts_ms, char out[kCompactSetLogBytes]) {
  std::memcpy(out, kCompactSetLogMagic.data(), kCompactSetLogMagic.size());
  out[4] = static_cast<char>(kCompactSetLogVersion);
  for (size_t i = 0; i < 8; ++i) {
    out[5 + i] = static_cast<char>((write_ts_ms >> ((7U - i) * 8U)) & 0xFFU);
  }
}

bool DecodeCompactSetLogData(std::string_view blob, uint64_t* write_ts_ms) {
  if (!write_ts_ms || blob.size() != kCompactSetLogBytes) return false;
  if (blob.substr(0, kCompactSetLogMagic.size()) != kCompactSetLogMagic) return false;
  if (static_cast<uint8_t>(blob[4]) != kCompactSetLogVersion) return false;
  return DecodeFixed64BE(blob.substr(5, 8), write_ts_ms);
}

std::string NormalizeDbPath(std::string path) {
  while (path.size() > 1 && path.back() == '/') {
    path.pop_back();
  }
  return path;
}

void CleanupTransientDirsOnOpen(const std::string& db_path) { CleanupTransientDirs(db_path); }

std::string EncodeReplicaPersistState(const ReplicaPersistState& state) {
  std::string out;
  out.reserve(4 + state.master_repl_id.size() + 8);
  EncodeFixed32BE(static_cast<uint32_t>(state.master_repl_id.size()), &out);
  out.append(state.master_repl_id.data(), state.master_repl_id.size());
  EncodeFixed64BE(state.applied_master_seq, &out);
  return out;
}

bool DecodeReplicaPersistState(std::string_view raw, ReplicaPersistState* out) {
  if (!out || raw.size() < 12) return false;
  uint32_t id_len = 0;
  if (!DecodeFixed32BE(raw.substr(0, 4), &id_len)) return false;
  if (raw.size() != 4 + static_cast<size_t>(id_len) + 8) return false;
  uint64_t seq = 0;
  if (!DecodeFixed64BE(raw.substr(4 + id_len, 8), &seq)) return false;
  out->master_repl_id.assign(raw.data() + 4, id_len);
  out->applied_master_seq = seq;
  return true;
}

std::string GenerateReplId() {
  static constexpr char kHex[] = "0123456789abcdef";
  std::random_device rd;
  const uint64_t now_ns =
      static_cast<uint64_t>(std::chrono::high_resolution_clock::now().time_since_epoch().count());
  std::seed_seq seed{rd(), rd(), static_cast<uint32_t>(now_ns),
                     static_cast<uint32_t>(now_ns >> 32U)};
  std::mt19937_64 rng(seed);

  std::string id;
  id.reserve(40);
  for (unsigned int i = 0; i < 5U; ++i) {
    uint64_t v = rng();
    for (unsigned int j = 0; j < 8U; ++j) {
      id.push_back(kHex[(v >> (j * 4U)) & 0x0FU]);
    }
  }
  return id;
}

StorageEngine::Impl::~Impl() { CloseDbUnlocked(); }

void StorageEngine::Impl::CloseDbUnlocked() {
  if (db) {
    if (repl_cf) {
      db->DestroyColumnFamilyHandle(repl_cf);
      repl_cf = nullptr;
    }
    if (zset_score_cf) {
      db->DestroyColumnFamilyHandle(zset_score_cf);
      zset_score_cf = nullptr;
    }
    if (metadata_cf) {
      db->DestroyColumnFamilyHandle(metadata_cf);
      metadata_cf = nullptr;
    }
    if (default_cf) {
      db->DestroyColumnFamilyHandle(default_cf);
      default_cf = nullptr;
    }
    db.reset();
  }
  metadata_cf_id = 0;
  wal_trimmer.reset();
}

void StorageEngine::Impl::NotifyWriteCommitted() {
  // Pair with WaitForWriteAfter's seq_cst waiter increment so writers pay zero mutex/CAS
  // overhead when no replica FeedSession is waiting, while never missing a wakeup.
  std::atomic_thread_fence(std::memory_order_seq_cst);
  if (write_waiters.load(std::memory_order_acquire) == 0) {
    return;
  }
  const uint64_t latest = db ? db->GetLatestSequenceNumber() : 0;
  uint64_t cur = last_committed_seq.load(std::memory_order_relaxed);
  while (cur < latest && !last_committed_seq.compare_exchange_weak(
                             cur, latest, std::memory_order_release, std::memory_order_relaxed)) {
  }
  {
    std::lock_guard<std::mutex> lk(write_mu);
  }
  write_cv.notify_all();
}

StorageStatus StorageEngine::Impl::OpenDbUnlocked() {
  rocksdb::DBOptions db_opts;
  db_opts.create_if_missing = true;
  db_opts.create_missing_column_families = true;
  db_opts.atomic_flush = true;
  db_opts.WAL_ttl_seconds = options.wal_ttl_seconds;
  db_opts.WAL_size_limit_MB = options.wal_size_limit_mb;
  db_opts.max_background_jobs = 4;

  constexpr uint64_t kDefaultMaxTotalWalMb = 128;
  const uint64_t live_wal_cap_mb =
      (options.wal_size_limit_mb > 0 && options.wal_size_limit_mb < kDefaultMaxTotalWalMb)
          ? options.wal_size_limit_mb
          : kDefaultMaxTotalWalMb;
  db_opts.max_total_wal_size = live_wal_cap_mb * 1024ULL * 1024ULL;

  std::shared_ptr<ArchivedWalTrimmer> trimmer;
  if (options.wal_size_limit_mb > 0 || options.wal_ttl_seconds > 0) {
    const uint64_t limit_bytes = (options.wal_size_limit_mb > (UINT64_MAX / (1024ULL * 1024ULL)))
                                     ? UINT64_MAX
                                     : (options.wal_size_limit_mb * 1024ULL * 1024ULL);
    trimmer = std::make_shared<ArchivedWalTrimmer>(options.db_path + "/archive",
                                                   options.wal_ttl_seconds, limit_bytes);
    db_opts.listeners.push_back(trimmer);
  }

  rocksdb::BlockBasedTableOptions table_opts;
  table_opts.block_size = 16 * 1024;
  table_opts.filter_policy.reset(rocksdb::NewBloomFilterPolicy(10, false));
  table_opts.cache_index_and_filter_blocks = true;
  table_opts.pin_l0_filter_and_index_blocks_in_cache = true;
  if (options.block_cache_mb > 0) {
    const uint64_t cache_bytes = (options.block_cache_mb > (UINT64_MAX / (1024ULL * 1024ULL)))
                                     ? UINT64_MAX
                                     : (options.block_cache_mb * 1024ULL * 1024ULL);
    table_opts.block_cache = rocksdb::NewLRUCache(static_cast<size_t>(cache_bytes));
  }

  rocksdb::ColumnFamilyOptions cf_opts;
  cf_opts.table_factory.reset(rocksdb::NewBlockBasedTableFactory(table_opts));
  std::vector<rocksdb::ColumnFamilyDescriptor> cf_descs = {
      {rocksdb::kDefaultColumnFamilyName, cf_opts},
      {kMetadataColumnFamily, cf_opts},
      {kZSetScoreColumnFamily, cf_opts},
      {kReplicationColumnFamily, cf_opts},
  };

  std::vector<rocksdb::ColumnFamilyHandle*> handles;
  std::unique_ptr<rocksdb::DB> opened_db;
  rocksdb::Status s = rocksdb::DB::Open(db_opts, options.db_path, cf_descs, &handles, &opened_db);
  if (!s.ok()) {
    return StorageStatus::IoError(s.ToString());
  }

  db = std::move(opened_db);
  default_cf = handles[0];
  metadata_cf = handles[1];
  zset_score_cf = handles[2];
  repl_cf = handles[3];
  metadata_cf_id = metadata_cf->GetID();
  wal_trimmer = std::move(trimmer);

  // Load or initialize self_repl_id.
  std::string stored_id;
  rocksdb::Status id_s =
      db->Get(rocksdb::ReadOptions(), repl_cf,
              rocksdb::Slice(kReplSelfIdKey.data(), kReplSelfIdKey.size()), &stored_id);
  if (id_s.ok() && !stored_id.empty()) {
    self_repl_id = std::move(stored_id);
  } else if (id_s.IsNotFound() || stored_id.empty()) {
    self_repl_id = GenerateReplId();
    rocksdb::WriteBatch init_batch;
    init_batch.Put(repl_cf, rocksdb::Slice(kReplSelfIdKey.data(), kReplSelfIdKey.size()),
                   self_repl_id);
    rocksdb::Status ws = db->Write(rocksdb::WriteOptions(), &init_batch);
    if (!ws.ok()) {
      CloseDbUnlocked();
      return StorageStatus::IoError(ws.ToString());
    }
  } else {
    CloseDbUnlocked();
    return StorageStatus::IoError(id_s.ToString());
  }

  // Restore persisted min_version floor if present.
  std::string min_ver_raw;
  rocksdb::Status mv_s =
      db->Get(rocksdb::ReadOptions(), repl_cf,
              rocksdb::Slice(kReplMinVersionKey.data(), kReplMinVersionKey.size()), &min_ver_raw);
  if (mv_s.ok()) {
    uint64_t min_ver = 0;
    if (DecodeFixed64BE(min_ver_raw, &min_ver)) {
      version_gen.AdvanceAtLeast(min_ver);
    }
  }

  last_committed_seq.store(db->GetLatestSequenceNumber(), std::memory_order_release);
  return StorageStatus::Ok();
}

uint64_t StorageEngine::Impl::NowMs(const WriteContext* ctx) const {
  if (ctx && ctx->is_replica_apply) return ctx->override_now_ms;
  if (clock_ms) return clock_ms();
  auto now = std::chrono::system_clock::now().time_since_epoch();
  return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(now).count());
}

uint64_t StorageEngine::Impl::NextVersion() {
  auto now = std::chrono::system_clock::now().time_since_epoch();
  uint64_t now_us =
      static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(now).count());
  return version_gen.Next(now_us);
}

StorageStatus StorageEngine::Impl::ReadMetadata(std::string_view key, Metadata* out,
                                                const uint64_t* fixed_now_ms, std::string* raw_out,
                                                uint64_t* used_now_ms) const {
  if (!db) return StorageStatus::IoError("storage engine is closed");
  rocksdb::PinnableSlice pinned;
  rocksdb::Status s =
      db->Get(rocksdb::ReadOptions(), metadata_cf, rocksdb::Slice(key.data(), key.size()), &pinned);
  if (s.IsNotFound()) return StorageStatus::NotFound();
  if (!s.ok()) return StorageStatus::IoError(s.ToString());

  Metadata meta;
  if (!Metadata::Decode(std::string_view(pinned.data(), pinned.size()), &meta)) {
    return StorageStatus::IoError("corrupted metadata record");
  }
  if (meta.expire_ms > 0) {
    const uint64_t now_ms = fixed_now_ms ? *fixed_now_ms : NowMs();
    if (used_now_ms) *used_now_ms = now_ms;
    if (meta.expire_ms <= now_ms) {
      return StorageStatus::NotFound();
    }
  }
  if (out) *out = meta;
  if (raw_out) raw_out->assign(pinned.data(), pinned.size());
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::Impl::ReadCompoundForRead(std::string_view key, KeyType expected_type,
                                                       Metadata* out,
                                                       const uint64_t* fixed_now_ms) const {
  StorageStatus s = ReadMetadata(key, out, fixed_now_ms);
  if (!s.ok()) return s;
  if (out->type != expected_type) return StorageStatus::WrongType();
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::Impl::ReadCompoundForWriteAt(std::string_view key,
                                                          KeyType expected_type, uint64_t now_ms,
                                                          Metadata* out) {
  StorageStatus s = ReadMetadata(key, out, &now_ms);
  if (s.is_not_found()) {
    *out = Metadata{};
    out->type = expected_type;
    out->expire_ms = 0;
    out->version = NextVersion();
    out->size = 0;
    out->head = kListInitialIndex;
    out->tail = kListInitialIndex;
    return StorageStatus::Ok();
  }
  if (!s.ok()) return s;
  if (out->type != expected_type) return StorageStatus::WrongType();
  return StorageStatus::Ok();
}

void StorageEngine::Impl::MultiGetCompoundSubkeys(
    KeyType expected_type,
    const std::vector<std::pair<std::string_view, std::string_view>>& key_subkeys,
    std::vector<size_t>* sub_indices, std::vector<rocksdb::PinnableSlice>* sub_vals,
    std::vector<rocksdb::Status>* sub_rs, std::vector<StorageStatus>* statuses) const {
  const size_t n = key_subkeys.size();
  sub_indices->clear();
  sub_vals->clear();
  sub_rs->clear();
  if (n == 0) return;
  if (!db) {
    const StorageStatus closed = StorageStatus::IoError("storage engine is closed");
    statuses->assign(n, closed);
    return;
  }

  uint64_t now_ms = 0;
  bool has_now = false;

  std::vector<rocksdb::Slice> meta_slices;
  meta_slices.reserve(n);
  for (const auto& ks : key_subkeys) {
    meta_slices.emplace_back(ks.first.data(), ks.first.size());
  }
  std::vector<rocksdb::PinnableSlice> meta_vals(n);
  std::vector<rocksdb::Status> meta_rs(n);
  db->MultiGet(rocksdb::ReadOptions(), metadata_cf, n, meta_slices.data(), meta_vals.data(),
               meta_rs.data(), /*sorted_input=*/false);

  std::vector<std::string> subkeys;
  subkeys.reserve(n);
  sub_indices->reserve(n);

  for (size_t i = 0; i < n; ++i) {
    if (meta_rs[i].IsNotFound()) continue;
    if (!meta_rs[i].ok()) {
      (*statuses)[i] = StorageStatus::IoError(meta_rs[i].ToString());
      continue;
    }
    Metadata meta;
    if (!Metadata::Decode(std::string_view(meta_vals[i].data(), meta_vals[i].size()), &meta)) {
      (*statuses)[i] = StorageStatus::IoError("corrupted metadata record");
      continue;
    }
    if (IsExpiredLazy(meta, &now_ms, &has_now)) continue;
    if (meta.type != expected_type) {
      (*statuses)[i] = StorageStatus::WrongType();
      continue;
    }
    subkeys.push_back(EncodeSubKey(key_subkeys[i].first, meta.version, key_subkeys[i].second));
    sub_indices->push_back(i);
  }

  if (subkeys.empty()) return;
  const size_t m = subkeys.size();
  std::vector<rocksdb::Slice> sub_slices;
  sub_slices.reserve(m);
  for (const auto& sk : subkeys) {
    sub_slices.emplace_back(sk);
  }
  sub_vals->resize(m);
  sub_rs->resize(m);
  db->MultiGet(rocksdb::ReadOptions(), default_cf, m, sub_slices.data(), sub_vals->data(),
               sub_rs->data(), /*sorted_input=*/false);
}

void StorageEngine::Impl::MultiGetCompoundMetaForWrite(
    KeyType expected_type, uint64_t now_ms, const std::vector<rocksdb::Slice>& meta_slices,
    const std::vector<size_t>& item_indices, std::vector<CompoundWriteMeta>* out_metas,
    std::vector<StorageStatus>* statuses) {
  const size_t m = meta_slices.size();
  out_metas->assign(m, CompoundWriteMeta{});
  if (m == 0) return;
  if (!db) {
    const StorageStatus closed = StorageStatus::IoError("storage engine is closed");
    for (size_t i = 0; i < m; ++i) {
      (*statuses)[item_indices[i]] = closed;
      (*out_metas)[i].ok = false;
    }
    return;
  }

  std::vector<rocksdb::PinnableSlice> meta_vals(m);
  std::vector<rocksdb::Status> meta_rs(m);
  db->MultiGet(rocksdb::ReadOptions(), metadata_cf, m, meta_slices.data(), meta_vals.data(),
               meta_rs.data(), /*sorted_input=*/false);

  for (size_t i = 0; i < m; ++i) {
    CompoundWriteMeta& entry = (*out_metas)[i];
    const size_t item_idx = item_indices[i];
    if (meta_rs[i].IsNotFound()) {
      entry.meta.type = expected_type;
      entry.meta.version = NextVersion();
      entry.existed_before = false;
      continue;
    }
    if (!meta_rs[i].ok()) {
      (*statuses)[item_idx] = StorageStatus::IoError(meta_rs[i].ToString());
      entry.ok = false;
      continue;
    }
    if (!Metadata::Decode(std::string_view(meta_vals[i].data(), meta_vals[i].size()),
                          &entry.meta)) {
      (*statuses)[item_idx] = StorageStatus::IoError("corrupted metadata record");
      entry.ok = false;
      continue;
    }
    if (entry.meta.IsExpired(now_ms)) {
      entry.meta = Metadata{};
      entry.meta.type = expected_type;
      entry.meta.version = NextVersion();
      entry.existed_before = false;
      continue;
    }
    if (entry.meta.type != expected_type) {
      (*statuses)[item_idx] = StorageStatus::WrongType();
      entry.ok = false;
      continue;
    }
    entry.existed_before = entry.meta.size > 0;
  }
}

std::unique_ptr<rocksdb::Iterator> StorageEngine::Impl::NewCompoundPrefixIterator(
    rocksdb::ColumnFamilyHandle* cf, std::string_view prefix, std::string* upper_bound,
    rocksdb::Slice* upper_slice) const {
  rocksdb::ReadOptions read_opts;
  if (ComputePrefixUpperBound(prefix, upper_bound)) {
    *upper_slice = rocksdb::Slice(*upper_bound);
    read_opts.iterate_upper_bound = upper_slice;
  }
  return std::unique_ptr<rocksdb::Iterator>(db->NewIterator(read_opts, cf));
}

StorageStatus StorageEngine::Impl::RemoveCompoundSubkeysInternal(
    std::string_view key, KeyType expected_type, WalOpType wal_op_type,
    const std::vector<std::string>& subkeys, int64_t* removed_count, WriteContext* ctx) {
  if (!removed_count) return StorageStatus::InvalidArgument("removed_count output is null");
  *removed_count = 0;
  if (subkeys.empty()) return StorageStatus::Ok();

  const uint64_t now_ms = NowMs(ctx);
  Metadata meta;
  StorageStatus s = ReadCompoundForRead(key, expected_type, &meta, &now_ms);
  if (s.is_not_found()) return StorageStatus::Ok();
  if (!s.ok()) return s;

  std::unordered_set<std::string_view> unique_subkeys;
  unique_subkeys.reserve(subkeys.size());
  for (const auto& item : subkeys) unique_subkeys.insert(item);

  rocksdb::WriteBatch batch;
  int64_t removed = 0;
  for (std::string_view item : unique_subkeys) {
    std::string subkey = EncodeSubKey(key, meta.version, item);
    rocksdb::PinnableSlice existing;
    rocksdb::Status rs = db->Get(rocksdb::ReadOptions(), default_cf, subkey, &existing);
    if (rs.ok()) {
      batch.Delete(default_cf, subkey);
      ++removed;
    } else if (!rs.IsNotFound()) {
      return StorageStatus::IoError(rs.ToString());
    }
  }

  if (removed == 0) return StorageStatus::Ok();

  meta.size = (meta.size > static_cast<uint64_t>(removed))
                  ? (meta.size - static_cast<uint64_t>(removed))
                  : 0;
  if (meta.size == 0) {
    batch.Delete(metadata_cf, rocksdb::Slice(key.data(), key.size()));
  } else {
    std::string encoded_meta;
    meta.Encode(&encoded_meta);
    batch.Put(metadata_cf, rocksdb::Slice(key.data(), key.size()), encoded_meta);
  }

  WalOp op;
  op.type = wal_op_type;
  op.write_ts_ms = now_ms;
  op.key.assign(key.data(), key.size());
  op.items = subkeys;
  s = WriteBatchWithOp(&batch, op, ctx);
  if (!s.ok()) return s;
  *removed_count = removed;
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::Impl::CommitWriteBatch(rocksdb::WriteBatch* batch,
                                                    std::string_view log_data, WriteContext* ctx) {
  if (!db) return StorageStatus::IoError("storage engine is closed");
  if (ctx && ctx->is_replica_apply) {
    ReplicaPersistState st{std::string(ctx->replica_master_repl_id), ctx->replica_seq_end};
    std::string encoded_state = EncodeReplicaPersistState(st);
    batch->Put(repl_cf, rocksdb::Slice(kReplReplicaStateKey.data(), kReplReplicaStateKey.size()),
               encoded_state);

    // Persist monotonic version floor atomically so replica restart under lagging clock never
    // reuses a compound key version and resurrects orphaned subkeys.
    std::string min_ver_buf;
    EncodeFixed64BE(version_gen.Current(), &min_ver_buf);
    batch->Put(repl_cf, rocksdb::Slice(kReplMinVersionKey.data(), kReplMinVersionKey.size()),
               min_ver_buf);
  } else if (!log_data.empty()) {
    batch->PutLogData(rocksdb::Slice(log_data.data(), log_data.size()));
  }

  rocksdb::Status s = db->Write(rocksdb::WriteOptions(), batch);
  if (!s.ok()) return StorageStatus::IoError(s.ToString());

  if (ctx) ctx->batch_committed = true;
  NotifyWriteCommitted();
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::Impl::WriteBatchWithOp(rocksdb::WriteBatch* batch, const WalOp& op,
                                                    WriteContext* ctx) {
  if (ctx && ctx->is_replica_apply) {
    return CommitWriteBatch(batch, {}, ctx);
  }
  std::string encoded_op;
  EncodeWalOp(op, &encoded_op);
  return CommitWriteBatch(batch, encoded_op, ctx);
}

StorageStatus StorageEngine::Impl::WriteBatchWithCompactSet(rocksdb::WriteBatch* batch,
                                                            uint64_t write_ts_ms,
                                                            WriteContext* ctx) {
  if (ctx && ctx->is_replica_apply) {
    return CommitWriteBatch(batch, {}, ctx);
  }
  char marker[kCompactSetLogBytes];
  EncodeCompactSetLogData(write_ts_ms, marker);
  return CommitWriteBatch(batch, std::string_view(marker, sizeof(marker)), ctx);
}

StorageStatus StorageEngine::Impl::PersistReplicaStateOnlyUnlocked(std::string_view master_repl_id,
                                                                   uint64_t applied_master_seq) {
  if (!db) return StorageStatus::IoError("storage engine is closed");
  ReplicaPersistState st{std::string(master_repl_id), applied_master_seq};
  std::string encoded_state = EncodeReplicaPersistState(st);
  rocksdb::WriteBatch batch;
  batch.Put(repl_cf, rocksdb::Slice(kReplReplicaStateKey.data(), kReplReplicaStateKey.size()),
            encoded_state);
  rocksdb::Status s = db->Write(rocksdb::WriteOptions(), &batch);
  if (!s.ok()) return StorageStatus::IoError(s.ToString());
  NotifyWriteCommitted();
  return StorageStatus::Ok();
}

}  // namespace kvstore::storage
