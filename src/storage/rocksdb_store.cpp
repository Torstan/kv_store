#include "storage/rocksdb_store.h"

#include <chrono>
#include <filesystem>
#include <random>
#include <vector>

#include "rocksdb/options.h"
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

}  // namespace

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
}

void StorageEngine::Impl::NotifyWriteCommitted() {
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
  db_opts.create_if_missing = options.create_if_missing;
  db_opts.create_missing_column_families = true;
  db_opts.atomic_flush = true;
  db_opts.WAL_ttl_seconds = options.wal_ttl_seconds;
  db_opts.WAL_size_limit_MB = options.wal_size_limit_mb;

  rocksdb::ColumnFamilyOptions cf_opts;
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

StorageStatus StorageEngine::Impl::ReadMetadataAt(std::string_view key, uint64_t now_ms,
                                                  Metadata* out, std::string* raw_out) const {
  std::string raw;
  rocksdb::Status s =
      db->Get(rocksdb::ReadOptions(), metadata_cf, rocksdb::Slice(key.data(), key.size()), &raw);
  if (s.IsNotFound()) return StorageStatus::NotFound();
  if (!s.ok()) return StorageStatus::IoError(s.ToString());

  Metadata meta;
  if (!Metadata::Decode(raw, &meta)) {
    return StorageStatus::IoError("corrupted metadata record");
  }
  if (meta.IsExpired(now_ms)) {
    return StorageStatus::NotFound();
  }
  if (out) *out = meta;
  if (raw_out) *raw_out = std::move(raw);
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::Impl::ReadCompoundForReadAt(std::string_view key,
                                                         KeyType expected_type, uint64_t now_ms,
                                                         Metadata* out) const {
  StorageStatus s = ReadMetadataAt(key, now_ms, out);
  if (!s.ok()) return s;
  if (out->type != expected_type) return StorageStatus::WrongType();
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::Impl::ReadCompoundForWriteAt(std::string_view key,
                                                          KeyType expected_type, uint64_t now_ms,
                                                          Metadata* out) {
  StorageStatus s = ReadMetadataAt(key, now_ms, out);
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

StorageStatus StorageEngine::Impl::WriteBatchWithOp(rocksdb::WriteBatch* batch, const WalOp& op,
                                                    WriteContext* ctx) {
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
  } else {
    std::string encoded_op;
    EncodeWalOp(op, &encoded_op);
    batch->PutLogData(encoded_op);
  }

  rocksdb::Status s = db->Write(rocksdb::WriteOptions(), batch);
  if (!s.ok()) return StorageStatus::IoError(s.ToString());

  if (ctx) ctx->batch_committed = true;
  NotifyWriteCommitted();
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::Impl::PersistReplicaStateOnlyUnlocked(std::string_view master_repl_id,
                                                                   uint64_t applied_master_seq) {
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
