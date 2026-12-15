#include <cmath>
#include <memory>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>

#include "rocksdb/iterator.h"
#include "rocksdb/write_batch.h"
#include "storage/encoding.h"
#include "storage/rocksdb_store.h"
#include "storage/storage_engine.h"

namespace kvstore::storage {

StorageStatus StorageEngine::Impl::ZAddInternal(std::string_view key,
                                                const std::vector<ScoreMember>& members,
                                                int64_t* added_count, WriteContext* ctx) {
  if (!added_count) return StorageStatus::InvalidArgument("added_count output is null");
  *added_count = 0;
  if (members.empty()) return StorageStatus::Ok();

  // Validate all scores upfront before mutating storage.
  for (const auto& sm : members) {
    if (std::isnan(sm.score)) {
      return StorageStatus::InvalidArgument("ERR value is not a valid float");
    }
  }

  const uint64_t now_ms = NowMs(ctx);
  Metadata meta;
  StorageStatus s = ReadCompoundForWriteAt(key, KeyType::kZSet, now_ms, &meta);
  if (!s.ok()) return s;

  // Deduplicate repeated members in one ZADD (last score wins).
  std::unordered_map<std::string_view, double> unique_members;
  unique_members.reserve(members.size());
  for (const auto& sm : members) {
    double norm_score = (sm.score == 0.0) ? 0.0 : sm.score;
    unique_members[sm.member] = norm_score;
  }

  rocksdb::WriteBatch batch;
  int64_t added = 0;
  bool changed = false;
  const bool existed_before = meta.size > 0;

  for (const auto& entry : unique_members) {
    const std::string_view member = entry.first;
    const double new_score = entry.second;
    std::string member_subkey = EncodeSubKey(key, meta.version, member);

    bool member_existed = false;
    double old_score = 0.0;
    if (existed_before) {
      std::string old_raw;
      rocksdb::Status rs = db->Get(rocksdb::ReadOptions(), default_cf, member_subkey, &old_raw);
      if (rs.ok()) {
        if (!DecodeRawDouble(old_raw, &old_score)) {
          return StorageStatus::IoError("corrupted zset member score");
        }
        member_existed = true;
      } else if (!rs.IsNotFound()) {
        return StorageStatus::IoError(rs.ToString());
      }
    }

    if (member_existed) {
      if (old_score == new_score) continue;
      std::string old_score_key;
      if (!EncodeZSetScoreKey(key, meta.version, old_score, member, &old_score_key)) {
        return StorageStatus::IoError("failed to encode old zset score key");
      }
      batch.Delete(zset_score_cf, old_score_key);
    } else {
      ++added;
    }

    std::string new_raw;
    std::string new_score_key;
    if (!EncodeRawDouble(new_score, &new_raw) ||
        !EncodeZSetScoreKey(key, meta.version, new_score, member, &new_score_key)) {
      return StorageStatus::InvalidArgument("ERR value is not a valid float");
    }
    batch.Put(default_cf, member_subkey, new_raw);
    batch.Put(zset_score_cf, new_score_key, rocksdb::Slice());
    changed = true;
  }

  if (!changed) return StorageStatus::Ok();

  meta.size += static_cast<uint64_t>(added);
  std::string encoded_meta;
  meta.Encode(&encoded_meta);
  batch.Put(metadata_cf, rocksdb::Slice(key.data(), key.size()), encoded_meta);

  WalOp op;
  op.type = WalOpType::kZAdd;
  op.write_ts_ms = now_ms;
  op.key.assign(key.data(), key.size());
  op.score_members = members;
  s = WriteBatchWithOp(&batch, op, ctx);
  if (!s.ok()) return s;
  *added_count = added;
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::Impl::ZRemInternal(std::string_view key,
                                                const std::vector<std::string>& members,
                                                int64_t* removed_count, WriteContext* ctx) {
  if (!removed_count) return StorageStatus::InvalidArgument("removed_count output is null");
  *removed_count = 0;
  if (members.empty()) return StorageStatus::Ok();

  const uint64_t now_ms = NowMs(ctx);
  Metadata meta;
  StorageStatus s = ReadCompoundForReadAt(key, KeyType::kZSet, now_ms, &meta);
  if (s.is_not_found()) return StorageStatus::Ok();
  if (!s.ok()) return s;

  std::unordered_set<std::string_view> unique_members;
  unique_members.reserve(members.size());
  for (const auto& m : members) unique_members.insert(m);

  rocksdb::WriteBatch batch;
  int64_t removed = 0;
  for (std::string_view member : unique_members) {
    std::string member_subkey = EncodeSubKey(key, meta.version, member);
    std::string old_raw;
    rocksdb::Status rs = db->Get(rocksdb::ReadOptions(), default_cf, member_subkey, &old_raw);
    if (rs.IsNotFound()) continue;
    if (!rs.ok()) return StorageStatus::IoError(rs.ToString());

    double old_score = 0.0;
    if (!DecodeRawDouble(old_raw, &old_score)) {
      return StorageStatus::IoError("corrupted zset member score");
    }
    std::string old_score_key;
    if (!EncodeZSetScoreKey(key, meta.version, old_score, member, &old_score_key)) {
      return StorageStatus::IoError("failed to encode zset score key");
    }
    batch.Delete(default_cf, member_subkey);
    batch.Delete(zset_score_cf, old_score_key);
    ++removed;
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
  op.type = WalOpType::kZRem;
  op.write_ts_ms = now_ms;
  op.key.assign(key.data(), key.size());
  op.items = members;
  s = WriteBatchWithOp(&batch, op, ctx);
  if (!s.ok()) return s;
  *removed_count = removed;
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::ZAdd(std::string_view key, const std::vector<ScoreMember>& members,
                                  int64_t* added_count) {
  std::shared_lock<std::shared_mutex> lk(impl_->db_mu);
  return impl_->ZAddInternal(key, members, added_count, nullptr);
}

StorageStatus StorageEngine::ZRem(std::string_view key, const std::vector<std::string>& members,
                                  int64_t* removed_count) {
  std::shared_lock<std::shared_mutex> lk(impl_->db_mu);
  return impl_->ZRemInternal(key, members, removed_count, nullptr);
}

StorageStatus StorageEngine::ZScore(std::string_view key, std::string_view member,
                                    std::optional<double>* score) {
  if (!score) return StorageStatus::InvalidArgument("score output is null");
  score->reset();

  std::shared_lock<std::shared_mutex> lk(impl_->db_mu);
  Metadata meta;
  StorageStatus s = impl_->ReadCompoundForReadAt(key, KeyType::kZSet, impl_->NowMs(), &meta);
  if (s.is_not_found()) return StorageStatus::Ok();
  if (!s.ok()) return s;

  std::string member_subkey = EncodeSubKey(key, meta.version, member);
  std::string raw;
  rocksdb::Status rs =
      impl_->db->Get(rocksdb::ReadOptions(), impl_->default_cf, member_subkey, &raw);
  if (rs.IsNotFound()) return StorageStatus::Ok();
  if (!rs.ok()) return StorageStatus::IoError(rs.ToString());

  double val = 0.0;
  if (!DecodeRawDouble(raw, &val)) {
    return StorageStatus::IoError("corrupted zset member score");
  }
  *score = val;
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::ZRange(std::string_view key, int64_t start, int64_t stop,
                                    std::vector<ScoreMember>* out) {
  if (!out) return StorageStatus::InvalidArgument("out is null");
  out->clear();

  std::shared_lock<std::shared_mutex> lk(impl_->db_mu);
  Metadata meta;
  StorageStatus s = impl_->ReadCompoundForReadAt(key, KeyType::kZSet, impl_->NowMs(), &meta);
  if (s.is_not_found()) return StorageStatus::Ok();
  if (!s.ok()) return s;
  if (meta.size == 0) return StorageStatus::Ok();

  const int64_t len = static_cast<int64_t>(meta.size);
  if (start < 0) start += len;
  if (stop < 0) stop += len;
  if (start < 0) start = 0;
  if (stop >= len) stop = len - 1;
  if (start > stop || start >= len) return StorageStatus::Ok();

  const std::string prefix = EncodeSubKeyPrefix(key, meta.version);
  std::string upper_bound;
  rocksdb::Slice upper_slice;
  rocksdb::ReadOptions read_opts;
  if (ComputePrefixUpperBound(prefix, &upper_bound)) {
    upper_slice = rocksdb::Slice(upper_bound);
    read_opts.iterate_upper_bound = &upper_slice;
  }
  std::unique_ptr<rocksdb::Iterator> it(impl_->db->NewIterator(read_opts, impl_->zset_score_cf));

  out->reserve(static_cast<size_t>(stop - start + 1));
  int64_t idx = 0;
  for (it->Seek(prefix); it->Valid() && idx <= stop; it->Next()) {
    rocksdb::Slice k = it->key();
    if (!k.starts_with(prefix)) break;
    if (idx >= start) {
      double score = 0.0;
      std::string_view member;
      if (!DecodeZSetScoreKey(std::string_view(k.data(), k.size()), nullptr, nullptr, &score,
                              &member)) {
        return StorageStatus::IoError("corrupted zset score key");
      }
      out->push_back({score, std::string(member)});
    }
    ++idx;
  }
  if (!it->status().ok()) {
    return StorageStatus::IoError(it->status().ToString());
  }
  return StorageStatus::Ok();
}

}  // namespace kvstore::storage
