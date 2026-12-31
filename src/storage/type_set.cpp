#include <memory>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_set>

#include "rocksdb/iterator.h"
#include "rocksdb/write_batch.h"
#include "storage/encoding.h"
#include "storage/rocksdb_store.h"
#include "storage/storage_engine.h"

namespace kvstore::storage {

StorageStatus StorageEngine::Impl::SAddInternal(std::string_view key,
                                                const std::string_view* members,
                                                size_t member_count, int64_t* added_count,
                                                WriteContext* ctx) {
  if (!added_count) return StorageStatus::InvalidArgument("added_count output is null");
  *added_count = 0;
  if (member_count == 0) return StorageStatus::Ok();
  if (!members) return StorageStatus::InvalidArgument("members input is null");

  const uint64_t now_ms = NowMs(ctx);
  Metadata meta;
  StorageStatus s = ReadCompoundForWriteAt(key, KeyType::kSet, now_ms, &meta);
  if (!s.ok()) return s;

  rocksdb::WriteBatch batch;
  int64_t added = 0;
  const bool existed_before = meta.size > 0;
  if (member_count == 1) {
    const std::string subkey = EncodeSubKey(key, meta.version, members[0]);
    if (existed_before) {
      rocksdb::PinnableSlice existing;
      rocksdb::Status rs = db->Get(rocksdb::ReadOptions(), default_cf, subkey, &existing);
      if (rs.ok()) return StorageStatus::Ok();
      if (!rs.IsNotFound()) return StorageStatus::IoError(rs.ToString());
    }
    batch.Put(default_cf, subkey, rocksdb::Slice());
    added = 1;
  } else {
    std::unordered_set<std::string_view> unique_members;
    unique_members.reserve(member_count);
    for (size_t i = 0; i < member_count; ++i) unique_members.insert(members[i]);

    for (std::string_view member : unique_members) {
      std::string subkey = EncodeSubKey(key, meta.version, member);
      if (existed_before) {
        rocksdb::PinnableSlice existing;
        rocksdb::Status rs = db->Get(rocksdb::ReadOptions(), default_cf, subkey, &existing);
        if (rs.ok()) continue;
        if (!rs.IsNotFound()) return StorageStatus::IoError(rs.ToString());
      }
      batch.Put(default_cf, subkey, rocksdb::Slice());
      ++added;
    }
    if (added == 0) return StorageStatus::Ok();
  }

  meta.size += static_cast<uint64_t>(added);
  std::string encoded_meta;
  meta.Encode(&encoded_meta);
  batch.Put(metadata_cf, rocksdb::Slice(key.data(), key.size()), encoded_meta);

  WalOpView op;
  op.type = WalOpType::kSAdd;
  op.write_ts_ms = now_ms;
  op.key = key;
  op.items = members;
  op.item_count = member_count;
  s = WriteBatchWithOp(&batch, op, ctx);
  if (!s.ok()) return s;
  *added_count = added;
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::SAdd(std::string_view key, const std::string_view* members,
                                  size_t member_count, int64_t* added_count) {
  auto lk = impl_->db_mu.LockShared();
  return impl_->SAddInternal(key, members, member_count, added_count, nullptr);
}

void StorageEngine::SAddBatch(const std::vector<SAddBatchItem>& items,
                              std::vector<int64_t>* added_counts,
                              std::vector<StorageStatus>* statuses) {
  if (!added_counts || !statuses) return;
  const size_t n = items.size();
  added_counts->assign(n, 0);
  statuses->assign(n, StorageStatus::Ok());
  if (n == 0) return;

  auto lk = impl_->db_mu.LockShared();
  if (!impl_->db) {
    statuses->assign(n, StorageStatus::IoError("storage engine is closed"));
    return;
  }
  const uint64_t now_ms = impl_->NowMs();

  struct RunEntry {
    size_t item_idx{0};
    Metadata meta;
    bool existed_before{false};
    bool ok{true};
    std::vector<std::string> subkeys;
    std::vector<bool> is_new;
  };

  size_t pos = 0;
  std::string encoded_meta;
  std::string encoded_op;

  while (pos < n) {
    if (items[pos].member_count == 0) {
      ++pos;
      continue;
    }
    if (!items[pos].members) {
      (*statuses)[pos] = StorageStatus::InvalidArgument("members input is null");
      ++pos;
      continue;
    }

    const size_t run_end = FindDistinctKeyRunEnd(items, pos, [](const SAddBatchItem& it) {
      return it.member_count > 0 && it.members != nullptr;
    });
    const size_t m = run_end - pos;
    std::vector<rocksdb::Slice> meta_slices;
    std::vector<size_t> item_indices;
    meta_slices.reserve(m);
    item_indices.reserve(m);
    for (size_t i = 0; i < m; ++i) {
      const auto k = items[pos + i].key;
      meta_slices.emplace_back(k.data(), k.size());
      item_indices.push_back(pos + i);
    }

    std::vector<CompoundWriteMeta> write_metas;
    impl_->MultiGetCompoundMetaForWrite(KeyType::kSet, now_ms, meta_slices, item_indices,
                                        &write_metas, statuses);

    std::vector<RunEntry> entries(m);
    std::vector<rocksdb::Slice> probe_slices;
    std::vector<std::pair<size_t, size_t>> probe_refs;
    probe_slices.reserve(m);
    probe_refs.reserve(m);

    for (size_t i = 0; i < m; ++i) {
      RunEntry& e = entries[i];
      e.item_idx = item_indices[i];
      e.meta = write_metas[i].meta;
      e.existed_before = write_metas[i].existed_before;
      e.ok = write_metas[i].ok;
      if (!e.ok) continue;
      const auto& item = items[e.item_idx];

      if (item.member_count == 1) {
        e.subkeys.push_back(EncodeSubKey(item.key, e.meta.version, item.members[0]));
        e.is_new.push_back(!e.existed_before);
        if (e.existed_before) {
          probe_slices.emplace_back(e.subkeys[0]);
          probe_refs.emplace_back(i, size_t{0});
        }
      } else {
        std::unordered_set<std::string_view> uniq;
        uniq.reserve(item.member_count);
        for (size_t k = 0; k < item.member_count; ++k) {
          uniq.insert(item.members[k]);
        }
        e.subkeys.reserve(uniq.size());
        e.is_new.reserve(uniq.size());
        for (std::string_view mem : uniq) {
          const size_t sub_idx = e.subkeys.size();
          e.subkeys.push_back(EncodeSubKey(item.key, e.meta.version, mem));
          e.is_new.push_back(!e.existed_before);
          if (e.existed_before) {
            probe_slices.emplace_back(e.subkeys.back());
            probe_refs.emplace_back(i, sub_idx);
          }
        }
      }
    }

    if (!probe_slices.empty()) {
      const size_t pn = probe_slices.size();
      std::vector<rocksdb::PinnableSlice> probe_vals(pn);
      std::vector<rocksdb::Status> probe_rs(pn);
      impl_->db->MultiGet(rocksdb::ReadOptions(), impl_->default_cf, pn, probe_slices.data(),
                          probe_vals.data(), probe_rs.data(), /*sorted_input=*/false);
      for (size_t j = 0; j < pn; ++j) {
        RunEntry& e = entries[probe_refs[j].first];
        if (!e.ok) continue;
        if (probe_rs[j].IsNotFound()) {
          e.is_new[probe_refs[j].second] = true;
        } else if (!probe_rs[j].ok()) {
          (*statuses)[e.item_idx] = StorageStatus::IoError(probe_rs[j].ToString());
          e.ok = false;
        }
      }
    }

    rocksdb::WriteBatch batch;
    bool has_writes = false;
    for (size_t i = 0; i < m; ++i) {
      RunEntry& e = entries[i];
      if (!e.ok) continue;
      int64_t added = 0;
      for (size_t sidx = 0; sidx < e.subkeys.size(); ++sidx) {
        if (e.is_new[sidx]) {
          batch.Put(impl_->default_cf, e.subkeys[sidx], rocksdb::Slice());
          ++added;
        }
      }
      if (added == 0) continue;
      const auto& item = items[e.item_idx];
      e.meta.size += static_cast<uint64_t>(added);
      encoded_meta.clear();
      e.meta.Encode(&encoded_meta);
      batch.Put(impl_->metadata_cf, rocksdb::Slice(item.key.data(), item.key.size()), encoded_meta);
      WalOpView op;
      op.type = WalOpType::kSAdd;
      op.write_ts_ms = now_ms;
      op.key = item.key;
      op.items = item.members;
      op.item_count = item.member_count;
      EncodeWalOp(op, &encoded_op);
      batch.PutLogData(encoded_op);
      (*added_counts)[e.item_idx] = added;
      has_writes = true;
    }

    if (has_writes) {
      StorageStatus ws = impl_->WriteAndNotifyUnlocked(&batch);
      if (!ws.ok()) {
        for (size_t i = 0; i < m; ++i) {
          if (entries[i].ok && (*added_counts)[entries[i].item_idx] > 0) {
            (*statuses)[entries[i].item_idx] = ws;
            (*added_counts)[entries[i].item_idx] = 0;
          }
        }
      }
    }

    pos = run_end;
  }
}

StorageStatus StorageEngine::SRem(std::string_view key, const std::vector<std::string>& members,
                                  int64_t* removed_count) {
  auto lk = impl_->db_mu.LockShared();
  return impl_->RemoveCompoundSubkeysInternal(key, KeyType::kSet, WalOpType::kSRem, members,
                                              removed_count, nullptr);
}

StorageStatus StorageEngine::SIsMember(std::string_view key, std::string_view member,
                                       bool* is_member) {
  if (!is_member) return StorageStatus::InvalidArgument("is_member output is null");
  *is_member = false;

  auto lk = impl_->db_mu.LockShared();
  Metadata meta;
  StorageStatus s = impl_->ReadCompoundForRead(key, KeyType::kSet, &meta);
  if (s.is_not_found()) return StorageStatus::Ok();
  if (!s.ok()) return s;

  std::string subkey = EncodeSubKey(key, meta.version, member);
  rocksdb::PinnableSlice existing;
  rocksdb::Status rs = impl_->db->Get(rocksdb::ReadOptions(), impl_->default_cf, subkey, &existing);
  if (rs.IsNotFound()) return StorageStatus::Ok();
  if (!rs.ok()) return StorageStatus::IoError(rs.ToString());

  *is_member = true;
  return StorageStatus::Ok();
}

void StorageEngine::SIsMemberBatch(
    const std::vector<std::pair<std::string_view, std::string_view>>& key_members,
    std::vector<bool>* is_members, std::vector<StorageStatus>* statuses) {
  if (!is_members || !statuses) return;
  const size_t n = key_members.size();
  is_members->assign(n, false);
  statuses->assign(n, StorageStatus::Ok());
  if (n == 0) return;

  auto lk = impl_->db_mu.LockShared();
  std::vector<size_t> sub_indices;
  std::vector<rocksdb::PinnableSlice> sub_vals;
  std::vector<rocksdb::Status> sub_rs;
  impl_->MultiGetCompoundSubkeys(KeyType::kSet, key_members, &sub_indices, &sub_vals, &sub_rs,
                                 statuses);

  for (size_t j = 0; j < sub_indices.size(); ++j) {
    const size_t idx = sub_indices[j];
    if (sub_rs[j].IsNotFound()) continue;
    if (!sub_rs[j].ok()) {
      (*statuses)[idx] = StorageStatus::IoError(sub_rs[j].ToString());
      continue;
    }
    (*is_members)[idx] = true;
  }
}

StorageStatus StorageEngine::SMembers(std::string_view key, std::vector<std::string>* out) {
  if (!out) return StorageStatus::InvalidArgument("out is null");
  out->clear();

  auto lk = impl_->db_mu.LockShared();
  Metadata meta;
  StorageStatus s = impl_->ReadCompoundForRead(key, KeyType::kSet, &meta);
  if (s.is_not_found()) return StorageStatus::Ok();
  if (!s.ok()) return s;
  if (meta.size == 0) return StorageStatus::Ok();

  out->reserve(static_cast<size_t>(meta.size));
  const std::string prefix = EncodeSubKeyPrefix(key, meta.version);
  std::string upper_bound;
  rocksdb::Slice upper_slice;
  auto it = impl_->NewCompoundPrefixIterator(impl_->default_cf, prefix, &upper_bound, &upper_slice);
  for (it->Seek(prefix); it->Valid(); it->Next()) {
    rocksdb::Slice k = it->key();
    if (!k.starts_with(prefix)) break;
    out->emplace_back(k.data() + prefix.size(), k.size() - prefix.size());
  }
  if (!it->status().ok()) {
    return StorageStatus::IoError(it->status().ToString());
  }
  return StorageStatus::Ok();
}

}  // namespace kvstore::storage
