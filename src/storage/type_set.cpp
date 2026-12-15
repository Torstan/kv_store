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
                                                const std::vector<std::string>& members,
                                                int64_t* added_count, WriteContext* ctx) {
  if (!added_count) return StorageStatus::InvalidArgument("added_count output is null");
  *added_count = 0;
  if (members.empty()) return StorageStatus::Ok();

  const uint64_t now_ms = NowMs(ctx);
  Metadata meta;
  StorageStatus s = ReadCompoundForWriteAt(key, KeyType::kSet, now_ms, &meta);
  if (!s.ok()) return s;

  rocksdb::WriteBatch batch;
  int64_t added = 0;
  const bool existed_before = meta.size > 0;
  if (members.size() == 1) {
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
    unique_members.reserve(members.size());
    for (const auto& m : members) unique_members.insert(m);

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

  if (ctx && ctx->is_replica_apply) {
    s = CommitWriteBatch(&batch, {}, ctx);
  } else {
    WalOp op;
    op.type = WalOpType::kSAdd;
    op.write_ts_ms = now_ms;
    op.key.assign(key.data(), key.size());
    op.items = members;
    s = WriteBatchWithOp(&batch, op, ctx);
  }
  if (!s.ok()) return s;
  *added_count = added;
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::Impl::SRemInternal(std::string_view key,
                                                const std::vector<std::string>& members,
                                                int64_t* removed_count, WriteContext* ctx) {
  if (!removed_count) return StorageStatus::InvalidArgument("removed_count output is null");
  *removed_count = 0;
  if (members.empty()) return StorageStatus::Ok();

  const uint64_t now_ms = NowMs(ctx);
  Metadata meta;
  StorageStatus s = ReadCompoundForReadAt(key, KeyType::kSet, now_ms, &meta);
  if (s.is_not_found()) return StorageStatus::Ok();
  if (!s.ok()) return s;

  std::unordered_set<std::string_view> unique_members;
  unique_members.reserve(members.size());
  for (const auto& m : members) unique_members.insert(m);

  rocksdb::WriteBatch batch;
  int64_t removed = 0;
  for (std::string_view member : unique_members) {
    std::string subkey = EncodeSubKey(key, meta.version, member);
    std::string existing;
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
  op.type = WalOpType::kSRem;
  op.write_ts_ms = now_ms;
  op.key.assign(key.data(), key.size());
  op.items = members;
  s = WriteBatchWithOp(&batch, op, ctx);
  if (!s.ok()) return s;
  *removed_count = removed;
  return StorageStatus::Ok();
}

StorageStatus StorageEngine::SAdd(std::string_view key, const std::vector<std::string>& members,
                                  int64_t* added_count) {
  auto lk = impl_->db_mu.LockShared();
  return impl_->SAddInternal(key, members, added_count, nullptr);
}

StorageStatus StorageEngine::SAddSingle(std::string_view key, std::string_view member,
                                        int64_t* added_count) {
  if (!added_count) return StorageStatus::InvalidArgument("added_count output is null");
  *added_count = 0;

  auto lk = impl_->db_mu.LockShared();
  const uint64_t now_ms = impl_->NowMs();
  Metadata meta;
  StorageStatus s = impl_->ReadCompoundForWriteAt(key, KeyType::kSet, now_ms, &meta);
  if (!s.ok()) return s;

  const bool existed_before = meta.size > 0;
  const std::string subkey = EncodeSubKey(key, meta.version, member);
  if (existed_before) {
    rocksdb::PinnableSlice existing;
    rocksdb::Status rs =
        impl_->db->Get(rocksdb::ReadOptions(), impl_->default_cf, subkey, &existing);
    if (rs.ok()) return StorageStatus::Ok();
    if (!rs.IsNotFound()) return StorageStatus::IoError(rs.ToString());
  }

  rocksdb::WriteBatch batch;
  batch.Put(impl_->default_cf, subkey, rocksdb::Slice());
  meta.size += 1;
  std::string encoded_meta;
  meta.Encode(&encoded_meta);
  batch.Put(impl_->metadata_cf, rocksdb::Slice(key.data(), key.size()), encoded_meta);

  std::string encoded_op;
  EncodeSAddWalOp(now_ms, key, &member, 1, &encoded_op);
  s = impl_->CommitWriteBatch(&batch, encoded_op, nullptr);
  if (!s.ok()) return s;
  *added_count = 1;
  return StorageStatus::Ok();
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

    size_t run_end = pos + 1;
    while (run_end < n && items[run_end].member_count > 0) {
      bool dup = false;
      for (size_t j = pos; j < run_end; ++j) {
        if (items[j].key == items[run_end].key) {
          dup = true;
          break;
        }
      }
      if (dup) break;
      ++run_end;
    }

    const size_t m = run_end - pos;
    std::vector<rocksdb::Slice> meta_slices;
    meta_slices.reserve(m);
    for (size_t i = 0; i < m; ++i) {
      const auto k = items[pos + i].key;
      meta_slices.emplace_back(k.data(), k.size());
    }
    std::vector<rocksdb::PinnableSlice> meta_vals(m);
    std::vector<rocksdb::Status> meta_rs(m);
    impl_->db->MultiGet(rocksdb::ReadOptions(), impl_->metadata_cf, m, meta_slices.data(),
                        meta_vals.data(), meta_rs.data(), /*sorted_input=*/false);

    std::vector<RunEntry> entries(m);
    std::vector<rocksdb::Slice> probe_slices;
    std::vector<std::pair<size_t, size_t>> probe_refs;
    probe_slices.reserve(m);
    probe_refs.reserve(m);

    for (size_t i = 0; i < m; ++i) {
      RunEntry& e = entries[i];
      e.item_idx = pos + i;
      const auto& item = items[e.item_idx];

      if (meta_rs[i].IsNotFound()) {
        e.meta.type = KeyType::kSet;
        e.meta.version = impl_->NextVersion();
        e.existed_before = false;
      } else if (!meta_rs[i].ok()) {
        (*statuses)[e.item_idx] = StorageStatus::IoError(meta_rs[i].ToString());
        e.ok = false;
        continue;
      } else {
        if (!Metadata::Decode(std::string_view(meta_vals[i].data(), meta_vals[i].size()),
                              &e.meta)) {
          (*statuses)[e.item_idx] = StorageStatus::IoError("corrupted metadata record");
          e.ok = false;
          continue;
        }
        if (e.meta.IsExpired(now_ms)) {
          e.meta = Metadata{};
          e.meta.type = KeyType::kSet;
          e.meta.version = impl_->NextVersion();
          e.existed_before = false;
        } else if (e.meta.type != KeyType::kSet) {
          (*statuses)[e.item_idx] = StorageStatus::WrongType();
          e.ok = false;
          continue;
        } else {
          e.existed_before = e.meta.size > 0;
        }
      }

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
      EncodeSAddWalOp(now_ms, item.key, item.members, item.member_count, &encoded_op);
      batch.PutLogData(encoded_op);
      (*added_counts)[e.item_idx] = added;
      has_writes = true;
    }

    if (has_writes) {
      rocksdb::Status ws = impl_->db->Write(rocksdb::WriteOptions(), &batch);
      if (!ws.ok()) {
        const StorageStatus io_err = StorageStatus::IoError(ws.ToString());
        for (size_t i = 0; i < m; ++i) {
          if (entries[i].ok && (*added_counts)[entries[i].item_idx] > 0) {
            (*statuses)[entries[i].item_idx] = io_err;
            (*added_counts)[entries[i].item_idx] = 0;
          }
        }
      } else {
        impl_->NotifyWriteCommitted();
      }
    }

    pos = run_end;
  }
}

StorageStatus StorageEngine::SRem(std::string_view key, const std::vector<std::string>& members,
                                  int64_t* removed_count) {
  auto lk = impl_->db_mu.LockShared();
  return impl_->SRemInternal(key, members, removed_count, nullptr);
}

StorageStatus StorageEngine::SIsMember(std::string_view key, std::string_view member,
                                       bool* is_member) {
  if (!is_member) return StorageStatus::InvalidArgument("is_member output is null");
  *is_member = false;

  auto lk = impl_->db_mu.LockShared();
  Metadata meta;
  StorageStatus s = impl_->ReadCompoundForReadAt(key, KeyType::kSet, impl_->NowMs(), &meta);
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
  const uint64_t now_ms = impl_->NowMs();

  std::vector<rocksdb::Slice> meta_slices;
  meta_slices.reserve(n);
  for (const auto& km : key_members) {
    meta_slices.emplace_back(km.first.data(), km.first.size());
  }
  std::vector<rocksdb::PinnableSlice> meta_vals(n);
  std::vector<rocksdb::Status> meta_rs(n);
  impl_->db->MultiGet(rocksdb::ReadOptions(), impl_->metadata_cf, n, meta_slices.data(),
                      meta_vals.data(), meta_rs.data(), /*sorted_input=*/false);

  std::vector<std::string> subkeys;
  std::vector<size_t> sub_indices;
  subkeys.reserve(n);
  sub_indices.reserve(n);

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
    if (meta.IsExpired(now_ms)) continue;
    if (meta.type != KeyType::kSet) {
      (*statuses)[i] = StorageStatus::WrongType();
      continue;
    }
    subkeys.push_back(EncodeSubKey(key_members[i].first, meta.version, key_members[i].second));
    sub_indices.push_back(i);
  }

  if (subkeys.empty()) return;
  const size_t m = subkeys.size();
  std::vector<rocksdb::Slice> sub_slices;
  sub_slices.reserve(m);
  for (const auto& sk : subkeys) {
    sub_slices.emplace_back(sk);
  }
  std::vector<rocksdb::PinnableSlice> sub_vals(m);
  std::vector<rocksdb::Status> sub_rs(m);
  impl_->db->MultiGet(rocksdb::ReadOptions(), impl_->default_cf, m, sub_slices.data(),
                      sub_vals.data(), sub_rs.data(), /*sorted_input=*/false);

  for (size_t j = 0; j < m; ++j) {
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
  StorageStatus s = impl_->ReadCompoundForReadAt(key, KeyType::kSet, impl_->NowMs(), &meta);
  if (s.is_not_found()) return StorageStatus::Ok();
  if (!s.ok()) return s;
  if (meta.size == 0) return StorageStatus::Ok();

  out->reserve(static_cast<size_t>(meta.size));
  const std::string prefix = EncodeSubKeyPrefix(key, meta.version);
  std::string upper_bound;
  rocksdb::Slice upper_slice;
  rocksdb::ReadOptions read_opts;
  if (ComputePrefixUpperBound(prefix, &upper_bound)) {
    upper_slice = rocksdb::Slice(upper_bound);
    read_opts.iterate_upper_bound = &upper_slice;
  }
  std::unique_ptr<rocksdb::Iterator> it(impl_->db->NewIterator(read_opts, impl_->default_cf));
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
