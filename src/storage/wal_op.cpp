#include "storage/wal_op.h"

#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>

#include "storage/encoding.h"

namespace kvstore::storage {

namespace {

constexpr std::string_view kWalOpMagic = "KVOP";
constexpr uint8_t kWalOpFormatVersion = 1;

void AppendLenPrefixed(std::string_view s, std::string* out) {
  EncodeFixed32BE(static_cast<uint32_t>(s.size()), out);
  out->append(s.data(), s.size());
}

bool ReadBytes(std::string_view* view, size_t n, std::string_view* out) {
  if (view->size() < n) return false;
  *out = view->substr(0, n);
  view->remove_prefix(n);
  return true;
}

bool ReadU8(std::string_view* view, uint8_t* out) {
  std::string_view chunk;
  if (!ReadBytes(view, 1, &chunk)) return false;
  *out = static_cast<uint8_t>(static_cast<unsigned char>(chunk[0]));
  return true;
}

bool ReadU32(std::string_view* view, uint32_t* out) {
  std::string_view chunk;
  if (!ReadBytes(view, 4, &chunk)) return false;
  return DecodeFixed32BE(chunk, out);
}

bool ReadU64(std::string_view* view, uint64_t* out) {
  std::string_view chunk;
  if (!ReadBytes(view, 8, &chunk)) return false;
  return DecodeFixed64BE(chunk, out);
}

bool ReadLenPrefixed(std::string_view* view, std::string* out) {
  uint32_t len = 0;
  if (!ReadU32(view, &len)) return false;
  std::string_view chunk;
  if (!ReadBytes(view, len, &chunk)) return false;
  out->assign(chunk.data(), chunk.size());
  return true;
}

void WriteWalOpHeader(WalOpType type, uint64_t write_ts_ms, std::string_view key,
                      std::string* out) {
  out->clear();
  out->append(kWalOpMagic.data(), kWalOpMagic.size());
  out->push_back(static_cast<char>(kWalOpFormatVersion));
  out->push_back(static_cast<char>(static_cast<uint8_t>(type)));
  EncodeFixed64BE(write_ts_ms, out);
  AppendLenPrefixed(key, out);
}

bool IsValidWalOpType(uint8_t raw) {
  return raw >= static_cast<uint8_t>(WalOpType::kSet) &&
         raw <= static_cast<uint8_t>(WalOpType::kNoOp);
}

template <typename FieldPtr, typename ItemPtr>
void EncodeWalOpCore(WalOpType type, uint64_t write_ts_ms, std::string_view key,
                     std::string_view value, uint64_t expire_at_ms, int64_t delta, FieldPtr fields,
                     size_t field_count, ItemPtr items, size_t item_count,
                     const ScoreMember* score_members, size_t score_member_count,
                     std::string* out) {
  if (!out) return;
  WriteWalOpHeader(type, write_ts_ms, key, out);

  switch (type) {
    case WalOpType::kSet:
      EncodeFixed64BE(expire_at_ms, out);
      AppendLenPrefixed(value, out);
      break;
    case WalOpType::kDel:
    case WalOpType::kLPop:
    case WalOpType::kNoOp:
      break;
    case WalOpType::kPExpireAt:
      EncodeFixed64BE(expire_at_ms, out);
      break;
    case WalOpType::kIncrBy:
      EncodeFixed64BE(static_cast<uint64_t>(delta), out);
      break;
    case WalOpType::kHSet: {
      const size_t count = fields ? field_count : 0;
      EncodeFixed32BE(static_cast<uint32_t>(count), out);
      for (size_t i = 0; i < count; ++i) {
        AppendLenPrefixed(fields[i].field, out);
        AppendLenPrefixed(fields[i].value, out);
      }
      break;
    }
    case WalOpType::kHDel:
    case WalOpType::kLPush:
    case WalOpType::kRPush:
    case WalOpType::kSAdd:
    case WalOpType::kSRem:
    case WalOpType::kZRem: {
      const size_t count = items ? item_count : 0;
      EncodeFixed32BE(static_cast<uint32_t>(count), out);
      for (size_t i = 0; i < count; ++i) {
        AppendLenPrefixed(items[i], out);
      }
      break;
    }
    case WalOpType::kZAdd: {
      const size_t count = score_members ? score_member_count : 0;
      EncodeFixed32BE(static_cast<uint32_t>(count), out);
      for (size_t i = 0; i < count; ++i) {
        EncodeRawDouble(score_members[i].score, out);
        AppendLenPrefixed(score_members[i].member, out);
      }
      break;
    }
  }
}

}  // namespace

void EncodeWalOp(const WalOpView& op, std::string* out) {
  const ScoreMember* scores = op.score_members ? op.score_members->data() : nullptr;
  const size_t score_count = op.score_members ? op.score_members->size() : 0;
  if (op.owned_items) {
    EncodeWalOpCore(op.type, op.write_ts_ms, op.key, op.value, op.expire_at_ms, op.delta, op.fields,
                    op.field_count, op.owned_items->data(), op.owned_items->size(), scores,
                    score_count, out);
  } else {
    EncodeWalOpCore(op.type, op.write_ts_ms, op.key, op.value, op.expire_at_ms, op.delta, op.fields,
                    op.field_count, op.items, op.item_count, scores, score_count, out);
  }
}

void EncodeWalOp(const WalOp& op, std::string* out) {
  EncodeWalOpCore(op.type, op.write_ts_ms, op.key, op.value, op.expire_at_ms, op.delta,
                  op.fields.data(), op.fields.size(), op.items.data(), op.items.size(),
                  op.score_members.data(), op.score_members.size(), out);
}

bool DecodeWalOp(std::string_view bytes, WalOp* out) {
  if (!out) return false;
  std::string_view view = bytes;

  std::string_view magic;
  if (!ReadBytes(&view, kWalOpMagic.size(), &magic) || magic != kWalOpMagic) return false;

  uint8_t ver = 0;
  uint8_t raw_type = 0;
  if (!ReadU8(&view, &ver) || ver != kWalOpFormatVersion) return false;
  if (!ReadU8(&view, &raw_type) || !IsValidWalOpType(raw_type)) return false;

  WalOp parsed;
  parsed.type = static_cast<WalOpType>(raw_type);
  if (!ReadU64(&view, &parsed.write_ts_ms)) return false;
  if (!ReadLenPrefixed(&view, &parsed.key)) return false;

  switch (parsed.type) {
    case WalOpType::kSet:
      if (!ReadU64(&view, &parsed.expire_at_ms)) return false;
      if (!ReadLenPrefixed(&view, &parsed.value)) return false;
      break;
    case WalOpType::kDel:
    case WalOpType::kLPop:
    case WalOpType::kNoOp:
      break;
    case WalOpType::kPExpireAt:
      if (!ReadU64(&view, &parsed.expire_at_ms)) return false;
      break;
    case WalOpType::kIncrBy: {
      uint64_t raw_delta = 0;
      if (!ReadU64(&view, &raw_delta)) return false;
      parsed.delta = static_cast<int64_t>(raw_delta);
      break;
    }
    case WalOpType::kHSet: {
      uint32_t count = 0;
      if (!ReadU32(&view, &count)) return false;
      // Each entry takes at least 8 bytes (two 4-byte lengths).
      if (static_cast<size_t>(count) > view.size() / 8) return false;
      parsed.fields.reserve(count);
      for (uint32_t i = 0; i < count; ++i) {
        FieldValue fv;
        if (!ReadLenPrefixed(&view, &fv.field) || !ReadLenPrefixed(&view, &fv.value)) return false;
        parsed.fields.push_back(std::move(fv));
      }
      break;
    }
    case WalOpType::kHDel:
    case WalOpType::kLPush:
    case WalOpType::kRPush:
    case WalOpType::kSAdd:
    case WalOpType::kSRem:
    case WalOpType::kZRem: {
      uint32_t count = 0;
      if (!ReadU32(&view, &count)) return false;
      if (static_cast<size_t>(count) > view.size() / 4) return false;
      parsed.items.reserve(count);
      for (uint32_t i = 0; i < count; ++i) {
        std::string item;
        if (!ReadLenPrefixed(&view, &item)) return false;
        parsed.items.push_back(std::move(item));
      }
      break;
    }
    case WalOpType::kZAdd: {
      uint32_t count = 0;
      if (!ReadU32(&view, &count)) return false;
      if (static_cast<size_t>(count) > view.size() / 12) return false;
      parsed.score_members.reserve(count);
      for (uint32_t i = 0; i < count; ++i) {
        std::string_view score_bytes;
        if (!ReadBytes(&view, 8, &score_bytes)) return false;
        ScoreMember sm;
        if (!DecodeRawDouble(score_bytes, &sm.score) || std::isnan(sm.score)) return false;
        if (!ReadLenPrefixed(&view, &sm.member)) return false;
        parsed.score_members.push_back(std::move(sm));
      }
      break;
    }
  }

  // Must consume entire frame with no trailing garbage.
  if (!view.empty()) return false;
  *out = std::move(parsed);
  return true;
}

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

bool DecodeCompactSetWalOp(std::string_view log_blob, std::string_view meta_key,
                           std::string_view meta_val, WalOp* out) {
  if (!out) return false;
  uint64_t compact_ts_ms = 0;
  if (!DecodeCompactSetLogData(log_blob, &compact_ts_ms)) return false;
  uint64_t expire_at_ms = 0;
  std::string_view payload;
  if (!DecodeStringValue(meta_val, &expire_at_ms, &payload)) return false;

  WalOp parsed;
  parsed.type = WalOpType::kSet;
  parsed.write_ts_ms = compact_ts_ms;
  parsed.key.assign(meta_key.data(), meta_key.size());
  parsed.value.assign(payload.data(), payload.size());
  parsed.expire_at_ms = expire_at_ms;
  *out = std::move(parsed);
  return true;
}

}  // namespace kvstore::storage
