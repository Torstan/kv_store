#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace kvstore::storage {

struct FieldValue {
  std::string field;
  std::string value;
};

struct ScoreMember {
  double score{0.0};
  std::string member;
};

enum class WalOpType : uint8_t {
  kSet = 1,
  kDel = 2,
  kPExpireAt = 3,
  kIncrBy = 4,
  kHSet = 5,
  kHDel = 6,
  kLPush = 7,
  kRPush = 8,
  kLPop = 9,
  kSAdd = 10,
  kSRem = 11,
  kZAdd = 12,
  kZRem = 13,
  kNoOp = 14,
};

struct WalOp {
  WalOpType type{WalOpType::kNoOp};
  uint64_t write_ts_ms{0};
  std::string key;
  std::string value;
  uint64_t expire_at_ms{0};
  int64_t delta{0};
  std::vector<FieldValue> fields;
  std::vector<std::string> items;
  std::vector<ScoreMember> score_members;
};

struct FieldValueView {
  std::string_view field;
  std::string_view value;
};

void EncodeWalOp(const WalOp& op, std::string* out);
void EncodeHSetWalOp(uint64_t write_ts_ms, std::string_view key, const FieldValueView* fields,
                     size_t count, std::string* out);
void EncodeSAddWalOp(uint64_t write_ts_ms, std::string_view key, const std::string_view* members,
                     size_t count, std::string* out);
bool DecodeWalOp(std::string_view bytes, WalOp* out);

}  // namespace kvstore::storage
