#include "storage/encoding.h"

#include <charconv>
#include <cmath>
#include <cstring>

namespace kvstore::storage {

namespace {

constexpr size_t kStringHeaderBytes = 1 + 8;     // flags + expire_ms
constexpr size_t kCompoundHeaderBytes = 1 + 24;  // flags + expire_ms + version + size
constexpr size_t kListHeaderBytes = 1 + 40;      // compound + head + tail

bool IsValidKeyTypeByte(uint8_t raw) noexcept {
  return raw >= static_cast<uint8_t>(KeyType::kString) &&
         raw <= static_cast<uint8_t>(KeyType::kZSet);
}

uint64_t DoubleToBits(double value) noexcept {
  uint64_t bits = 0;
  std::memcpy(&bits, &value, sizeof(bits));
  return bits;
}

double BitsToDouble(uint64_t bits) noexcept {
  double value = 0.0;
  std::memcpy(&value, &bits, sizeof(value));
  return value;
}

}  // namespace

void EncodeFixed32BE(uint32_t value, std::string* out) {
  char buf[4];
  buf[0] = static_cast<char>((value >> 24U) & 0xFFU);
  buf[1] = static_cast<char>((value >> 16U) & 0xFFU);
  buf[2] = static_cast<char>((value >> 8U) & 0xFFU);
  buf[3] = static_cast<char>(value & 0xFFU);
  out->append(buf, sizeof(buf));
}

bool DecodeFixed32BE(std::string_view bytes, uint32_t* out) {
  if (bytes.size() < 4 || !out) return false;
  const auto* p = reinterpret_cast<const uint8_t*>(bytes.data());
  *out = (static_cast<uint32_t>(p[0]) << 24U) | (static_cast<uint32_t>(p[1]) << 16U) |
         (static_cast<uint32_t>(p[2]) << 8U) | static_cast<uint32_t>(p[3]);
  return true;
}

void EncodeFixed64BE(uint64_t value, std::string* out) {
  char buf[8];
  buf[0] = static_cast<char>((value >> 56U) & 0xFFU);
  buf[1] = static_cast<char>((value >> 48U) & 0xFFU);
  buf[2] = static_cast<char>((value >> 40U) & 0xFFU);
  buf[3] = static_cast<char>((value >> 32U) & 0xFFU);
  buf[4] = static_cast<char>((value >> 24U) & 0xFFU);
  buf[5] = static_cast<char>((value >> 16U) & 0xFFU);
  buf[6] = static_cast<char>((value >> 8U) & 0xFFU);
  buf[7] = static_cast<char>(value & 0xFFU);
  out->append(buf, sizeof(buf));
}

bool DecodeFixed64BE(std::string_view bytes, uint64_t* out) {
  if (bytes.size() < 8 || !out) return false;
  const auto* p = reinterpret_cast<const uint8_t*>(bytes.data());
  *out = (static_cast<uint64_t>(p[0]) << 56U) | (static_cast<uint64_t>(p[1]) << 48U) |
         (static_cast<uint64_t>(p[2]) << 40U) | (static_cast<uint64_t>(p[3]) << 32U) |
         (static_cast<uint64_t>(p[4]) << 24U) | (static_cast<uint64_t>(p[5]) << 16U) |
         (static_cast<uint64_t>(p[6]) << 8U) | static_cast<uint64_t>(p[7]);
  return true;
}

bool EncodeDoubleOrderPreserving(double value, std::string* out) {
  if (std::isnan(value) || !out) return false;
  if (value == 0.0) value = 0.0;  // Canonicalize -0.0 to +0.0.
  uint64_t bits = DoubleToBits(value);
  if ((bits >> 63U) == 0) {
    bits ^= (uint64_t{1} << 63U);
  } else {
    bits = ~bits;
  }
  EncodeFixed64BE(bits, out);
  return true;
}

bool DecodeDoubleOrderPreserving(std::string_view bytes, double* out) {
  uint64_t encoded = 0;
  if (!DecodeFixed64BE(bytes, &encoded) || !out) return false;
  if ((encoded >> 63U) != 0) {
    encoded ^= (uint64_t{1} << 63U);
  } else {
    encoded = ~encoded;
  }
  *out = BitsToDouble(encoded);
  return true;
}

bool EncodeRawDouble(double value, std::string* out) {
  if (std::isnan(value) || !out) return false;
  if (value == 0.0) value = 0.0;
  EncodeFixed64BE(DoubleToBits(value), out);
  return true;
}

bool DecodeRawDouble(std::string_view bytes, double* out) {
  uint64_t bits = 0;
  if (!DecodeFixed64BE(bytes, &bits) || !out) return false;
  *out = BitsToDouble(bits);
  return true;
}

void Metadata::Encode(std::string* out) const {
  if (!out) return;
  out->push_back(static_cast<char>(static_cast<uint8_t>(type) & 0x0FU));
  EncodeFixed64BE(expire_ms, out);
  if (type == KeyType::kString) {
    return;
  }
  EncodeFixed64BE(version, out);
  EncodeFixed64BE(size, out);
  if (type == KeyType::kList) {
    EncodeFixed64BE(head, out);
    EncodeFixed64BE(tail, out);
  }
}

bool Metadata::Decode(std::string_view bytes, Metadata* out) {
  if (!out || bytes.size() < kStringHeaderBytes) return false;
  const uint8_t type_byte = static_cast<uint8_t>(bytes[0]) & 0x0FU;
  if (!IsValidKeyTypeByte(type_byte)) return false;

  Metadata m;
  m.type = static_cast<KeyType>(type_byte);
  if (!DecodeFixed64BE(bytes.substr(1, 8), &m.expire_ms)) return false;

  if (m.type == KeyType::kString) {
    m.version = 0;
    m.size = bytes.size() - kStringHeaderBytes;
    *out = m;
    return true;
  }

  if (bytes.size() < kCompoundHeaderBytes) return false;
  if (!DecodeFixed64BE(bytes.substr(9, 8), &m.version)) return false;
  if (!DecodeFixed64BE(bytes.substr(17, 8), &m.size)) return false;

  if (m.type == KeyType::kList) {
    if (bytes.size() < kListHeaderBytes) return false;
    if (!DecodeFixed64BE(bytes.substr(25, 8), &m.head)) return false;
    if (!DecodeFixed64BE(bytes.substr(33, 8), &m.tail)) return false;
  }

  *out = m;
  return true;
}

void EncodeStringValue(uint64_t expire_ms, std::string_view payload, std::string* out) {
  if (!out) return;
  out->reserve(out->size() + kStringHeaderBytes + payload.size());
  out->push_back(static_cast<char>(static_cast<uint8_t>(KeyType::kString)));
  EncodeFixed64BE(expire_ms, out);
  out->append(payload.data(), payload.size());
}

bool DecodeStringValue(std::string_view raw, uint64_t* expire_ms, std::string_view* payload) {
  if (raw.size() < kStringHeaderBytes || !expire_ms || !payload) return false;
  const uint8_t type_byte = static_cast<uint8_t>(raw[0]) & 0x0FU;
  if (type_byte != static_cast<uint8_t>(KeyType::kString)) return false;
  if (!DecodeFixed64BE(raw.substr(1, 8), expire_ms)) return false;
  *payload = raw.substr(kStringHeaderBytes);
  return true;
}

std::string EncodeSubKeyPrefix(std::string_view user_key, uint64_t version) {
  std::string out;
  out.reserve(4 + user_key.size() + 8);
  EncodeFixed32BE(static_cast<uint32_t>(user_key.size()), &out);
  out.append(user_key.data(), user_key.size());
  EncodeFixed64BE(version, &out);
  return out;
}

bool ComputePrefixUpperBound(std::string_view prefix, std::string* out) {
  if (!out || prefix.empty()) return false;
  out->assign(prefix.data(), prefix.size());
  while (!out->empty()) {
    const unsigned char last = static_cast<unsigned char>(out->back());
    if (last < 0xFFU) {
      out->back() = static_cast<char>(last + 1U);
      return true;
    }
    out->pop_back();
  }
  return false;
}

std::string EncodeSubKey(std::string_view user_key, uint64_t version, std::string_view subkey) {
  std::string out;
  out.reserve(4 + user_key.size() + 8 + subkey.size());
  EncodeFixed32BE(static_cast<uint32_t>(user_key.size()), &out);
  out.append(user_key.data(), user_key.size());
  EncodeFixed64BE(version, &out);
  out.append(subkey.data(), subkey.size());
  return out;
}

bool DecodeSubKey(std::string_view internal_key, std::string_view* user_key, uint64_t* version,
                  std::string_view* subkey) {
  if (internal_key.size() < 12) return false;
  uint32_t key_len = 0;
  if (!DecodeFixed32BE(internal_key.substr(0, 4), &key_len)) return false;
  if (internal_key.size() < 4 + static_cast<size_t>(key_len) + 8) return false;

  std::string_view key_part = internal_key.substr(4, key_len);
  uint64_t ver = 0;
  if (!DecodeFixed64BE(internal_key.substr(4 + key_len, 8), &ver)) return false;
  std::string_view sub_part = internal_key.substr(4 + key_len + 8);

  if (user_key) *user_key = key_part;
  if (version) *version = ver;
  if (subkey) *subkey = sub_part;
  return true;
}

std::string EncodeListIndex(uint64_t index) {
  std::string out;
  out.reserve(8);
  EncodeFixed64BE(index, &out);
  return out;
}

bool EncodeZSetScoreKey(std::string_view user_key, uint64_t version, double score,
                        std::string_view member, std::string* out) {
  if (!out || std::isnan(score)) return false;
  out->reserve(out->size() + 4 + user_key.size() + 8 + 8 + member.size());
  EncodeFixed32BE(static_cast<uint32_t>(user_key.size()), out);
  out->append(user_key.data(), user_key.size());
  EncodeFixed64BE(version, out);
  if (!EncodeDoubleOrderPreserving(score, out)) return false;
  out->append(member.data(), member.size());
  return true;
}

bool DecodeZSetScoreKey(std::string_view internal_key, std::string_view* user_key,
                        uint64_t* version, double* score, std::string_view* member) {
  std::string_view subkey;
  if (!DecodeSubKey(internal_key, user_key, version, &subkey)) return false;
  if (subkey.size() < 8) return false;
  double decoded_score = 0.0;
  if (!DecodeDoubleOrderPreserving(subkey.substr(0, 8), &decoded_score)) return false;
  if (score) *score = decoded_score;
  if (member) *member = subkey.substr(8);
  return true;
}

uint64_t VersionGenerator::Next(uint64_t now_us) noexcept {
  const uint64_t floor_ver = (now_us << 11U) | 1ULL;
  uint64_t cur = last_.load(std::memory_order_relaxed);
  for (;;) {
    const uint64_t next = (cur + 1 > floor_ver) ? (cur + 1) : floor_ver;
    if (last_.compare_exchange_weak(cur, next, std::memory_order_acq_rel,
                                    std::memory_order_relaxed)) {
      return next;
    }
  }
}

uint64_t VersionGenerator::Current() const noexcept {
  return last_.load(std::memory_order_acquire);
}

void VersionGenerator::AdvanceAtLeast(uint64_t min_version) noexcept {
  uint64_t cur = last_.load(std::memory_order_relaxed);
  while (cur < min_version) {
    if (last_.compare_exchange_weak(cur, min_version, std::memory_order_acq_rel,
                                    std::memory_order_relaxed)) {
      break;
    }
  }
}

uint32_t Crc32(std::string_view data, uint32_t init) noexcept {
  uint32_t crc = ~init;
  for (unsigned char b : data) {
    crc ^= static_cast<uint32_t>(b);
    for (int bit = 0; bit < 8; ++bit) {
      const uint32_t mask = -(crc & 1U);
      crc = (crc >> 1U) ^ (0xEDB88320U & mask);
    }
  }
  return ~crc;
}

bool ParseCanonicalInt64(std::string_view s, int64_t* out) noexcept {
  if (s.empty() || !out) return false;
  if (s[0] == '-') {
    if (s.size() < 2 || s[1] == '0') return false;
  } else if (s.size() > 1 && s[0] == '0') {
    return false;
  }
  int64_t v = 0;
  const char* begin = s.data();
  const char* end = begin + s.size();
  auto res = std::from_chars(begin, end, v);
  if (res.ec != std::errc{} || res.ptr != end) return false;
  *out = v;
  return true;
}

bool ParseStrictUint64(std::string_view s, uint64_t* out) noexcept {
  if (s.empty() || !out) return false;
  uint64_t v = 0;
  const char* begin = s.data();
  const char* end = begin + s.size();
  auto res = std::from_chars(begin, end, v);
  if (res.ec != std::errc{} || res.ptr != end) return false;
  *out = v;
  return true;
}

}  // namespace kvstore::storage
