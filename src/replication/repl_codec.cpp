#include "replication/repl_codec.h"

#include <algorithm>
#include <cstring>
#include <limits>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

#include "protocol/resp.h"
#include "storage/encoding.h"

namespace kvstore::replication {

namespace {

void EncodeU16BE(uint16_t v, std::string* out) {
  const unsigned int uv = static_cast<unsigned int>(v);
  out->push_back(static_cast<char>((uv >> 8U) & 0xFFU));
  out->push_back(static_cast<char>(uv & 0xFFU));
}

bool DecodeU16BE(std::string_view bytes, uint16_t* out) {
  if (!out || bytes.size() < 2) return false;
  const auto* p = reinterpret_cast<const uint8_t*>(bytes.data());
  *out = static_cast<uint16_t>((static_cast<unsigned int>(p[0]) << 8U) |
                               static_cast<unsigned int>(p[1]));
  return true;
}

bool IsValidReplIdToken(std::string_view id) {
  if (id.empty() || id.size() > 256U) return false;
  for (char c : id) {
    if (c == ' ' || c == '\t' || c == '\r' || c == '\n' || c == '\0') return false;
  }
  return true;
}

std::vector<std::string_view> SplitSpaces(std::string_view s) {
  std::vector<std::string_view> parts;
  size_t i = 0;
  while (i < s.size()) {
    while (i < s.size() && s[i] == ' ') ++i;
    if (i >= s.size()) break;
    const size_t start = i;
    while (i < s.size() && s[i] != ' ') ++i;
    parts.push_back(s.substr(start, i - start));
  }
  return parts;
}

}  // namespace

bool IsSafeCheckpointFilename(std::string_view name) {
  if (name.empty() || name.size() > kMaxReplNameBytes) return false;
  if (name == "." || name == "..") return false;
  for (char c : name) {
    if (c == '/' || c == '\\' || c == '\0') return false;
  }
  return true;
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

std::string FormatContinueReply(std::string_view master_repl_id) {
  std::string out;
  out.reserve(10 + master_repl_id.size() + 2);
  out.append("+CONTINUE ");
  out.append(master_repl_id.data(), master_repl_id.size());
  out.append("\r\n");
  return out;
}

std::string FormatFullResyncReply(std::string_view master_repl_id, uint64_t exact_seq,
                                  uint64_t max_version, size_t file_count) {
  std::ostringstream oss;
  oss << "+FULLRESYNC " << master_repl_id << " " << exact_seq << " " << max_version << " "
      << file_count << "\r\n";
  return oss.str();
}

bool ParsePsyncReply(std::string_view line, PsyncReply* out) {
  if (!out) return false;
  if (line.rfind("+FULLRESYNC ", 0) == 0) {
    const auto parts = SplitSpaces(line.substr(12));
    if (parts.size() != 4 || !IsValidReplIdToken(parts[0])) return false;

    uint64_t ckpt_seq = 0;
    uint64_t max_ver = 0;
    uint64_t raw_file_count = 0;
    if (!storage::ParseStrictUint64(parts[1], &ckpt_seq) ||
        !storage::ParseStrictUint64(parts[2], &max_ver) ||
        !storage::ParseStrictUint64(parts[3], &raw_file_count)) {
      return false;
    }
    if (raw_file_count > static_cast<uint64_t>(std::numeric_limits<size_t>::max())) return false;

    PsyncReply parsed;
    parsed.kind = PsyncReply::Kind::kFullResync;
    parsed.master_repl_id.assign(parts[0].data(), parts[0].size());
    parsed.checkpoint_seq = ckpt_seq;
    parsed.master_max_version = max_ver;
    parsed.file_count = static_cast<size_t>(raw_file_count);
    *out = std::move(parsed);
    return true;
  }

  if (line.rfind("+CONTINUE ", 0) == 0) {
    const std::string_view master_id = line.substr(10);
    if (!IsValidReplIdToken(master_id)) return false;

    PsyncReply parsed;
    parsed.kind = PsyncReply::Kind::kContinue;
    parsed.master_repl_id.assign(master_id.data(), master_id.size());
    *out = std::move(parsed);
    return true;
  }

  return false;
}

bool EncodeFileHeaderFrame(const FileHeaderFrame& hdr, std::string* out) {
  if (!out || !IsSafeCheckpointFilename(hdr.relative_name)) return false;
  out->clear();
  out->reserve(1 + 2 + hdr.relative_name.size() + 8 + 4);
  out->push_back(static_cast<char>(FrameType::kFileHeader));
  EncodeU16BE(static_cast<uint16_t>(hdr.relative_name.size()), out);
  out->append(hdr.relative_name);
  storage::EncodeFixed64BE(hdr.file_size, out);
  storage::EncodeFixed32BE(hdr.crc32, out);
  return true;
}

void EncodeU64Frame(FrameType type, uint64_t value, std::string* out) {
  if (!out) return;
  out->clear();
  out->reserve(9);
  out->push_back(static_cast<char>(type));
  storage::EncodeFixed64BE(value, out);
}

bool EncodeWalOpFrameHeaderAndCrc(uint64_t seq_start, uint64_t seq_end, std::string_view payload,
                                  std::string* hdr_out, std::string* crc_out) {
  if (!hdr_out || !crc_out || payload.size() > kMaxWalOpPayloadBytes) return false;
  hdr_out->clear();
  hdr_out->reserve(1 + 8 + 8 + 4);
  hdr_out->push_back(static_cast<char>(FrameType::kWalOp));
  storage::EncodeFixed64BE(seq_start, hdr_out);
  storage::EncodeFixed64BE(seq_end, hdr_out);
  storage::EncodeFixed32BE(static_cast<uint32_t>(payload.size()), hdr_out);

  uint32_t crc = storage::Crc32(std::string_view(hdr_out->data() + 1, hdr_out->size() - 1), 0);
  crc = storage::Crc32(payload, crc);
  crc_out->clear();
  crc_out->reserve(4);
  storage::EncodeFixed32BE(crc, crc_out);
  return true;
}

bool EncodeWalOpFrame(uint64_t seq_start, uint64_t seq_end, std::string_view payload,
                      std::string* out) {
  if (!out) return false;
  std::string hdr;
  std::string crc;
  if (!EncodeWalOpFrameHeaderAndCrc(seq_start, seq_end, payload, &hdr, &crc)) return false;
  out->clear();
  out->reserve(hdr.size() + payload.size() + crc.size());
  out->append(hdr);
  out->append(payload);
  out->append(crc);
  return true;
}

void EncodeResyncRequiredFrame(std::string_view msg, std::string* out) {
  if (!out) return;
  const uint16_t len = static_cast<uint16_t>(std::min(msg.size(), kMaxReplNameBytes));
  out->clear();
  out->reserve(3 + len);
  out->push_back(static_cast<char>(FrameType::kResyncRequired));
  EncodeU16BE(len, out);
  out->append(msg.substr(0, len));
}

bool DecodeReplFrameFrom(ReadExactFn read_exact, void* ctx, ReplFrame* out) {
  if (!read_exact || !out) return false;
  uint8_t raw_type = 0;
  if (!read_exact(ctx, &raw_type, 1)) return false;

  ReplFrame parsed;
  switch (raw_type) {
    case static_cast<uint8_t>(FrameType::kFileHeader): {
      parsed.type = FrameType::kFileHeader;
      char len_buf[2];
      if (!read_exact(ctx, len_buf, 2)) return false;
      uint16_t name_len = 0;
      if (!DecodeU16BE(std::string_view(len_buf, 2), &name_len) || name_len == 0 ||
          name_len > kMaxReplNameBytes) {
        return false;
      }
      std::string name(name_len, '\0');
      if (!read_exact(ctx, name.data(), name_len)) return false;
      if (!IsSafeCheckpointFilename(name)) return false;
      char meta[12];
      if (!read_exact(ctx, meta, 12)) return false;
      const std::string_view meta_sv(meta, 12);
      uint64_t fsize = 0;
      uint32_t crc = 0;
      if (!storage::DecodeFixed64BE(meta_sv.substr(0, 8), &fsize) ||
          !storage::DecodeFixed32BE(meta_sv.substr(8, 4), &crc)) {
        return false;
      }
      parsed.file_header.relative_name = std::move(name);
      parsed.file_header.file_size = fsize;
      parsed.file_header.crc32 = crc;
      *out = std::move(parsed);
      return true;
    }
    case static_cast<uint8_t>(FrameType::kFullSyncEnd):
    case static_cast<uint8_t>(FrameType::kHeartbeat):
    case static_cast<uint8_t>(FrameType::kAck): {
      parsed.type = static_cast<FrameType>(raw_type);
      char buf[8];
      if (!read_exact(ctx, buf, 8)) return false;
      if (!storage::DecodeFixed64BE(std::string_view(buf, 8), &parsed.u64_value)) return false;
      *out = std::move(parsed);
      return true;
    }
    case static_cast<uint8_t>(FrameType::kWalOp): {
      parsed.type = FrameType::kWalOp;
      char hdr[20];
      if (!read_exact(ctx, hdr, 20)) return false;
      const std::string_view hdr_sv(hdr, 20);
      uint64_t seq_start = 0;
      uint64_t seq_end = 0;
      uint32_t payload_len = 0;
      if (!storage::DecodeFixed64BE(hdr_sv.substr(0, 8), &seq_start) ||
          !storage::DecodeFixed64BE(hdr_sv.substr(8, 8), &seq_end) ||
          !storage::DecodeFixed32BE(hdr_sv.substr(16, 4), &payload_len)) {
        return false;
      }
      if (seq_end < seq_start || static_cast<size_t>(payload_len) > kMaxWalOpPayloadBytes) {
        return false;
      }

      // Direct zero-copy read for typical WalOps; chunked read for large payloads prevents an
      // unverified header from pre-allocating up to 128 MiB before bytes actually arrive.
      constexpr size_t kDirectPayloadThreshold = 4096U;
      constexpr size_t kReadChunkBytes = 64U * 1024U;
      std::string payload;
      if (payload_len <= kDirectPayloadThreshold) {
        if (payload_len > 0) {
          payload.resize(payload_len);
          if (!read_exact(ctx, payload.data(), payload_len)) return false;
        }
      } else {
        char chunk[kReadChunkBytes];
        size_t remain = payload_len;
        while (remain > 0) {
          const size_t want = std::min(remain, sizeof(chunk));
          if (!read_exact(ctx, chunk, want)) return false;
          payload.append(chunk, want);
          remain -= want;
        }
      }

      char crc_raw[4];
      if (!read_exact(ctx, crc_raw, 4)) return false;
      uint32_t expected_crc = 0;
      if (!storage::DecodeFixed32BE(std::string_view(crc_raw, 4), &expected_crc)) return false;
      uint32_t actual_crc = storage::Crc32(hdr_sv, 0);
      actual_crc = storage::Crc32(payload, actual_crc);
      if (actual_crc != expected_crc) return false;

      parsed.wal_op.seq_start = seq_start;
      parsed.wal_op.seq_end = seq_end;
      parsed.wal_op.payload = std::move(payload);
      *out = std::move(parsed);
      return true;
    }
    case static_cast<uint8_t>(FrameType::kResyncRequired): {
      parsed.type = FrameType::kResyncRequired;
      char len_buf[2];
      if (!read_exact(ctx, len_buf, 2)) return false;
      uint16_t len = 0;
      if (!DecodeU16BE(std::string_view(len_buf, 2), &len) || len > kMaxReplNameBytes) {
        return false;
      }
      parsed.message.assign(len, '\0');
      if (len > 0 && !read_exact(ctx, parsed.message.data(), len)) return false;
      *out = std::move(parsed);
      return true;
    }
    default:
      return false;
  }
}

bool DecodeReplFrame(std::string_view wire, ReplFrame* out) {
  if (!out) return false;
  std::string_view cursor = wire;
  ReplFrame parsed;
  const bool ok = DecodeReplFrameFrom(
      [](void* raw_ctx, void* dst, size_t len) -> bool {
        auto* view = static_cast<std::string_view*>(raw_ctx);
        if (view->size() < len) return false;
        if (len > 0) {
          std::memcpy(dst, view->data(), len);
        }
        view->remove_prefix(len);
        return true;
      },
      &cursor, &parsed);
  if (!ok || !cursor.empty()) return false;
  *out = std::move(parsed);
  return true;
}

}  // namespace kvstore::replication
