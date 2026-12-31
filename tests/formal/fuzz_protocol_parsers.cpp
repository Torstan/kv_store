#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <string_view>
#include <vector>

#include "protocol/resp.h"
#include "replication/repl_codec.h"
#include "storage/encoding.h"
#include "storage/wal_op.h"

namespace {

using kvstore::protocol::CommandArgs;
using kvstore::protocol::ParseStatus;
using kvstore::protocol::RespLimits;
using kvstore::protocol::RespParser;
using kvstore::replication::FrameType;
using kvstore::replication::PsyncReply;
using kvstore::replication::ReplFrame;
using kvstore::storage::FieldValueView;
using kvstore::storage::WalOp;
using kvstore::storage::WalOpType;
using kvstore::storage::WalOpView;

[[noreturn]] void FailContract(const char* msg) {
  std::fprintf(stderr, "[CONTRACT FAIL] %s\n", msg);
  std::fflush(stderr);
  std::abort();
}

bool WalOpEquals(const WalOp& a, const WalOp& b) {
  if (a.type != b.type || a.write_ts_ms != b.write_ts_ms || a.key != b.key || a.value != b.value ||
      a.expire_at_ms != b.expire_at_ms || a.delta != b.delta || a.items != b.items ||
      a.fields.size() != b.fields.size() || a.score_members.size() != b.score_members.size()) {
    return false;
  }
  for (size_t i = 0; i < a.fields.size(); ++i) {
    if (a.fields[i].field != b.fields[i].field || a.fields[i].value != b.fields[i].value) {
      return false;
    }
  }
  for (size_t i = 0; i < a.score_members.size(); ++i) {
    if (a.score_members[i].member != b.score_members[i].member ||
        a.score_members[i].score != b.score_members[i].score) {
      return false;
    }
  }
  return true;
}

// Target 0: RespParser chunk-size invariance & RespEncoder round-trip (found TCP split bug).
void FuzzRespParser(const uint8_t* data, size_t size) {
  if (size < 4) return;
  RespLimits limits;
  limits.max_array_len = 1U + (data[0] % 24U);
  limits.max_bulk_bytes = 1U + (data[1] % 64U);
  limits.max_inline_bytes = 2U + (data[2] % 64U);
  const size_t chunk = 1U + (data[3] % 7U);
  const std::string_view wire(reinterpret_cast<const char*>(data + 4), size - 4);

  RespParser chunked(limits);
  RespParser whole(limits);
  whole.Feed(wire);

  std::vector<CommandArgs> chunked_cmds;
  ParseStatus chunked_final = ParseStatus::kIncomplete;
  size_t off = 0;
  while (off < wire.size()) {
    const size_t step = std::min(chunk, wire.size() - off);
    chunked.Feed(wire.substr(off, step));
    off += step;
    for (;;) {
      CommandArgs cmd;
      std::string err;
      const ParseStatus st = chunked.TryPop(&cmd, &err);
      if (st == ParseStatus::kOk) {
        chunked_cmds.push_back(std::move(cmd));
      } else {
        chunked_final = st;
        break;
      }
    }
    if (chunked_final == ParseStatus::kProtocolError) break;
  }

  std::vector<CommandArgs> whole_cmds;
  ParseStatus whole_final = ParseStatus::kIncomplete;
  for (;;) {
    CommandArgs cmd;
    std::string err;
    const ParseStatus st = whole.TryPop(&cmd, &err);
    if (st == ParseStatus::kOk) {
      whole_cmds.push_back(std::move(cmd));
    } else {
      whole_final = st;
      break;
    }
  }

  if (chunked_final != whole_final) FailContract("RespParser chunk-size final status divergence");
  if (chunked_cmds.size() != whole_cmds.size())
    FailContract("RespParser chunk-size count mismatch");
  for (size_t i = 0; i < chunked_cmds.size(); ++i) {
    if (chunked_cmds[i].args != whole_cmds[i].args) FailContract("RespParser chunk-size args diff");
    if (!chunked_cmds[i].args.empty()) {
      std::string encoded;
      kvstore::protocol::RespEncoder::AppendArrayHeader(&encoded, chunked_cmds[i].args.size());
      for (const auto& a : chunked_cmds[i].args) {
        kvstore::protocol::RespEncoder::AppendBulkString(&encoded, a);
      }
      RespParser rt(RespLimits{});
      rt.Feed(encoded);
      CommandArgs rt_cmd;
      if (rt.TryPop(&rt_cmd) != ParseStatus::kOk || rt_cmd.args != chunked_cmds[i].args ||
          rt.BufferedBytes() != 0) {
        FailContract("RespEncoder -> RespParser round-trip mismatch");
      }
    }
  }
  chunked.Reset();
  if (chunked.BufferedBytes() != 0) FailContract("RespParser::Reset did not clear buffer");
}

// Target 1: WalOp decoder (raw & KVOP v1 magic-guided across all 14 types; found NaN kZAdd bug).
void CheckWalOpBlob(std::string_view blob) {
  WalOp op;
  if (!kvstore::storage::DecodeWalOp(blob, &op)) return;

  if (op.type == WalOpType::kZAdd) {
    for (const auto& sm : op.score_members) {
      if (std::isnan(sm.score)) FailContract("DecodeWalOp accepted NaN score in kZAdd");
    }
  }

  std::string re;
  kvstore::storage::EncodeWalOp(op, &re);
  WalOp op2;
  if (!kvstore::storage::DecodeWalOp(re, &op2) || !WalOpEquals(op, op2)) {
    FailContract("DecodeWalOp -> EncodeWalOp -> DecodeWalOp round-trip mismatch");
  }

  std::vector<FieldValueView> field_views;
  field_views.reserve(op.fields.size());
  for (const auto& fv : op.fields) field_views.push_back({fv.field, fv.value});
  std::vector<std::string_view> item_views;
  item_views.reserve(op.items.size());
  for (const auto& item : op.items) item_views.emplace_back(item);

  WalOpView view;
  view.type = op.type;
  view.write_ts_ms = op.write_ts_ms;
  view.key = op.key;
  view.value = op.value;
  view.expire_at_ms = op.expire_at_ms;
  view.delta = op.delta;
  view.fields = field_views.data();
  view.field_count = field_views.size();
  view.items = item_views.data();
  view.item_count = item_views.size();
  view.score_members = &op.score_members;

  std::string view_re;
  kvstore::storage::EncodeWalOp(view, &view_re);
  if (view_re != re) FailContract("EncodeWalOp(WalOpView) diverged from EncodeWalOp(WalOp)");
  if (!op.items.empty()) {
    view.items = nullptr;
    view.item_count = 0;
    view.owned_items = &op.items;
    kvstore::storage::EncodeWalOp(view, &view_re);
    if (view_re != re) FailContract("EncodeWalOp(WalOpView owned_items) diverged");
  }
}

void FuzzWalOp(const uint8_t* data, size_t size) {
  if (size == 0) return;
  CheckWalOpBlob(std::string_view(reinterpret_cast<const char*>(data), size));

  std::string guided;
  guided.reserve(6 + size);
  guided.append("KVOP", 4);
  guided.push_back(static_cast<char>(1));
  guided.push_back(static_cast<char>(1U + (data[0] % 14U)));
  guided.append(reinterpret_cast<const char*>(data + 1), size - 1);
  CheckWalOpBlob(guided);
}

// Target 2: Compact SET WAL marker (KVOS v1) & inline String metadata reconstruction.
void FuzzCompactSetWalOp(const uint8_t* data, size_t size) {
  const std::string_view raw(reinterpret_cast<const char*>(data), size);
  uint64_t ts = 0;
  if (kvstore::storage::DecodeCompactSetLogData(raw, &ts)) {
    char re[kvstore::storage::kCompactSetLogBytes];
    kvstore::storage::EncodeCompactSetLogData(ts, re);
    if (std::string_view(re, sizeof(re)) != raw) {
      FailContract("DecodeCompactSetLogData round-trip mismatch");
    }
  }

  if (size < 2) return;
  const size_t key_len = std::min<size_t>(data[0], size - 2);
  const std::string_view meta_key(reinterpret_cast<const char*>(data + 1), key_len);
  const std::string_view meta_val(reinterpret_cast<const char*>(data + 1 + key_len),
                                  size - 1 - key_len);

  WalOp raw_op;
  (void)kvstore::storage::DecodeCompactSetWalOp(raw, meta_key, meta_val, &raw_op);

  // Magic-guided KVOS blob paired with arbitrary metadata_cf value.
  char marker[kvstore::storage::kCompactSetLogBytes];
  const uint64_t guided_ts = static_cast<uint64_t>(data[size - 1]) * 1000ULL;
  kvstore::storage::EncodeCompactSetLogData(guided_ts, marker);
  WalOp op;
  if (kvstore::storage::DecodeCompactSetWalOp(std::string_view(marker, sizeof(marker)), meta_key,
                                              meta_val, &op)) {
    if (op.type != WalOpType::kSet || op.write_ts_ms != guided_ts || op.key != meta_key) {
      FailContract("DecodeCompactSetWalOp populated inconsistent WalOp");
    }
    std::string encoded;
    kvstore::storage::EncodeWalOp(op, &encoded);
    WalOp decoded;
    if (!kvstore::storage::DecodeWalOp(encoded, &decoded) || !WalOpEquals(op, decoded)) {
      FailContract("KVOS -> KVOP round-trip mismatch");
    }
  }
}

// Target 3: Replication handshake (+FULLRESYNC/+CONTINUE) & binary ReplFrame codecs.
void CheckReplFrame(std::string_view wire) {
  ReplFrame frame;
  if (!kvstore::replication::DecodeReplFrame(wire, &frame)) return;

  std::string re;
  switch (frame.type) {
    case FrameType::kFileHeader:
      if (!kvstore::replication::IsSafeCheckpointFilename(frame.file_header.relative_name)) {
        FailContract("DecodeReplFrame accepted unsafe checkpoint filename");
      }
      if (!kvstore::replication::EncodeFileHeaderFrame(frame.file_header, &re)) {
        FailContract("EncodeFileHeaderFrame failed on decoded frame");
      }
      break;
    case FrameType::kFullSyncEnd:
    case FrameType::kHeartbeat:
    case FrameType::kAck:
      kvstore::replication::EncodeU64Frame(frame.type, frame.u64_value, &re);
      break;
    case FrameType::kWalOp:
      if (frame.wal_op.seq_end < frame.wal_op.seq_start) {
        FailContract("DecodeReplFrame accepted inverted WalOp seq range");
      }
      if (!kvstore::replication::EncodeWalOpFrame(frame.wal_op.seq_start, frame.wal_op.seq_end,
                                                  frame.wal_op.payload, &re)) {
        FailContract("EncodeWalOpFrame failed on decoded frame");
      }
      break;
    case FrameType::kResyncRequired:
      kvstore::replication::EncodeResyncRequiredFrame(frame.message, &re);
      break;
  }
  if (re != wire) {
    FailContract("DecodeReplFrame -> Encode round-trip mismatch");
  }
}

void FuzzReplCodec(const uint8_t* data, size_t size) {
  if (size == 0) return;
  const std::string_view raw(reinterpret_cast<const char*>(data), size);

  // Handshake parser (raw + prefix-guided).
  auto check_psync = [](std::string_view line) {
    PsyncReply reply;
    if (!kvstore::replication::ParsePsyncReply(line, &reply)) return;
    const std::string re = (reply.kind == PsyncReply::Kind::kContinue)
                               ? kvstore::replication::FormatContinueReply(reply.master_repl_id)
                               : kvstore::replication::FormatFullResyncReply(
                                     reply.master_repl_id, reply.checkpoint_seq,
                                     reply.master_max_version, reply.file_count);
    PsyncReply reply2;
    if (re.size() < 2 ||
        !kvstore::replication::ParsePsyncReply(std::string_view(re).substr(0, re.size() - 2),
                                               &reply2) ||
        reply2.kind != reply.kind || reply2.master_repl_id != reply.master_repl_id ||
        reply2.checkpoint_seq != reply.checkpoint_seq ||
        reply2.master_max_version != reply.master_max_version ||
        reply2.file_count != reply.file_count) {
      FailContract("ParsePsyncReply round-trip mismatch");
    }
  };
  check_psync(raw);
  check_psync(std::string("+FULLRESYNC ") + std::string(raw));
  check_psync(std::string("+CONTINUE ") + std::string(raw));

  // Binary frame parser (raw + guided CRC-valid kWalOp).
  CheckReplFrame(raw);
  if (size >= 16) {
    uint64_t s1 = 0;
    uint64_t s2 = 0;
    kvstore::storage::DecodeFixed64BE(raw.substr(0, 8), &s1);
    kvstore::storage::DecodeFixed64BE(raw.substr(8, 8), &s2);
    std::string guided_wal;
    if (kvstore::replication::EncodeWalOpFrame(s1, s2, raw.substr(16), &guided_wal)) {
      CheckReplFrame(guided_wal);
    }
  }
}

}  // namespace

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
  if (size == 0) return 0;
  switch (data[0] & 3U) {
    case 0:
      FuzzRespParser(data + 1, size - 1);
      break;
    case 1:
      FuzzWalOp(data + 1, size - 1);
      break;
    case 2:
      FuzzCompactSetWalOp(data + 1, size - 1);
      break;
    default:
      FuzzReplCodec(data + 1, size - 1);
      break;
  }
  return 0;
}
