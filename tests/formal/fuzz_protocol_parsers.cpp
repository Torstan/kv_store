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
#include "storage/wal_op.h"

namespace {

using kvstore::protocol::CommandArgs;
using kvstore::protocol::ParseStatus;
using kvstore::protocol::RespLimits;
using kvstore::protocol::RespParser;
using kvstore::storage::FieldValueView;
using kvstore::storage::WalOp;
using kvstore::storage::WalOpType;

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
  if (op.type == WalOpType::kHSet) {
    std::vector<FieldValueView> views;
    views.reserve(op.fields.size());
    for (const auto& fv : op.fields) views.push_back({fv.field, fv.value});
    std::string fast_re;
    kvstore::storage::EncodeHSetWalOp(op.write_ts_ms, op.key, views.data(), views.size(), &fast_re);
    if (fast_re != re) FailContract("EncodeHSetWalOp diverged from EncodeWalOp");
  }
  if (op.type == WalOpType::kSAdd) {
    std::vector<std::string_view> views;
    views.reserve(op.items.size());
    for (const auto& m : op.items) views.emplace_back(m);
    std::string fast_re;
    kvstore::storage::EncodeSAddWalOp(op.write_ts_ms, op.key, views.data(), views.size(), &fast_re);
    if (fast_re != re) FailContract("EncodeSAddWalOp diverged from EncodeWalOp");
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

}  // namespace

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
  if (size == 0) return 0;
  if ((data[0] & 1U) == 0) {
    FuzzRespParser(data + 1, size - 1);
  } else {
    FuzzWalOp(data + 1, size - 1);
  }
  return 0;
}
