#include "command/dispatcher.h"

#include <cctype>
#include <cerrno>
#include <charconv>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <string>
#include <string_view>
#include <vector>

namespace kvstore::command {

namespace {

using protocol::RespEncoder::AppendArrayHeader;
using protocol::RespEncoder::AppendBulkString;
using protocol::RespEncoder::AppendError;
using protocol::RespEncoder::AppendInteger;
using protocol::RespEncoder::AppendNullBulk;
using protocol::RespEncoder::AppendSimpleString;
using storage::FieldValue;
using storage::KeyType;
using storage::KeyTypeName;
using storage::ScoreMember;
using storage::SetOptions;
using storage::StatusCode;
using storage::StorageEngine;
using storage::StorageStatus;

std::string ToUpperAscii(std::string_view s) {
  std::string out;
  out.reserve(s.size());
  for (unsigned char c : s) {
    out.push_back(static_cast<char>(std::toupper(c)));
  }
  return out;
}

bool EqualsIgnoreCase(std::string_view a, std::string_view b) {
  if (a.size() != b.size()) return false;
  for (size_t i = 0; i < a.size(); ++i) {
    if (std::toupper(static_cast<unsigned char>(a[i])) !=
        std::toupper(static_cast<unsigned char>(b[i]))) {
      return false;
    }
  }
  return true;
}

bool ParseInt64(std::string_view s, int64_t* out) {
  if (s.empty() || !out) return false;
  int64_t v = 0;
  const char* begin = s.data();
  const char* end = begin + s.size();
  auto res = std::from_chars(begin, end, v);
  if (res.ec != std::errc{} || res.ptr != end) return false;
  *out = v;
  return true;
}

bool ParseScore(std::string_view s, double* out) {
  if (s.empty() || !out) return false;
  if (std::isspace(static_cast<unsigned char>(s.front())) ||
      std::isspace(static_cast<unsigned char>(s.back()))) {
    return false;
  }
  if (EqualsIgnoreCase(s, "inf") || EqualsIgnoreCase(s, "+inf") ||
      EqualsIgnoreCase(s, "infinity") || EqualsIgnoreCase(s, "+infinity")) {
    *out = std::numeric_limits<double>::infinity();
    return true;
  }
  if (EqualsIgnoreCase(s, "-inf") || EqualsIgnoreCase(s, "-infinity")) {
    *out = -std::numeric_limits<double>::infinity();
    return true;
  }

  std::string copy(s);
  char* endptr = nullptr;
  errno = 0;
  double val = std::strtod(copy.c_str(), &endptr);
  if (endptr != copy.c_str() + copy.size() || std::isnan(val)) return false;
  if (errno == ERANGE && std::isinf(val)) return false;
  if (val == 0.0) val = 0.0;
  *out = val;
  return true;
}

std::string FormatScore(double val) {
  if (std::isinf(val)) {
    return val > 0 ? "inf" : "-inf";
  }
  if (val == 0.0) return "0";
  char buf[64];
  int n = std::snprintf(buf, sizeof(buf), "%.17g", val);
  if (n <= 0) return "0";
  return std::string(buf, static_cast<size_t>(n));
}

void AppendStorageError(std::string* out, const StorageStatus& s) {
  if (s.code == StatusCode::kWrongType || s.message.rfind("ERR ", 0) == 0 ||
      s.message.rfind("WRONGTYPE ", 0) == 0) {
    AppendError(out, s.message);
  } else {
    AppendError(out, "ERR " + s.message);
  }
}

std::string SanitizeRespInline(std::string_view s) {
  std::string out;
  out.reserve(s.size());
  for (char c : s) {
    out.push_back((c == '\r' || c == '\n') ? ' ' : c);
  }
  return out;
}

CommandRoute WrongArity(std::string_view cmd_name) {
  CommandRoute route;
  route.kind = RouteKind::kError;
  std::string lower;
  lower.reserve(cmd_name.size());
  for (unsigned char c : cmd_name) {
    char ch = static_cast<char>(std::tolower(c));
    lower.push_back((ch == '\r' || ch == '\n') ? ' ' : ch);
  }
  AppendError(&route.error_resp, "ERR wrong number of arguments for '" + lower + "' command");
  return route;
}

CommandRoute SyntaxError() {
  CommandRoute route;
  route.kind = RouteKind::kError;
  AppendError(&route.error_resp, "ERR syntax error");
  return route;
}

}  // namespace

CommandRoute CommandDispatcher::Classify(const protocol::CommandArgs& cmd) {
  CommandRoute route;
  if (cmd.args.empty()) {
    route.kind = RouteKind::kError;
    AppendError(&route.error_resp, "ERR empty command");
    return route;
  }

  const std::string name = ToUpperAscii(cmd.args[0]);
  const size_t argc = cmd.args.size();

  if (name == "PING") {
    if (argc != 1 && argc != 2) return WrongArity(cmd.args[0]);
    route.kind = RouteKind::kLocal;
    return route;
  }
  if (name == "INFO") {
    if (argc != 1 && argc != 2) return WrongArity(cmd.args[0]);
    route.kind = RouteKind::kAdmin;
    return route;
  }
  if (name == "ROLE") {
    if (argc != 1) return WrongArity(cmd.args[0]);
    route.kind = RouteKind::kAdmin;
    return route;
  }
  if (name == "REPLICAOF" || name == "SLAVEOF") {
    if (argc != 3) return WrongArity(cmd.args[0]);
    route.kind = RouteKind::kAdmin;
    return route;
  }
  if (name == "PSYNC") {
    if (argc != 3 && argc != 4) return WrongArity(cmd.args[0]);
    route.kind = RouteKind::kPsync;
    return route;
  }
  if (name == "DEL") {
    if (argc < 2) return WrongArity(cmd.args[0]);
    route.kind = RouteKind::kMultiKey;
    route.multi_op = MultiKeyOp::kDel;
    route.is_write = true;
    return route;
  }
  if (name == "EXISTS") {
    if (argc < 2) return WrongArity(cmd.args[0]);
    route.kind = RouteKind::kMultiKey;
    route.multi_op = MultiKeyOp::kExists;
    return route;
  }
  if (name == "MGET") {
    if (argc < 2) return WrongArity(cmd.args[0]);
    route.kind = RouteKind::kMultiKey;
    route.multi_op = MultiKeyOp::kMGet;
    return route;
  }

  // Single-key commands.
  if (name == "GET" || name == "TYPE" || name == "TTL" || name == "HGETALL" || name == "LPOP" ||
      name == "SMEMBERS") {
    if (argc != 2) return WrongArity(cmd.args[0]);
    route.kind = RouteKind::kSingleKey;
    route.is_write = (name == "LPOP");
    return route;
  }
  if (name == "EXPIRE" || name == "INCRBY" || name == "HGET" || name == "SISMEMBER" ||
      name == "ZSCORE") {
    if (argc != 3) return WrongArity(cmd.args[0]);
    route.kind = RouteKind::kSingleKey;
    route.is_write = (name == "EXPIRE" || name == "INCRBY");
    return route;
  }
  if (name == "SET") {
    if (argc != 3 && argc != 5) {
      return (argc < 3) ? WrongArity(cmd.args[0]) : SyntaxError();
    }
    if (argc == 5 && !EqualsIgnoreCase(cmd.args[3], "EX") && !EqualsIgnoreCase(cmd.args[3], "PX")) {
      return SyntaxError();
    }
    route.kind = RouteKind::kSingleKey;
    route.is_write = true;
    return route;
  }
  if (name == "HSET" || name == "ZADD") {
    if (argc < 4 || ((argc - 2) % 2) != 0) return WrongArity(cmd.args[0]);
    route.kind = RouteKind::kSingleKey;
    route.is_write = true;
    return route;
  }
  if (name == "HDEL" || name == "LPUSH" || name == "RPUSH" || name == "SADD" || name == "SREM" ||
      name == "ZREM") {
    if (argc < 3) return WrongArity(cmd.args[0]);
    route.kind = RouteKind::kSingleKey;
    route.is_write = true;
    return route;
  }
  if (name == "LRANGE") {
    if (argc != 4) return WrongArity(cmd.args[0]);
    route.kind = RouteKind::kSingleKey;
    return route;
  }
  if (name == "ZRANGE") {
    if (argc != 4 && argc != 5) {
      return (argc < 4) ? WrongArity(cmd.args[0]) : SyntaxError();
    }
    if (argc == 5 && !EqualsIgnoreCase(cmd.args[4], "WITHSCORES")) {
      return SyntaxError();
    }
    route.kind = RouteKind::kSingleKey;
    return route;
  }

  route.kind = RouteKind::kError;
  AppendError(&route.error_resp, "ERR unknown command '" + SanitizeRespInline(cmd.args[0]) + "'");
  return route;
}

void CommandDispatcher::ExecuteLocal(const protocol::CommandArgs& cmd, std::string* out_resp) {
  if (!out_resp) return;
  if (cmd.args.size() == 1) {
    AppendSimpleString(out_resp, "PONG");
  } else {
    AppendBulkString(out_resp, cmd.args[1]);
  }
}

void CommandDispatcher::ExecuteSingleKey(StorageEngine& storage, const protocol::CommandArgs& cmd,
                                         std::string* out_resp) {
  if (!out_resp || cmd.args.size() < 2) return;
  const std::string name = ToUpperAscii(cmd.args[0]);
  const std::string_view key = cmd.args[1];

  // --- Generic ---
  if (name == "TYPE") {
    KeyType type = KeyType::kNone;
    StorageStatus s = storage.Type(key, &type);
    if (!s.ok()) {
      AppendStorageError(out_resp, s);
      return;
    }
    AppendSimpleString(out_resp, KeyTypeName(type));
    return;
  }
  if (name == "EXPIRE") {
    int64_t seconds = 0;
    if (!ParseInt64(cmd.args[2], &seconds)) {
      AppendError(out_resp, "ERR value is not an integer or out of range");
      return;
    }
    bool updated = false;
    StorageStatus s = storage.Expire(key, seconds, &updated);
    if (!s.ok()) {
      AppendStorageError(out_resp, s);
      return;
    }
    AppendInteger(out_resp, updated ? 1 : 0);
    return;
  }
  if (name == "TTL") {
    int64_t ttl = -2;
    StorageStatus s = storage.Ttl(key, &ttl);
    if (!s.ok()) {
      AppendStorageError(out_resp, s);
      return;
    }
    AppendInteger(out_resp, ttl);
    return;
  }

  // --- String ---
  if (name == "GET") {
    std::optional<std::string> value;
    StorageStatus s = storage.Get(key, &value);
    if (!s.ok()) {
      AppendStorageError(out_resp, s);
      return;
    }
    if (!value.has_value()) {
      AppendNullBulk(out_resp);
    } else {
      AppendBulkString(out_resp, *value);
    }
    return;
  }
  if (name == "SET") {
    SetOptions opts;
    if (cmd.args.size() == 5) {
      int64_t raw_ttl = 0;
      if (!ParseInt64(cmd.args[4], &raw_ttl)) {
        AppendError(out_resp, "ERR value is not an integer or out of range");
        return;
      }
      if (raw_ttl <= 0) {
        AppendError(out_resp, "ERR invalid expire time in set");
        return;
      }
      if (EqualsIgnoreCase(cmd.args[3], "EX")) {
        if (raw_ttl > std::numeric_limits<int64_t>::max() / 1000) {
          AppendError(out_resp, "ERR invalid expire time in set");
          return;
        }
        opts.ttl_ms = raw_ttl * 1000;
      } else {
        opts.ttl_ms = raw_ttl;
      }
    }
    StorageStatus s = storage.Set(key, cmd.args[2], opts);
    if (!s.ok()) {
      AppendStorageError(out_resp, s);
      return;
    }
    AppendSimpleString(out_resp, "OK");
    return;
  }
  if (name == "INCRBY") {
    int64_t delta = 0;
    if (!ParseInt64(cmd.args[2], &delta)) {
      AppendError(out_resp, "ERR value is not an integer or out of range");
      return;
    }
    int64_t new_val = 0;
    StorageStatus s = storage.IncrBy(key, delta, &new_val);
    if (!s.ok()) {
      AppendStorageError(out_resp, s);
      return;
    }
    AppendInteger(out_resp, new_val);
    return;
  }

  // --- Hash ---
  if (name == "HSET") {
    std::vector<FieldValue> fields;
    fields.reserve((cmd.args.size() - 2) / 2);
    for (size_t i = 2; i < cmd.args.size(); i += 2) {
      fields.push_back({cmd.args[i], cmd.args[i + 1]});
    }
    int64_t added = 0;
    StorageStatus s = storage.HSet(key, fields, &added);
    if (!s.ok()) {
      AppendStorageError(out_resp, s);
      return;
    }
    AppendInteger(out_resp, added);
    return;
  }
  if (name == "HGET") {
    std::optional<std::string> value;
    StorageStatus s = storage.HGet(key, cmd.args[2], &value);
    if (!s.ok()) {
      AppendStorageError(out_resp, s);
      return;
    }
    if (!value.has_value()) {
      AppendNullBulk(out_resp);
    } else {
      AppendBulkString(out_resp, *value);
    }
    return;
  }
  if (name == "HDEL") {
    std::vector<std::string> fields(cmd.args.begin() + 2, cmd.args.end());
    int64_t removed = 0;
    StorageStatus s = storage.HDel(key, fields, &removed);
    if (!s.ok()) {
      AppendStorageError(out_resp, s);
      return;
    }
    AppendInteger(out_resp, removed);
    return;
  }
  if (name == "HGETALL") {
    std::vector<FieldValue> entries;
    StorageStatus s = storage.HGetAll(key, &entries);
    if (!s.ok()) {
      AppendStorageError(out_resp, s);
      return;
    }
    size_t reserve_bytes = 24;
    for (const auto& fv : entries) {
      reserve_bytes += 20 + fv.field.size() + fv.value.size();
    }
    out_resp->reserve(out_resp->size() + reserve_bytes);
    AppendArrayHeader(out_resp, entries.size() * 2);
    for (const auto& fv : entries) {
      AppendBulkString(out_resp, fv.field);
      AppendBulkString(out_resp, fv.value);
    }
    return;
  }

  // --- List ---
  if (name == "LPUSH" || name == "RPUSH") {
    std::vector<std::string> elems(cmd.args.begin() + 2, cmd.args.end());
    int64_t new_len = 0;
    StorageStatus s = (name == "LPUSH") ? storage.LPush(key, elems, &new_len)
                                        : storage.RPush(key, elems, &new_len);
    if (!s.ok()) {
      AppendStorageError(out_resp, s);
      return;
    }
    AppendInteger(out_resp, new_len);
    return;
  }
  if (name == "LPOP") {
    std::optional<std::string> value;
    StorageStatus s = storage.LPop(key, &value);
    if (!s.ok()) {
      AppendStorageError(out_resp, s);
      return;
    }
    if (!value.has_value()) {
      AppendNullBulk(out_resp);
    } else {
      AppendBulkString(out_resp, *value);
    }
    return;
  }
  if (name == "LRANGE") {
    int64_t start = 0;
    int64_t stop = 0;
    if (!ParseInt64(cmd.args[2], &start) || !ParseInt64(cmd.args[3], &stop)) {
      AppendError(out_resp, "ERR value is not an integer or out of range");
      return;
    }
    std::vector<std::string> elems;
    StorageStatus s = storage.LRange(key, start, stop, &elems);
    if (!s.ok()) {
      AppendStorageError(out_resp, s);
      return;
    }
    size_t reserve_bytes = 24;
    for (const auto& e : elems) {
      reserve_bytes += 10 + e.size();
    }
    out_resp->reserve(out_resp->size() + reserve_bytes);
    AppendArrayHeader(out_resp, elems.size());
    for (const auto& e : elems) {
      AppendBulkString(out_resp, e);
    }
    return;
  }

  // --- Set ---
  if (name == "SADD") {
    std::vector<std::string> members(cmd.args.begin() + 2, cmd.args.end());
    int64_t added = 0;
    StorageStatus s = storage.SAdd(key, members, &added);
    if (!s.ok()) {
      AppendStorageError(out_resp, s);
      return;
    }
    AppendInteger(out_resp, added);
    return;
  }
  if (name == "SREM") {
    std::vector<std::string> members(cmd.args.begin() + 2, cmd.args.end());
    int64_t removed = 0;
    StorageStatus s = storage.SRem(key, members, &removed);
    if (!s.ok()) {
      AppendStorageError(out_resp, s);
      return;
    }
    AppendInteger(out_resp, removed);
    return;
  }
  if (name == "SISMEMBER") {
    bool is_member = false;
    StorageStatus s = storage.SIsMember(key, cmd.args[2], &is_member);
    if (!s.ok()) {
      AppendStorageError(out_resp, s);
      return;
    }
    AppendInteger(out_resp, is_member ? 1 : 0);
    return;
  }
  if (name == "SMEMBERS") {
    std::vector<std::string> members;
    StorageStatus s = storage.SMembers(key, &members);
    if (!s.ok()) {
      AppendStorageError(out_resp, s);
      return;
    }
    size_t reserve_bytes = 24;
    for (const auto& m : members) {
      reserve_bytes += 10 + m.size();
    }
    out_resp->reserve(out_resp->size() + reserve_bytes);
    AppendArrayHeader(out_resp, members.size());
    for (const auto& m : members) {
      AppendBulkString(out_resp, m);
    }
    return;
  }

  // --- ZSet ---
  if (name == "ZADD") {
    std::vector<ScoreMember> members;
    members.reserve((cmd.args.size() - 2) / 2);
    for (size_t i = 2; i < cmd.args.size(); i += 2) {
      double sc = 0.0;
      if (!ParseScore(cmd.args[i], &sc)) {
        AppendError(out_resp, "ERR value is not a valid float");
        return;
      }
      members.push_back({sc, cmd.args[i + 1]});
    }
    int64_t added = 0;
    StorageStatus s = storage.ZAdd(key, members, &added);
    if (!s.ok()) {
      AppendStorageError(out_resp, s);
      return;
    }
    AppendInteger(out_resp, added);
    return;
  }
  if (name == "ZREM") {
    std::vector<std::string> members(cmd.args.begin() + 2, cmd.args.end());
    int64_t removed = 0;
    StorageStatus s = storage.ZRem(key, members, &removed);
    if (!s.ok()) {
      AppendStorageError(out_resp, s);
      return;
    }
    AppendInteger(out_resp, removed);
    return;
  }
  if (name == "ZSCORE") {
    std::optional<double> score;
    StorageStatus s = storage.ZScore(key, cmd.args[2], &score);
    if (!s.ok()) {
      AppendStorageError(out_resp, s);
      return;
    }
    if (!score.has_value()) {
      AppendNullBulk(out_resp);
    } else {
      AppendBulkString(out_resp, FormatScore(*score));
    }
    return;
  }
  if (name == "ZRANGE") {
    int64_t start = 0;
    int64_t stop = 0;
    if (!ParseInt64(cmd.args[2], &start) || !ParseInt64(cmd.args[3], &stop)) {
      AppendError(out_resp, "ERR value is not an integer or out of range");
      return;
    }
    const bool with_scores = (cmd.args.size() == 5);
    std::vector<ScoreMember> items;
    StorageStatus s = storage.ZRange(key, start, stop, &items);
    if (!s.ok()) {
      AppendStorageError(out_resp, s);
      return;
    }
    size_t reserve_bytes = 24;
    for (const auto& sm : items) {
      reserve_bytes += (with_scores ? 32 : 10) + sm.member.size();
    }
    out_resp->reserve(out_resp->size() + reserve_bytes);
    AppendArrayHeader(out_resp, with_scores ? items.size() * 2 : items.size());
    for (const auto& sm : items) {
      AppendBulkString(out_resp, sm.member);
      if (with_scores) {
        AppendBulkString(out_resp, FormatScore(sm.score));
      }
    }
    return;
  }

  AppendError(out_resp, "ERR unknown command '" + SanitizeRespInline(cmd.args[0]) + "'");
}

void CommandDispatcher::ExecuteMultiKeyShard(StorageEngine& storage, MultiKeyOp op,
                                             const MultiKeyShardInput& input,
                                             MultiKeyShardOutput* out) {
  if (!out) return;
  out->arg_indices = input.arg_indices;
  out->values.clear();
  out->count = 0;
  out->error_resp.clear();

  if (op == MultiKeyOp::kMGet) {
    out->values.resize(input.keys.size());
    for (size_t i = 0; i < input.keys.size(); ++i) {
      StorageStatus s = storage.GetForMGet(input.keys[i], &out->values[i]);
      if (!s.ok()) {
        AppendStorageError(&out->error_resp, s);
        return;
      }
    }
    return;
  }

  if (op == MultiKeyOp::kDel) {
    for (std::string_view key : input.keys) {
      bool deleted = false;
      StorageStatus s = storage.Delete(key, &deleted);
      if (!s.ok()) {
        AppendStorageError(&out->error_resp, s);
        return;
      }
      if (deleted) ++out->count;
    }
    return;
  }

  if (op == MultiKeyOp::kExists) {
    for (std::string_view key : input.keys) {
      bool exists = false;
      StorageStatus s = storage.Exists(key, &exists);
      if (!s.ok()) {
        AppendStorageError(&out->error_resp, s);
        return;
      }
      if (exists) ++out->count;
    }
  }
}

void CommandDispatcher::MergeMultiKeyResults(MultiKeyOp op, size_t total_keys,
                                             const std::vector<MultiKeyShardOutput>& shard_outputs,
                                             std::string* out_resp) {
  if (!out_resp) return;
  for (const auto& so : shard_outputs) {
    if (!so.error_resp.empty()) {
      out_resp->append(so.error_resp);
      return;
    }
  }

  if (op == MultiKeyOp::kMGet) {
    std::vector<const std::optional<std::string>*> ordered(total_keys, nullptr);
    for (const auto& so : shard_outputs) {
      for (size_t i = 0; i < so.arg_indices.size(); ++i) {
        if (so.arg_indices[i] < total_keys) {
          ordered[so.arg_indices[i]] = &so.values[i];
        }
      }
    }
    size_t reserve_bytes = 24;
    for (const auto* slot : ordered) {
      reserve_bytes += (slot && slot->has_value()) ? (10 + (*slot)->size()) : 5;
    }
    out_resp->reserve(out_resp->size() + reserve_bytes);
    AppendArrayHeader(out_resp, total_keys);
    for (const auto* slot : ordered) {
      if (slot && slot->has_value()) {
        AppendBulkString(out_resp, **slot);
      } else {
        AppendNullBulk(out_resp);
      }
    }
    return;
  }

  int64_t total = 0;
  for (const auto& so : shard_outputs) {
    total += so.count;
  }
  AppendInteger(out_resp, total);
}

}  // namespace kvstore::command
