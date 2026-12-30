#include "command/dispatcher.h"

#include <cctype>
#include <cerrno>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <string>
#include <string_view>
#include <vector>

#include "storage/encoding.h"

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

CommandOp IdentifyCommandOp(std::string_view raw) {
  if (raw.empty()) return CommandOp::kUnknown;
  const char c0 = static_cast<char>(std::toupper(static_cast<unsigned char>(raw[0])));
  switch (c0) {
    case 'G':
      if (EqualsIgnoreCase(raw, "GET")) return CommandOp::kGet;
      return CommandOp::kUnknown;
    case 'S':
      if (EqualsIgnoreCase(raw, "SET")) return CommandOp::kSet;
      if (EqualsIgnoreCase(raw, "SADD")) return CommandOp::kSAdd;
      if (EqualsIgnoreCase(raw, "SREM")) return CommandOp::kSRem;
      if (EqualsIgnoreCase(raw, "SISMEMBER")) return CommandOp::kSIsMember;
      if (EqualsIgnoreCase(raw, "SMEMBERS")) return CommandOp::kSMembers;
      if (EqualsIgnoreCase(raw, "SLAVEOF")) return CommandOp::kReplicaOf;
      return CommandOp::kUnknown;
    case 'H':
      if (EqualsIgnoreCase(raw, "HGET")) return CommandOp::kHGet;
      if (EqualsIgnoreCase(raw, "HSET")) return CommandOp::kHSet;
      if (EqualsIgnoreCase(raw, "HDEL")) return CommandOp::kHDel;
      if (EqualsIgnoreCase(raw, "HGETALL")) return CommandOp::kHGetAll;
      return CommandOp::kUnknown;
    case 'D':
      if (EqualsIgnoreCase(raw, "DEL")) return CommandOp::kDel;
      return CommandOp::kUnknown;
    case 'E':
      if (EqualsIgnoreCase(raw, "EXISTS")) return CommandOp::kExists;
      if (EqualsIgnoreCase(raw, "EXPIRE")) return CommandOp::kExpire;
      return CommandOp::kUnknown;
    case 'M':
      if (EqualsIgnoreCase(raw, "MGET")) return CommandOp::kMGet;
      return CommandOp::kUnknown;
    case 'I':
      if (EqualsIgnoreCase(raw, "INCRBY")) return CommandOp::kIncrBy;
      if (EqualsIgnoreCase(raw, "INFO")) return CommandOp::kInfo;
      return CommandOp::kUnknown;
    case 'L':
      if (EqualsIgnoreCase(raw, "LPUSH")) return CommandOp::kLPush;
      if (EqualsIgnoreCase(raw, "LPOP")) return CommandOp::kLPop;
      if (EqualsIgnoreCase(raw, "LRANGE")) return CommandOp::kLRange;
      return CommandOp::kUnknown;
    case 'R':
      if (EqualsIgnoreCase(raw, "RPUSH")) return CommandOp::kRPush;
      if (EqualsIgnoreCase(raw, "ROLE")) return CommandOp::kRole;
      if (EqualsIgnoreCase(raw, "REPLICAOF")) return CommandOp::kReplicaOf;
      return CommandOp::kUnknown;
    case 'Z':
      if (EqualsIgnoreCase(raw, "ZADD")) return CommandOp::kZAdd;
      if (EqualsIgnoreCase(raw, "ZREM")) return CommandOp::kZRem;
      if (EqualsIgnoreCase(raw, "ZSCORE")) return CommandOp::kZScore;
      if (EqualsIgnoreCase(raw, "ZRANGE")) return CommandOp::kZRange;
      return CommandOp::kUnknown;
    case 'T':
      if (EqualsIgnoreCase(raw, "TYPE")) return CommandOp::kType;
      if (EqualsIgnoreCase(raw, "TTL")) return CommandOp::kTtl;
      return CommandOp::kUnknown;
    case 'P':
      if (EqualsIgnoreCase(raw, "PING")) return CommandOp::kPing;
      if (EqualsIgnoreCase(raw, "PSYNC")) return CommandOp::kPsync;
      return CommandOp::kUnknown;
    default:
      return CommandOp::kUnknown;
  }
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
  if (errno == ERANGE && (std::isinf(val) || val == 0.0)) return false;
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

bool ParseSetOptions(const protocol::CommandArgs& cmd, SetOptions* opts, std::string* out_resp) {
  if (cmd.args.size() != 5) return true;
  int64_t raw_ttl = 0;
  if (!storage::ParseCanonicalInt64(cmd.args[4], &raw_ttl)) {
    AppendError(out_resp, "ERR value is not an integer or out of range");
    return false;
  }
  if (raw_ttl <= 0) {
    AppendError(out_resp, "ERR invalid expire time in set");
    return false;
  }
  if (EqualsIgnoreCase(cmd.args[3], "EX")) {
    if (raw_ttl > std::numeric_limits<int64_t>::max() / 1000) {
      AppendError(out_resp, "ERR invalid expire time in set");
      return false;
    }
    opts->ttl_ms = raw_ttl * 1000;
  } else {
    opts->ttl_ms = raw_ttl;
  }
  return true;
}

}  // namespace

CommandRoute CommandDispatcher::Classify(const protocol::CommandArgs& cmd) {
  CommandRoute route;
  if (cmd.args.empty()) {
    route.kind = RouteKind::kError;
    AppendError(&route.error_resp, "ERR empty command");
    return route;
  }

  const CommandOp op = IdentifyCommandOp(cmd.args[0]);
  const size_t argc = cmd.args.size();
  route.op = op;

  switch (op) {
    case CommandOp::kPing:
      if (argc != 1 && argc != 2) return WrongArity(cmd.args[0]);
      route.kind = RouteKind::kLocal;
      return route;
    case CommandOp::kInfo:
      if (argc != 1 && argc != 2) return WrongArity(cmd.args[0]);
      route.kind = RouteKind::kAdmin;
      return route;
    case CommandOp::kRole:
      if (argc != 1) return WrongArity(cmd.args[0]);
      route.kind = RouteKind::kAdmin;
      return route;
    case CommandOp::kReplicaOf:
      if (argc != 3) return WrongArity(cmd.args[0]);
      route.kind = RouteKind::kAdmin;
      return route;
    case CommandOp::kPsync:
      if (argc != 3 && argc != 4) return WrongArity(cmd.args[0]);
      route.kind = RouteKind::kPsync;
      return route;
    case CommandOp::kDel:
      if (argc < 2) return WrongArity(cmd.args[0]);
      route.kind = RouteKind::kMultiKey;
      route.is_write = true;
      return route;
    case CommandOp::kExists:
    case CommandOp::kMGet:
      if (argc < 2) return WrongArity(cmd.args[0]);
      route.kind = RouteKind::kMultiKey;
      return route;
    case CommandOp::kGet:
    case CommandOp::kType:
    case CommandOp::kTtl:
    case CommandOp::kHGetAll:
    case CommandOp::kLPop:
    case CommandOp::kSMembers:
      if (argc != 2) return WrongArity(cmd.args[0]);
      route.kind = RouteKind::kSingleKey;
      route.is_write = (op == CommandOp::kLPop);
      return route;
    case CommandOp::kExpire:
    case CommandOp::kIncrBy:
    case CommandOp::kHGet:
    case CommandOp::kSIsMember:
    case CommandOp::kZScore:
      if (argc != 3) return WrongArity(cmd.args[0]);
      route.kind = RouteKind::kSingleKey;
      route.is_write = (op == CommandOp::kExpire || op == CommandOp::kIncrBy);
      return route;
    case CommandOp::kSet:
      if (argc != 3 && argc != 5) {
        return (argc < 3) ? WrongArity(cmd.args[0]) : SyntaxError();
      }
      if (argc == 5 && !EqualsIgnoreCase(cmd.args[3], "EX") &&
          !EqualsIgnoreCase(cmd.args[3], "PX")) {
        return SyntaxError();
      }
      route.kind = RouteKind::kSingleKey;
      route.is_write = true;
      return route;
    case CommandOp::kHSet:
    case CommandOp::kZAdd:
      if (argc < 4 || ((argc - 2) % 2) != 0) return WrongArity(cmd.args[0]);
      route.kind = RouteKind::kSingleKey;
      route.is_write = true;
      return route;
    case CommandOp::kHDel:
    case CommandOp::kLPush:
    case CommandOp::kRPush:
    case CommandOp::kSAdd:
    case CommandOp::kSRem:
    case CommandOp::kZRem:
      if (argc < 3) return WrongArity(cmd.args[0]);
      route.kind = RouteKind::kSingleKey;
      route.is_write = true;
      return route;
    case CommandOp::kLRange:
      if (argc != 4) return WrongArity(cmd.args[0]);
      route.kind = RouteKind::kSingleKey;
      return route;
    case CommandOp::kZRange:
      if (argc != 4 && argc != 5) {
        return (argc < 4) ? WrongArity(cmd.args[0]) : SyntaxError();
      }
      if (argc == 5 && !EqualsIgnoreCase(cmd.args[4], "WITHSCORES")) {
        return SyntaxError();
      }
      route.kind = RouteKind::kSingleKey;
      return route;
    case CommandOp::kUnknown:
      break;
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

bool CommandDispatcher::WantsInfoReplication(const protocol::CommandArgs& cmd) {
  return cmd.args.size() == 1 || EqualsIgnoreCase(cmd.args[1], "replication") ||
         EqualsIgnoreCase(cmd.args[1], "all") || EqualsIgnoreCase(cmd.args[1], "default");
}

bool CommandDispatcher::ParseReplicaOfArgs(const protocol::CommandArgs& cmd, ReplicaOfTarget* out,
                                           std::string* error_resp) {
  if (!out || cmd.args.size() != 3) {
    if (error_resp) AppendError(error_resp, "ERR wrong number of arguments");
    return false;
  }
  *out = ReplicaOfTarget{};
  if (EqualsIgnoreCase(cmd.args[1], "NO") && EqualsIgnoreCase(cmd.args[2], "ONE")) {
    out->promote_to_master = true;
    return true;
  }
  uint64_t port = 0;
  if (!storage::ParseStrictUint64(cmd.args[2], &port) || port == 0 || port > 65535) {
    if (error_resp) AppendError(error_resp, "ERR invalid master port");
    return false;
  }
  out->host = cmd.args[1];
  out->port = static_cast<uint16_t>(port);
  return true;
}

bool CommandDispatcher::ParsePsyncArgs(const protocol::CommandArgs& cmd, PsyncArgs* out,
                                       std::string* error_resp) {
  if (!out || (cmd.args.size() != 3 && cmd.args.size() != 4)) {
    if (error_resp) AppendError(error_resp, "ERR invalid PSYNC arguments");
    return false;
  }
  uint64_t next_seq = 0;
  uint64_t slave_port = 0;
  if (!storage::ParseStrictUint64(cmd.args[2], &next_seq) ||
      (cmd.args.size() == 4 &&
       (!storage::ParseStrictUint64(cmd.args[3], &slave_port) || slave_port > 65535))) {
    if (error_resp) AppendError(error_resp, "ERR invalid PSYNC arguments");
    return false;
  }
  out->repl_id = cmd.args[1];
  out->next_seq = next_seq;
  out->slave_port = static_cast<uint16_t>(slave_port);
  return true;
}

void CommandDispatcher::ExecuteSingleKey(StorageEngine& storage, const protocol::CommandArgs& cmd,
                                         CommandOp op, std::string* out_resp) {
  if (!out_resp || cmd.args.size() < 2) return;
  const std::string_view key = cmd.args[1];

  switch (op) {
    case CommandOp::kGet: {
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
    case CommandOp::kSet: {
      SetOptions opts;
      if (!ParseSetOptions(cmd, &opts, out_resp)) return;
      StorageStatus s = storage.Set(key, cmd.args[2], opts);
      if (!s.ok()) {
        AppendStorageError(out_resp, s);
        return;
      }
      AppendSimpleString(out_resp, "OK");
      return;
    }
    case CommandOp::kHSet: {
      int64_t added = 0;
      StorageStatus s = StorageStatus::Ok();
      if (cmd.args.size() == 4) {
        const storage::FieldValueView fv{cmd.args[2], cmd.args[3]};
        s = storage.HSet(key, &fv, 1, &added);
      } else {
        std::vector<storage::FieldValueView> fields;
        fields.reserve((cmd.args.size() - 2) / 2);
        for (size_t i = 2; i < cmd.args.size(); i += 2) {
          fields.push_back(storage::FieldValueView{cmd.args[i], cmd.args[i + 1]});
        }
        s = storage.HSet(key, fields.data(), fields.size(), &added);
      }
      if (!s.ok()) {
        AppendStorageError(out_resp, s);
        return;
      }
      AppendInteger(out_resp, added);
      return;
    }
    case CommandOp::kHGet: {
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
    case CommandOp::kSAdd: {
      int64_t added = 0;
      StorageStatus s = StorageStatus::Ok();
      if (cmd.args.size() == 3) {
        const std::string_view mem = cmd.args[2];
        s = storage.SAdd(key, &mem, 1, &added);
      } else {
        std::vector<std::string_view> members;
        members.reserve(cmd.args.size() - 2);
        for (size_t i = 2; i < cmd.args.size(); ++i) {
          members.emplace_back(cmd.args[i]);
        }
        s = storage.SAdd(key, members.data(), members.size(), &added);
      }
      if (!s.ok()) {
        AppendStorageError(out_resp, s);
        return;
      }
      AppendInteger(out_resp, added);
      return;
    }
    case CommandOp::kSIsMember: {
      bool is_member = false;
      StorageStatus s = storage.SIsMember(key, cmd.args[2], &is_member);
      if (!s.ok()) {
        AppendStorageError(out_resp, s);
        return;
      }
      AppendInteger(out_resp, is_member ? 1 : 0);
      return;
    }
    case CommandOp::kType: {
      KeyType type = KeyType::kNone;
      StorageStatus s = storage.Type(key, &type);
      if (!s.ok()) {
        AppendStorageError(out_resp, s);
        return;
      }
      AppendSimpleString(out_resp, KeyTypeName(type));
      return;
    }
    case CommandOp::kExpire: {
      int64_t seconds = 0;
      if (!storage::ParseCanonicalInt64(cmd.args[2], &seconds)) {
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
    case CommandOp::kTtl: {
      int64_t ttl = -2;
      StorageStatus s = storage.Ttl(key, &ttl);
      if (!s.ok()) {
        AppendStorageError(out_resp, s);
        return;
      }
      AppendInteger(out_resp, ttl);
      return;
    }
    case CommandOp::kIncrBy: {
      int64_t delta = 0;
      if (!storage::ParseCanonicalInt64(cmd.args[2], &delta)) {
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
    case CommandOp::kHDel: {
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
    case CommandOp::kHGetAll: {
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
    case CommandOp::kLPush:
    case CommandOp::kRPush: {
      std::vector<std::string> elems(cmd.args.begin() + 2, cmd.args.end());
      int64_t new_len = 0;
      StorageStatus s = (op == CommandOp::kLPush) ? storage.LPush(key, elems, &new_len)
                                                  : storage.RPush(key, elems, &new_len);
      if (!s.ok()) {
        AppendStorageError(out_resp, s);
        return;
      }
      AppendInteger(out_resp, new_len);
      return;
    }
    case CommandOp::kLPop: {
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
    case CommandOp::kLRange: {
      int64_t start = 0;
      int64_t stop = 0;
      if (!storage::ParseCanonicalInt64(cmd.args[2], &start) ||
          !storage::ParseCanonicalInt64(cmd.args[3], &stop)) {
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
    case CommandOp::kSRem: {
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
    case CommandOp::kSMembers: {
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
    case CommandOp::kZAdd: {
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
    case CommandOp::kZRem: {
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
    case CommandOp::kZScore: {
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
    case CommandOp::kZRange: {
      int64_t start = 0;
      int64_t stop = 0;
      if (!storage::ParseCanonicalInt64(cmd.args[2], &start) ||
          !storage::ParseCanonicalInt64(cmd.args[3], &stop)) {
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
    default:
      break;
  }

  AppendError(out_resp, "ERR unknown command '" + SanitizeRespInline(cmd.args[0]) + "'");
}

void CommandDispatcher::ExecuteSingleKeyShardBatch(StorageEngine& storage,
                                                   const std::vector<ShardBatchItem>& items) {
  const size_t n = items.size();
  if (n == 1) {
    if (items[0].cmd && items[0].out_resp) {
      ExecuteSingleKey(storage, *items[0].cmd, items[0].op, items[0].out_resp);
    }
    return;
  }
  size_t i = 0;
  while (i < n) {
    const CommandOp op = items[i].op;
    const bool batchable =
        (op == CommandOp::kGet || op == CommandOp::kHGet || op == CommandOp::kSIsMember ||
         op == CommandOp::kSet || op == CommandOp::kHSet || op == CommandOp::kSAdd);
    if (!batchable) {
      if (items[i].cmd && items[i].out_resp) {
        ExecuteSingleKey(storage, *items[i].cmd, op, items[i].out_resp);
      }
      ++i;
      continue;
    }

    size_t j = i + 1;
    while (j < n && items[j].op == op) ++j;
    const size_t cnt = j - i;
    if (cnt == 1) {
      if (items[i].cmd && items[i].out_resp) {
        ExecuteSingleKey(storage, *items[i].cmd, op, items[i].out_resp);
      }
      i = j;
      continue;
    }

    if (op == CommandOp::kGet) {
      std::vector<std::string_view> keys;
      keys.reserve(cnt);
      for (size_t k = i; k < j; ++k) keys.emplace_back(items[k].cmd->args[1]);
      std::vector<std::optional<std::string>> vals;
      std::vector<StorageStatus> sts;
      storage.GetBatch(keys, &vals, &sts, /*nil_on_wrongtype=*/false);
      for (size_t k = 0; k < cnt; ++k) {
        std::string* out = items[i + k].out_resp;
        if (!sts[k].ok()) {
          AppendStorageError(out, sts[k]);
        } else if (!vals[k].has_value()) {
          AppendNullBulk(out);
        } else {
          AppendBulkString(out, *vals[k]);
        }
      }
    } else if (op == CommandOp::kHGet) {
      std::vector<std::pair<std::string_view, std::string_view>> kfs;
      kfs.reserve(cnt);
      for (size_t k = i; k < j; ++k) {
        kfs.emplace_back(items[k].cmd->args[1], items[k].cmd->args[2]);
      }
      std::vector<std::optional<std::string>> vals;
      std::vector<StorageStatus> sts;
      storage.HGetBatch(kfs, &vals, &sts);
      for (size_t k = 0; k < cnt; ++k) {
        std::string* out = items[i + k].out_resp;
        if (!sts[k].ok()) {
          AppendStorageError(out, sts[k]);
        } else if (!vals[k].has_value()) {
          AppendNullBulk(out);
        } else {
          AppendBulkString(out, *vals[k]);
        }
      }
    } else if (op == CommandOp::kSIsMember) {
      std::vector<std::pair<std::string_view, std::string_view>> kms;
      kms.reserve(cnt);
      for (size_t k = i; k < j; ++k) {
        kms.emplace_back(items[k].cmd->args[1], items[k].cmd->args[2]);
      }
      std::vector<bool> res;
      std::vector<StorageStatus> sts;
      storage.SIsMemberBatch(kms, &res, &sts);
      for (size_t k = 0; k < cnt; ++k) {
        std::string* out = items[i + k].out_resp;
        if (!sts[k].ok()) {
          AppendStorageError(out, sts[k]);
        } else {
          AppendInteger(out, res[k] ? 1 : 0);
        }
      }
    } else if (op == CommandOp::kSet) {
      std::vector<storage::SetBatchItem> batch_items;
      std::vector<size_t> item_map;
      batch_items.reserve(cnt);
      item_map.reserve(cnt);
      for (size_t k = 0; k < cnt; ++k) {
        const auto& cmd = *items[i + k].cmd;
        std::string* out = items[i + k].out_resp;
        SetOptions opts;
        if (!ParseSetOptions(cmd, &opts, out)) continue;
        batch_items.push_back(storage::SetBatchItem{cmd.args[1], cmd.args[2], opts});
        item_map.push_back(i + k);
      }
      std::vector<StorageStatus> sts;
      storage.SetBatch(batch_items, &sts);
      for (size_t k = 0; k < batch_items.size(); ++k) {
        std::string* out = items[item_map[k]].out_resp;
        if (!sts[k].ok()) {
          AppendStorageError(out, sts[k]);
        } else {
          AppendSimpleString(out, "OK");
        }
      }
    } else if (op == CommandOp::kHSet) {
      size_t total_fields = 0;
      for (size_t k = i; k < j; ++k) total_fields += (items[k].cmd->args.size() - 2) / 2;
      std::vector<storage::FieldValueView> flat_fields;
      flat_fields.reserve(total_fields);
      std::vector<storage::HSetBatchItem> batch_items;
      batch_items.reserve(cnt);
      for (size_t k = i; k < j; ++k) {
        const auto& cmd = *items[k].cmd;
        const size_t offset = flat_fields.size();
        const size_t fcnt = (cmd.args.size() - 2) / 2;
        for (size_t a = 2; a < cmd.args.size(); a += 2) {
          flat_fields.push_back(storage::FieldValueView{cmd.args[a], cmd.args[a + 1]});
        }
        batch_items.push_back(
            storage::HSetBatchItem{cmd.args[1], flat_fields.data() + offset, fcnt});
      }
      std::vector<int64_t> added;
      std::vector<StorageStatus> sts;
      storage.HSetBatch(batch_items, &added, &sts);
      for (size_t k = 0; k < cnt; ++k) {
        std::string* out = items[i + k].out_resp;
        if (!sts[k].ok()) {
          AppendStorageError(out, sts[k]);
        } else {
          AppendInteger(out, added[k]);
        }
      }
    } else if (op == CommandOp::kSAdd) {
      size_t total_members = 0;
      for (size_t k = i; k < j; ++k) total_members += items[k].cmd->args.size() - 2;
      std::vector<std::string_view> flat_members;
      flat_members.reserve(total_members);
      std::vector<storage::SAddBatchItem> batch_items;
      batch_items.reserve(cnt);
      for (size_t k = i; k < j; ++k) {
        const auto& cmd = *items[k].cmd;
        const size_t offset = flat_members.size();
        const size_t mcnt = cmd.args.size() - 2;
        for (size_t a = 2; a < cmd.args.size(); ++a) {
          flat_members.emplace_back(cmd.args[a]);
        }
        batch_items.push_back(
            storage::SAddBatchItem{cmd.args[1], flat_members.data() + offset, mcnt});
      }
      std::vector<int64_t> added;
      std::vector<StorageStatus> sts;
      storage.SAddBatch(batch_items, &added, &sts);
      for (size_t k = 0; k < cnt; ++k) {
        std::string* out = items[i + k].out_resp;
        if (!sts[k].ok()) {
          AppendStorageError(out, sts[k]);
        } else {
          AppendInteger(out, added[k]);
        }
      }
    }

    i = j;
  }
}

void CommandDispatcher::ExecuteMultiKeyShard(StorageEngine& storage, CommandOp op,
                                             const MultiKeyShardInput& input,
                                             MultiKeyShardOutput* out) {
  if (!out) return;
  out->arg_indices = input.arg_indices;
  out->values.clear();
  out->count = 0;
  out->error_resp.clear();

  if (op == CommandOp::kMGet) {
    std::vector<StorageStatus> statuses;
    storage.GetBatch(input.keys, &out->values, &statuses, /*nil_on_wrongtype=*/true);
    for (const auto& s : statuses) {
      if (!s.ok()) {
        AppendStorageError(&out->error_resp, s);
        return;
      }
    }
    return;
  }

  if (op == CommandOp::kDel) {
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

  if (op == CommandOp::kExists) {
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

void CommandDispatcher::MergeMultiKeyResults(CommandOp op, size_t total_keys,
                                             const std::vector<MultiKeyShardOutput>& shard_outputs,
                                             std::string* out_resp) {
  if (!out_resp) return;
  for (const auto& so : shard_outputs) {
    if (!so.error_resp.empty()) {
      out_resp->append(so.error_resp);
      return;
    }
  }

  if (op == CommandOp::kMGet) {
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
