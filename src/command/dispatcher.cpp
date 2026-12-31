#include "command/dispatcher.h"

#include <cctype>
#include <cerrno>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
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

enum class RouteKind : uint8_t {
  kError = 0,
  kLocal = 1,
  kSingleKey = 2,
  kMultiKey = 3,
  kAdmin = 4,
  kPsync = 5,
};

enum class CommandOp : uint8_t {
  kUnknown = 0,
  kPing,
  kInfo,
  kRole,
  kReplicaOf,
  kPsync,
  kDel,
  kExists,
  kMGet,
  kType,
  kExpire,
  kTtl,
  kGet,
  kSet,
  kIncrBy,
  kHSet,
  kHGet,
  kHDel,
  kHGetAll,
  kLPush,
  kRPush,
  kLPop,
  kLRange,
  kSAdd,
  kSRem,
  kSIsMember,
  kSMembers,
  kZAdd,
  kZRem,
  kZScore,
  kZRange,
};

struct CommandRoute {
  RouteKind kind{RouteKind::kError};
  CommandOp op{CommandOp::kUnknown};
  bool is_write{false};
  std::string error_resp;
};

struct ReplicaOfTarget {
  bool promote_to_master{false};
  std::string host;
  uint16_t port{0};
};

struct ShardBatchItem {
  const protocol::CommandArgs* cmd{nullptr};
  CommandOp op{CommandOp::kUnknown};
  std::string* out_resp{nullptr};
};

struct MultiKeyShardInput {
  std::vector<size_t> arg_indices;  // 0-based index among the command's key arguments.
  std::vector<std::string_view> keys;
};

struct MultiKeyShardOutput {
  std::vector<size_t> arg_indices;
  std::vector<std::optional<std::string>> values;  // Populated for kMGet.
  int64_t count{0};                                // Populated for kDel / kExists.
  std::string error_resp;                          // Non-empty on storage I/O error.
};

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

void AppendReadOnlyError(std::string* out) {
  AppendError(out, "READONLY You can't write against a read only replica.");
}

void AppendOkOrError(std::string* out, const StorageStatus& s) {
  if (!s.ok()) {
    AppendStorageError(out, s);
  } else {
    AppendSimpleString(out, "OK");
  }
}

void AppendIntOrError(std::string* out, const StorageStatus& s, int64_t val) {
  if (!s.ok()) {
    AppendStorageError(out, s);
  } else {
    AppendInteger(out, val);
  }
}

void AppendOptionalBulkOrError(std::string* out, const StorageStatus& s,
                               const std::optional<std::string>& val) {
  if (!s.ok()) {
    AppendStorageError(out, s);
  } else if (!val.has_value()) {
    AppendNullBulk(out);
  } else {
    AppendBulkString(out, *val);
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

CommandRoute ClassifyCommand(const protocol::CommandArgs& cmd) {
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

void ExecuteLocal(const protocol::CommandArgs& cmd, std::string* out_resp) {
  if (cmd.args.size() == 1) {
    AppendSimpleString(out_resp, "PONG");
  } else {
    AppendBulkString(out_resp, cmd.args[1]);
  }
}

bool WantsInfoReplication(const protocol::CommandArgs& cmd) {
  return cmd.args.size() == 1 || EqualsIgnoreCase(cmd.args[1], "replication") ||
         EqualsIgnoreCase(cmd.args[1], "all") || EqualsIgnoreCase(cmd.args[1], "default");
}

bool ParseReplicaOfArgs(const protocol::CommandArgs& cmd, ReplicaOfTarget* out,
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

bool ParsePsyncArgs(const protocol::CommandArgs& cmd, PsyncHandoff* out, std::string* error_resp) {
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

void AppendRoleReply(const RoleSnapshot& snap, std::string* out_resp) {
  if (!snap.is_replica) {
    AppendArrayHeader(out_resp, 3);
    AppendBulkString(out_resp, "master");
    AppendInteger(out_resp, static_cast<int64_t>(snap.master_repl_offset));
    AppendArrayHeader(out_resp, snap.replicas.size());
    for (const auto& peer : snap.replicas) {
      AppendArrayHeader(out_resp, 3);
      AppendBulkString(out_resp, peer.ip);
      AppendBulkString(out_resp, std::to_string(peer.port));
      AppendBulkString(out_resp, std::to_string(peer.offset));
    }
    return;
  }

  AppendArrayHeader(out_resp, 5);
  AppendBulkString(out_resp, "slave");
  AppendBulkString(out_resp, snap.master_host);
  AppendInteger(out_resp, static_cast<int64_t>(snap.master_port));
  AppendBulkString(out_resp, snap.link_state.empty() ? "connect" : snap.link_state);
  AppendInteger(out_resp, static_cast<int64_t>(snap.slave_repl_offset));
}

void ExecuteAdminCommand(ReplicationControl* replication, const protocol::CommandArgs& cmd,
                         CommandOp op, std::string* out_resp) {
  if (!replication) {
    AppendError(out_resp, "ERR replication is not enabled");
    return;
  }
  switch (op) {
    case CommandOp::kInfo:
      if (WantsInfoReplication(cmd)) {
        AppendBulkString(out_resp, replication->FormatInfoReplication());
      } else {
        AppendBulkString(out_resp, "");
      }
      return;
    case CommandOp::kRole:
      AppendRoleReply(replication->GetRoleSnapshot(), out_resp);
      return;
    case CommandOp::kReplicaOf: {
      // TODO(replication): Offload ReplicaOf / PromoteToMaster onto a dedicated control thread
      // if hot topology switching must not stall sibling connections sharing this IoWorker
      // (currently joins FeedSession / replica threads and calls ResetReplId synchronously).
      ReplicaOfTarget target;
      if (!ParseReplicaOfArgs(cmd, &target, out_resp)) return;
      StorageStatus s = target.promote_to_master ? replication->PromoteToMaster()
                                                 : replication->ReplicaOf(target.host, target.port);
      AppendOkOrError(out_resp, s);
      return;
    }
    default:
      AppendError(out_resp, "ERR unsupported admin command");
      return;
  }
}

void ExecuteSingleKey(StorageEngine& storage, const protocol::CommandArgs& cmd, CommandOp op,
                      std::string* out_resp) {
  if (!out_resp || cmd.args.size() < 2) return;
  const std::string_view key = cmd.args[1];

  switch (op) {
    case CommandOp::kGet: {
      std::optional<std::string> value;
      AppendOptionalBulkOrError(out_resp, storage.Get(key, &value), value);
      return;
    }
    case CommandOp::kSet: {
      SetOptions opts;
      if (!ParseSetOptions(cmd, &opts, out_resp)) return;
      AppendOkOrError(out_resp, storage.Set(key, cmd.args[2], opts));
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
      AppendIntOrError(out_resp, s, added);
      return;
    }
    case CommandOp::kHGet: {
      std::optional<std::string> value;
      AppendOptionalBulkOrError(out_resp, storage.HGet(key, cmd.args[2], &value), value);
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
      AppendIntOrError(out_resp, s, added);
      return;
    }
    case CommandOp::kSIsMember: {
      bool is_member = false;
      StorageStatus s = storage.SIsMember(key, cmd.args[2], &is_member);
      AppendIntOrError(out_resp, s, is_member ? 1 : 0);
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
      AppendIntOrError(out_resp, s, updated ? 1 : 0);
      return;
    }
    case CommandOp::kTtl: {
      int64_t ttl = -2;
      StorageStatus s = storage.Ttl(key, &ttl);
      AppendIntOrError(out_resp, s, ttl);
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
      AppendIntOrError(out_resp, s, new_val);
      return;
    }
    case CommandOp::kHDel: {
      std::vector<std::string> fields(cmd.args.begin() + 2, cmd.args.end());
      int64_t removed = 0;
      AppendIntOrError(out_resp, storage.HDel(key, fields, &removed), removed);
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
      AppendIntOrError(out_resp, s, new_len);
      return;
    }
    case CommandOp::kLPop: {
      std::optional<std::string> value;
      AppendOptionalBulkOrError(out_resp, storage.LPop(key, &value), value);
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
      AppendIntOrError(out_resp, storage.SRem(key, members, &removed), removed);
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
      AppendIntOrError(out_resp, storage.ZAdd(key, members, &added), added);
      return;
    }
    case CommandOp::kZRem: {
      std::vector<std::string> members(cmd.args.begin() + 2, cmd.args.end());
      int64_t removed = 0;
      AppendIntOrError(out_resp, storage.ZRem(key, members, &removed), removed);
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

void ExecuteSingleKeyShardBatch(StorageEngine& storage, const std::vector<ShardBatchItem>& items) {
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
        AppendOptionalBulkOrError(items[i + k].out_resp, sts[k], vals[k]);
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
        AppendOptionalBulkOrError(items[i + k].out_resp, sts[k], vals[k]);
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
        AppendIntOrError(items[i + k].out_resp, sts[k], res[k] ? 1 : 0);
      }
    } else if (op == CommandOp::kSet) {
      std::vector<storage::SetBatchItem> batch_items;
      std::vector<size_t> item_map;
      batch_items.reserve(cnt);
      item_map.reserve(cnt);
      for (size_t k = 0; k < cnt; ++k) {
        const auto& cmd = *items[i + k].cmd;
        SetOptions opts;
        if (!ParseSetOptions(cmd, &opts, items[i + k].out_resp)) continue;
        batch_items.push_back(storage::SetBatchItem{cmd.args[1], cmd.args[2], opts});
        item_map.push_back(i + k);
      }
      std::vector<StorageStatus> sts;
      storage.SetBatch(batch_items, &sts);
      for (size_t k = 0; k < batch_items.size(); ++k) {
        AppendOkOrError(items[item_map[k]].out_resp, sts[k]);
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
        AppendIntOrError(items[i + k].out_resp, sts[k], added[k]);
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
        AppendIntOrError(items[i + k].out_resp, sts[k], added[k]);
      }
    }

    i = j;
  }
}

void ExecuteMultiKeyShard(StorageEngine& storage, CommandOp op, const MultiKeyShardInput& input,
                          MultiKeyShardOutput* out) {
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

void MergeMultiKeyResults(CommandOp op, size_t total_keys, const size_t* active_shards,
                          size_t active_count,
                          const std::vector<MultiKeyShardOutput>& shard_outputs,
                          std::string* out_resp) {
  for (size_t i = 0; i < active_count; ++i) {
    const auto& so = shard_outputs[active_shards[i]];
    if (!so.error_resp.empty()) {
      out_resp->append(so.error_resp);
      return;
    }
  }

  if (op == CommandOp::kMGet) {
    std::vector<const std::optional<std::string>*> ordered(total_keys, nullptr);
    for (size_t a = 0; a < active_count; ++a) {
      const auto& so = shard_outputs[active_shards[a]];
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
  for (size_t a = 0; a < active_count; ++a) {
    total += shard_outputs[active_shards[a]].count;
  }
  AppendInteger(out_resp, total);
}

}  // namespace

struct CommandPipeline::Impl {
  StorageEngine& storage;
  ReplicationControl* replication{nullptr};
  size_t shard_count{1};

  // Per-connection reusable buffers (zero per-batch reallocation on warm connections).
  std::vector<protocol::CommandArgs> batch_cmds;
  std::vector<CommandRoute> batch_routes;
  std::vector<std::string> batch_replies;
  std::vector<std::vector<ShardBatchItem>> shard_buckets;
  std::vector<MultiKeyShardInput> multi_inputs;
  std::vector<MultiKeyShardOutput> multi_outputs;
  std::vector<size_t> active_shards;
  std::vector<uint8_t> executed_flags;

  Impl(StorageEngine& st, size_t sc, ReplicationControl* repl)
      : storage(st),
        replication(repl),
        shard_count(sc > 0 ? sc : 1),
        shard_buckets(shard_count),
        multi_inputs(shard_count),
        multi_outputs(shard_count),
        executed_flags(shard_count, 0) {
    active_shards.reserve(shard_count);
  }

  void EnsureShardCapacity(size_t sc) {
    const size_t target = sc > 0 ? sc : 1;
    if (target == shard_count) return;
    shard_count = target;
    shard_buckets.resize(shard_count);
    multi_inputs.resize(shard_count);
    multi_outputs.resize(shard_count);
    executed_flags.resize(shard_count, 0);
    active_shards.reserve(shard_count);
  }

  static void RunSingleKeyShardThunk(void* raw_ctx, size_t shard_id) {
    auto* self = static_cast<Impl*>(raw_ctx);
    ExecuteSingleKeyShardBatch(self->storage, self->shard_buckets[shard_id]);
  }

  struct MultiKeyRunCtx {
    Impl* self{nullptr};
    CommandOp op{CommandOp::kUnknown};
  };

  static void RunMultiKeyShardThunk(void* raw_ctx, size_t shard_id) {
    auto* ctx = static_cast<MultiKeyRunCtx*>(raw_ctx);
    ExecuteMultiKeyShard(ctx->self->storage, ctx->op, ctx->self->multi_inputs[shard_id],
                         &ctx->self->multi_outputs[shard_id]);
  }

  void ExecuteMultiKeyCommand(const protocol::CommandArgs& cmd, const CommandRoute& route,
                              ShardRunner& runner, std::string* out_buf) {
    if (replication && replication->IsReplica() && route.is_write) {
      AppendReadOnlyError(out_buf);
      return;
    }

    active_shards.clear();
    for (size_t s = 0; s < shard_count; ++s) {
      multi_inputs[s].arg_indices.clear();
      multi_inputs[s].keys.clear();
    }

    for (size_t i = 1; i < cmd.args.size(); ++i) {
      const size_t shard = runner.ShardForKey(cmd.args[i]);
      if (multi_inputs[shard].keys.empty()) {
        active_shards.push_back(shard);
      }
      multi_inputs[shard].arg_indices.push_back(i - 1);
      multi_inputs[shard].keys.push_back(cmd.args[i]);
    }

    const size_t active_count = active_shards.size();
    MultiKeyRunCtx ctx{this, route.op};
    runner.RunShards(active_shards.data(), active_count, &RunMultiKeyShardThunk, &ctx,
                     executed_flags.data());

    for (size_t i = 0; i < active_count; ++i) {
      if (executed_flags[i] == 0) {
        auto& out = multi_outputs[active_shards[i]];
        out.error_resp.clear();
        AppendError(&out.error_resp, "ERR server is shutting down");
      }
    }

    MergeMultiKeyResults(route.op, cmd.args.size() - 1, active_shards.data(), active_count,
                         multi_outputs, out_buf);
  }

  void ExecuteSingleKeyWindow(size_t start, size_t end, ShardRunner& runner, std::string* out_buf) {
    active_shards.clear();
    for (size_t s = 0; s < shard_count; ++s) {
      shard_buckets[s].clear();
    }

    const bool is_replica = replication != nullptr && replication->IsReplica();

    for (size_t k = start; k < end; ++k) {
      batch_replies[k].clear();
      const auto& route = batch_routes[k];
      if (route.kind == RouteKind::kError) {
        batch_replies[k].append(route.error_resp);
        continue;
      }
      if (route.kind == RouteKind::kLocal) {
        ExecuteLocal(batch_cmds[k], &batch_replies[k]);
        continue;
      }
      if (is_replica && route.is_write) {
        AppendReadOnlyError(&batch_replies[k]);
        continue;
      }
      const size_t shard = runner.ShardForKey(batch_cmds[k].args[1]);
      if (shard_buckets[shard].empty()) {
        active_shards.push_back(shard);
      }
      shard_buckets[shard].push_back(ShardBatchItem{&batch_cmds[k], route.op, &batch_replies[k]});
    }

    const size_t active_count = active_shards.size();
    if (active_count > 0) {
      runner.RunShards(active_shards.data(), active_count, &RunSingleKeyShardThunk, this,
                       executed_flags.data());
      for (size_t i = 0; i < active_count; ++i) {
        if (executed_flags[i] == 0) {
          for (const auto& item : shard_buckets[active_shards[i]]) {
            AppendError(item.out_resp, "ERR server is shutting down");
          }
        }
      }
    }

    size_t total_bytes = 0;
    for (size_t k = start; k < end; ++k) {
      total_bytes += batch_replies[k].size();
    }
    if (out_buf->size() + total_bytes > out_buf->capacity()) {
      const size_t grown = out_buf->capacity() * 2;
      const size_t needed = out_buf->size() + total_bytes;
      out_buf->reserve(needed > grown ? needed : grown);
    }
    for (size_t k = start; k < end; ++k) {
      out_buf->append(batch_replies[k]);
    }
  }

  PipelineResult ExecuteClassified(size_t batch_len, const std::string& parse_err_resp,
                                   ShardRunner& runner, PipelineResult result,
                                   std::string* out_buf) {
    EnsureShardCapacity(runner.ShardCount());

    size_t idx = 0;
    while (idx < batch_len) {
      const auto kind = batch_routes[idx].kind;
      if (kind == RouteKind::kPsync) {
        if (!replication) {
          AppendError(out_buf, "ERR replication is not enabled");
          ++idx;
          continue;
        }
        PsyncHandoff handoff;
        if (!ParsePsyncArgs(batch_cmds[idx], &handoff, out_buf)) {
          ++idx;
          continue;
        }
        result.has_psync = true;
        result.psync = std::move(handoff);
        return result;
      }
      if (kind == RouteKind::kAdmin) {
        ExecuteAdminCommand(replication, batch_cmds[idx], batch_routes[idx].op, out_buf);
        ++idx;
        if (runner.IsStopping()) break;
        continue;
      }
      if (kind == RouteKind::kMultiKey) {
        ExecuteMultiKeyCommand(batch_cmds[idx], batch_routes[idx], runner, out_buf);
        ++idx;
        if (runner.IsStopping()) break;
        continue;
      }

      size_t win_end = idx + 1;
      while (win_end < batch_len) {
        const auto wk = batch_routes[win_end].kind;
        if (wk != RouteKind::kSingleKey && wk != RouteKind::kLocal && wk != RouteKind::kError) {
          break;
        }
        ++win_end;
      }
      ExecuteSingleKeyWindow(idx, win_end, runner, out_buf);
      idx = win_end;
      if (runner.IsStopping()) break;
    }

    if (!parse_err_resp.empty() && idx == batch_len) {
      out_buf->append(parse_err_resp);
    }
    return result;
  }
};

CommandPipeline::CommandPipeline(StorageEngine& storage, size_t shard_count,
                                 ReplicationControl* replication)
    : impl_(std::make_unique<Impl>(storage, shard_count, replication)) {}

CommandPipeline::~CommandPipeline() = default;

PipelineResult CommandPipeline::Process(protocol::RespParser& parser, ShardRunner& runner,
                                        std::string* out_buf) {
  PipelineResult result;
  if (!out_buf) return result;

  size_t batch_len = 0;
  std::string parse_err_resp;

  while (batch_len < kMaxPipelineBatch) {
    if (batch_len == impl_->batch_cmds.size()) {
      impl_->batch_cmds.emplace_back();
      impl_->batch_routes.emplace_back();
      impl_->batch_replies.emplace_back();
    }
    std::string err_msg;
    const auto st = parser.TryPop(&impl_->batch_cmds[batch_len], &err_msg);
    if (st == protocol::ParseStatus::kIncomplete) {
      result.hit_incomplete = true;
      break;
    }
    if (st == protocol::ParseStatus::kProtocolError) {
      AppendError(&parse_err_resp, "ERR " + err_msg);
      result.protocol_error = true;
      break;
    }
    impl_->batch_routes[batch_len] = ClassifyCommand(impl_->batch_cmds[batch_len]);
    const bool is_psync = (impl_->batch_routes[batch_len].kind == RouteKind::kPsync);
    ++batch_len;
    if (is_psync) break;
  }

  if (batch_len == 0 && parse_err_resp.empty()) {
    return result;
  }
  return impl_->ExecuteClassified(batch_len, parse_err_resp, runner, std::move(result), out_buf);
}

}  // namespace kvstore::command
