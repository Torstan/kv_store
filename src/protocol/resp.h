#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace kvstore::protocol {

struct CommandArgs {
  std::vector<std::string> args;
};

enum class ParseStatus : uint8_t {
  kOk = 0,
  kIncomplete = 1,
  kProtocolError = 2,
};

struct RespLimits {
  size_t max_array_len{1024 * 1024};
  size_t max_bulk_bytes{64 * 1024 * 1024};
  size_t max_inline_bytes{64 * 1024};
};

// Incremental RESP2 stream parser supporting multibulk and inline commands,
// pipelining, binary-safe bulk strings, and frame size limits.
class RespParser {
 public:
  explicit RespParser(RespLimits limits = {});

  void Feed(std::string_view data);
  ParseStatus TryPop(CommandArgs* out, std::string* error_msg = nullptr);
  size_t BufferedBytes() const noexcept;
  void Reset();

 private:
  RespLimits limits_;
  std::string buffer_;
  size_t read_offset_{0};
};

namespace RespEncoder {

void AppendSimpleString(std::string* out, std::string_view value);
void AppendError(std::string* out, std::string_view message);
void AppendInteger(std::string* out, int64_t value);
void AppendBulkString(std::string* out, std::string_view value);
void AppendNullBulk(std::string* out);
void AppendArrayHeader(std::string* out, size_t count);

}  // namespace RespEncoder

}  // namespace kvstore::protocol
