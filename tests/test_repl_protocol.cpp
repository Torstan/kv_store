#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <string>
#include <string_view>
#include <thread>

#include "replication/repl_codec.h"
#include "replication/repl_transport.h"
#include "storage/encoding.h"
#include "test_util.h"

using namespace kvstore::replication;
using namespace kvstore::storage;

namespace {

struct SocketPair {
  int fds[2]{-1, -1};

  bool Open() {
    if (::socketpair(AF_UNIX, SOCK_STREAM, 0, fds) != 0) return false;
    ConfigureReplicationSocket(fds[0]);
    ConfigureReplicationSocket(fds[1]);
    return true;
  }

  void CloseWrite() {
    if (fds[0] >= 0) {
      ::close(fds[0]);
      fds[0] = -1;
    }
  }

  ~SocketPair() {
    if (fds[0] >= 0) ::close(fds[0]);
    if (fds[1] >= 0) ::close(fds[1]);
  }
};

void AppendU16BE(uint16_t v, std::string* out) {
  const auto u = static_cast<uint32_t>(v);
  out->push_back(static_cast<char>((u >> 8U) & 0xFFU));
  out->push_back(static_cast<char>(u & 0xFFU));
}

}  // namespace

KV_TEST(Crc32StandardVectorAndIncrementalInvariance) {
  // Standard IEEE 802.3 CRC32 check value for ASCII "123456789".
  EXPECT_EQ(Crc32("123456789"), uint32_t{0xCBF43926U});
  const uint32_t part1 = Crc32("1234", 0);
  const uint32_t full = Crc32("56789", part1);
  EXPECT_EQ(full, uint32_t{0xCBF43926U});
  EXPECT_EQ(Crc32(""), uint32_t{0U});
}

KV_TEST(IsSafeCheckpointFilenameRejectsPathTraversalAndMalformedNames) {
  EXPECT_TRUE(IsSafeCheckpointFilename("CURRENT"));
  EXPECT_TRUE(IsSafeCheckpointFilename("MANIFEST-000001"));
  EXPECT_TRUE(IsSafeCheckpointFilename("000042.sst"));
  EXPECT_TRUE(IsSafeCheckpointFilename("OPTIONS-000007"));

  EXPECT_FALSE(IsSafeCheckpointFilename(""));
  EXPECT_FALSE(IsSafeCheckpointFilename("."));
  EXPECT_FALSE(IsSafeCheckpointFilename(".."));
  EXPECT_FALSE(IsSafeCheckpointFilename("../escape"));
  EXPECT_FALSE(IsSafeCheckpointFilename("dir/file.sst"));
  EXPECT_FALSE(IsSafeCheckpointFilename("dir\\file.sst"));
  EXPECT_FALSE(IsSafeCheckpointFilename(std::string_view("bad\0name", 8)));
  EXPECT_FALSE(IsSafeCheckpointFilename(std::string(4097, 'a')));
}

KV_TEST(PsyncHandshakeCodecRoundTripAndStrictRejection) {
  // PSYNC command wire formatting.
  EXPECT_EQ(EncodePsyncCommand("abc123", 42, 6380),
            std::string("*4\r\n$5\r\nPSYNC\r\n$6\r\nabc123\r\n$2\r\n42\r\n$4\r\n6380\r\n"));

  // Valid +CONTINUE round-trip.
  {
    const std::string wire = FormatContinueReply("deadbeef");
    EXPECT_EQ(wire, std::string("+CONTINUE deadbeef\r\n"));
    PsyncReply parsed;
    ASSERT_TRUE(ParsePsyncReply(wire.substr(0, wire.size() - 2), &parsed));
    EXPECT_EQ(parsed.kind, PsyncReply::Kind::kContinue);
    EXPECT_EQ(parsed.master_repl_id, std::string("deadbeef"));
  }

  // Valid +FULLRESYNC round-trip.
  {
    const std::string wire = FormatFullResyncReply("cafebabe", 1234, 999999, 7);
    EXPECT_EQ(wire, std::string("+FULLRESYNC cafebabe 1234 999999 7\r\n"));
    PsyncReply parsed;
    ASSERT_TRUE(ParsePsyncReply(wire.substr(0, wire.size() - 2), &parsed));
    EXPECT_EQ(parsed.kind, PsyncReply::Kind::kFullResync);
    EXPECT_EQ(parsed.master_repl_id, std::string("cafebabe"));
    EXPECT_EQ(parsed.checkpoint_seq, uint64_t{1234});
    EXPECT_EQ(parsed.master_max_version, uint64_t{999999});
    EXPECT_EQ(parsed.file_count, size_t{7});
  }

  // Malformed +FULLRESYNC / +CONTINUE headers rejected in-memory without sockets.
  PsyncReply out;
  EXPECT_FALSE(ParsePsyncReply("", &out));
  EXPECT_FALSE(ParsePsyncReply("+CONTINUE ", &out));
  EXPECT_FALSE(ParsePsyncReply("+CONTINUE a b", &out));
  EXPECT_FALSE(ParsePsyncReply("+FULLRESYNC mid -1 1 0", &out));
  EXPECT_FALSE(ParsePsyncReply("+FULLRESYNC mid 10abc 1 0", &out));
  EXPECT_FALSE(ParsePsyncReply("+FULLRESYNC mid 1 2", &out));
  EXPECT_FALSE(ParsePsyncReply("+FULLRESYNC mid 1 2 3 4", &out));
  EXPECT_FALSE(ParsePsyncReply("+FULLRESYNC mid 1 99999999999999999999999 0", &out));
  EXPECT_FALSE(ParsePsyncReply("-ERR failed", &out));
}

KV_TEST(InMemoryReplFrameCodecRoundTripAndValidation) {
  // FileHeaderFrame valid round-trip + unsafe/oversized/trailing rejection.
  {
    std::string wire;
    FileHeaderFrame sent{"000012.sst", 123456ULL, 0xDEADBEEFU};
    ASSERT_TRUE(EncodeFileHeaderFrame(sent, &wire));
    ReplFrame got;
    ASSERT_TRUE(DecodeReplFrame(wire, &got));
    EXPECT_EQ(got.type, FrameType::kFileHeader);
    EXPECT_EQ(got.file_header.relative_name, sent.relative_name);
    EXPECT_EQ(got.file_header.file_size, sent.file_size);
    EXPECT_EQ(got.file_header.crc32, sent.crc32);

    // Trailing byte must be rejected.
    EXPECT_FALSE(DecodeReplFrame(wire + "x", &got));

    // Unsafe filenames rejected by both encoder and decoder.
    EXPECT_FALSE(EncodeFileHeaderFrame(FileHeaderFrame{"../pwn", 10, 0}, &wire));
    EXPECT_FALSE(EncodeFileHeaderFrame(FileHeaderFrame{"a/b.sst", 10, 0}, &wire));
    for (const std::string& bad_name : {std::string(".."), std::string("../pwn"),
                                        std::string("sub/file"), std::string("a\0b", 3)}) {
      std::string raw(1, static_cast<char>(FrameType::kFileHeader));
      AppendU16BE(static_cast<uint16_t>(bad_name.size()), &raw);
      raw.append(bad_name);
      EncodeFixed64BE(10, &raw);
      EncodeFixed32BE(0, &raw);
      EXPECT_FALSE(DecodeReplFrame(raw, &got));
    }
    for (uint16_t bad_len : {uint16_t{0}, uint16_t{4097}}) {
      std::string raw(1, static_cast<char>(FrameType::kFileHeader));
      AppendU16BE(bad_len, &raw);
      EXPECT_FALSE(DecodeReplFrame(raw, &got));
    }
  }

  // WalOpFrame valid round-trip + inverted seq + bad payload CRC + bad CRC field + oversize.
  {
    const std::string bin_payload("KVOP\x01\x01\0\xff\r\npayload", 17);
    std::string wire;
    ASSERT_TRUE(EncodeWalOpFrame(10, 12, bin_payload, &wire));
    ReplFrame got;
    ASSERT_TRUE(DecodeReplFrame(wire, &got));
    EXPECT_EQ(got.type, FrameType::kWalOp);
    EXPECT_EQ(got.wal_op.seq_start, uint64_t{10});
    EXPECT_EQ(got.wal_op.seq_end, uint64_t{12});
    EXPECT_EQ(got.wal_op.payload, bin_payload);

    // Inverted seq_end < seq_start even with valid CRC32 (D008 fix #7).
    std::string inv;
    ASSERT_TRUE(EncodeWalOpFrame(20, 19, bin_payload, &inv));
    EXPECT_FALSE(DecodeReplFrame(inv, &got));

    // Corrupted payload bit.
    std::string bad_payload = wire;
    bad_payload[21] = static_cast<char>(static_cast<unsigned char>(bad_payload[21]) ^ 0x01U);
    EXPECT_FALSE(DecodeReplFrame(bad_payload, &got));

    // Corrupted CRC32 field itself.
    std::string bad_crc = wire;
    bad_crc.back() = static_cast<char>(static_cast<unsigned char>(bad_crc.back()) ^ 0x80U);
    EXPECT_FALSE(DecodeReplFrame(bad_crc, &got));

    // Oversized payload_len (> 128 MiB) and truncated large claimed payload (100 MiB).
    std::string oversized(1, static_cast<char>(FrameType::kWalOp));
    EncodeFixed64BE(1, &oversized);
    EncodeFixed64BE(1, &oversized);
    EncodeFixed32BE(128U * 1024U * 1024U + 1U, &oversized);
    EXPECT_FALSE(DecodeReplFrame(oversized, &got));

    std::string truncated_large(1, static_cast<char>(FrameType::kWalOp));
    EncodeFixed64BE(1, &truncated_large);
    EncodeFixed64BE(1, &truncated_large);
    EncodeFixed32BE(100U * 1024U * 1024U, &truncated_large);
    EXPECT_FALSE(DecodeReplFrame(truncated_large, &got));

    // Large valid WalOp (> 64 KiB) exercising multi-chunk DecodeReplFrameFrom read path.
    std::string large_payload(70U * 1024U + 17U, '\0');
    for (size_t i = 0; i < large_payload.size(); ++i) {
      large_payload[i] = static_cast<char>((i * 29U + 3U) & 0xFFU);
    }
    ASSERT_TRUE(EncodeWalOpFrame(30, 35, large_payload, &wire));
    ASSERT_TRUE(DecodeReplFrame(wire, &got));
    EXPECT_EQ(got.type, FrameType::kWalOp);
    EXPECT_EQ(got.wal_op.seq_start, uint64_t{30});
    EXPECT_EQ(got.wal_op.seq_end, uint64_t{35});
    EXPECT_EQ(got.wal_op.payload, large_payload);
  }

  // U64 & ResyncRequired frames + unknown FrameType tag.
  {
    std::string wire;
    EncodeU64Frame(FrameType::kAck, 0x0102030405060708ULL, &wire);
    ReplFrame got;
    ASSERT_TRUE(DecodeReplFrame(wire, &got));
    EXPECT_EQ(got.type, FrameType::kAck);
    EXPECT_EQ(got.u64_value, uint64_t{0x0102030405060708ULL});

    EncodeResyncRequiredFrame("WAL gap detected", &wire);
    ASSERT_TRUE(DecodeReplFrame(wire, &got));
    EXPECT_EQ(got.type, FrameType::kResyncRequired);
    EXPECT_EQ(got.message, std::string("WAL gap detected"));

    std::string bad_resync(1, static_cast<char>(FrameType::kResyncRequired));
    AppendU16BE(4097, &bad_resync);
    EXPECT_FALSE(DecodeReplFrame(bad_resync, &got));

    EXPECT_FALSE(DecodeReplFrame(std::string(1, '\xFF'), &got));
  }
}

KV_TEST(TransportRecvReplFrameFileStreamAndCrlfDeadline) {
  std::atomic<bool> cancel{false};

  // End-to-end SocketPair transport round-trip across frame types + truncation rejection.
  {
    SocketPair sp;
    ASSERT_TRUE(sp.Open());
    const std::string payload("KVOP\x01\x01\0\xff", 8);
    ASSERT_TRUE(SendWalOpFrame(sp.fds[0], 5, 7, payload, cancel));
    ASSERT_TRUE(SendU64Frame(sp.fds[0], FrameType::kHeartbeat, 42, cancel));
    ASSERT_TRUE(SendResyncRequiredFrame(sp.fds[0], "gap", cancel));

    ReplFrame f1, f2, f3;
    ASSERT_TRUE(RecvReplFrame(sp.fds[1], &f1, cancel));
    EXPECT_EQ(f1.type, FrameType::kWalOp);
    EXPECT_EQ(f1.wal_op.seq_start, uint64_t{5});
    EXPECT_EQ(f1.wal_op.seq_end, uint64_t{7});
    EXPECT_EQ(f1.wal_op.payload, payload);

    ASSERT_TRUE(RecvReplFrame(sp.fds[1], &f2, cancel));
    EXPECT_EQ(f2.type, FrameType::kHeartbeat);
    EXPECT_EQ(f2.u64_value, uint64_t{42});

    ASSERT_TRUE(RecvReplFrame(sp.fds[1], &f3, cancel));
    EXPECT_EQ(f3.type, FrameType::kResyncRequired);
    EXPECT_EQ(f3.message, std::string("gap"));

    // Truncated WalOp frame on peer EOF.
    std::string partial(1, static_cast<char>(FrameType::kWalOp));
    EncodeFixed64BE(1, &partial);
    EncodeFixed64BE(1, &partial);
    EncodeFixed32BE(10, &partial);
    partial.append("short");
    ASSERT_TRUE(SendAll(sp.fds[0], partial.data(), partial.size(), cancel));
    sp.CloseWrite();
    ReplFrame bad;
    EXPECT_FALSE(RecvReplFrame(sp.fds[1], &bad, cancel));
  }

  // Checkpoint file stream with CRC32 verification.
  {
    kvstore::test::TempDir dir("repl_file_tx");
    const std::filesystem::path src = std::filesystem::path(dir.Path()) / "000001.sst";
    const std::filesystem::path dst = std::filesystem::path(dir.Path()) / "recv.sst";
    const std::string content(70 * 1024, 'Z');
    {
      std::ofstream ofs(src, std::ios::binary);
      ofs.write(content.data(), static_cast<std::streamsize>(content.size()));
    }
    const FileHeaderFrame hdr{"000001.sst", content.size(), Crc32(content)};
    SocketPair sp;
    ASSERT_TRUE(sp.Open());
    std::thread sender([&]() { ASSERT_TRUE(SendCheckpointFile(sp.fds[0], src, hdr, cancel)); });
    ReplFrame got_hdr;
    ASSERT_TRUE(RecvReplFrame(sp.fds[1], &got_hdr, cancel));
    ASSERT_TRUE(got_hdr.type == FrameType::kFileHeader);
    EXPECT_TRUE(RecvCheckpointFile(sp.fds[1], dst, got_hdr.file_header, cancel));
    sender.join();
    EXPECT_EQ(std::filesystem::file_size(dst), content.size());
  }

  // RecvLineCrlf exact parsing without over-reading trailing binary frame, plus max_len & total
  // deadline enforcement.
  {
    SocketPair sp;
    ASSERT_TRUE(sp.Open());
    const std::string wire = "+CONTINUE abc\r\nX";
    ASSERT_TRUE(SendAll(sp.fds[0], wire.data(), wire.size(), cancel));
    std::string line;
    ASSERT_TRUE(RecvLineCrlf(sp.fds[1], &line, 64, cancel));
    EXPECT_EQ(line, std::string("+CONTINUE abc"));
    char trailing = 0;
    ASSERT_TRUE(RecvExact(sp.fds[1], &trailing, 1, cancel));
    EXPECT_EQ(trailing, 'X');
  }
  {
    SocketPair sp;
    ASSERT_TRUE(sp.Open());
    const std::string over = "0123456789\r\n";
    ASSERT_TRUE(SendAll(sp.fds[0], over.data(), over.size(), cancel));
    std::string line;
    EXPECT_FALSE(RecvLineCrlf(sp.fds[1], &line, 8, cancel));
  }
  {
    SocketPair sp;
    ASSERT_TRUE(sp.Open());
    std::atomic<bool> stop_writer{false};
    const std::string slow_line = "+SLOW_DRIP\r\n";
    std::thread writer([&]() {
      for (char ch : slow_line) {
        if (stop_writer.load(std::memory_order_acquire)) break;
        if (!SendAll(sp.fds[0], &ch, 1, stop_writer, 200)) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(35));
      }
    });
    std::string line;
    const bool ok = RecvLineCrlf(sp.fds[1], &line, 64, cancel, /*timeout_ms=*/120);
    stop_writer.store(true, std::memory_order_release);
    writer.join();
    EXPECT_FALSE(ok);
  }
}

KV_TEST_MAIN()
