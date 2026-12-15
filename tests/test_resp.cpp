#include <string>
#include <vector>

#include "protocol/resp.h"
#include "test_util.h"

using namespace kvstore::protocol;

KV_TEST(ParseMultibulkFragmentedByteByByte) {
  RespParser parser;
  const std::string wire = "*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$5\r\nhello\r\n";

  CommandArgs cmd;
  std::string err;
  for (size_t i = 0; i + 1 < wire.size(); ++i) {
    parser.Feed(std::string_view(&wire[i], 1));
    EXPECT_EQ(parser.TryPop(&cmd, &err), ParseStatus::kIncomplete);
  }
  parser.Feed(std::string_view(&wire.back(), 1));
  ASSERT_TRUE(parser.TryPop(&cmd, &err) == ParseStatus::kOk);
  ASSERT_TRUE(cmd.args.size() == 3);
  EXPECT_EQ(cmd.args[0], std::string("SET"));
  EXPECT_EQ(cmd.args[1], std::string("foo"));
  EXPECT_EQ(cmd.args[2], std::string("hello"));
  EXPECT_EQ(parser.BufferedBytes(), size_t{0});
}

KV_TEST(ParsePipelinedAndBinarySafeBulk) {
  RespParser parser;
  std::string binary_val("ab\r\nc\0de", 8);
  std::string wire = "*2\r\n$4\r\nPING\r\n$8\r\n" + binary_val +
                     "\r\n"
                     "*2\r\n$3\r\nGET\r\n$1\r\nk\r\n";
  parser.Feed(wire);

  CommandArgs cmd1;
  ASSERT_TRUE(parser.TryPop(&cmd1) == ParseStatus::kOk);
  ASSERT_TRUE(cmd1.args.size() == 2);
  EXPECT_EQ(cmd1.args[0], std::string("PING"));
  EXPECT_EQ(cmd1.args[1], binary_val);

  CommandArgs cmd2;
  ASSERT_TRUE(parser.TryPop(&cmd2) == ParseStatus::kOk);
  ASSERT_TRUE(cmd2.args.size() == 2);
  EXPECT_EQ(cmd2.args[0], std::string("GET"));
  EXPECT_EQ(cmd2.args[1], std::string("k"));

  CommandArgs cmd3;
  EXPECT_EQ(parser.TryPop(&cmd3), ParseStatus::kIncomplete);
}

KV_TEST(ParseInlineCommands) {
  RespParser parser;
  parser.Feed("PING\r\n  SET   k1   v1  \r\n");

  CommandArgs cmd1;
  ASSERT_TRUE(parser.TryPop(&cmd1) == ParseStatus::kOk);
  ASSERT_TRUE(cmd1.args.size() == 1);
  EXPECT_EQ(cmd1.args[0], std::string("PING"));

  CommandArgs cmd2;
  ASSERT_TRUE(parser.TryPop(&cmd2) == ParseStatus::kOk);
  ASSERT_TRUE(cmd2.args.size() == 3);
  EXPECT_EQ(cmd2.args[0], std::string("SET"));
  EXPECT_EQ(cmd2.args[1], std::string("k1"));
  EXPECT_EQ(cmd2.args[2], std::string("v1"));
}

KV_TEST(RejectMalformedAndOversizedFrames) {
  {
    RespLimits limits;
    limits.max_bulk_bytes = 8;
    RespParser parser(limits);
    parser.Feed("*1\r\n$9\r\n123456789\r\n");
    CommandArgs cmd;
    std::string err;
    EXPECT_EQ(parser.TryPop(&cmd, &err), ParseStatus::kProtocolError);
    EXPECT_FALSE(err.empty());
  }
  {
    RespLimits limits;
    limits.max_array_len = 2;
    RespParser parser(limits);
    parser.Feed("*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n");
    CommandArgs cmd;
    EXPECT_EQ(parser.TryPop(&cmd), ParseStatus::kProtocolError);
  }
  {
    // Missing expected '$' for bulk string.
    RespParser parser;
    parser.Feed("*1\r\n:123\r\n");
    CommandArgs cmd;
    EXPECT_EQ(parser.TryPop(&cmd), ParseStatus::kProtocolError);
  }
  {
    // Bad trailing bytes after bulk payload instead of CRLF.
    RespParser parser;
    parser.Feed("*1\r\n$3\r\nabcXX");
    CommandArgs cmd;
    EXPECT_EQ(parser.TryPop(&cmd), ParseStatus::kProtocolError);
  }
  {
    // Negative bulk length inside command array.
    RespParser parser;
    parser.Feed("*1\r\n$-1\r\n");
    CommandArgs cmd;
    EXPECT_EQ(parser.TryPop(&cmd), ParseStatus::kProtocolError);
  }
}

KV_TEST(RespEncoderOutputs) {
  std::string out;
  RespEncoder::AppendSimpleString(&out, "OK");
  EXPECT_EQ(out, std::string("+OK\r\n"));

  out.clear();
  RespEncoder::AppendError(&out, "ERR bad args");
  EXPECT_EQ(out, std::string("-ERR bad args\r\n"));

  out.clear();
  RespEncoder::AppendInteger(&out, -2);
  EXPECT_EQ(out, std::string(":-2\r\n"));

  out.clear();
  RespEncoder::AppendNullBulk(&out);
  EXPECT_EQ(out, std::string("$-1\r\n"));

  out.clear();
  std::string bin("x\0y", 3);
  RespEncoder::AppendBulkString(&out, bin);
  EXPECT_EQ(out, std::string("$3\r\n") + bin + "\r\n");

  out.clear();
  RespEncoder::AppendArrayHeader(&out, 2);
  RespEncoder::AppendBulkString(&out, "a");
  RespEncoder::AppendNullBulk(&out);
  EXPECT_EQ(out, std::string("*2\r\n$1\r\na\r\n$-1\r\n"));
}

KV_TEST(IterativeSkipManyEmptyFramesAndBoundedArrayReserve) {
  // 5000 consecutive empty frames must not recurse / blow stack.
  RespParser parser;
  std::string flood;
  flood.reserve(5000 * 7 + 8);
  for (int i = 0; i < 2500; ++i) flood += " \r\n";
  for (int i = 0; i < 2500; ++i) flood += "*0\r\n";
  flood += "*1\r\n$4\r\nPING\r\n";
  parser.Feed(flood);

  CommandArgs cmd;
  ASSERT_TRUE(parser.TryPop(&cmd) == ParseStatus::kOk);
  ASSERT_TRUE(cmd.args.size() == 1);
  EXPECT_EQ(cmd.args[0], std::string("PING"));

  // Incomplete header declaring max_array_len should return kIncomplete quickly without OOM.
  RespParser parser2;
  parser2.Feed("*1000000\r\n$1\r\na\r\n");
  EXPECT_EQ(parser2.TryPop(&cmd), ParseStatus::kIncomplete);
}

KV_TEST(AppendBulkStringUsesGeometricGrowthNotQuadratic) {
  std::string out;
  RespEncoder::AppendArrayHeader(&out, 20000);
  size_t last_cap = out.capacity();
  size_t reallocs = 0;
  for (int i = 0; i < 20000; ++i) {
    RespEncoder::AppendBulkString(&out, "0123456789abcdef");
    if (out.capacity() != last_cap) {
      last_cap = out.capacity();
      ++reallocs;
    }
  }
  // 20,000 * ("$16\r\n" + 16 + "\r\n") = 20,000 * 23 = 460,000 bytes + "*20000\r\n" (8 bytes).
  EXPECT_EQ(out.size(), size_t{460008});
  // Geometric growth from 0 to ~460 KiB needs <= ~20 reallocations; exact-size reserve triggers
  // thousands of O(N^2) reallocations.
  EXPECT_LT(reallocs, size_t{64});
}

KV_TEST(ChunkInvarianceAtInlineLimitBoundary) {
  RespLimits limits;
  limits.max_inline_bytes = 4;

  // 4-byte inline payload + CRLF split right between '\r' and '\n' must succeed identically.
  {
    RespParser chunked(limits);
    RespParser whole(limits);
    const std::string wire = "PING\r\n";
    whole.Feed(wire);
    CommandArgs whole_cmd;
    ASSERT_TRUE(whole.TryPop(&whole_cmd) == ParseStatus::kOk);

    CommandArgs chunk_cmd;
    for (size_t i = 0; i < wire.size() - 1; ++i) {
      chunked.Feed(std::string_view(wire.data() + i, 1));
      EXPECT_EQ(chunked.TryPop(&chunk_cmd), ParseStatus::kIncomplete);
    }
    chunked.Feed(std::string_view(wire.data() + wire.size() - 1, 1));
    ASSERT_TRUE(chunked.TryPop(&chunk_cmd) == ParseStatus::kOk);
    EXPECT_EQ(chunk_cmd.args, whole_cmd.args);
  }

  // Over-limit multibulk/bulk header lines must fail identically whether fed whole or byte-by-byte.
  for (const std::string& bad : {std::string("*00001\r\n$1\r\na\r\n"),
                                 std::string("*1\r\n$00001\r\na\r\n"), std::string("ABCDE\r\n")}) {
    RespParser whole(limits);
    whole.Feed(bad);
    CommandArgs cmd;
    EXPECT_EQ(whole.TryPop(&cmd), ParseStatus::kProtocolError);

    RespParser chunked(limits);
    ParseStatus st = ParseStatus::kIncomplete;
    for (char c : bad) {
      chunked.Feed(std::string_view(&c, 1));
      st = chunked.TryPop(&cmd);
      if (st != ParseStatus::kIncomplete) break;
    }
    EXPECT_EQ(st, ParseStatus::kProtocolError);
  }
}

KV_TEST_MAIN()
