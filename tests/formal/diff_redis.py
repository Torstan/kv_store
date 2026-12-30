#!/usr/bin/env python3
"""Black-box RESP2 differential test: kvstore_server vs real Redis.

Compares kvstore_server against an independent Redis server (Docker redis:7.0-alpine
by default, or an optional local --redis-bin) strictly over standard RESP2 TCP sockets
without reading or linking any production source internals. Exits non-zero on the
first behavioral divergence within kvstore_server's documented 26-command Redis 6.0
surface (including deep TCP pipelines).
"""

from __future__ import annotations

import argparse
import os
import random
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from typing import Any, List, Optional, Sequence, Tuple


def pick_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def encode_resp(args: Sequence[Any]) -> bytes:
    parts = [f"*{len(args)}\r\n".encode("ascii")]
    for arg in args:
        raw = arg.encode("utf-8") if isinstance(arg, str) else arg
        parts.append(f"${len(raw)}\r\n".encode("ascii") + raw + b"\r\n")
    return b"".join(parts)


class RespClient:
    def __init__(self, host: str, port: int, timeout: float = 5.0) -> None:
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.settimeout(timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buf = bytearray()

    def _read_line(self) -> bytes:
        while True:
            idx = self.buf.find(b"\r\n")
            if idx != -1:
                line = bytes(self.buf[:idx])
                del self.buf[: idx + 2]
                return line
            chunk = self.sock.recv(65536)
            if not chunk:
                raise EOFError("connection closed")
            self.buf.extend(chunk)

    def _read_exact(self, n: int) -> bytes:
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise EOFError("connection closed")
            self.buf.extend(chunk)
        data = bytes(self.buf[:n])
        del self.buf[:n]
        return data

    def read_resp(self) -> Any:
        line = self._read_line()
        prefix, body = line[:1], line[1:]
        if prefix == b"+":
            return ("+", body.decode("utf-8", "replace"))
        if prefix == b"-":
            return ("-", body.decode("utf-8", "replace"))
        if prefix == b":":
            return (":", int(body))
        if prefix == b"$":
            n = int(body)
            if n == -1:
                return ("$", None)
            data = self._read_exact(n)
            if self._read_exact(2) != b"\r\n":
                raise ValueError("missing bulk CRLF")
            return ("$", data)
        if prefix == b"*":
            n = int(body)
            if n == -1:
                return ("*", None)
            return ("*", [self.read_resp() for _ in range(n)])
        raise ValueError(f"unexpected RESP prefix: {line!r}")

    def cmd(self, *args: Any) -> Any:
        self.sock.sendall(encode_resp(args))
        return self.read_resp()

    def raw_cmd(self, raw: bytes) -> Any:
        self.sock.sendall(raw)
        return self.read_resp()

    def pipeline(self, cmds: Sequence[Sequence[Any]]) -> List[Any]:
        payload = b"".join(encode_resp(c) for c in cmds)
        self.sock.sendall(payload)
        return [self.read_resp() for _ in cmds]

    def close(self) -> None:
        self.sock.close()


def normalize_resp(
    resp: Any,
    *,
    unordered: bool = False,
    pair_unordered: bool = False,
) -> Any:
    kind, val = resp
    if kind == "-":
        return ("-", val.split()[0] if val else "-")
    if kind == "*" and val is not None:
        if pair_unordered and len(val) % 2 == 0:
            pairs = sorted((val[i], val[i + 1]) for i in range(0, len(val), 2))
            return ("*pairs", pairs)
        if unordered:
            return ("*set", sorted(val))
    return resp


def wait_ready(
    port: int,
    proc: Optional[subprocess.Popen[bytes]] = None,
    stderr_path: Optional[str] = None,
    timeout_s: float = 10.0,
) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if proc is not None and proc.poll() is not None:
            detail = ""
            if stderr_path and os.path.exists(stderr_path):
                with open(stderr_path, "r", encoding="utf-8", errors="replace") as f:
                    detail = f"\nstderr:\n{f.read()[-1000:]}"
            raise RuntimeError(
                f"server on 127.0.0.1:{port} exited early with code {proc.returncode}{detail}"
            )
        try:
            cli = RespClient("127.0.0.1", port, timeout=1.0)
            reply = cli.cmd("PING")
            cli.close()
            if reply == ("+", "PONG"):
                return
        except Exception:
            time.sleep(0.05)
    raise RuntimeError(f"server on 127.0.0.1:{port} did not become ready in {timeout_s}s")


def run_diff(
    server_bin: str,
    redis_image: str,
    redis_bin: Optional[str],
    steps: int,
    seed: int,
) -> int:
    kv_port = pick_free_port()
    rd_port = pick_free_port()
    tmp_dir = tempfile.mkdtemp(prefix="kvstore_diff_redis_")
    kv_db = os.path.join(tmp_dir, "kv_db")
    kv_stderr_path = os.path.join(tmp_dir, "kv_server.stderr")
    rd_stderr_path = os.path.join(tmp_dir, "redis.stderr")
    kv_stderr_file = None
    rd_stderr_file = None
    kv_proc: Optional[subprocess.Popen[bytes]] = None
    rd_proc: Optional[subprocess.Popen[bytes]] = None
    container_id: Optional[str] = None
    oracle_label = redis_image

    try:
        kv_stderr_file = open(kv_stderr_path, "wb")
        kv_proc = subprocess.Popen(
            [
                server_bin,
                "--host",
                "127.0.0.1",
                "--port",
                str(kv_port),
                "--db-path",
                kv_db,
                "--io-threads",
                "2",
                "--rocksdb-threads",
                "2",
            ],
            stdout=subprocess.DEVNULL,
            stderr=kv_stderr_file,
        )

        if redis_bin:
            oracle_label = redis_bin
            rd_stderr_file = open(rd_stderr_path, "wb")
            rd_proc = subprocess.Popen(
                [
                    redis_bin,
                    "--bind",
                    "127.0.0.1",
                    "--port",
                    str(rd_port),
                    "--save",
                    "",
                    "--appendonly",
                    "no",
                ],
                stdout=subprocess.DEVNULL,
                stderr=rd_stderr_file,
            )
        else:
            container_id = subprocess.check_output(
                ["docker", "run", "-d", "--rm", "-p", f"127.0.0.1:{rd_port}:6379", redis_image],
                text=True,
            ).strip()

        wait_ready(kv_port, proc=kv_proc, stderr_path=kv_stderr_path)
        wait_ready(rd_port, proc=rd_proc, stderr_path=rd_stderr_path if rd_proc else None)

        c_kv = RespClient("127.0.0.1", kv_port)
        c_rd = RespClient("127.0.0.1", rd_port)

        checked = 0
        diffs: List[Tuple[str, Any, Any, Any]] = []

        def check_one(
            args: Sequence[Any],
            *,
            unordered: bool = False,
            pair_unordered: bool = False,
            label: str = "",
        ) -> bool:
            nonlocal checked
            checked += 1
            r1 = c_kv.cmd(*args)
            r2 = c_rd.cmd(*args)
            n1 = normalize_resp(r1, unordered=unordered, pair_unordered=pair_unordered)
            n2 = normalize_resp(r2, unordered=unordered, pair_unordered=pair_unordered)
            if n1 != n2:
                diffs.append((label, args, r1, r2))
                return False
            return True

        def check_pipeline(cmds: Sequence[Sequence[Any]], label: str) -> bool:
            nonlocal checked
            checked += len(cmds)
            rs1 = c_kv.pipeline(cmds)
            rs2 = c_rd.pipeline(cmds)
            all_ok = True
            for idx, (args, r1, r2) in enumerate(zip(cmds, rs1, rs2)):
                cmd_upper = (
                    args[0].upper() if isinstance(args[0], str) else args[0].decode("ascii", "ignore").upper()
                )
                n1 = normalize_resp(
                    r1,
                    unordered=(cmd_upper == "SMEMBERS"),
                    pair_unordered=(cmd_upper == "HGETALL"),
                )
                n2 = normalize_resp(
                    r2,
                    unordered=(cmd_upper == "SMEMBERS"),
                    pair_unordered=(cmd_upper == "HGETALL"),
                )
                if n1 != n2:
                    diffs.append((f"{label}[{idx}]", args, r1, r2))
                    all_ok = False
                    if len(diffs) >= 20:
                        break
            return all_ok

        # ------------------------------------------------------------------
        # Phase 1: Targeted Redis 6.0 semantic & parser edge cases
        # ------------------------------------------------------------------
        edge_cases: List[Tuple[Any, ...]] = [
            # Generic / PING / case-insensitivity / arity
            ("PING",),
            ("ping", "hello world"),
            ("PING", "a", "b"),
            ("TYPE", "nonexistent"),
            ("TTL", "nonexistent"),
            ("EXISTS", "nonexistent"),
            ("DEL", "nonexistent"),
            # Canonical base-10 integer parsing & int64 boundaries (INCRBY)
            ("SET", "s1", "10"),
            ("INCRBY", "s1", "5"),
            ("INCRBY", "s1", "-5"),
            ("INCRBY", "s1", "9223372036854775797"),
            ("INCRBY", "s1", "1"),
            ("SET", "s2", "-9223372036854775808"),
            ("INCRBY", "s2", "-1"),
            ("INCRBY", "s2", "1"),
            ("SET", "s_ws1", " 10"),
            ("INCRBY", "s_ws1", "1"),
            ("SET", "s_ws2", "10 "),
            ("INCRBY", "s_ws2", "1"),
            ("SET", "s_plus", "+10"),
            ("INCRBY", "s_plus", "1"),
            ("SET", "s_neg0", "-0"),
            ("INCRBY", "s_neg0", "1"),
            ("SET", "s_lead0", "007"),
            ("INCRBY", "s_lead0", "1"),
            ("SET", "s_dbl0", "00"),
            ("INCRBY", "s_dbl0", "1"),
            ("SET", "s_empty", ""),
            ("INCRBY", "s_empty", "1"),
            ("INCRBY", "s_delta_edge", "-0"),
            ("INCRBY", "s_delta_edge", "+1"),
            ("INCRBY", "s_delta_edge", "007"),
            ("INCRBY", "s_delta_edge", " 1"),
            ("INCRBY", "s_delta_edge", "1 "),
            ("INCRBY", "s_delta_edge", "9223372036854775808"),
            ("INCRBY", "s_delta_edge", "-9223372036854775809"),
            # SET EX/PX and EXPIRE/TTL edge cases
            ("SET", "opt1", "v1"),
            ("SET", "opt1", "v2", "EX", "0"),
            ("SET", "opt1", "v2", "EX", "-5"),
            ("SET", "opt1", "v2", "PX", "0"),
            ("SET", "opt1", "v2", "PX", "-5"),
            ("SET", "opt1", "v2", "EX", "-0"),
            ("SET", "opt1", "v2", "EX", "007"),
            ("SET", "opt1", "v2", "EX", "9223372036854775807"),
            ("SET", "opt1", "v2", "PX", "9223372036854775807"),
            ("EXPIRE", "opt1", "9223372036854775807"),
            ("EXPIRE", "opt_missing", "9223372036854775807"),
            ("GET", "opt1"),
            ("TTL", "opt1"),
            ("SET", "opt_ttl", "10", "EX", "100"),
            ("INCRBY", "opt_ttl", "5"),
            ("EXPIRE", "opt_ttl", "-10"),
            ("EXISTS", "opt_ttl"),
            ("SET", "opt_zero", "v"),
            ("EXPIRE", "opt_zero", "0"),
            ("EXISTS", "opt_zero"),
            ("EXPIRE", "opt_missing", "0"),
            ("EXPIRE", "opt_missing", "-5"),
            ("SET", "opt_clear", "v", "EX", "100"),
            ("SET", "opt_clear", "v2"),
            ("TTL", "opt_clear"),
            ("EXPIRE", "opt_clear", "-0"),
            ("EXPIRE", "opt_clear", "005"),
            ("EXPIRE", "opt_clear", "+5"),
            ("EXISTS", "opt_clear"),
            # Hash boundaries & WRONGTYPE
            ("HSET", "h1", "f1", "v1", "f2", "v2", "f1", "v3"),
            ("HGET", "h1", "f1"),
            ("HGET", "h1", "missing"),
            ("HGET", "h_missing", "f1"),
            ("HGETALL", "h1"),
            ("HGETALL", "h_missing"),
            ("HSET", "h1", "", ""),
            ("HGET", "h1", ""),
            ("HDEL", "h1", "f1", "f1", "missing"),
            ("HDEL", "h1", "f2", ""),
            ("EXISTS", "h1"),
            ("TYPE", "h1"),
            ("HGET", "s1", "f1"),
            ("HSET", "s1", "f1", "v1"),
            ("HDEL", "s1", "f1"),
            ("HGETALL", "s1"),
            # List boundaries & WRONGTYPE
            ("LPUSH", "l1", "a", "b", "c"),
            ("RPUSH", "l1", "d", "e"),
            ("LRANGE", "l1", "0", "-1"),
            ("LRANGE", "l1", "1", "3"),
            ("LRANGE", "l1", "-3", "-1"),
            ("LRANGE", "l1", "3", "1"),
            ("LRANGE", "l1", "-9223372036854775808", "9223372036854775807"),
            ("LRANGE", "l1", "-0", "1"),
            ("LRANGE", "l1", "00", "1"),
            ("LRANGE", "l1", "+0", "1"),
            ("LPOP", "l1"),
            ("LPOP", "l1"),
            ("LPOP", "l1"),
            ("LPOP", "l1"),
            ("LPOP", "l1"),
            ("LPOP", "l1"),
            ("EXISTS", "l1"),
            ("TYPE", "l1"),
            ("LPUSH", "l_empty", ""),
            ("LRANGE", "l_empty", "0", "-1"),
            ("LPOP", "l_empty"),
            ("EXISTS", "l_empty"),
            ("LPUSH", "s1", "x"),
            ("RPUSH", "s1", "x"),
            ("LPOP", "s1"),
            ("LRANGE", "s1", "0", "-1"),
            # Set boundaries & WRONGTYPE
            ("SADD", "set1", "a", "b", "c", "a"),
            ("SISMEMBER", "set1", "a"),
            ("SISMEMBER", "set1", "z"),
            ("SISMEMBER", "set_missing", "a"),
            ("SMEMBERS", "set1"),
            ("SMEMBERS", "set_missing"),
            ("SREM", "set1", "a", "a", "missing"),
            ("SREM", "set1", "b", "c"),
            ("EXISTS", "set1"),
            ("TYPE", "set1"),
            ("SADD", "s1", "a"),
            ("SREM", "s1", "a"),
            ("SISMEMBER", "s1", "a"),
            ("SMEMBERS", "s1"),
            # ZSet float boundaries (+/-inf, -0.0, subnormal, underflow, overflow, hex float, NaN)
            ("ZADD", "z1", "-0.0", "neg0", "0", "pos0", "+inf", "pinf", "-inf", "ninf", "inf", "inf2"),
            ("ZADD", "z1", "nan", "nanm"),
            ("ZADD", "z1", "1e-320", "subnorm"),
            ("ZADD", "z1", "1e-400", "underflow"),
            ("ZADD", "z1", "1e309", "overflow"),
            ("ZADD", "z1", "1e308", "big"),
            ("ZADD", "z1", "0x1p4", "hexfloat"),
            ("ZADD", "z1", " 1.5", "wslead"),
            ("ZADD", "z1", "1.5 ", "wstrail"),
            ("ZSCORE", "z1", "neg0"),
            ("ZSCORE", "z1", "pinf"),
            ("ZSCORE", "z1", "ninf"),
            ("ZSCORE", "z1", "subnorm"),
            ("ZSCORE", "z1", "big"),
            ("ZSCORE", "z1", "missing"),
            ("ZRANGE", "z1", "0", "-1", "WITHSCORES"),
            ("ZRANGE", "z1", "-2", "-1", "WITHSCORES"),
            ("ZRANGE", "z1", "5", "2"),
            ("ZRANGE", "z1", "-9223372036854775808", "9223372036854775807"),
            ("ZRANGE", "z1", "-0", "2"),
            ("ZRANGE", "z1", "00", "2"),
            ("ZADD", "z1", "1", "dup", "2", "dup"),
            ("ZSCORE", "z1", "dup"),
            ("ZREM", "z1", "dup", "dup", "missing"),
            ("ZADD", "z_one", "1.5", "only"),
            ("ZREM", "z_one", "only"),
            ("EXISTS", "z_one"),
            ("TYPE", "z_one"),
            ("ZADD", "s1", "1", "m"),
            ("ZREM", "s1", "m"),
            ("ZSCORE", "s1", "m"),
            ("ZRANGE", "s1", "0", "-1"),
            # Multi-key MGET / DEL / EXISTS with wrongtype & duplicates
            ("MGET", "s1", "z1", "missing", "s1"),
            ("EXISTS", "s1", "s1", "z1", "missing"),
            ("DEL", "s_ws1", "s_ws1", "missing"),
            # Binary safety (\x00, \r\n, \xff)
            ("SET", b"bin\x00key\r\n", b"val\x00\xff\r\n"),
            ("GET", b"bin\x00key\r\n"),
            ("HSET", b"bh\x00", b"f\x00a", b"v\x001", b"f\x00b", b"v\x002"),
            ("HGET", b"bh\x00", b"f\x00a"),
            ("HGETALL", b"bh\x00"),
            ("LPUSH", b"bl\x00", b"e\x001", b"e\x002"),
            ("LRANGE", b"bl\x00", "0", "-1"),
            ("SADD", b"bs\x00", b"m\x001", b"m\x002"),
            ("SMEMBERS", b"bs\x00"),
            ("ZADD", b"bz\x00", "1.5", b"m\x001", "1.5", b"m\x002"),
            ("ZRANGE", b"bz\x00", "0", "-1", "WITHSCORES"),
            # Overwriting non-string key with SET
            ("SET", "z1", "now_string"),
            ("TYPE", "z1"),
            ("GET", "z1"),
        ]

        for args in edge_cases:
            cmd_upper = args[0].upper() if isinstance(args[0], str) else ""
            check_one(
                args,
                unordered=(cmd_upper == "SMEMBERS"),
                pair_unordered=(cmd_upper == "HGETALL"),
                label="edge",
            )
            if len(diffs) >= 20:
                break

        # Inline protocol probe
        if len(diffs) < 20:
            checked += 1
            r1 = c_kv.raw_cmd(b"PING inline_ok\r\n")
            r2 = c_rd.raw_cmd(b"PING inline_ok\r\n")
            if normalize_resp(r1) != normalize_resp(r2):
                diffs.append(("inline", b"PING inline_ok", r1, r2))

        # ------------------------------------------------------------------
        # Phase 2: Large compound collections (200 entries) & deep pipelines
        # ------------------------------------------------------------------
        if len(diffs) < 20:
            h_args: List[Any] = ["HSET", "big_h"]
            l_args: List[Any] = ["RPUSH", "big_l"]
            s_args: List[Any] = ["SADD", "big_s"]
            z_args: List[Any] = ["ZADD", "big_z"]
            for i in range(200):
                m = f"m{i:03d}"
                h_args.extend([m, f"v{i}"])
                l_args.append(m)
                s_args.append(m)
                z_args.extend([str((i % 9) * 0.5 - 2.0), m])
            check_one(h_args, label="big")
            check_one(l_args, label="big")
            check_one(s_args, label="big")
            check_one(z_args, label="big")
            check_one(("HGETALL", "big_h"), pair_unordered=True, label="big")
            check_one(("LRANGE", "big_l", "0", "-1"), label="big")
            check_one(("LRANGE", "big_l", "-50", "-10"), label="big")
            check_one(("SMEMBERS", "big_s"), unordered=True, label="big")
            check_one(("ZRANGE", "big_z", "0", "-1", "WITHSCORES"), label="big")

        # Deep pipeline batching differential (stresses D007 single-key shard batching,
        # maximal distinct-key run splitting, and multi-key scatter-gather)
        if len(diffs) < 20:
            pipe_cmds: List[Tuple[Any, ...]] = []
            for i in range(40):
                pipe_cmds.append(("SET", f"pk:{i}", f"pv:{i}"))
            # Duplicate keys inside same pipeline batch (must preserve exact order)
            pipe_cmds.extend([
                ("SET", "pk:0", "overwrite1"),
                ("GET", "pk:0"),
                ("SET", "pk:0", "overwrite2"),
                ("GET", "pk:0"),
                ("HSET", "ph:0", "f1", "a"),
                ("HSET", "ph:0", "f1", "b"),
                ("HGET", "ph:0", "f1"),
                ("HSET", "ph:1", "f1", "x"),
                ("HGET", "ph:1", "f1"),
                ("HGET", "pk:0", "f1"),  # WRONGTYPE inside HGetBatch!
                ("SADD", "ps:0", "m1"),
                ("SADD", "ps:0", "m1"),
                ("SADD", "ps:1", "m2"),
                ("SISMEMBER", "ps:0", "m1"),
                ("SISMEMBER", "ps:0", "m2"),
                ("SISMEMBER", "pk:0", "m1"),  # WRONGTYPE inside SIsMemberBatch!
                ("MGET", "pk:0", "pk:1", "ph:0", "missing"),
                ("DEL", "pk:1", "pk:2"),
                ("EXISTS", "pk:0", "pk:1", "pk:2"),
            ])
            for i in range(40):
                pipe_cmds.append(("GET", f"pk:{i}"))
            check_pipeline(pipe_cmds, label="deep_pipeline")

        # ------------------------------------------------------------------
        # Phase 3: Stateful randomized differential stream (single + pipeline)
        # ------------------------------------------------------------------
        rng = random.Random(seed)
        rkeys = [f"rk:{i}" for i in range(10)]
        fields = [f"f{i}" for i in range(10)]
        vals = [
            "",
            "0",
            "-0",
            "00",
            "1",
            "-1",
            "42",
            "9223372036854775807",
            "-9223372036854775808",
            "abc",
        ]
        scores = ["-inf", "+inf", "-100", "-0.0", "0", "0.25", "1e-320", "100", "1e308", "nan"]

        def gen_random_cmd() -> Tuple[Any, ...]:
            k = rng.choice(rkeys)
            f = rng.choice(fields)
            v = rng.choice(vals)
            sc = rng.choice(scores)
            op = rng.randint(0, 22)
            if op == 0:
                return ("SET", k, v)
            if op == 1:
                return ("GET", k)
            if op == 2:
                return ("MGET", k, rng.choice(rkeys), rng.choice(rkeys))
            if op == 3:
                return ("INCRBY", k, rng.choice(["-5", "0", "1", "9223372036854775807"]))
            if op == 4:
                return ("DEL", k, rng.choice(rkeys))
            if op == 5:
                return ("EXISTS", k, rng.choice(rkeys))
            if op == 6:
                return ("TYPE", k)
            if op == 7:
                return ("HSET", k, f, v, rng.choice(fields), rng.choice(vals))
            if op == 8:
                return ("HGET", k, f)
            if op == 9:
                return ("HDEL", k, f, rng.choice(fields))
            if op == 10:
                return ("HGETALL", k)
            if op == 11:
                return ("LPUSH", k, v, rng.choice(vals))
            if op == 12:
                return ("RPUSH", k, v, rng.choice(vals))
            if op == 13:
                return ("LPOP", k)
            if op == 14:
                return ("LRANGE", k, str(rng.randint(-4, 4)), str(rng.randint(-4, 4)))
            if op == 15:
                return ("SADD", k, f, v)
            if op == 16:
                return ("SREM", k, f)
            if op == 17:
                return ("SISMEMBER", k, f)
            if op == 18:
                return ("SMEMBERS", k)
            if op == 19:
                return ("ZADD", k, sc, f, rng.choice(scores), rng.choice(fields))
            if op == 20:
                return ("ZREM", k, f)
            if op == 21:
                return ("ZSCORE", k, f)
            return (
                "ZRANGE",
                k,
                str(rng.randint(-4, 4)),
                str(rng.randint(-4, 4)),
                "WITHSCORES",
            )

        remaining = steps
        batch_id = 0
        while remaining > 0 and len(diffs) < 20:
            if rng.random() < 0.35 and remaining >= 2:
                bsz = min(remaining, rng.randint(2, 16))
                batch = [gen_random_cmd() for _ in range(bsz)]
                check_pipeline(batch, label=f"rand_pipe#{batch_id}")
                remaining -= bsz
                batch_id += 1
            else:
                args = gen_random_cmd()
                check_one(
                    args,
                    unordered=(args[0] == "SMEMBERS"),
                    pair_unordered=(args[0] == "HGETALL"),
                    label=f"rand#{steps - remaining}",
                )
                remaining -= 1

        c_kv.close()
        c_rd.close()

        if diffs:
            print(
                f"[FAIL] diff_redis: {len(diffs)} divergence(s) out of {checked} commands",
                file=sys.stderr,
            )
            for item in diffs:
                print(f"  DIFF: {item}", file=sys.stderr)
            return 1

        print(
            f"[PASS] diff_redis: {checked} commands matched {oracle_label} identically (seed={seed})"
        )
        return 0
    finally:
        if kv_proc is not None:
            kv_proc.terminate()
            try:
                kv_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                kv_proc.kill()
        if rd_proc is not None:
            rd_proc.terminate()
            try:
                rd_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                rd_proc.kill()
        if container_id is not None:
            subprocess.run(
                ["docker", "stop", container_id],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        if kv_stderr_file is not None:
            kv_stderr_file.close()
        if rd_stderr_file is not None:
            rd_stderr_file.close()
        shutil.rmtree(tmp_dir, ignore_errors=True)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Black-box RESP2 differential check: kvstore_server vs real Redis"
    )
    parser.add_argument(
        "--server", default="./build/kvstore_server", help="Path to kvstore_server binary"
    )
    parser.add_argument("--redis-image", default="redis:7.0-alpine", help="Docker Redis image")
    parser.add_argument(
        "--redis-bin", default=None, help="Optional local redis-server binary instead of Docker"
    )
    parser.add_argument("--steps", type=int, default=3000, help="Number of random stateful commands")
    parser.add_argument("--seed", type=int, default=2026, help="PRNG seed")
    args = parser.parse_args()
    return run_diff(args.server, args.redis_image, args.redis_bin, args.steps, args.seed)


if __name__ == "__main__":
    raise SystemExit(main())
