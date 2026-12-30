#!/usr/bin/env python3
"""Independent black-box differential & chaos consistency verifier for kvstore_server.

Launches real kvstore_server master/replica processes, drives concurrent randomized
RESP2 workloads (all 5 data structures + TTL + cross-type DEL/recreate + non-idempotent
INCRBY/LPUSH/RPUSH/LPOP), injects real chaos faults (mid-load full sync join, SIGKILL
crash & restart of a replica, concurrent replica reads and read-only write probes,
and dynamic REPLICAOF NO ONE promotion + re-attach), and performs exhaustive key-by-key
logical state comparison across all nodes after convergence.
"""

from __future__ import annotations

import argparse
import os
import random
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple


# ---------------------------------------------------------------------------
# Minimal binary-safe RESP2 TCP client (stdlib only, no external deps)
# ---------------------------------------------------------------------------


class RespError(Exception):
    """Represents a Redis `-ERR ...` / `-READONLY ...` reply."""


class RespClient:
    def __init__(self, host: str, port: int, timeout: float = 5.0) -> None:
        self.host = host
        self.port = port
        self.timeout = timeout
        self.sock: Optional[socket.socket] = None
        self.buf = bytearray()

    def connect(self) -> None:
        self.close()
        s = socket.create_connection((self.host, self.port), timeout=self.timeout)
        s.settimeout(self.timeout)
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.sock = s
        self.buf.clear()

    def close(self) -> None:
        if self.sock is not None:
            try:
                self.sock.close()
            except OSError:
                pass
            self.sock = None
        self.buf.clear()

    def __enter__(self) -> "RespClient":
        self.connect()
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    @staticmethod
    def encode_command(*args: Any) -> bytes:
        parts: List[bytes] = [f"*{len(args)}\r\n".encode("ascii")]
        for a in args:
            b = a if isinstance(a, bytes) else str(a).encode("utf-8")
            parts.append(f"${len(b)}\r\n".encode("ascii"))
            parts.append(b)
            parts.append(b"\r\n")
        return b"".join(parts)

    def _read_more(self) -> None:
        assert self.sock is not None
        chunk = self.sock.recv(16384)
        if not chunk:
            raise ConnectionError("peer closed connection")
        self.buf.extend(chunk)

    def _read_line(self) -> bytes:
        while True:
            idx = self.buf.find(b"\r\n")
            if idx != -1:
                line = bytes(self.buf[:idx])
                del self.buf[: idx + 2]
                return line
            self._read_more()

    def _read_exact(self, n: int) -> bytes:
        while len(self.buf) < n:
            self._read_more()
        data = bytes(self.buf[:n])
        del self.buf[:n]
        return data

    def _read_reply(self) -> Any:
        line = self._read_line()
        if not line:
            raise ConnectionError("empty RESP line")
        prefix = line[:1]
        body = line[1:]
        if prefix == b"+":
            return body.decode("utf-8", errors="replace")
        if prefix == b"-":
            raise RespError(body.decode("utf-8", errors="replace"))
        if prefix == b":":
            return int(body)
        if prefix == b"$":
            length = int(body)
            if length < 0:
                return None
            raw = self._read_exact(length + 2)
            return raw[:-2]
        if prefix == b"*":
            count = int(body)
            if count < 0:
                return None
            return [self._read_reply() for _ in range(count)]
        raise ValueError(f"unexpected RESP prefix: {prefix!r}")

    def cmd(self, *args: Any) -> Any:
        assert self.sock is not None
        self.sock.sendall(self.encode_command(*args))
        return self._read_reply()


# ---------------------------------------------------------------------------
# Process lifecycle management
# ---------------------------------------------------------------------------


def pick_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@dataclass
class ServerProcess:
    name: str
    binary: str
    port: int
    db_path: str
    log_path: str
    replicaof: Optional[Tuple[str, int]] = None
    wal_ttl_seconds: int = 3600
    wal_size_limit_mb: int = 512
    io_threads: int = 2
    rocksdb_threads: int = 4
    proc: Optional[subprocess.Popen] = None
    _log_fh: Any = None

    def start(self) -> None:
        args = [
            self.binary,
            "--host",
            "127.0.0.1",
            "--port",
            str(self.port),
            "--db-path",
            self.db_path,
            "--io-threads",
            str(self.io_threads),
            "--rocksdb-threads",
            str(self.rocksdb_threads),
            "--wal-ttl-seconds",
            str(self.wal_ttl_seconds),
            "--wal-size-limit-mb",
            str(self.wal_size_limit_mb),
        ]
        if self.replicaof is not None:
            args.extend(["--replicaof", self.replicaof[0], str(self.replicaof[1])])

        self._log_fh = open(self.log_path, "ab")
        self.proc = subprocess.Popen(
            args,
            stdout=self._log_fh,
            stderr=subprocess.STDOUT,
        )
        self._wait_ready()

    def _wait_ready(self, timeout: float = 10.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.proc is not None and self.proc.poll() is not None:
                raise RuntimeError(
                    f"{self.name} exited prematurely with code {self.proc.returncode}; "
                    f"see {self.log_path}"
                )
            try:
                with RespClient("127.0.0.1", self.port, timeout=1.0) as c:
                    if c.cmd("PING") == "PONG":
                        return
            except Exception:
                time.sleep(0.05)
        raise TimeoutError(f"{self.name} did not become ready on port {self.port}")

    def kill_sigkill(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGKILL)
            self.proc.wait(timeout=5.0)
        self.proc = None
        if self._log_fh is not None:
            self._log_fh.close()
            self._log_fh = None

    def stop_graceful(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                self.proc.send_signal(signal.SIGKILL)
                self.proc.wait(timeout=5.0)
        self.proc = None
        if self._log_fh is not None:
            self._log_fh.close()
            self._log_fh = None


# ---------------------------------------------------------------------------
# Observability & convergence helpers
# ---------------------------------------------------------------------------


def parse_info(raw: bytes) -> Dict[str, str]:
    info: Dict[str, str] = {}
    for line in raw.decode("utf-8", errors="replace").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or ":" not in line:
            continue
        k, v = line.split(":", 1)
        info[k] = v
    return info


def get_info_replication(port: int) -> Dict[str, str]:
    with RespClient("127.0.0.1", port, timeout=5.0) as c:
        raw = c.cmd("INFO", "replication")
    assert isinstance(raw, bytes)
    return parse_info(raw)


def wait_replica_caught_up(
    master_port: int, slave_port: int, timeout: float = 20.0
) -> Tuple[Dict[str, str], Dict[str, str]]:
    deadline = time.monotonic() + timeout
    last_m: Dict[str, str] = {}
    last_s: Dict[str, str] = {}
    last_log = 0.0
    while time.monotonic() < deadline:
        try:
            last_m = get_info_replication(master_port)
            last_s = get_info_replication(slave_port)
            if (
                last_s.get("role") == "slave"
                and last_s.get("master_link_status") == "up"
                and last_s.get("master_sync_in_progress") == "0"
                and int(last_s.get("slave_repl_offset", "0"))
                >= int(last_m.get("master_repl_offset", "0"))
            ):
                return last_m, last_s
            now = time.monotonic()
            if now - last_log >= 2.0:
                print(
                    f"  [WAIT :{slave_port}] m_off={last_m.get('master_repl_offset')} "
                    f"m_slaves={last_m.get('connected_slaves')} "
                    f"sync_full={last_m.get('sync_full')} partial={last_m.get('sync_partial_ok')} | "
                    f"s_off={last_s.get('slave_repl_offset')} link={last_s.get('master_link_status')} "
                    f"syncing={last_s.get('master_sync_in_progress')}",
                    flush=True,
                )
                last_log = now
        except Exception:
            pass
        time.sleep(0.05)
    raise TimeoutError(
        f"Replica on :{slave_port} failed to catch up to master :{master_port} within {timeout}s.\n"
        f"  master info: {last_m}\n"
        f"  slave info:  {last_s}"
    )


# ---------------------------------------------------------------------------
# Randomized workload & chaos drivers
# ---------------------------------------------------------------------------


@dataclass
class WorkloadStats:
    write_ops: int = 0
    read_ops: int = 0
    readonly_checks: int = 0
    unexpected_errors: List[str] = field(default_factory=list)
    lock: threading.Lock = field(default_factory=threading.Lock)

    def add_error(self, msg: str) -> None:
        with self.lock:
            if len(self.unexpected_errors) < 20:
                self.unexpected_errors.append(msg)


def build_keyspace(num_keys: int) -> Dict[str, List[str]]:
    per = max(10, num_keys // 6)
    return {
        "string": [f"str:{i}" for i in range(per)],
        "counter": [f"cnt:{i}" for i in range(per)],
        "hash": [f"hash:{i}" for i in range(per)],
        "list": [f"list:{i}" for i in range(per)],
        "set": [f"set:{i}" for i in range(per)],
        "zset": [f"zset:{i}" for i in range(per)],
        # Keys deliberately rotated across types via DEL / SET / compound ops
        "morph": [f"morph:{i}" for i in range(max(10, per // 2))],
        # Short-TTL keys verified expired on all nodes after cooldown
        "short_ttl": [f"sttl:{i}" for i in range(max(10, per // 2))],
    }


def all_keys_flat(ks: Dict[str, List[str]]) -> List[str]:
    out: List[str] = []
    for bucket in ks.values():
        out.extend(bucket)
    return out


def random_bytes(rng: random.Random) -> bytes:
    choice = rng.randrange(5)
    if choice == 0:
        return b""
    if choice == 1:
        return f"v_{rng.randrange(10000)}".encode("ascii")
    if choice == 2:
        # Binary-safe payload with NUL and CRLF
        return b"bin\x00\r\n" + bytes(rng.randrange(256) for _ in range(rng.randint(4, 24)))
    if choice == 3:
        return str(rng.randint(-5000, 5000)).encode("ascii")
    return ("payload_" + ("x" * rng.randint(1, 128))).encode("ascii")


def run_writer_worker(
    worker_id: int,
    port: int,
    ks: Dict[str, List[str]],
    seed: int,
    stop_event: threading.Event,
    stats: WorkloadStats,
) -> None:
    rng = random.Random(seed + worker_id * 10007)
    client = RespClient("127.0.0.1", port, timeout=5.0)
    local_ops = 0
    try:
        client.connect()
        while not stop_event.is_set():
            op_pick = rng.randrange(100)
            try:
                if op_pick < 14:
                    k = rng.choice(ks["string"])
                    if rng.random() < 0.25:
                        client.cmd("SET", k, random_bytes(rng), "EX", str(rng.randint(180, 600)))
                    elif rng.random() < 0.15:
                        client.cmd("DEL", k)
                    else:
                        client.cmd("SET", k, random_bytes(rng))
                elif op_pick < 30:
                    # Non-idempotent counter hotspot
                    k = rng.choice(ks["counter"])
                    delta = rng.choice([-3, -1, 1, 2, 5, 7])
                    client.cmd("INCRBY", k, str(delta))
                    if rng.random() < 0.08:
                        client.cmd("EXPIRE", k, str(rng.randint(180, 600)))
                elif op_pick < 44:
                    k = rng.choice(ks["hash"])
                    if rng.random() < 0.72:
                        n = rng.randint(1, 3)
                        args: List[Any] = ["HSET", k]
                        for _ in range(n):
                            args.extend([f"f{rng.randrange(12)}", random_bytes(rng)])
                        client.cmd(*args)
                    elif rng.random() < 0.85:
                        client.cmd("HDEL", k, f"f{rng.randrange(12)}", f"f{rng.randrange(12)}")
                    else:
                        client.cmd("EXPIRE", k, str(rng.randint(180, 600)))
                elif op_pick < 60:
                    # Non-idempotent list operations
                    k = rng.choice(ks["list"])
                    r = rng.random()
                    if r < 0.40:
                        client.cmd("LPUSH", k, *[random_bytes(rng) for _ in range(rng.randint(1, 2))])
                    elif r < 0.80:
                        client.cmd("RPUSH", k, *[random_bytes(rng) for _ in range(rng.randint(1, 2))])
                    else:
                        client.cmd("LPOP", k)
                elif op_pick < 72:
                    k = rng.choice(ks["set"])
                    if rng.random() < 0.72:
                        client.cmd("SADD", k, *[f"m{rng.randrange(20)}" for _ in range(rng.randint(1, 3))])
                    else:
                        client.cmd("SREM", k, f"m{rng.randrange(20)}", f"m{rng.randrange(20)}")
                elif op_pick < 86:
                    k = rng.choice(ks["zset"])
                    if rng.random() < 0.75:
                        args = ["ZADD", k]
                        for _ in range(rng.randint(1, 3)):
                            score = rng.choice(["-0.0", "0", "1.5", "-3.25", "42.125", "1000.5"])
                            args.extend([score, f"zm{rng.randrange(20)}"])
                        client.cmd(*args)
                    else:
                        client.cmd("ZREM", k, f"zm{rng.randrange(20)}")
                elif op_pick < 94:
                    # Cross-type DEL + recreate to exercise version isolation
                    k = rng.choice(ks["morph"])
                    client.cmd("DEL", k)
                    new_type = rng.randrange(5)
                    if new_type == 0:
                        client.cmd("SET", k, random_bytes(rng))
                    elif new_type == 1:
                        client.cmd("HSET", k, f"mf{rng.randrange(5)}", random_bytes(rng))
                    elif new_type == 2:
                        client.cmd("RPUSH", k, random_bytes(rng), random_bytes(rng))
                    elif new_type == 3:
                        client.cmd("SADD", k, f"ms{rng.randrange(8)}")
                    else:
                        client.cmd("ZADD", k, str(rng.randint(-10, 10)), f"mz{rng.randrange(8)}")
                else:
                    # Short TTL key (1s) to test passive expiry consistency
                    k = rng.choice(ks["short_ttl"])
                    client.cmd("SET", k, random_bytes(rng), "EX", "1")

                local_ops += 1
            except RespError as e:
                # WRONGTYPE can legitimately occur on morph keys under concurrent writers
                if "WRONGTYPE" not in str(e):
                    stats.add_error(f"writer-{worker_id} unexpected RespError: {e}")
            except Exception as e:
                stats.add_error(f"writer-{worker_id} transport error: {e}")
                time.sleep(0.05)
                try:
                    client.connect()
                except Exception:
                    pass
    finally:
        client.close()
        with stats.lock:
            stats.write_ops += local_ops


def run_replica_reader_and_ro_probe(
    port: int,
    ks: Dict[str, List[str]],
    seed: int,
    stop_event: threading.Event,
    stats: WorkloadStats,
) -> None:
    rng = random.Random(seed + 99991)
    client = RespClient("127.0.0.1", port, timeout=3.0)
    local_reads = 0
    local_ro = 0
    try:
        while not stop_event.is_set():
            try:
                if client.sock is None:
                    client.connect()
                # Exercise read commands across all types while replica is syncing/replaying.
                pick = rng.randrange(7)
                if pick == 0:
                    client.cmd("GET", rng.choice(ks["string"]))
                elif pick == 1:
                    client.cmd("MGET", rng.choice(ks["string"]), rng.choice(ks["counter"]))
                elif pick == 2:
                    client.cmd("HGETALL", rng.choice(ks["hash"]))
                elif pick == 3:
                    client.cmd("LRANGE", rng.choice(ks["list"]), "0", "-1")
                elif pick == 4:
                    client.cmd("SMEMBERS", rng.choice(ks["set"]))
                elif pick == 5:
                    client.cmd("ZRANGE", rng.choice(ks["zset"]), "0", "-1", "WITHSCORES")
                else:
                    # Probe that replica strictly rejects writes with -READONLY.
                    try:
                        client.cmd("SET", "ro_probe_forbidden", "1")
                        stats.add_error(
                            f"replica :{port} ACCEPTED write SET while expected read-only!"
                        )
                    except RespError as e:
                        if not str(e).startswith("READONLY"):
                            stats.add_error(f"replica :{port} non-READONLY write error: {e}")
                        else:
                            local_ro += 1
                    continue
                local_reads += 1
            except RespError as e:
                if "WRONGTYPE" not in str(e):
                    stats.add_error(f"replica :{port} read RespError: {e}")
            except (OSError, ConnectionError, TimeoutError):
                # Replica may be killed during SIGKILL chaos phase; reconnect cleanly.
                client.close()
                time.sleep(0.05)
    finally:
        client.close()
        with stats.lock:
            stats.read_ops += local_reads
            stats.readonly_checks += local_ro


# ---------------------------------------------------------------------------
# Exhaustive black-box logical state diff
# ---------------------------------------------------------------------------


def fetch_key_snapshot(client: RespClient, key: str) -> Tuple[str, Any, int]:
    ktype = client.cmd("TYPE", key)
    ttl = client.cmd("TTL", key)
    if ktype == "none":
        return ("none", None, ttl)
    if ktype == "string":
        return ("string", client.cmd("GET", key), ttl)
    if ktype == "hash":
        raw = client.cmd("HGETALL", key)
        pairs = {raw[i]: raw[i + 1] for i in range(0, len(raw), 2)}
        return ("hash", pairs, ttl)
    if ktype == "list":
        return ("list", client.cmd("LRANGE", key, "0", "-1"), ttl)
    if ktype == "set":
        return ("set", sorted(client.cmd("SMEMBERS", key)), ttl)
    if ktype == "zset":
        raw = client.cmd("ZRANGE", key, "0", "-1", "WITHSCORES")
        items = [(raw[i], raw[i + 1]) for i in range(0, len(raw), 2)]
        return ("zset", items, ttl)
    raise AssertionError(f"unknown TYPE {ktype!r} for key {key}")


def verify_full_consistency(
    primary_label: str,
    primary_port: int,
    replica_label: str,
    replica_port: int,
    keys: List[str],
    short_ttl_keys: List[str],
    ttl_tolerance_sec: int = 2,
) -> int:
    mismatches: List[str] = []
    live_keys = 0
    short_ttl_set = set(short_ttl_keys)
    checked_keys = set()

    with RespClient("127.0.0.1", primary_port, timeout=5.0) as pc, RespClient(
        "127.0.0.1", replica_port, timeout=5.0
    ) as rc:
        for k in keys:
            checked_keys.add(k)
            p_type, p_val, p_ttl = fetch_key_snapshot(pc, k)
            r_type, r_val, r_ttl = fetch_key_snapshot(rc, k)

            if p_type != "none":
                live_keys += 1

            if k in short_ttl_set and (p_type != "none" or r_type != "none"):
                mismatches.append(f"short_ttl key={k} did not expire cleanly on both nodes")
                continue

            if p_type != r_type:
                mismatches.append(f"key={k}: TYPE {primary_label}={p_type} vs {replica_label}={r_type}")
                continue
            if p_val != r_val:
                mismatches.append(
                    f"key={k} ({p_type}): VALUE mismatch\n"
                    f"  {primary_label}: {p_val!r}\n"
                    f"  {replica_label}: {r_val!r}"
                )
                continue
            if (p_ttl < 0 or r_ttl < 0) and p_ttl != r_ttl:
                mismatches.append(
                    f"key={k}: TTL sign mismatch {primary_label}={p_ttl} vs {replica_label}={r_ttl}"
                )
            elif p_ttl >= 0 and abs(p_ttl - r_ttl) > ttl_tolerance_sec:
                mismatches.append(
                    f"key={k}: TTL drift > {ttl_tolerance_sec}s: "
                    f"{primary_label}={p_ttl} vs {replica_label}={r_ttl}"
                )

        # Ensure any short-TTL key not listed in `keys` also expired on both nodes.
        for k in short_ttl_keys:
            if k not in checked_keys and (pc.cmd("TYPE", k) != "none" or rc.cmd("TYPE", k) != "none"):
                mismatches.append(f"short_ttl key={k} did not expire cleanly on both nodes")

    if mismatches:
        sample = "\n".join(mismatches[:10])
        raise AssertionError(
            f"Consistency mismatch between {primary_label} and {replica_label} "
            f"({len(mismatches)} keys diverged):\n{sample}"
        )
    return live_keys


# ---------------------------------------------------------------------------
# Main scenario runner
# ---------------------------------------------------------------------------


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Black-box differential & SIGKILL chaos replication verifier for kvstore_server."
    )
    parser.add_argument(
        "--server",
        default="./build/kvstore_server",
        help="Path to kvstore_server executable (default: ./build/kvstore_server)",
    )
    parser.add_argument("--seed", type=int, default=42, help="Random seed (default: 42)")
    parser.add_argument("--keys", type=int, default=360, help="Total keyspace size (default: 360)")
    parser.add_argument(
        "--duration",
        type=float,
        default=3.0,
        help="Active concurrent write duration in seconds (default: 3.0)",
    )
    parser.add_argument(
        "--writers", type=int, default=4, help="Concurrent master writer threads (default: 4)"
    )
    parser.add_argument(
        "--keep-tmp", action="store_true", help="Keep temporary DB/log directories after run"
    )
    args = parser.parse_args()

    if not os.path.isfile(args.server) or not os.access(args.server, os.X_OK):
        print(f"ERROR: server binary not executable: {args.server}", file=sys.stderr)
        return 2

    tmp_root = tempfile.mkdtemp(prefix="kvstore_repl_verify_")
    procs: List[ServerProcess] = []
    ks = build_keyspace(args.keys)
    all_keys = all_keys_flat(ks)
    stats = WorkloadStats()

    stop_events: List[threading.Event] = []
    bg_threads: List[threading.Thread] = []

    print(
        f"[START] seed={args.seed}, keys={len(all_keys)}, writers={args.writers}, "
        f"duration={args.duration}s, binary={args.server}",
        flush=True,
    )

    try:
        m_port = pick_free_port()
        r1_port = pick_free_port()
        r2_port = pick_free_port()

        master = ServerProcess(
            name="master",
            binary=args.server,
            port=m_port,
            db_path=os.path.join(tmp_root, "master_db"),
            log_path=os.path.join(tmp_root, "master.log"),
        )
        r1 = ServerProcess(
            name="replica1",
            binary=args.server,
            port=r1_port,
            db_path=os.path.join(tmp_root, "replica1_db"),
            log_path=os.path.join(tmp_root, "replica1.log"),
            replicaof=("127.0.0.1", m_port),
        )
        r2 = ServerProcess(
            name="replica2",
            binary=args.server,
            port=r2_port,
            db_path=os.path.join(tmp_root, "replica2_db"),
            log_path=os.path.join(tmp_root, "replica2.log"),
            replicaof=("127.0.0.1", m_port),
        )
        procs.extend([master, r1, r2])

        # Phase 1: Start master + replica1, seed baseline, start concurrent writers + reader/RO probe.
        master.start()
        r1.start()
        wait_replica_caught_up(m_port, r1_port)
        print(f"[PHASE 1] master(:{m_port}) and replica1(:{r1_port}) synced; launching workload...")

        stop_writers = threading.Event()
        stop_readers = threading.Event()
        stop_events.extend([stop_writers, stop_readers])
        writer_threads = [
            threading.Thread(
                target=run_writer_worker,
                args=(i, m_port, ks, args.seed, stop_writers, stats),
                daemon=True,
            )
            for i in range(args.writers)
        ]
        reader_thread = threading.Thread(
            target=run_replica_reader_and_ro_probe,
            args=(r1_port, ks, args.seed, stop_readers, stats),
            daemon=True,
        )
        bg_threads.extend(writer_threads)
        bg_threads.append(reader_thread)
        for t in writer_threads:
            t.start()
        reader_thread.start()

        # Mid-load: launch replica2 to stress concurrent non-idempotent writes across full sync seam.
        time.sleep(args.duration * 0.30)
        r2.start()
        print(f"[PHASE 2] replica2(:{r2_port}) joined mid-load (testing fullsync+WAL handoff)...")

        # Chaos fault: SIGKILL replica1 while writes are actively hitting master, then restart on same DB.
        time.sleep(args.duration * 0.35)
        r1.kill_sigkill()
        print("[PHASE 3] SIGKILL injected on replica1; master keeps writing...")
        time.sleep(max(0.4, args.duration * 0.25))
        r1.start()
        print("[PHASE 3] replica1 restarted on same db_path (testing crash-safe incremental resume)...")

        time.sleep(max(0.3, args.duration * 0.20))
        stop_writers.set()
        for t in writer_threads:
            t.join()

        # Wait for convergence on both replicas & cooldown for 1s short-TTL keys.
        _, r1_info = wait_replica_caught_up(m_port, r1_port)
        m_info2, r2_info = wait_replica_caught_up(m_port, r2_port)
        stop_readers.set()
        reader_thread.join()

        time.sleep(1.3)  # Allow all 1s short_ttl keys to expire deterministically.

        if stats.unexpected_errors:
            raise AssertionError(
                "Unexpected runtime errors during workload:\n  "
                + "\n  ".join(stats.unexpected_errors)
            )

        # Verify replica1 resumed incrementally (sync_partial_ok >= 1) after SIGKILL restart.
        partial_ok = int(m_info2.get("sync_partial_ok", "0"))
        if partial_ok < 1:
            raise AssertionError(
                f"Expected sync_partial_ok >= 1 after replica1 restart, got master info: {m_info2}"
            )

        # Exhaustive key-by-key diff: master vs replica1 and master vs replica2.
        live1 = verify_full_consistency("master", m_port, "replica1", r1_port, all_keys, ks["short_ttl"])
        live2 = verify_full_consistency("master", m_port, "replica2", r2_port, all_keys, ks["short_ttl"])
        print(
            f"[PASS PHASE 1-3] master(off={m_info2['master_repl_offset']}) == "
            f"replica1(off={r1_info['slave_repl_offset']}, live={live1}) == "
            f"replica2(off={r2_info['slave_repl_offset']}, live={live2}) | "
            f"writes={stats.write_ops}, reads={stats.read_ops}, ro_blocks={stats.readonly_checks}, "
            f"sync_full={m_info2.get('sync_full')}, sync_partial_ok={partial_ok}"
        )

        # Phase 4: Dynamic promotion (replica1 -> new master, replica2 -> replica of replica1).
        with RespClient("127.0.0.1", r1_port) as c1, RespClient("127.0.0.1", r2_port) as c2:
            assert c1.cmd("REPLICAOF", "NO", "ONE") == "OK"
            assert c2.cmd("REPLICAOF", "127.0.0.1", str(r1_port)) == "OK"

        wait_replica_caught_up(r1_port, r2_port)

        stop_p4 = threading.Event()
        stop_events.append(stop_p4)
        p4_stats = WorkloadStats()
        p4_writers = [
            threading.Thread(
                target=run_writer_worker,
                args=(100 + i, r1_port, ks, args.seed + 555, stop_p4, p4_stats),
                daemon=True,
            )
            for i in range(max(2, args.writers // 2))
        ]
        bg_threads.extend(p4_writers)
        for t in p4_writers:
            t.start()
        time.sleep(max(0.8, args.duration * 0.35))
        stop_p4.set()
        for t in p4_writers:
            t.join()

        if p4_stats.unexpected_errors:
            raise AssertionError(
                "Unexpected runtime errors in Phase 4:\n  "
                + "\n  ".join(p4_stats.unexpected_errors)
            )

        p4_m, p4_s = wait_replica_caught_up(r1_port, r2_port)
        time.sleep(1.3)
        live_p4 = verify_full_consistency(
            "promoted_r1", r1_port, "replica2", r2_port, all_keys, ks["short_ttl"]
        )
        print(
            f"[PASS PHASE 4] promoted_r1(off={p4_m['master_repl_offset']}) == "
            f"replica2(off={p4_s['slave_repl_offset']}, live={live_p4}) | "
            f"post_promote_writes={p4_stats.write_ops}"
        )
        print("[SUCCESS] All differential & chaos replication consistency checks passed!")
        return 0
    finally:
        for ev in stop_events:
            ev.set()
        for p in procs:
            p.stop_graceful()
        for t in bg_threads:
            t.join(timeout=2.0)
        if args.keep_tmp:
            print(f"[INFO] Kept temporary directory: {tmp_root}")
        else:
            shutil.rmtree(tmp_root, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
