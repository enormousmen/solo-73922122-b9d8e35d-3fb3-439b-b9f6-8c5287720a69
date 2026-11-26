#!/usr/bin/env python3
"""Stdlib-only integration check for echo_worker.py.

This does not exercise FastAPI; it validates the Linux FD/EMFILE behavior and is
usable in minimal environments where FastAPI is not installed.
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WORKER = ROOT / "app" / "echo_worker.py"


def send(proc: subprocess.Popen[bytes], payload: dict) -> dict:
    assert proc.stdin is not None and proc.stdout is not None
    proc.stdin.write((json.dumps(payload) + "\n").encode())
    proc.stdin.flush()
    line = proc.stdout.readline()
    if not line:
        raise RuntimeError("worker closed stdout")
    return json.loads(line)


def wait_echo(sock: socket.socket, payload: bytes, timeout: float = 2.0) -> bytes:
    sock.settimeout(timeout)
    sock.sendall(payload)
    chunks = []
    remaining = len(payload)
    while remaining:
        chunk = sock.recv(4096)
        if not chunk:
            raise ConnectionError("unexpected EOF while expecting echo")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def probe_eof(port: int, timeout: float = 1.0) -> tuple[str, float]:
    started = time.perf_counter()
    with socket.create_connection(("127.0.0.1", port), timeout=timeout) as s:
        connected = time.perf_counter()
        s.settimeout(timeout)
        try:
            data = s.recv(1)
            elapsed = time.perf_counter() - connected
            if data == b"":
                return "eof", elapsed
            return f"data:{data!r}", elapsed
        except ConnectionResetError:
            return "reset", time.perf_counter() - connected
        except socket.timeout:
            return "timeout", time.perf_counter() - started


def thread_cpu(pid: int, tid: int) -> float:
    raw = Path(f"/proc/{pid}/task/{tid}/stat").read_text()
    rest = raw[raw.rfind(")") + 2 :].split()
    utime = int(rest[11])
    stime = int(rest[12])
    hz = os.sysconf("SC_CLK_TCK")
    return (utime + stime) / hz


def main() -> int:
    sample_dir = Path("/tmp/fd-emfile-worker-selftest")
    sample_dir.mkdir(parents=True, exist_ok=True)
    proc = subprocess.Popen(
        [
            sys.executable,
            "-I",
            str(WORKER),
            "--host",
            "127.0.0.1",
            "--port",
            "0",
            "--nofile-limit",
            "32",
            "--sample-dir",
            str(sample_dir),
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=None,
    )
    try:
        assert proc.stdout is not None
        ready = json.loads(proc.stdout.readline())
        print("ready:", json.dumps(ready, indent=2))
        port = ready["port"]
        tid = ready["accept_thread_tid"]
        nofile_soft = int(ready["rlimit_nofile"]["soft"])

        # Fresh process: no EMFILE snapshot record yet ("暂无记录").
        empty_snap = send(proc, {"id": "snap-empty", "cmd": "emfile_snapshot"})
        print("snapshot before first EMFILE:", json.dumps(empty_snap, ensure_ascii=False))
        assert empty_snap["ok"]
        assert empty_snap["available"] is False
        assert empty_snap["snapshot"] is None
        assert "暂无" in empty_snap["message"]

        old = socket.create_connection(("127.0.0.1", port), timeout=2)
        old_peer_port = old.getsockname()[1]
        assert wait_echo(old, b"before-exhaust\n") == b"before-exhaust\n"
        print("old connection echo before exhaustion: OK")

        result = send(proc, {"id": "exhaust", "cmd": "exhaust"})
        print("exhaust:", json.dumps({k: result[k] for k in (
            "ok", "opened_this_call", "open_sample_files", "open_fd_count",
            "fd_count_note", "fd_table_full", "fill_error"
        )}, indent=2))
        assert result["ok"], result
        assert result["fd_table_full"], result

        assert wait_echo(old, b"old-conn-still-live\n") == b"old-conn-still-live\n"
        print("old connection echo during exhaustion: OK")

        outcome, elapsed = probe_eof(port, timeout=1.0)
        print(f"new probe: {outcome!r} after {elapsed*1000:.1f} ms")
        assert outcome in ("eof", "reset"), (outcome, elapsed)
        assert elapsed <= 1.0, elapsed

        status = send(proc, {"id": "status", "cmd": "status"})
        print("metrics:", json.dumps(status["metrics"], indent=2))
        print("rescue_fd:", status["rescue_fd"], "fd_count:", status["open_fd_count"])
        emfile = status["metrics"]["emfile_total"]
        print("emfile_total:", emfile)
        assert emfile >= 1, status

        snap_resp = send(proc, {"id": "snap-1", "cmd": "emfile_snapshot"})
        assert snap_resp["ok"], snap_resp
        assert snap_resp["available"] is True, snap_resp
        snap1 = snap_resp["snapshot"]
        details = snap1["details"]
        print(
            "snapshot #%s: total=%s categories=%s enumeration=%s"
            % (
                snap1["sequence"],
                snap1["occupied_total"],
                snap1["category_counts"],
                snap1["enumeration"],
            )
        )
        assert snap1["occupied_total"] == len(details)
        assert snap1["occupied_total"] == nofile_soft == len(details)
        cats = {"sample_log": 0, "echo_connection": 0, "other": 0}
        for entry in details:
            cats[entry["category"]] += 1
            if entry["category"] == "sample_log":
                assert entry["path"], entry
                assert Path(entry["path"]).name.startswith("sample-"), entry
            elif entry["category"] == "echo_connection":
                assert entry["peer"], entry
        assert snap1["category_counts"] == cats
        assert cats["sample_log"] >= 1, cats
        peer_ports = [
            e.get("peer_port")
            for e in details
            if e["category"] == "echo_connection"
        ]
        assert old_peer_port in peer_ports, (old_peer_port, peer_ports)
        rescue_fd = snap1["rescue_fd_at_capture"]
        assert any(
            e["fd"] == rescue_fd and e["category"] == "other" for e in details
        ), "reserved FD must be part of the pre-rescue snapshot"
        sample_paths_at_fault = [
            e["path"] for e in details if e["category"] == "sample_log"
        ]

        cpu0 = thread_cpu(proc.pid, tid)
        time.sleep(1.0)
        cpu1 = thread_cpu(proc.pid, tid)
        burn = cpu1 - cpu0
        print(f"accept thread CPU over idle fault second: {burn*1000:.1f} ms")
        assert burn < 0.05, burn

        # Disconnect the labeled peer, then release every sample descriptor.
        old.close()
        time.sleep(0.15)  # let the echo thread reap the peer FD/registry entry

        released = send(proc, {"id": "release", "cmd": "release_samples"})
        print("release:", released["closed_sample_files"], "files")
        assert released["ok"]

        snap_after = send(proc, {"id": "snap-after", "cmd": "emfile_snapshot"})
        assert snap_after["available"] is True
        snap_frozen = snap_after["snapshot"]
        assert snap_frozen == snap1, "snapshot must stay frozen without a new EMFILE"
        assert [
            e["path"]
            for e in snap_frozen["details"]
            if e["category"] == "sample_log"
        ] == sample_paths_at_fault
        assert any(
            e["category"] == "echo_connection"
            and e.get("peer_port") == old_peer_port
            for e in snap_frozen["details"]
        ), "frozen snapshot must retain the disconnected peer label"
        print("snapshot survived sample release and peer disconnect: OK")

        new = socket.create_connection(("127.0.0.1", port), timeout=2)
        payload = f"after-release-{time.time()}".encode()
        assert wait_echo(new, payload) == payload
        new.close()
        print("new connection echo after release: OK")

        # A second ordinary-accept EMFILE must replace the stored snapshot.
        result2 = send(proc, {"id": "exhaust2", "cmd": "exhaust"})
        assert result2["ok"], result2
        assert result2["fd_table_full"], result2
        outcome2, elapsed2 = probe_eof(port, timeout=1.0)
        assert outcome2 in ("eof", "reset"), (outcome2, elapsed2)
        assert elapsed2 <= 1.0, elapsed2
        snap2_resp = send(proc, {"id": "snap-2", "cmd": "emfile_snapshot"})
        snap2 = snap2_resp["snapshot"]
        assert snap2["sequence"] > snap1["sequence"], (snap1["sequence"], snap2)
        assert snap2["captured_at_unix"] >= snap1["captured_at_unix"]
        assert snap2 != snap1
        print(f"snapshot replaced by next normal accept EMFILE (#{snap2['sequence']}): OK")
        released2 = send(proc, {"id": "release2", "cmd": "release_samples"})
        assert released2["ok"]

        print("WORKER SELFTEST PASSED")
        return 0
    finally:
        try:
            if proc.stdin is not None:
                proc.stdin.close()
            proc.wait(timeout=3)
        except Exception:
            try:
                proc.kill()
                proc.wait(timeout=3)
            except Exception:
                pass


if __name__ == "__main__":
    raise SystemExit(main())
