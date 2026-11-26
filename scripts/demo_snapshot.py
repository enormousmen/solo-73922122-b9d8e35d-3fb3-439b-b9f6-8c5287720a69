#!/usr/bin/env python3
"""Demo/verification for the EMFILE FD occupancy snapshot query API.

Stdlib only.  Run after `docker compose up --build`:

    python3 scripts/demo_snapshot.py

It proves the full lifecycle of
``GET /api/v1/drill/emfile-snapshot``:

1. Restart the echo process so the "no record yet" state is deterministic.
2. Before the first normal-accept EMFILE the API reports available=false with
   a "暂无记录" message.
3. Fill the table with sample logs, keep one old echo connection, and send a
   single new probe that gets EOF/RST within one second.
4. The snapshot then lists error time, occupied total and every FD detail:
   sample logs carry paths, the echo connection carries its peer, everything
   else is category "other".
5. Release the sample logs AND disconnect the old peer, then query the
   snapshot again: the exact pre-release snapshot is still served.
6. Force one more normal-accept EMFILE: only then is the snapshot replaced.
"""

from __future__ import annotations

import argparse
import json
import socket
import sys
import time
import urllib.error
import urllib.request
from typing import Any


def api_call(
    base: str, method: str, path: str, body: dict[str, Any] | None = None,
    *, timeout: float = 15.0,
) -> dict[str, Any]:
    data = None if body is None else json.dumps(body).encode("utf-8")
    req = urllib.request.Request(
        base.rstrip("/") + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            return json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"{method} {path} -> {exc.code}: {detail}") from exc


def wait_health(base: str, deadline_s: float = 10.0) -> dict[str, Any]:
    deadline = time.monotonic() + deadline_s
    last: Exception | None = None
    while time.monotonic() < deadline:
        try:
            health = api_call(base, "GET", "/healthz", timeout=3.0)
            if health.get("ok"):
                return health
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(0.2)
    raise AssertionError(f"API/echo worker did not become healthy: {last!r}")


def assert_echo(sock: socket.socket, payload: bytes) -> None:
    sock.settimeout(2.0)
    sock.sendall(payload)
    received = bytearray()
    while len(received) < len(payload):
        chunk = sock.recv(4096)
        if not chunk:
            raise ConnectionError("unexpected EOF while waiting for echo")
        received.extend(chunk)
    if bytes(received) != payload:
        raise AssertionError(f"echo mismatch: {received!r} != {payload!r}")


def probe_eof(host: str, port: int, timeout: float = 1.0) -> tuple[str, float]:
    with socket.create_connection((host, port), timeout=timeout) as sock:
        connected = time.perf_counter()
        sock.settimeout(timeout)
        try:
            first = sock.recv(1)
        except ConnectionResetError:
            return "RST", time.perf_counter() - connected
        if first == b"":
            return "EOF", time.perf_counter() - connected
        raise AssertionError(f"probe got unexpected byte {first!r}")


def wait_snapshot(base: str, *, available: bool, timeout_s: float = 2.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    last: dict[str, Any] | None = None
    while time.monotonic() < deadline:
        last = api_call(base, "GET", "/api/v1/drill/emfile-snapshot")
        if bool(last.get("available")) == available:
            return last
        time.sleep(0.02)
    raise AssertionError(f"snapshot available={available} not observed: {last}")


def print_snapshot(title: str, response: dict[str, Any]) -> dict[str, Any]:
    snap = response["snapshot"]
    details = snap["details"]
    counts = snap["category_counts"]
    print(f"\n== {title} ==")
    print(
        f"  error_time      : {snap['error_time']} "
        f"(unix {snap['captured_at_unix']:.6f}, sequence #{snap['sequence']})"
    )
    print(
        f"  occupied_total  : {snap['occupied_total']} "
        f"(rlimit soft={snap['rlimit_nofile_soft']}, details={len(details)}, "
        f"table_full={snap['fd_table_full']})"
    )
    print(f"  category_counts : {counts}")
    print(f"  enumeration     : {snap['enumeration']}")
    logs = [e for e in details if e["category"] == "sample_log"]
    conns = [e for e in details if e["category"] == "echo_connection"]
    others = [e for e in details if e["category"] == "other"]
    for entry in logs[:3]:
        print(f"  [sample_log] fd={entry['fd']:>2} path={entry['path']}")
    if len(logs) > 3:
        print(f"  ... {len(logs) - 3} more sample log descriptors")
    for entry in conns:
        print(f"  [echo_conn ] fd={entry['fd']:>2} peer={entry['peer']} local={entry.get('local')}")
    for entry in others:
        extra = f" {entry.get('stream') or entry.get('subkind') or ''}".rstrip()
        print(f"  [other     ] fd={entry['fd']:>2} kind={entry['kind']}{extra} target={entry.get('target')}")
    return snap


def validate_snapshot(snap: dict[str, Any], expected_peer_port: int) -> None:
    assert snap["occupied_total"] == len(snap["details"])
    assert snap["occupied_total"] == snap["rlimit_nofile_soft"]
    counts = {"sample_log": 0, "echo_connection": 0, "other": 0}
    peer_ports: list[int] = []
    for entry in snap["details"]:
        counts[entry["category"]] += 1
        if entry["category"] == "sample_log":
            assert entry["path"], entry
        elif entry["category"] == "echo_connection":
            assert entry["peer"], entry
            peer_ports.append(int(entry["peer_port"]))
    assert snap["category_counts"] == counts
    assert counts["sample_log"] >= 1
    assert expected_peer_port in peer_ports, (expected_peer_port, peer_ports)
    rescue_fd = snap["rescue_fd_at_capture"]
    assert any(
        e["fd"] == rescue_fd and e["category"] == "other" for e in snap["details"]
    )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--api-base", default="http://127.0.0.1:8000")
    parser.add_argument("--echo-host", default="127.0.0.1")
    parser.add_argument("--echo-port", type=int, default=9000)
    parser.add_argument(
        "--no-restart",
        action="store_true",
        help="Do not restart the worker first (empty-state step may then be skipped).",
    )
    args = parser.parse_args()

    old: socket.socket | None = None
    try:
        health = wait_health(args.api_base)
        print(f"[1] API healthy, echo pid={health.get('echo_pid')}")

        if not args.no_restart:
            restarted = api_call(args.api_base, "POST", "/api/v1/drill/restart")
            assert restarted.get("ok"), restarted
            health = wait_health(args.api_base)
            print(f"[2] Restarted echo process, fresh pid={health.get('echo_pid')}")

        empty = api_call(args.api_base, "GET", "/api/v1/drill/emfile-snapshot")
        print("\n[3] Snapshot before first normal-accept EMFILE:")
        print("   ", json.dumps(
            {k: empty.get(k) for k in ("available", "has_snapshot", "message")},
            ensure_ascii=False,
        ))
        if not args.no_restart:
            assert empty["available"] is False
            assert empty["snapshot"] is None
            assert "暂无" in empty["message"]

        old = socket.create_connection((args.echo_host, args.echo_port), timeout=2)
        peer_port = int(old.getsockname()[1])
        assert_echo(old, b"snapshot-demo-before-fault\n")
        print(f"[4] Old echo connection up, client peer port={peer_port}")

        exhaust = api_call(args.api_base, "POST", "/api/v1/drill/exhaust")
        assert exhaust["fd_table_full"], exhaust
        print(
            f"[5] Exhausted table: sample_files={exhaust['open_sample_files']}, "
            f"open_fds={exhaust['open_fd_count']}"
        )

        assert_echo(old, b"snapshot-demo-during-fault\n")
        print("[6] Old connection still echoes during EMFILE fault")

        outcome, elapsed = probe_eof(args.echo_host, args.echo_port)
        print(f"[7] Single new probe: {outcome} {elapsed * 1000:.1f} ms after connect")
        assert outcome in ("EOF", "RST") and elapsed <= 1.0

        response = wait_snapshot(args.api_base, available=True)
        snap1 = print_snapshot("[8] Snapshot at normal accept() EMFILE", response)
        validate_snapshot(snap1, peer_port)
        print("   snapshot structure/categories/peer: OK")

        # ---- Required demo: release logs, disconnect peer, query snapshot ----
        release = api_call(args.api_base, "POST", "/api/v1/drill/release")
        print(f"\n[9] Released {release['closed_sample_files']} sample log FDs via API")
        old.close()
        old = None
        print("    Closed the old echo connection from the client side")
        time.sleep(0.2)

        after = api_call(args.api_base, "GET", "/api/v1/drill/emfile-snapshot")
        snap_after = print_snapshot(
            "[10] Snapshot queried AFTER release + disconnect (must be unchanged)",
            after,
        )
        assert snap_after["captured_at_unix"] == snap1["captured_at_unix"]
        assert snap_after["sequence"] == snap1["sequence"]
        assert snap_after == snap1
        released_paths = {
            e["path"]
            for e in snap_after["details"]
            if e["category"] == "sample_log"
        }
        assert released_paths, "frozen snapshot still lists the sample log paths"
        assert any(
            e["category"] == "echo_connection" and e.get("peer_port") == peer_port
            for e in snap_after["details"]
        ), "frozen snapshot still labels the disconnected peer"
        print("    Frozen snapshot retains released log paths and gone peer: OK")

        recovery_payload = f"snapshot-demo-recovery-{time.time()}".encode()
        with socket.create_connection((args.echo_host, args.echo_port), timeout=2) as recovered:
            assert_echo(recovered, recovery_payload)
        print("[11] New connection echoes after release: OK")

        # ---- Next normal-accept EMFILE replaces the snapshot ----
        api_call(args.api_base, "POST", "/api/v1/drill/exhaust")
        outcome2, elapsed2 = probe_eof(args.echo_host, args.echo_port)
        assert outcome2 in ("EOF", "RST") and elapsed2 <= 1.0
        second = wait_snapshot(args.api_base, available=True)["snapshot"]
        assert second["sequence"] > snap1["sequence"]
        assert second["captured_at_unix"] >= snap1["captured_at_unix"]
        assert second != snap1
        print(
            f"[12] Next normal-accept EMFILE replaced snapshot: "
            f"#{snap1['sequence']} -> #{second['sequence']}"
        )
        api_call(args.api_base, "POST", "/api/v1/drill/release")
        print("\nSNAPSHOT DEMO PASSED")
        return 0

    finally:
        if old is not None:
            try:
                old.close()
            except OSError:
                pass
        try:
            api_call(args.api_base, "POST", "/api/v1/drill/release", timeout=5.0)
        except Exception:  # noqa: BLE001
            pass


if __name__ == "__main__":
    raise SystemExit(main())
