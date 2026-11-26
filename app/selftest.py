"""Server-side end-to-end check for the EMFILE drill."""

from __future__ import annotations

import socket
import time
from typing import Any

from .controller import EchoController
from .probes import run_tcp_probe


def _assert_echo(sock: socket.socket, payload: bytes) -> None:
    sock.settimeout(2.0)
    sock.sendall(payload)
    received = bytearray()
    while len(received) < len(payload):
        chunk = sock.recv(4096)
        if not chunk:
            raise ConnectionError("unexpected EOF while waiting for echo")
        received.extend(chunk)
    if bytes(received) != payload:
        raise AssertionError("old connection echo mismatch")


def _snapshot_brief(snapshot_response: dict) -> dict:
    snap = snapshot_response.get("snapshot") or {}
    details = snap.get("details") or []
    sample_paths = [
        e.get("path") for e in details if e.get("category") == "sample_log"
    ]
    peers = [
        e.get("peer") for e in details if e.get("category") == "echo_connection"
    ]
    return {
        "available": snapshot_response.get("available"),
        "captured_at_unix": snap.get("captured_at_unix"),
        "sequence": snap.get("sequence"),
        "occupied_total": snap.get("occupied_total"),
        "rlimit_nofile_soft": snap.get("rlimit_nofile_soft"),
        "category_counts": snap.get("category_counts"),
        "sample_log_entries": len(sample_paths),
        "sample_path_example": sample_paths[0] if sample_paths else None,
        "echo_peers": peers,
        "rescue_fd_at_capture": snap.get("rescue_fd_at_capture"),
    }


def _validate_snapshot(snapshot_response: dict, *, expected_peer_port: int) -> dict:
    if not snapshot_response.get("available"):
        raise AssertionError(f"EMFILE snapshot not available: {snapshot_response}")
    snap = snapshot_response["snapshot"]
    details = snap.get("details")
    if not isinstance(details, list) or not details:
        raise AssertionError("snapshot has no FD details")
    if snap.get("occupied_total") != len(details):
        raise AssertionError("occupied_total must equal the number of FD details")
    if snap.get("occupied_total") != snap.get("rlimit_nofile_soft"):
        raise AssertionError(
            "at real accept EMFILE the table should be full: "
            f"total={snap.get('occupied_total')} "
            f"soft={snap.get('rlimit_nofile_soft')}"
        )
    counts = {"sample_log": 0, "echo_connection": 0, "other": 0}
    for entry in details:
        category = entry.get("category")
        if category not in counts:
            raise AssertionError(f"unexpected FD category: {entry}")
        counts[category] += 1
        if category == "sample_log" and not entry.get("path"):
            raise AssertionError(f"sample_log entry without path: {entry}")
        if category == "echo_connection" and not entry.get("peer"):
            raise AssertionError(f"echo_connection entry without peer: {entry}")
    if snap.get("category_counts") != counts:
        raise AssertionError("category_counts does not match details")
    if counts["sample_log"] < 1:
        raise AssertionError("snapshot should contain sample log descriptors")
    peer_ports = [
        e.get("peer_port")
        for e in details
        if e.get("category") == "echo_connection"
    ]
    if expected_peer_port not in peer_ports:
        raise AssertionError(
            f"old peer port {expected_peer_port} not labeled in snapshot: {peer_ports}"
        )
    rescue_fd = snap.get("rescue_fd_at_capture")
    if not any(
        e.get("fd") == rescue_fd and e.get("category") == "other" for e in details
    ):
        raise AssertionError("reserved FD should still be present in the snapshot")
    return snap


def run_self_test(
    controller: EchoController,
    *,
    host: str,
    port: int,
    cpu_sample_seconds: float = 0.5,
) -> dict[str, Any]:
    """Exercise old-conn echo, EMFILE probe, counter, CPU, and recovery."""
    report: dict[str, Any] = {
        "ok": False,
        "host": host,
        "port": port,
        "started_unix": time.time(),
        "steps": {},
        "checks": {},
    }
    old: socket.socket | None = None
    released = False

    try:
        initial = controller.request("status")
        before_emfile = int(initial["metrics"]["emfile_total"])
        report["steps"]["initial_emfile_total"] = before_emfile

        old = socket.create_connection((host, port), timeout=2.0)
        _assert_echo(old, b"selftest-old-before-fault\n")
        report["checks"]["old_echo_before_exhaust"] = True

        exhaust = controller.request("exhaust", timeout=15.0)
        report["steps"]["exhaust"] = {
            key: exhaust.get(key)
            for key in (
                "open_sample_files",
                "open_fd_count",
                "fd_table_full",
                "fill_error",
            )
        }
        if not exhaust.get("fd_table_full"):
            raise AssertionError("descriptor table was not reported full")

        _assert_echo(old, b"selftest-old-during-emfile\n")
        report["checks"]["old_echo_during_fault"] = True

        probe = run_tcp_probe(
            host,
            port,
            send_payload=False,
            timeout_seconds=1.0,
        )
        report["steps"]["new_probe_during_fault"] = probe
        report["checks"]["probe_eof_or_reset_within_one_second"] = (
            probe.get("outcome") in ("eof", "reset")
            and bool(probe.get("within_one_second"))
        )
        if not report["checks"]["probe_eof_or_reset_within_one_second"]:
            raise AssertionError(f"bad EMFILE probe result: {probe}")

        status = controller.request("status")
        emfile_total = int(status["metrics"]["emfile_total"])
        report["steps"]["emfile_total"] = emfile_total
        report["checks"]["real_emfile_count_increased"] = emfile_total > before_emfile
        if not report["checks"]["real_emfile_count_increased"]:
            raise AssertionError("EMFILE counter did not increase")

        # Snapshot must exist now and label logs + the old echo peer.
        expected_peer_port = int(old.getsockname()[1])
        snapshot_resp = controller.request("emfile_snapshot")
        snapshot_before = _validate_snapshot(
            snapshot_resp, expected_peer_port=expected_peer_port
        )
        report["steps"]["emfile_snapshot_during_fault"] = _snapshot_brief(
            snapshot_resp
        )
        report["checks"]["emfile_snapshot_captured_with_details"] = True

        # Disconnect the old peer before release to prove the frozen snapshot
        # keeps the peer label after the real descriptor/registry entry is gone.
        try:
            old.close()
        except OSError:
            pass
        old = None

        cpu = controller.accept_loop_sample(cpu_sample_seconds)
        report["steps"]["accept_loop_cpu"] = cpu
        report["checks"]["accept_loop_not_busy"] = not cpu["busy_spin_suspected"]
        if cpu["busy_spin_suspected"]:
            raise AssertionError("accept loop appears to busy-wait")

        release = controller.request("release_samples")
        released = True
        report["steps"]["release"] = {
            key: release.get(key)
            for key in ("closed_sample_files", "listener_fd", "open_fd_count")
        }

        snapshot_after_resp = controller.request("emfile_snapshot")
        snapshot_after = snapshot_after_resp.get("snapshot") or {}
        report["steps"]["emfile_snapshot_after_release"] = _snapshot_brief(
            snapshot_after_resp
        )
        same_snapshot = snapshot_after == snapshot_before
        report["checks"]["snapshot_frozen_after_release_and_disconnect"] = same_snapshot
        if not same_snapshot:
            raise AssertionError(
                "EMFILE snapshot changed after release/disconnect without a new "
                "normal-accept EMFILE"
            )

        recovery_payload = f"selftest-recovery-{time.time()}".encode()
        recovery = run_tcp_probe(
            host,
            port,
            payload=recovery_payload.decode(),
            send_payload=True,
            expect_echo=True,
            timeout_seconds=2.0,
        )
        report["steps"]["recovery_probe"] = recovery
        report["checks"]["new_connection_echoes_after_release"] = bool(
            recovery.get("echo_matches")
        )
        if not recovery.get("echo_matches"):
            raise AssertionError(f"recovery echo failed: {recovery}")

        report["ok"] = all(report["checks"].values())
        return report

    except Exception as exc:  # noqa: BLE001 - report failure to API caller
        report["error_type"] = type(exc).__name__
        report["error"] = str(exc)
        return report
    finally:
        if old is not None:
            try:
                old.close()
            except OSError:
                pass
        if not released:
            try:
                controller.request("release_samples")
            except Exception as exc:  # noqa: BLE001
                report["cleanup_error"] = repr(exc)
        report["finished_unix"] = time.time()
