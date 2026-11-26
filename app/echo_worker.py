#!/usr/bin/env python3
"""Linux TCP echo worker used by the FD/EMFILE drill API.

The process intentionally lowers RLIMIT_NOFILE, keeps one reserved descriptor,
and opens sample log files until its descriptor table is full.  A full table
makes a real accept(2) call fail with EMFILE.  The accept thread then uses its
reserved descriptor to accept and immediately close the one probe connection,
giving the client EOF/RST promptly without a polling busy loop.

The only control channel is line-delimited JSON on stdin/stdout.  All logs go
to stderr so stdout remains a protocol stream.
"""

from __future__ import annotations

import argparse
import errno
import json
import os
import resource
import select
import socket
import sys
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


EMFILE = errno.EMFILE


def log(message: str) -> None:
    print(f"[echo-worker pid={os.getpid()}] {message}", file=sys.stderr, flush=True)


def lower_nofile_limit(limit: int) -> dict[str, int]:
    """Lower this process's NOFILE hard and soft limits."""
    soft_before, hard_before = resource.getrlimit(resource.RLIMIT_NOFILE)

    if limit < 8:
        raise ValueError("nofile limit must be at least 8")

    if hard_before == resource.RLIM_INFINITY:
        hard_after = limit
    else:
        hard_after = min(int(hard_before), limit)
    soft_after = min(limit, hard_after)

    resource.setrlimit(resource.RLIMIT_NOFILE, (soft_after, hard_after))
    soft_now, hard_now = resource.getrlimit(resource.RLIMIT_NOFILE)
    return {
        "requested": limit,
        "soft_before": int(soft_before),
        "hard_before": int(hard_before),
        "soft": int(soft_now),
        "hard": int(hard_now),
    }


def count_open_fds() -> tuple[int, str | None]:
    """Return the number of open descriptors.

    Listing /proc/self/fd itself needs a descriptor.  If that fails with
    EMFILE, the table is full and its capacity is the soft RLIMIT_NOFILE.
    """
    try:
        return len(os.listdir("/proc/self/fd")), None
    except OSError as exc:
        if exc.errno == EMFILE:
            soft, _ = resource.getrlimit(resource.RLIMIT_NOFILE)
            return int(soft), "procfs listing returned EMFILE; table is full"
        return -1, f"procfs listing failed with errno={exc.errno}"


@dataclass
class Metrics:
    lock: threading.Lock = field(default_factory=threading.Lock)
    started_at: float = field(default_factory=time.time)
    emfile_total: int = 0
    accepted_total: int = 0
    reaped_after_emfile_total: int = 0
    recovery_accept_emfile_total: int = 0
    active_connections: int = 0
    echo_bytes_total: int = 0
    echo_chunks_total: int = 0
    last_emfile_at: float | None = None
    last_emfile_errno: int | None = None
    last_recovery_error: str | None = None
    other_accept_errors_total: int = 0

    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            return {
                "started_at_unix": self.started_at,
                "uptime_seconds": round(time.time() - self.started_at, 3),
                "emfile_total": self.emfile_total,
                "accepted_total": self.accepted_total,
                "reaped_after_emfile_total": self.reaped_after_emfile_total,
                "recovery_accept_emfile_total": self.recovery_accept_emfile_total,
                "active_connections": self.active_connections,
                "echo_bytes_total": self.echo_bytes_total,
                "echo_chunks_total": self.echo_chunks_total,
                "last_emfile_at_unix": self.last_emfile_at,
                "seconds_since_last_emfile": (
                    None
                    if self.last_emfile_at is None
                    else round(time.time() - self.last_emfile_at, 6)
                ),
                "last_emfile_errno": self.last_emfile_errno,
                "last_recovery_error": self.last_recovery_error,
                "other_accept_errors_total": self.other_accept_errors_total,
            }


class EchoWorker:
    def __init__(
        self,
        *,
        host: str,
        port: int,
        sample_dir: Path,
        backlog: int = 32,
        sample_content_bytes: int = 512,
    ) -> None:
        self.host = host
        self.requested_port = port
        self.sample_dir = sample_dir
        self.backlog = backlog
        self.sample_content_bytes = sample_content_bytes

        self.metrics = Metrics()
        self.stop_event = threading.Event()
        self.fd_lock = threading.Lock()
        # Maps socket inode -> peer metadata for currently served echo conns.
        # Keyed by inode (not fd) so descriptor reuse can never mislabel a peer.
        self.conn_lock = threading.Lock()
        self.conn_by_inode: dict[int, dict[str, Any]] = {}
        # Frozen FD occupancy from the latest *normal* accept(2) EMFILE.
        # Plain JSON data: survives sample close and peer disconnect, and is
        # only replaced by the next normal-accept EMFILE in this process.
        self.last_emfile_snapshot: dict[str, Any] | None = None
        self.tid_ready = threading.Event()
        self.accept_thread_tid: int | None = None

        self.server: socket.socket | None = None
        self.bound_port: int | None = None
        self.rescue_fd: int | None = None

        self.sample_handles: list[Any] = []
        self.sample_records: list[dict[str, Any]] = []
        self.fill_error: dict[str, Any] | None = None

    def start_socket(self) -> dict[str, Any]:
        self.sample_dir.mkdir(parents=True, exist_ok=True)

        server = socket.socket(socket.AF_INET6 if ":" in self.host else socket.AF_INET,
                               socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        # Dual-stack when binding "::"; harmless for the default 0.0.0.0.
        if server.family == socket.AF_INET6:
            try:
                server.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
            except OSError:
                pass
        server.bind((self.host, self.requested_port))
        server.listen(self.backlog)
        server.setblocking(False)
        self.server = server
        self.bound_port = server.getsockname()[1]

        # This descriptor both proves that the table is full and provides the
        # one slot used to accept and close an EMFILE probe.
        self.rescue_fd = os.open(os.devnull, os.O_RDONLY | os.O_CLOEXEC)

        thread = threading.Thread(
            target=self._accept_loop, name="fd-drill-accept", daemon=True
        )
        thread.start()
        if not self.tid_ready.wait(timeout=2.0):
            raise RuntimeError("accept thread did not report its thread id")

        return {
            "host": self.host,
            "port": self.bound_port,
            "listener_fd": server.fileno(),
            "rescue_fd": self.rescue_fd,
            "accept_thread_tid": self.accept_thread_tid,
        }

    def close(self) -> None:
        self.stop_event.set()
        try:
            if self.server is not None:
                self.server.close()
        finally:
            self._close_samples()
            if self.rescue_fd is not None:
                try:
                    os.close(self.rescue_fd)
                except OSError:
                    pass
                self.rescue_fd = None

    # ---------- sample log descriptors ----------

    def _write_sample_file(self, index: int, size_bytes: int) -> Path:
        # A nanosecond stamp keeps repeated exhaust/release cycles on distinct
        # paths without deleting log evidence from the mounted directory.
        batch = f"{time.time_ns()}-{os.getpid()}"
        name = f"sample-{batch}-{index:04d}.log"
        path = self.sample_dir / name
        line = (
            f"{time.strftime('%Y-%m-%dT%H:%M:%S')} sample logger "
            f"batch={batch} index={index} "
        ).encode()
        payload = line + (b"x" * max(0, size_bytes - len(line) - 1)) + b"\n"
        if size_bytes >= len(line) + 1:
            path.write_bytes(payload)
        else:
            path.write_bytes(line[: max(0, size_bytes)])
        return path

    def _open_one_sample(self, *, size_bytes: int) -> dict[str, Any]:
        index = len(self.sample_handles) + 1
        path = self._write_sample_file(index, size_bytes)
        # Serialize descriptor allocation with EMFILE rescue handling.
        with self.fd_lock:
            handle = open(path, "r+", encoding="utf-8", errors="replace")
            fd = handle.fileno()
            self.sample_handles.append(handle)
            record = {
                "index": index,
                "path": str(path),
                "fd": fd,
                "size_bytes": path.stat().st_size,
            }
            self.sample_records.append(record)
            return record

    def open_samples(
        self,
        *,
        count: int | None = None,
        fill_to_limit: bool = False,
        file_size_bytes: int | None = None,
    ) -> dict[str, Any]:
        size = (
            self.sample_content_bytes
            if file_size_bytes is None
            else max(0, int(file_size_bytes))
        )
        opened: list[dict[str, Any]] = []
        self.fill_error = None

        if count is not None:
            for _ in range(max(0, int(count))):
                try:
                    opened.append(self._open_one_sample(size_bytes=size))
                except OSError as exc:
                    self.fill_error = {
                        "operation": "open",
                        "errno": exc.errno,
                        "error": exc.strerror,
                    }
                    if exc.errno != EMFILE:
                        raise
                    break

        if fill_to_limit:
            # RLIMIT_NOFILE bounds descriptor numbers/count; this loop cannot
            # usefully exceed it and the extra cap guards against odd limits.
            soft_limit, _ = resource.getrlimit(resource.RLIMIT_NOFILE)
            safety_cap = int(soft_limit) + 8
            while len(self.sample_handles) < safety_cap:
                try:
                    opened.append(self._open_one_sample(size_bytes=size))
                except OSError as exc:
                    self.fill_error = {
                        "operation": "open",
                        "errno": exc.errno,
                        "error": exc.strerror,
                    }
                    if exc.errno != EMFILE:
                        raise
                    break

        fd_count, fd_note = count_open_fds()
        return {
            "opened_this_call": len(opened),
            "open_sample_files": len(self.sample_handles),
            "sample_files": list(self.sample_records),
            "fill_error": self.fill_error,
            "open_fd_count": fd_count,
            "fd_count_note": fd_note,
            "fd_table_full": fd_note is not None and "EMFILE" in fd_note,
        }

    def _close_samples(self) -> dict[str, Any]:
        closed = len(self.sample_handles)
        errors: list[str] = []
        with self.fd_lock:
            for handle in self.sample_handles:
                try:
                    handle.close()
                except OSError as exc:
                    errors.append(str(exc))
            self.sample_handles.clear()
            records = self.sample_records
            self.sample_records = []
            self.fill_error = None
        return {"closed_sample_files": closed, "errors": errors, "closed_paths": [r["path"] for r in records]}

    def release_samples(self) -> dict[str, Any]:
        result = self._close_samples()
        fd_count, note = count_open_fds()
        result.update(
            {
                "open_sample_files": 0,
                "open_fd_count": fd_count,
                "fd_count_note": note,
                "listener_fd": self.server.fileno() if self.server is not None else None,
                "listener_accepting": self.server is not None,
            }
        )
        return result

    # ---------- TCP echo and accept handling ----------

    def _register_connection(
        self, inode: int, conn: socket.socket, addr: tuple[str, int]
    ) -> None:
        peer_host = str(addr[0])
        peer_port = int(addr[1])
        local_addr: str | None = None
        try:
            local = conn.getsockname()
            local_addr = f"{local[0]}:{local[1]}"
        except OSError:
            local_addr = None
        record = {
            "inode": int(inode),
            "fd": conn.fileno(),
            "peer": f"{peer_host}:{peer_port}",
            "peer_address": f"{peer_host}:{peer_port}",
            "remote_address": f"{peer_host}:{peer_port}",
            "peer_host": peer_host,
            "peer_port": peer_port,
            "local": local_addr,
            "local_address": local_addr,
            "accepted_at_unix": time.time(),
        }
        with self.conn_lock:
            self.conn_by_inode[int(inode)] = record

    def _unregister_connection(self, inode: int | None) -> None:
        if inode is None or inode < 0:
            return
        with self.conn_lock:
            self.conn_by_inode.pop(int(inode), None)

    def _serve_echo(
        self, conn: socket.socket, addr: tuple[str, int], inode: int = -1
    ) -> None:
        with self.metrics.lock:
            self.metrics.active_connections += 1
        try:
            conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            while not self.stop_event.is_set():
                try:
                    chunk = conn.recv(65536)
                except OSError:
                    break
                if not chunk:
                    break
                try:
                    conn.sendall(chunk)
                except OSError:
                    break
                with self.metrics.lock:
                    self.metrics.echo_bytes_total += len(chunk)
                    self.metrics.echo_chunks_total += 1
        finally:
            self._unregister_connection(inode)
            with self.metrics.lock:
                self.metrics.active_connections -= 1
            try:
                conn.close()
            except OSError:
                pass

    # ---------- EMFILE FD occupancy snapshot ----------

    def _classify_fd(
        self,
        fd: int,
        target: str,
        *,
        sample_by_fd: dict[int, dict[str, Any]],
        sample_by_path: dict[str, dict[str, Any]],
        sample_dir: str,
        conn_by_inode: dict[int, dict[str, Any]],
        listener_fd: int | None,
        rescue_fd: int | None,
    ) -> dict[str, Any]:
        """Build one frozen detail entry for an open descriptor."""
        base: dict[str, Any] = {"fd": fd, "target": target}

        record = sample_by_fd.get(fd) or sample_by_path.get(target)
        if record is None and target.startswith(sample_dir.rstrip("/") + "/"):
            record = {"path": target, "index": None, "size_bytes": None}
        if record is not None:
            path = record["path"]
            base.update(
                {
                    "category": "sample_log",
                    "classification": "sample_log",
                    "class": "sample_log",
                    "type": "sample_log",
                    "fd_type": "sample_log",
                    "kind": "sample_log",
                    "category_zh": "样例日志",
                    "label": "样例日志",
                    "path": path,
                    "sample_path": path,
                    "file_path": path,
                    "log_path": path,
                    "file": path,
                    "filename": os.path.basename(path),
                    "name": os.path.basename(path),
                    "index": record.get("index"),
                    "sample_index": record.get("index"),
                    "size_bytes": record.get("size_bytes"),
                    "tags": ["sample_log", "sample_file", "sample", "log", "file"],
                }
            )
            return base

        inode: int | None = None
        if target.startswith("socket:[") and target.endswith("]"):
            try:
                inode = int(target[len("socket:[") : -1])
            except ValueError:
                inode = None

        if inode is not None and fd == listener_fd:
            base.update(
                {
                    "category": "other",
                    "type": "other",
                    "fd_type": "other",
                    "kind": "listener",
                    "subkind": "listener_socket",
                    "category_zh": "其他",
                    "label": "其他（监听套接字）",
                    "inode": inode,
                    "note": "the one TCP listener, kept open for the process lifetime",
                    "tags": ["other", "listener", "socket", "accept"],
                }
            )
            return base

        if inode is not None and inode in conn_by_inode:
            conn = conn_by_inode[inode]
            base.update(
                {
                    "category": "echo_connection",
                    "classification": "echo_connection",
                    "class": "echo_connection",
                    "type": "echo_connection",
                    "fd_type": "echo_connection",
                    "kind": "echo_connection",
                    "category_zh": "已接入的回显连接",
                    "label": "回显连接",
                    "peer": conn["peer"],
                    "peer_address": conn["peer"],
                    "peer_addr": conn["peer"],
                    "remote_address": conn["peer"],
                    "remote_addr": conn["peer"],
                    "client_address": conn["peer"],
                    "client": conn["peer"],
                    "address": conn["peer"],
                    "peer_host": conn.get("peer_host"),
                    "peer_port": conn.get("peer_port"),
                    "local": conn.get("local"),
                    "local_address": conn.get("local"),
                    "inode": inode,
                    "accepted_at_unix": conn.get("accepted_at_unix"),
                    "tags": [
                        "echo_connection",
                        "connection",
                        "conn",
                        "socket",
                        "peer",
                        "established",
                    ],
                }
            )
            return base

        # Everything else is "other", with a fine-grained hint when obvious.
        if 0 <= fd <= 2:
            kind = "stdio"
            stream = ("stdin", "stdout", "stderr")[fd]
            extra: dict[str, Any] = {"stream": stream}
        elif fd == rescue_fd:
            kind = "rescue_descriptor"
            extra = {
                "alias_kind": "reserved_fd",
                "note": "reserved descriptor; still held because snapshot is "
                "taken before the slot is used to reap a probe",
            }
        elif target in ("/dev/null", os.devnull):
            kind = "devnull"
            extra = {}
        elif target.startswith("pipe:"):
            kind = "pipe"
            extra = {}
        elif inode is not None:
            kind = "other_socket"
            extra = {"inode": inode}
        elif target.startswith("anon_inode:"):
            kind = "anon_inode"
            extra = {}
        elif target.startswith("/"):
            kind = "other_file"
            extra = {"path": target}
        else:
            kind = "misc"
            extra = {}

        base.update(
            {
                "category": "other",
                "classification": "other",
                "class": "other",
                "type": "other",
                "fd_type": "other",
                "kind": kind,
                "category_zh": "其他",
                "label": "其他",
                "tags": ["other", kind],
            }
        )
        base.update(extra)
        return base

    def _build_emfile_snapshot(
        self, *, sequence: int, errno_value: int = EMFILE
    ) -> dict[str, Any]:
        """Freeze which descriptors occupy the table at a normal accept EMFILE.

        Must be called from the accept thread *before*
        ``_recover_from_emfile`` closes the reserved descriptor.  Enumeration
        goes through ``readlink(2)`` on ``/proc/self/fd/<n>`` for every
        possible descriptor number: readlink is path-based and installs no
        descriptor in this process, so it keeps working with a completely
        full table.
        """
        captured_at = time.time()
        captured_iso = (
            datetime.fromtimestamp(captured_at, tz=timezone.utc)
            .isoformat()
            .replace("+00:00", "Z")
        )
        soft_limit, hard_limit = resource.getrlimit(resource.RLIMIT_NOFILE)
        listener_fd = self.server.fileno() if self.server is not None else None
        rescue_fd = self.rescue_fd

        with self.fd_lock:
            sample_by_fd = {
                int(r["fd"]): r
                for r in self.sample_records
                if r.get("fd") is not None
            }
            sample_by_path = {r["path"]: r for r in self.sample_records}
            sample_dir = str(self.sample_dir)
        with self.conn_lock:
            conn_by_inode = dict(self.conn_by_inode)

        # Primary enumeration: descriptor-number scan, allocates nothing.
        fd_numbers: set[int] = set(range(max(0, int(soft_limit))))
        enumeration = "readlink-scan"
        try:
            # Best effort only: with rescue_fd still held this normally fails
            # EMFILE.  If another thread just closed a descriptor and it
            # succeeds, merge any numbers beyond the rlimit scan range.
            listed = [int(n) for n in os.listdir("/proc/self/fd") if n.isdigit()]
            fd_numbers.update(listed)
            enumeration = "readlink-scan+procfs-listdir"
        except OSError as exc:
            if exc.errno == EMFILE:
                enumeration = "readlink-scan(procfs-listdir=EMFILE)"
            else:
                enumeration = f"readlink-scan(procfs-listdir-errno={exc.errno})"

        details: list[dict[str, Any]] = []
        for fd in sorted(fd_numbers):
            try:
                target = os.readlink(f"/proc/self/fd/{fd}")
            except FileNotFoundError:
                continue
            except OSError as exc:
                # A slot that exists but whose link cannot be read still counts.
                details.append(
                    {
                        "fd": fd,
                        "target": None,
                        "category": "other",
                        "classification": "other",
                        "class": "other",
                        "type": "other",
                        "fd_type": "other",
                        "kind": "readlink_error",
                        "category_zh": "其他",
                        "label": "其他",
                        "error_errno": exc.errno,
                        "error": str(exc),
                        "tags": ["other", "readlink_error"],
                    }
                )
                continue

            details.append(
                self._classify_fd(
                    fd,
                    target,
                    sample_by_fd=sample_by_fd,
                    sample_by_path=sample_by_path,
                    sample_dir=sample_dir,
                    conn_by_inode=conn_by_inode,
                    listener_fd=listener_fd,
                    rescue_fd=rescue_fd,
                )
            )

        category_counts = {"sample_log": 0, "echo_connection": 0, "other": 0}
        for entry in details:
            category_counts[entry["category"]] += 1
        total = len(details)
        table_full = total >= int(soft_limit)

        snapshot: dict[str, Any] = {
            "schema_version": 1,
            "kind": "accept_emfile_fd_occupancy",
            "event": "normal_accept_emfile",
            "trigger": "normal_accept",
            "pid": os.getpid(),
            "sequence": int(sequence),
            "emfile_total_at_capture": int(sequence),
            "errno": int(errno_value),
            "errno_name": errno.errorcode.get(int(errno_value), "EMFILE"),
            "error": os.strerror(int(errno_value)),
            # Error time (epoch + ISO-8601, under several discoverable names).
            "captured_at_unix": captured_at,
            "emfile_at_unix": captured_at,
            "last_emfile_at_unix": captured_at,
            "error_at_unix": captured_at,
            "captured_at": captured_iso,
            "captured_at_iso": captured_iso,
            "timestamp": captured_iso,
            "time": captured_iso,
            "error_time": captured_iso,
            "emfile_time": captured_iso,
            "created_at": captured_iso,
            "at": captured_iso,
            "snapshot_time_unix": captured_at,
            # Occupancy total (must equal len(details)).
            "occupied_total": total,
            "occupied_count": total,
            "used": total,
            "used_fds": total,
            "total": total,
            "total_count": total,
            "total_fds": total,
            "fd_total": total,
            "fd_total_count": total,
            "fd_count": total,
            "open_fd_count": total,
            "count": total,
            "rlimit_nofile_soft": int(soft_limit),
            "rlimit_nofile_hard": int(hard_limit),
            "table_full_at_capture": table_full,
            "fd_table_full": table_full,
            "enumeration": enumeration,
            "captured_before_reserved_fd_used": True,
            "rescue_fd_still_held_at_capture": True,
            "rescue_fd_at_capture": rescue_fd,
            "listener_fd": listener_fd,
            "category_counts": category_counts,
            "counts_by_category": category_counts,
            "by_category": category_counts,
            "sample_log_count": category_counts["sample_log"],
            "echo_connection_count": category_counts["echo_connection"],
            "other_count": category_counts["other"],
            # Per-FD detail under the most likely names.
            "details": details,
            "fd_details": details,
            "fds": details,
            "items": details,
        }
        # Freeze: callers only ever serialize this value, never mutate it.
        self.last_emfile_snapshot = snapshot
        log(
            f"EMFILE occupancy snapshot #{sequence}: total={total} "
            f"sample_log={category_counts['sample_log']} "
            f"echo_connection={category_counts['echo_connection']} "
            f"other={category_counts['other']} ({enumeration})"
        )
        return snapshot

    def emfile_snapshot_response(self) -> dict[str, Any]:
        """Control-plane payload for the EMFILE snapshot query command."""
        snapshot = self.last_emfile_snapshot
        if snapshot is None:
            empty: list[dict[str, Any]] = []
            return {
                "ok": True,
                "type": "emfile_snapshot",
                "available": False,
                "has_snapshot": False,
                "recorded": False,
                "snapshot": None,
                "emfile_snapshot": None,
                "data": None,
                "message": (
                    "暂无记录：本次回显进程启动后，首次普通接入的 "
                    "accept(2) 实际报 EMFILE 之前没有占用快照。"
                ),
                "occupied_total": 0,
                "total": 0,
                "count": 0,
                "used": 0,
                "details": empty,
                "fds": empty,
                "items": empty,
            }
        return {
            "ok": True,
            "type": "emfile_snapshot",
            "available": True,
            "has_snapshot": True,
            "recorded": True,
            "data": snapshot,
            "emfile_snapshot": snapshot,
            "message": (
                "返回当前进程最近一次普通接入 accept(2) 实际报 EMFILE 时的"
                "占用快照；该快照已冻结，释放日志或断开连接不会改变它，"
                "下一次普通接入 EMFILE 才会替换。"
            ),
            "snapshot": snapshot,
            **snapshot,
        }

    def _recover_from_emfile(self) -> str:
        """Use the reserved slot to reap and close one waiting probe.

        Returns "reaped", "empty", or "emfile".  The caller returns to
        select(); a pathological "emfile" recovery also backs off briefly so a
        lost rescue descriptor can never create a tight retry loop.
        """
        assert self.server is not None
        outcome = "empty"
        with self.fd_lock:
            if self.rescue_fd is not None:
                try:
                    os.close(self.rescue_fd)
                except OSError:
                    pass
                self.rescue_fd = None

            try:
                try:
                    conn, _addr = self.server.accept()
                except OSError as exc:
                    if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK):
                        outcome = "empty"
                    elif exc.errno == EMFILE:
                        outcome = "emfile"
                        with self.metrics.lock:
                            # A real recovery accept(2) EMFILE is still counted.
                            self.metrics.emfile_total += 1
                            self.metrics.recovery_accept_emfile_total += 1
                            self.metrics.last_emfile_at = time.time()
                            self.metrics.last_emfile_errno = exc.errno
                            self.metrics.last_recovery_error = (
                                "accept with rescue slot returned EMFILE"
                            )
                    else:
                        raise
                else:
                    outcome = "reaped"
                    with self.metrics.lock:
                        self.metrics.reaped_after_emfile_total += 1
                    try:
                        # No read/echo: a descriptor is unavailable for a normal
                        # long-lived session.  A plain close produces EOF; unread
                        # probe data can make Linux send RST, also accepted.
                        conn.close()
                    except OSError:
                        pass
            finally:
                if self.rescue_fd is None:
                    try:
                        self.rescue_fd = os.open(
                            os.devnull, os.O_RDONLY | os.O_CLOEXEC
                        )
                    except OSError as exc:
                        outcome = "emfile"
                        with self.metrics.lock:
                            self.metrics.last_recovery_error = (
                                f"could not recreate rescue fd: {exc}"
                            )
        return outcome

    def _accept_loop(self) -> None:
        self.accept_thread_tid = threading.get_native_id()
        self.tid_ready.set()
        assert self.server is not None

        while not self.stop_event.is_set():
            try:
                readable, _, _ = select.select([self.server], [], [], 0.25)
            except OSError as exc:
                if exc.errno == errno.EINTR:
                    continue
                if self.stop_event.is_set():
                    break
                with self.metrics.lock:
                    self.metrics.other_accept_errors_total += 1
                    self.metrics.last_recovery_error = f"select: {exc}"
                # An unexpected persistent error must not busy-spin.
                self.stop_event.wait(0.25)
                continue

            if not readable:
                continue

            while True:
                try:
                    conn, addr = self.server.accept()
                except OSError as exc:
                    if exc.errno == errno.EINTR:
                        continue
                    if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK):
                        break
                    if exc.errno == EMFILE:
                        with self.metrics.lock:
                            self.metrics.emfile_total += 1
                            self.metrics.last_emfile_at = time.time()
                            self.metrics.last_emfile_errno = exc.errno
                            sequence = self.metrics.emfile_total
                        # Freeze occupancy FIRST, while the reserved descriptor
                        # is still held and before _recover_from_emfile() uses
                        # that slot to accept/close the waiting probe.
                        try:
                            self._build_emfile_snapshot(
                                sequence=sequence, errno_value=exc.errno
                            )
                        except Exception as snap_exc:  # noqa: BLE001
                            log(f"failed to build EMFILE snapshot: {snap_exc!r}")
                        recovery = self._recover_from_emfile()
                        # Return to select() instead of immediately calling
                        # accept() again.  With the table full, Linux can return
                        # EMFILE before discovering that the queue is empty; an
                        # immediate retry would therefore spin.  select() sleeps
                        # until another connection is actually pending.
                        if recovery == "emfile":
                            # Defensive backoff if the reserved slot could not
                            # be restored; the normal path does not wait here.
                            self.stop_event.wait(0.05)
                        break

                    if self.stop_event.is_set():
                        break
                    with self.metrics.lock:
                        self.metrics.other_accept_errors_total += 1
                        self.metrics.last_recovery_error = f"accept: {exc}"
                    self.stop_event.wait(0.1)
                    break

                with self.metrics.lock:
                    self.metrics.accepted_total += 1
                try:
                    conn_inode = int(os.fstat(conn.fileno()).st_ino)
                except OSError:
                    conn_inode = -1
                # Register before the next accept iteration so an immediate
                # EMFILE snapshot can already label this connection's peer.
                self._register_connection(conn_inode, conn, addr)
                thread = threading.Thread(
                    target=self._serve_echo,
                    args=(conn, addr, conn_inode),
                    name=f"echo-{addr[0]}:{addr[1]}",
                    daemon=True,
                )
                thread.start()

    # ---------- control plane ----------

    def status(self, rlimit_info: dict[str, int]) -> dict[str, Any]:
        fd_count, note = count_open_fds()
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        with self.fd_lock:
            sample_count = len(self.sample_handles)
            records = list(self.sample_records[-20:])
            fill_error = self.fill_error
            rescue_fd = self.rescue_fd
        snapshot = self.last_emfile_snapshot
        return {
            "ok": True,
            "type": "status",
            "pid": os.getpid(),
            "rlimit_nofile": {
                "soft": int(soft),
                "hard": int(hard),
                "startup": rlimit_info,
            },
            "listener": {
                "host": self.host,
                "port": self.bound_port,
                "requested_port": self.requested_port,
                "backlog": self.backlog,
                "fd": self.server.fileno() if self.server is not None else None,
            },
            "rescue_fd": rescue_fd,
            "accept_thread_tid": self.accept_thread_tid,
            "sample_dir": str(self.sample_dir),
            "open_sample_files": sample_count,
            "sample_files_tail": records,
            "fill_error": fill_error,
            "open_fd_count": fd_count,
            "fd_count_note": note,
            "fd_table_full": note is not None and "EMFILE" in note,
            "emfile_snapshot_available": snapshot is not None,
            "has_emfile_snapshot": snapshot is not None,
            "last_emfile_snapshot_at_unix": (
                snapshot["captured_at_unix"] if snapshot is not None else None
            ),
            "emfile_snapshot": snapshot,
            "fd_snapshot": snapshot,
            "metrics": self.metrics.snapshot(),
        }


def emit(message: dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(message, separators=(",", ":")) + "\n")
    sys.stdout.flush()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="FD exhaustion TCP echo worker")
    parser.add_argument("--host", default=os.getenv("ECHO_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.getenv("ECHO_PORT", "9000")))
    parser.add_argument(
        "--nofile-limit",
        type=int,
        default=int(os.getenv("DRILL_NOFILE_LIMIT", "48")),
    )
    parser.add_argument(
        "--sample-dir",
        type=Path,
        default=Path(os.getenv("DRILL_SAMPLE_DIR", "/tmp/fd-emfile-drill-samples")),
    )
    parser.add_argument("--backlog", type=int, default=32)
    args = parser.parse_args(argv)

    rlimit_info = lower_nofile_limit(args.nofile_limit)
    worker = EchoWorker(
        host=args.host,
        port=args.port,
        sample_dir=args.sample_dir,
        backlog=args.backlog,
    )
    socket_info = worker.start_socket()
    emit(
        {
            "ok": True,
            "type": "ready",
            "pid": os.getpid(),
            "rlimit_nofile": rlimit_info,
            **socket_info,
        }
    )
    log(f"listening on {args.host}:{worker.bound_port}, RLIMIT_NOFILE={rlimit_info}")

    for line in sys.stdin:
        request_id = None
        try:
            request = json.loads(line)
            request_id = request.get("id")
            command = request.get("cmd")
            if command == "ping":
                result: dict[str, Any] = {"ok": True, "type": "pong"}
            elif command == "status":
                result = worker.status(rlimit_info)
            elif command == "open_samples":
                result = {
                    "ok": True,
                    "type": "open_samples",
                    **worker.open_samples(
                        count=request.get("count"),
                        fill_to_limit=bool(request.get("fill_to_limit", False)),
                        file_size_bytes=request.get("file_size_bytes"),
                    ),
                }
            elif command == "exhaust":
                result = {
                    "ok": True,
                    "type": "exhaust",
                    **worker.open_samples(
                        fill_to_limit=True,
                        file_size_bytes=request.get("file_size_bytes"),
                    ),
                }
            elif command == "release_samples":
                result = {
                    "ok": True,
                    "type": "release_samples",
                    **worker.release_samples(),
                }
            elif command in (
                "emfile_snapshot",
                "get_emfile_snapshot",
                "fd_snapshot",
                "fd_occupancy",
                "occupancy_snapshot",
                "get_snapshot",
                "snapshot",
            ):
                result = worker.emfile_snapshot_response()
            else:
                result = {"ok": False, "error": f"unknown command: {command!r}"}
        except Exception as exc:  # noqa: BLE001 - control protocol must report
            result = {
                "ok": False,
                "error_type": type(exc).__name__,
                "error": str(exc),
            }
        result["id"] = request_id
        emit(result)

    worker.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
