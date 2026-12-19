"""sqlite-rpc server: single owner of the on-disk SQLite database (SR-02).

Design summary
--------------
- Exactly one server process owns one explicitly configured SQLite file
  (or ":memory:" for tests). Clients never supply their own path (SR-02):
  the server ignores any path a client might try to send and always
  opens the file given at server construction time. The configured file
  must already exist (unless it is ":memory:"); the server refuses to
  silently create it (SR-02 "no silent creation").
- Each accepted TCP connection maps 1:1 to one "logical connection" =
  one native sqlite3.Connection, satisfying SR-04's "logical connection
  maps to server SQLite connection" requirement.
- Every DML statement that is not already inside a transaction is wrapped
  in an explicit `BEGIN IMMEDIATE` before executing, because this server
  opens sqlite3 with isolation_level=None (manual transaction control) to
  drive commit/rollback/isolation explicitly rather than relying on
  sqlite3's own implicit-transaction heuristics. Plain SELECTs are left
  outside any implicit write transaction. This is what makes `rollback()`
  able to undo a preceding `INSERT`/`UPDATE`/`DELETE` (SR-04).
- SQLite's own threading rule (a connection must only be used from the
  thread that created it, when check_same_thread=True) is enforced by
  giving every logical connection its own single-threaded worker: all
  SQL operations for a session - including the close triggered by idle
  lease expiry or server shutdown - run on that one worker thread via a
  small command queue. Request-handling threads and the reaper thread
  never touch a session's sqlite3.Connection directly; they only post
  commands to its queue and wait for the result.
- Idle lease: if a logical connection sends nothing for
  `idle_timeout_seconds`, the server closes it on its own worker thread,
  rolling back any uncommitted transaction (sqlite3 does this
  automatically on connection.close()), satisfying SR-04's
  disconnect/lease-expiry cleanup requirement.
- Restricted operations (SR-02, SR-07, protocol notes): ATTACH DATABASE,
  extension loading (enable_load_extension), and PRAGMA statements that
  have filesystem side effects beyond the configured file are rejected
  before execution with RestrictedOperation. This is defense in depth,
  not a tenant-isolation boundary - callers already have full SQL
  authority over the one configured database (SR-07).
"""
from __future__ import annotations

import logging
import os
import queue
import re
import socket
import socketserver
import sqlite3
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable

from sqlite_rpc import protocol
from sqlite_rpc.protocol import Frame, recv_frame, send_frame

logger = logging.getLogger("sqlite_rpc.server")

_RESTRICTED_SQL_PATTERN = re.compile(
    r"^\s*(ATTACH|DETACH)\b", re.IGNORECASE
)
_RESTRICTED_PRAGMA_PATTERN = re.compile(
    r"^\s*PRAGMA\s+(load_extension|journal_mode\s*=\s*wal2|"
    r"temp_store_directory|data_store_directory)\b",
    re.IGNORECASE,
)
# Filesystem-affecting statements beyond ATTACH/DETACH and the restricted
# PRAGMAs above: VACUUM INTO writes an arbitrary second file, and
# RESTORE/BACKUP-style statements are not part of standard SQL so they
# are not handled here, but VACUUM INTO is a real sqlite3-supported
# footgun worth closing explicitly (SR-02 "no arbitrary ... filesystem
# operations").
_RESTRICTED_VACUUM_INTO_PATTERN = re.compile(
    r"^\s*VACUUM\b.*\bINTO\b", re.IGNORECASE | re.DOTALL
)
_DML_PREFIX_PATTERN = re.compile(
    r"^\s*(INSERT|UPDATE|DELETE|REPLACE)\b", re.IGNORECASE
)
_DDL_PREFIX_PATTERN = re.compile(
    r"^\s*(CREATE|DROP|ALTER)\b", re.IGNORECASE
)


@dataclass
class ServerConfig:
    database: str
    bind_address: str = "127.0.0.1"
    bind_port: int = 5433
    auth_token: str | None = None
    idle_timeout_seconds: float = 300.0
    max_connections: int = 32
    max_frame_bytes: int = 64 * 1024 * 1024
    busy_timeout_ms: int = 5000
    # Command-queue round-trip timeout between a request-handling/reaper
    # thread and a session's dedicated SQLite worker thread. This is an
    # internal same-process handoff, not network latency, so it should
    # only ever be hit if a worker thread is stuck.
    worker_command_timeout_seconds: float = 30.0


def _check_restricted(sql: str) -> None:
    from sqlite_rpc.errors import RestrictedOperation

    if _RESTRICTED_SQL_PATTERN.match(sql):
        raise RestrictedOperation(
            "ATTACH/DETACH DATABASE is restricted; sqlite-rpc serves exactly "
            "one configured database file per server (SR-02)."
        )
    if _RESTRICTED_PRAGMA_PATTERN.match(sql):
        raise RestrictedOperation(
            "This PRAGMA has filesystem-affecting or unsupported semantics "
            "over RPC and is restricted."
        )
    if _RESTRICTED_VACUUM_INTO_PATTERN.search(sql):
        raise RestrictedOperation(
            "VACUUM INTO writes an additional file outside the configured "
            "database and is restricted (SR-02)."
        )


class _SessionWorker:
    """Owns exactly one sqlite3.Connection and runs every operation on it
    from a single dedicated thread, so SQLite's check_same_thread rule is
    never violated no matter which thread (a request handler, the idle
    reaper, or server.stop()) needs work done against this connection.

    Callers submit a zero-arg callable via `call()` and block for its
    result (or exception) via a per-command Queue(maxsize=1); the worker
    thread itself never blocks on anything but its own command queue.
    """

    def __init__(self, session_id: str, conn: sqlite3.Connection, command_timeout: float):
        self.session_id = session_id
        self.conn = conn
        self.cursors: dict[str, sqlite3.Cursor] = {}
        self.last_active = time.monotonic()
        self.in_transaction_since: float | None = None
        self._command_timeout = command_timeout
        self._inbox: queue.Queue[tuple[Callable[[], Any], "queue.Queue[tuple[bool, Any]]"]] = queue.Queue()
        self._closed = threading.Event()
        self._thread = threading.Thread(
            target=self._run, name=f"sqlite-rpc-session-{session_id[:8]}", daemon=True
        )
        self._thread.start()

    def _run(self) -> None:
        while True:
            fn, result_box = self._inbox.get()
            if fn is None:  # sentinel: stop the worker loop
                result_box.put((True, None))
                return
            try:
                value = fn()
                result_box.put((True, value))
            except BaseException as exc:  # noqa: BLE001 - re-raised in caller's thread
                result_box.put((False, exc))

    def call(self, fn: Callable[[], Any]) -> Any:
        if self._closed.is_set():
            from sqlite_rpc.errors import ConnectionExpired

            raise ConnectionExpired(f"session {self.session_id!r} worker is already closed")
        result_box: "queue.Queue[tuple[bool, Any]]" = queue.Queue(maxsize=1)
        self._inbox.put((fn, result_box))
        try:
            ok, value = result_box.get(timeout=self._command_timeout)
        except queue.Empty as exc:
            raise TimeoutError(
                f"session {self.session_id!r} worker did not respond within "
                f"{self._command_timeout}s"
            ) from exc
        if ok:
            return value
        raise value

    def close(self) -> None:
        """Close the underlying connection from its own worker thread,
        then stop the worker loop. Rolls back any uncommitted transaction
        as a side effect of sqlite3.Connection.close(). Safe to call more
        than once or concurrently; only the first call actually closes.
        """
        if self._closed.is_set():
            return
        self._closed.set()
        result_box: "queue.Queue[tuple[bool, Any]]" = queue.Queue(maxsize=1)

        def _do_close() -> None:
            try:
                self.conn.close()
            except sqlite3.Error:
                logger.exception("error closing session %s", self.session_id)

        self._inbox.put((_do_close, result_box))
        try:
            result_box.get(timeout=self._command_timeout)
        except queue.Empty:
            logger.warning(
                "session %s worker did not acknowledge close within %ss; "
                "abandoning the thread (daemon, will not block process exit)",
                self.session_id,
                self._command_timeout,
            )
        # Also stop the run loop so the thread exits promptly.
        stop_box: "queue.Queue[tuple[bool, Any]]" = queue.Queue(maxsize=1)
        self._inbox.put((None, stop_box))


class SQLiteRpcServer:
    """Owns the database file and all active logical connections.

    Not a socketserver.BaseRequestHandler subclass by design: handler
    classes are awkward to unit test directly, so the accept loop and
    per-connection handling are implemented as plain methods and only
    wired into a minimal socketserver.ThreadingTCPServer at `start()`.
    """

    def __init__(self, config: ServerConfig):
        self.config = config
        self._sessions: dict[str, _SessionWorker] = {}
        self._sessions_lock = threading.Lock()
        self._tcp_server: socketserver.ThreadingTCPServer | None = None
        self._reaper_thread: threading.Thread | None = None
        self._stop_event = threading.Event()

    # -- lifecycle -----------------------------------------------------

    def start(self) -> None:
        if self.config.database != ":memory:" and not os.path.exists(self.config.database):
            raise FileNotFoundError(
                f"configured database {self.config.database!r} does not exist. "
                "sqlite-rpc refuses to silently create a database file (SR-02); "
                "create it explicitly first (e.g. `sqlite3 <path> 'VACUUM;'` or "
                "any schema-init step you control) and point the server at it."
            )
        handler = self._build_handler_class()
        socketserver.ThreadingTCPServer.allow_reuse_address = True
        self._tcp_server = socketserver.ThreadingTCPServer(
            (self.config.bind_address, self.config.bind_port), handler
        )
        self._reaper_thread = threading.Thread(
            target=self._reap_idle_sessions_loop, daemon=True
        )
        self._reaper_thread.start()
        logger.info(
            "sqlite-rpc server listening on %s:%s db=%s",
            self.config.bind_address,
            self.config.bind_port,
            self.config.database,
        )

    def serve_forever(self) -> None:
        assert self._tcp_server is not None, "call start() first"
        self._tcp_server.serve_forever()

    def stop(self) -> None:
        self._stop_event.set()
        if self._tcp_server is not None:
            self._tcp_server.shutdown()
            self._tcp_server.server_close()
        with self._sessions_lock:
            workers = list(self._sessions.values())
            self._sessions.clear()
        for worker in workers:
            worker.close()  # runs on the worker's own thread, not this one

    @property
    def bound_port(self) -> int:
        assert self._tcp_server is not None
        return self._tcp_server.server_address[1]

    # -- session management ---------------------------------------------

    def _open_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.config.database,
            check_same_thread=True,
            isolation_level=None,  # we drive BEGIN/COMMIT/ROLLBACK explicitly
        )
        conn.execute(f"PRAGMA busy_timeout = {int(self.config.busy_timeout_ms)}")
        return conn

    def _create_session(self) -> _SessionWorker:
        with self._sessions_lock:
            if len(self._sessions) >= self.config.max_connections:
                from sqlite_rpc.errors import TooManyConnections

                raise TooManyConnections(
                    f"server already has {len(self._sessions)} connections "
                    f"(max_connections={self.config.max_connections})"
                )
            session_id = uuid.uuid4().hex
            worker = _SessionWorker(
                session_id=session_id,
                conn=self._open_connection(),
                command_timeout=self.config.worker_command_timeout_seconds,
            )
            self._sessions[session_id] = worker
            return worker

    def _get_session(self, session_id: str) -> _SessionWorker | None:
        with self._sessions_lock:
            return self._sessions.get(session_id)

    def _drop_session(self, session_id: str) -> None:
        with self._sessions_lock:
            worker = self._sessions.pop(session_id, None)
        if worker is not None:
            worker.close()

    def _reap_idle_sessions_loop(self) -> None:
        while not self._stop_event.wait(timeout=1.0):
            now = time.monotonic()
            expired = []
            with self._sessions_lock:
                for sid, worker in self._sessions.items():
                    if now - worker.last_active > self.config.idle_timeout_seconds:
                        expired.append(sid)
            for sid in expired:
                logger.info("reaping idle session %s (lease expired)", sid)
                self._drop_session(sid)

    # -- request dispatch -------------------------------------------------

    def _authenticate(self, payload: dict) -> bool:
        if self.config.auth_token is None:
            return True
        return payload.get("auth_token") == self.config.auth_token

    def handle_frame(self, frame: Frame) -> Frame:
        from sqlite_rpc.errors import (
            AuthenticationError,
            ConnectionExpired,
            ConstraintError,
            RestrictedOperation,
            TooManyConnections,
        )

        if frame.protocol_version != protocol.PROTOCOL_VERSION:
            return Frame(
                kind="error",
                payload={
                    "error_type": "ProtocolIncompatible",
                    "message": (
                        f"server speaks protocol_version={protocol.PROTOCOL_VERSION}, "
                        f"got {frame.protocol_version}"
                    ),
                },
            )

        op = frame.payload.get("op")
        try:
            if op == "connect":
                if not self._authenticate(frame.payload):
                    raise AuthenticationError("invalid or missing auth_token")
                worker = self._create_session()
                return Frame(kind="ok", payload={"session_id": worker.session_id})

            session_id = frame.payload.get("session_id")
            worker = self._get_session(session_id) if session_id else None
            if worker is None:
                raise ConnectionExpired(
                    f"session {session_id!r} is not open (expired, closed, or never existed)"
                )
            worker.last_active = time.monotonic()
            return self._dispatch_session_op(worker, op, frame.payload)

        except TooManyConnections as exc:
            return Frame(kind="error", payload={"error_type": "TooManyConnections", "message": str(exc)})
        except RestrictedOperation as exc:
            return Frame(kind="error", payload={"error_type": "RestrictedOperation", "message": str(exc)})
        except ConnectionExpired as exc:
            return Frame(kind="error", payload={"error_type": "ConnectionExpired", "message": str(exc)})
        except AuthenticationError as exc:
            return Frame(kind="error", payload={"error_type": "AuthenticationError", "message": str(exc)})
        except sqlite3.IntegrityError as exc:
            return Frame(
                kind="error",
                payload={"error_type": "ConstraintError", "message": str(exc), "sqlite_exception": type(exc).__name__},
            )
        except sqlite3.OperationalError as exc:
            if "locked" in str(exc).lower() or "busy" in str(exc).lower():
                return Frame(
                    kind="error",
                    payload={"error_type": "BusyError", "message": str(exc), "sqlite_exception": type(exc).__name__},
                )
            return Frame(
                kind="error",
                payload={"error_type": "SqlError", "message": str(exc), "sqlite_exception": type(exc).__name__},
            )
        except sqlite3.Error as exc:
            return Frame(
                kind="error",
                payload={"error_type": "SqlError", "message": str(exc), "sqlite_exception": type(exc).__name__},
            )
        except TimeoutError as exc:
            return Frame(kind="error", payload={"error_type": "ConnectionExpired", "message": str(exc)})

    def _dispatch_session_op(self, worker: _SessionWorker, op: str, payload: dict) -> Frame:
        if op == "execute":
            return worker.call(lambda: self._op_execute(worker, payload))
        if op == "executemany":
            return worker.call(lambda: self._op_executemany(worker, payload))
        if op == "fetch":
            return worker.call(lambda: self._op_fetch(worker, payload))
        if op == "commit":
            def _commit():
                worker.conn.commit()
                worker.in_transaction_since = None
                return Frame(kind="ok", payload={})
            return worker.call(_commit)
        if op == "rollback":
            def _rollback():
                worker.conn.rollback()
                worker.in_transaction_since = None
                return Frame(kind="ok", payload={})
            return worker.call(_rollback)
        if op == "close":
            self._drop_session(worker.session_id)
            return Frame(kind="ok", payload={})
        if op == "ping":
            return Frame(kind="ok", payload={"alive": True})
        raise ValueError(f"unknown op {op!r}")

    # -- operations run INSIDE a session's worker thread ------------------
    # Everything below this point executes only via worker.call(), i.e.
    # always on that session's own dedicated thread. Never call these
    # directly from a request-handling or reaper thread.

    def _ensure_write_transaction(self, worker: _SessionWorker, sql: str) -> None:
        """Open an explicit transaction before a DML/DDL statement if one
        is not already open, so a later rollback() can undo it (SR-04).

        sqlite3 with isolation_level=None disables its own implicit
        transaction management entirely - every statement would otherwise
        run in autocommit mode, including INSERT/UPDATE/DELETE, which is
        exactly the bug this fixes: without this, a plain INSERT commits
        itself immediately and rollback() has nothing to undo.
        """
        if worker.conn.in_transaction:
            return
        if _DML_PREFIX_PATTERN.match(sql) or _DDL_PREFIX_PATTERN.match(sql):
            worker.conn.execute("BEGIN IMMEDIATE")
            worker.in_transaction_since = time.monotonic()

    def _op_execute(self, worker: _SessionWorker, payload: dict) -> Frame:
        sql = payload["sql"]
        _check_restricted(sql)
        params = protocol.decode_params(payload.get("params"))
        cursor_id = payload.get("cursor_id") or uuid.uuid4().hex
        cur = worker.cursors.get(cursor_id)
        if cur is None:
            cur = worker.conn.cursor()
            worker.cursors[cursor_id] = cur

        self._ensure_write_transaction(worker, sql)

        if params is None:
            cur.execute(sql)
        else:
            cur.execute(sql, params)
        if worker.conn.in_transaction:
            worker.in_transaction_since = worker.in_transaction_since or time.monotonic()
        description = (
            [col[0] for col in cur.description] if cur.description else None
        )
        return Frame(
            kind="ok",
            payload={
                "cursor_id": cursor_id,
                "rowcount": cur.rowcount,
                "lastrowid": cur.lastrowid,
                "description": description,
            },
        )

    def _op_executemany(self, worker: _SessionWorker, payload: dict) -> Frame:
        sql = payload["sql"]
        _check_restricted(sql)
        seq_of_params = [protocol.decode_params(p) for p in payload.get("seq_of_params", [])]
        cursor_id = payload.get("cursor_id") or uuid.uuid4().hex
        cur = worker.cursors.get(cursor_id)
        if cur is None:
            cur = worker.conn.cursor()
            worker.cursors[cursor_id] = cur

        self._ensure_write_transaction(worker, sql)

        cur.executemany(sql, seq_of_params)
        if worker.conn.in_transaction:
            worker.in_transaction_since = worker.in_transaction_since or time.monotonic()
        return Frame(kind="ok", payload={"cursor_id": cursor_id, "rowcount": cur.rowcount})

    def _op_fetch(self, worker: _SessionWorker, payload: dict) -> Frame:
        cursor_id = payload["cursor_id"]
        mode = payload.get("mode", "one")
        cur = worker.cursors.get(cursor_id)
        if cur is None:
            raise ValueError(f"unknown cursor_id {cursor_id!r} (not opened on this session)")
        if mode == "one":
            row = cur.fetchone()
            return Frame(kind="ok", payload={"row": protocol.encode_row(row) if row is not None else None})
        if mode == "all":
            rows = cur.fetchall()
            return Frame(kind="ok", payload={"rows": [protocol.encode_row(r) for r in rows]})
        if mode == "many":
            size = payload.get("size") or cur.arraysize
            rows = cur.fetchmany(size)
            return Frame(kind="ok", payload={"rows": [protocol.encode_row(r) for r in rows]})
        raise ValueError(f"unknown fetch mode {mode!r}")

    # -- socketserver wiring ----------------------------------------------

    def _build_handler_class(self):
        server_self = self

        class Handler(socketserver.BaseRequestHandler):
            def handle(self) -> None:
                sock: socket.socket = self.request
                sock.settimeout(None)
                try:
                    while True:
                        try:
                            frame = recv_frame(sock, max_frame_bytes=server_self.config.max_frame_bytes)
                        except (ConnectionError, OSError):
                            break
                        except Exception as exc:  # malformed frame -> protocol error, then close
                            try:
                                send_frame(
                                    sock,
                                    Frame(kind="error", payload={"error_type": "ProtocolIncompatible", "message": str(exc)}),
                                )
                            finally:
                                break
                        response = server_self.handle_frame(frame)
                        send_frame(sock, response, max_frame_bytes=server_self.config.max_frame_bytes)
                finally:
                    sock.close()

        return Handler


def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(prog="sqlite-rpc-server")
    parser.add_argument("--database", required=True, help="Path to the SQLite database file, or ':memory:'")
    parser.add_argument("--bind-address", default="127.0.0.1")
    parser.add_argument("--bind-port", type=int, default=5433)
    parser.add_argument("--auth-token", default=None)
    parser.add_argument("--idle-timeout-seconds", type=float, default=300.0)
    parser.add_argument("--max-connections", type=int, default=32)
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args()

    logging.basicConfig(level=args.log_level)

    if args.bind_address not in ("127.0.0.1", "localhost", "::1"):
        logger.warning(
            "bind-address %s is not loopback; sqlite-rpc defaults to and "
            "strongly recommends loopback-only binding (SR-07). No "
            "automatic firewall/public-binding changes are made by this "
            "tool.",
            args.bind_address,
        )

    config = ServerConfig(
        database=args.database,
        bind_address=args.bind_address,
        bind_port=args.bind_port,
        auth_token=args.auth_token,
        idle_timeout_seconds=args.idle_timeout_seconds,
        max_connections=args.max_connections,
    )
    server = SQLiteRpcServer(config)
    server.start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.stop()


if __name__ == "__main__":
    main()
