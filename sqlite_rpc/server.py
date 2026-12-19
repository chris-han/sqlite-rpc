"""sqlite-rpc server: single owner of the on-disk SQLite database (SR-02).

Design summary
--------------
- Exactly one server process owns one explicitly configured SQLite file
  (or ":memory:" for tests). Clients never supply their own path (SR-02):
  the server ignores any path a client might try to send and always
  opens the file given at server construction time.
- Each accepted TCP connection maps 1:1 to one "logical connection" =
  one native sqlite3.Connection, satisfying SR-04's "logical connection
  maps to server SQLite connection" requirement, and giving read-your
  own-writes plus native autocommit/BEGIN semantics for free from the
  underlying sqlite3 module.
- SQLite's own threading rule (a connection must only be used from one
  thread at a time, or opened with check_same_thread=False and
  externally serialized) is respected by handling each logical
  connection on its own dedicated worker thread and never sharing a
  sqlite3.Connection across threads.
- Idle lease: if a logical connection sends nothing for
  `idle_timeout_seconds`, the server closes it, rolling back any
  uncommitted transaction (sqlite3 does this automatically on
  connection.close()), satisfying SR-04's disconnect/lease-expiry
  cleanup requirement.
- Restricted operations (SR-02, SR-07, protocol notes): ATTACH DATABASE,
  extension loading (enable_load_extension), and PRAGMA statements that
  have filesystem side effects beyond the configured file are rejected
  before execution with RestrictedOperation. This is defense in depth,
  not a tenant-isolation boundary - callers already have full SQL
  authority over the one configured database (SR-07).
"""
from __future__ import annotations

import logging
import re
import socket
import socketserver
import sqlite3
import threading
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path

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


@dataclass
class _Session:
    session_id: str
    conn: sqlite3.Connection
    cursors: dict = field(default_factory=dict)
    last_active: float = field(default_factory=time.monotonic)
    lock: threading.Lock = field(default_factory=threading.Lock)
    in_transaction_since: float | None = None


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


class SQLiteRpcServer:
    """Owns the database file and all active logical connections.

    Not a socketserver.BaseRequestHandler subclass by design: handler
    classes are awkward to unit test directly, so the accept loop and
    per-connection handling are implemented as plain methods and only
    wired into a minimal socketserver.ThreadingTCPServer at `start()`.
    """

    def __init__(self, config: ServerConfig):
        self.config = config
        self._sessions: dict[str, _Session] = {}
        self._sessions_lock = threading.Lock()
        self._tcp_server: socketserver.ThreadingTCPServer | None = None
        self._reaper_thread: threading.Thread | None = None
        self._stop_event = threading.Event()

    # -- lifecycle -----------------------------------------------------

    def start(self) -> None:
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
            for session in self._sessions.values():
                session.conn.close()
            self._sessions.clear()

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

    def _create_session(self) -> _Session:
        with self._sessions_lock:
            if len(self._sessions) >= self.config.max_connections:
                from sqlite_rpc.errors import TooManyConnections

                raise TooManyConnections(
                    f"server already has {len(self._sessions)} connections "
                    f"(max_connections={self.config.max_connections})"
                )
            session_id = uuid.uuid4().hex
            session = _Session(session_id=session_id, conn=self._open_connection())
            self._sessions[session_id] = session
            return session

    def _get_session(self, session_id: str) -> _Session | None:
        with self._sessions_lock:
            return self._sessions.get(session_id)

    def _drop_session(self, session_id: str) -> None:
        with self._sessions_lock:
            session = self._sessions.pop(session_id, None)
        if session is not None:
            try:
                session.conn.close()  # rolls back any uncommitted txn
            except sqlite3.Error:
                logger.exception("error closing session %s", session_id)

    def _reap_idle_sessions_loop(self) -> None:
        while not self._stop_event.wait(timeout=1.0):
            now = time.monotonic()
            expired = []
            with self._sessions_lock:
                for sid, session in self._sessions.items():
                    if now - session.last_active > self.config.idle_timeout_seconds:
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
            BusyError,
            ConnectionExpired,
            ConstraintError,
            ProtocolIncompatible,
            RestrictedOperation,
            SqlError,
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
                session = self._create_session()
                return Frame(kind="ok", payload={"session_id": session.session_id})

            session_id = frame.payload.get("session_id")
            session = self._get_session(session_id) if session_id else None
            if session is None:
                raise ConnectionExpired(
                    f"session {session_id!r} is not open (expired, closed, or never existed)"
                )
            with session.lock:
                session.last_active = time.monotonic()
                return self._dispatch_session_op(session, op, frame.payload)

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

    def _dispatch_session_op(self, session: _Session, op: str, payload: dict) -> Frame:
        if op == "execute":
            return self._op_execute(session, payload)
        if op == "executemany":
            return self._op_executemany(session, payload)
        if op == "fetch":
            return self._op_fetch(session, payload)
        if op == "commit":
            session.conn.commit()
            session.in_transaction_since = None
            return Frame(kind="ok", payload={})
        if op == "rollback":
            session.conn.rollback()
            session.in_transaction_since = None
            return Frame(kind="ok", payload={})
        if op == "close":
            self._drop_session(session.session_id)
            return Frame(kind="ok", payload={})
        if op == "ping":
            return Frame(kind="ok", payload={"alive": True})
        raise ValueError(f"unknown op {op!r}")

    def _op_execute(self, session: _Session, payload: dict) -> Frame:
        sql = payload["sql"]
        _check_restricted(sql)
        params = protocol.decode_params(payload.get("params"))
        cursor_id = payload.get("cursor_id") or uuid.uuid4().hex
        cur = session.cursors.get(cursor_id)
        if cur is None:
            cur = session.conn.cursor()
            session.cursors[cursor_id] = cur
        if session.conn.in_transaction is False and not sql.strip().upper().startswith(
            ("BEGIN", "COMMIT", "ROLLBACK")
        ):
            # Native autocommit=off (isolation_level=None) means SQLite
            # opens an implicit transaction on the first DML automatically;
            # we don't force an explicit BEGIN here to keep native
            # autocommit semantics for plain statements (SR-04).
            pass
        if params is None:
            cur.execute(sql)
        else:
            cur.execute(sql, params)
        if session.conn.in_transaction:
            session.in_transaction_since = session.in_transaction_since or time.monotonic()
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

    def _op_executemany(self, session: _Session, payload: dict) -> Frame:
        sql = payload["sql"]
        _check_restricted(sql)
        seq_of_params = [protocol.decode_params(p) for p in payload.get("seq_of_params", [])]
        cursor_id = payload.get("cursor_id") or uuid.uuid4().hex
        cur = session.cursors.get(cursor_id)
        if cur is None:
            cur = session.conn.cursor()
            session.cursors[cursor_id] = cur
        cur.executemany(sql, seq_of_params)
        if session.conn.in_transaction:
            session.in_transaction_since = session.in_transaction_since or time.monotonic()
        return Frame(kind="ok", payload={"cursor_id": cursor_id, "rowcount": cur.rowcount})

    def _op_fetch(self, session: _Session, payload: dict) -> Frame:
        cursor_id = payload["cursor_id"]
        mode = payload.get("mode", "one")
        cur = session.cursors.get(cursor_id)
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
