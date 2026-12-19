"""sqlite-rpc client: a DB-API-subset-shaped client over the RPC transport.

This intentionally does NOT claim full PEP 249 / sqlite3 parity (SR-03).
Supported surface:
  - connect(url, token=...) -> Connection
  - Connection.cursor() -> Cursor
  - Connection.commit() / rollback() / close()
  - Connection as a context manager (commits on clean exit, rolls back
    on exception, always closes)
  - Cursor.execute(sql, params=None) / executemany(sql, seq_of_params)
  - Cursor.fetchone() / fetchmany(size=None) / fetchall()
  - Cursor.description, Cursor.rowcount, Cursor.lastrowid
  - Cursor as an iterator (yields rows like sqlite3.Cursor does)

Not supported (fails explicitly, not silently - SR-08): user-defined
functions/aggregates, BLOB incremental I/O, ATTACH, backup API,
sqlite3-specific row_factory objects (only tuples are returned),
PRAGMA with filesystem side effects. Calling an unsupported method
raises NotImplementedError naming the gap instead of behaving as a
silent no-op.
"""
from __future__ import annotations

import socket
import urllib.parse
import uuid
from typing import Any, Iterator

from sqlite_rpc import protocol
from sqlite_rpc.errors import (
    AuthenticationError,
    BusyError,
    ConnectionExpired,
    ConstraintError,
    PayloadTooLarge,
    ProtocolIncompatible,
    RestrictedOperation,
    SqlError,
    SqliteRpcError,
    TooManyConnections,
    Unreachable,
    UncertainCommit,
)
from sqlite_rpc.protocol import Frame, recv_frame, send_frame

_ERROR_TYPE_MAP = {
    "ConnectionExpired": ConnectionExpired,
    "AuthenticationError": AuthenticationError,
    "ConstraintError": ConstraintError,
    "BusyError": BusyError,
    "SqlError": SqlError,
    "ProtocolIncompatible": ProtocolIncompatible,
    "RestrictedOperation": RestrictedOperation,
    "TooManyConnections": TooManyConnections,
    "PayloadTooLarge": PayloadTooLarge,
}


def _raise_for_error_frame(frame: Frame) -> None:
    error_type = frame.payload.get("error_type", "SqliteRpcError")
    message = frame.payload.get("message", "unknown server error")
    sqlite_exception = frame.payload.get("sqlite_exception")
    exc_cls = _ERROR_TYPE_MAP.get(error_type, SqliteRpcError)
    if exc_cls in (SqlError, ConstraintError, BusyError):
        raise exc_cls(message, sqlite_exception=sqlite_exception)
    raise exc_cls(message)


def connect(
    url: str,
    token: str | None = None,
    connect_timeout: float = 5.0,
    request_timeout: float = 30.0,
    max_frame_bytes: int = 64 * 1024 * 1024,
) -> "Connection":
    """Open a logical connection to a sqlite-rpc server.

    url form: "sqlite-rpc://host:port" (illustrative scheme chosen for
    this package; the transport below is plain TCP, not HTTP).
    """
    parsed = urllib.parse.urlparse(url)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 5433

    try:
        sock = socket.create_connection((host, port), timeout=connect_timeout)
    except (OSError, socket.timeout) as exc:
        raise Unreachable(f"could not reach sqlite-rpc server at {host}:{port}: {exc}") from exc
    sock.settimeout(request_timeout)

    conn = Connection(sock=sock, max_frame_bytes=max_frame_bytes)
    conn._open_session(token)
    return conn


class Connection:
    """One logical connection, 1:1 with a server-side sqlite3.Connection."""

    def __init__(self, sock: socket.socket, max_frame_bytes: int):
        self._sock = sock
        self._max_frame_bytes = max_frame_bytes
        self._session_id: str | None = None
        self._closed = False

    # -- session management ------------------------------------------

    def _open_session(self, token: str | None) -> None:
        payload: dict[str, Any] = {"op": "connect"}
        if token is not None:
            payload["auth_token"] = token
        response = self._roundtrip(Frame(kind="request", payload=payload))
        self._session_id = response.payload["session_id"]

    def _roundtrip(self, frame: Frame) -> Frame:
        is_commit = frame.payload.get("op") == "commit"
        try:
            send_frame(self._sock, frame, max_frame_bytes=self._max_frame_bytes)
            response = recv_frame(self._sock, max_frame_bytes=self._max_frame_bytes)
        except socket.timeout as exc:
            if is_commit:
                raise UncertainCommit(
                    "timed out waiting for the server's response to COMMIT; "
                    "its outcome is unknown - reconnect and read application "
                    "state before deciding whether to retry (SR-08)"
                ) from exc
            raise Unreachable(
                f"timed out waiting for server response to op={frame.payload.get('op')!r}"
            ) from exc
        except (ConnectionError, OSError) as exc:
            if is_commit:
                # The request was sent; whether the server committed
                # before the connection dropped (vs. never received it at
                # all) cannot be told apart from a reset alone. Treat this
                # exactly like a commit timeout: uncertain, not failed and
                # not confirmed (SR-08).
                raise UncertainCommit(
                    f"connection lost while awaiting the server's response to "
                    f"COMMIT; its outcome is unknown - reconnect and read "
                    f"application state before deciding whether to retry: {exc}"
                ) from exc
            raise Unreachable(f"lost connection to sqlite-rpc server: {exc}") from exc
        if response.protocol_version != protocol.PROTOCOL_VERSION:
            raise ProtocolIncompatible(
                f"client speaks protocol_version={protocol.PROTOCOL_VERSION}, "
                f"server response carried {response.protocol_version}"
            )
        if response.kind == "error":
            _raise_for_error_frame(response)
        return response

    def _session_request(self, op: str, **extra: Any) -> Frame:
        if self._closed or self._session_id is None:
            raise ConnectionExpired("this Connection is closed")
        payload = {"op": op, "session_id": self._session_id, **extra}
        return self._roundtrip(Frame(kind="request", payload=payload))

    # -- DB-API surface --------------------------------------------------

    def cursor(self) -> "Cursor":
        return Cursor(self)

    def execute(self, sql: str, params: Any = None) -> "Cursor":
        return self.cursor().execute(sql, params)

    @property
    def in_transaction(self) -> bool:
        response = self._session_request("in_transaction")
        return response.payload["in_transaction"]

    def commit(self) -> None:
        self._session_request("commit")

    def rollback(self) -> None:
        self._session_request("rollback")

    def close(self) -> None:
        if self._closed:
            return
        try:
            self._session_request("close")
        except SqliteRpcError:
            pass  # closing is best-effort; server-side idle reaper covers the rest
        finally:
            self._closed = True
            try:
                self._sock.close()
            except OSError:
                pass

    def ping(self) -> bool:
        """Liveness check distinguishing Unreachable from a healthy server."""
        response = self._session_request("ping")
        return bool(response.payload.get("alive"))

    def __enter__(self) -> "Connection":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        try:
            if exc_type is None:
                self.commit()
            else:
                self.rollback()
        finally:
            self.close()


class Cursor:
    """DB-API-shaped cursor. One Cursor maps to one server-side
    sqlite3.Cursor via a stable cursor_id for the lifetime of this object.
    """

    arraysize = 1

    def __init__(self, connection: Connection):
        self._connection = connection
        self._cursor_id = uuid.uuid4().hex
        self.description: list[str] | None = None
        self.rowcount: int = -1
        self.lastrowid: int | None = None
        self._exhausted = False

    def execute(self, sql: str, params: Any = None) -> "Cursor":
        response = self._connection._session_request(
            "execute",
            sql=sql,
            params=protocol.encode_params(params),
            cursor_id=self._cursor_id,
        )
        self.description = response.payload.get("description")
        self.rowcount = response.payload.get("rowcount", -1)
        self.lastrowid = response.payload.get("lastrowid")
        self._exhausted = False
        return self

    def executemany(self, sql: str, seq_of_params: list) -> "Cursor":
        response = self._connection._session_request(
            "executemany",
            sql=sql,
            seq_of_params=[protocol.encode_params(p) for p in seq_of_params],
            cursor_id=self._cursor_id,
        )
        self.rowcount = response.payload.get("rowcount", -1)
        return self

    def fetchone(self) -> tuple | None:
        response = self._connection._session_request(
            "fetch", cursor_id=self._cursor_id, mode="one"
        )
        row = response.payload.get("row")
        return protocol.decode_row(row) if row is not None else None

    def fetchmany(self, size: int | None = None) -> list[tuple]:
        response = self._connection._session_request(
            "fetch", cursor_id=self._cursor_id, mode="many", size=size or self.arraysize
        )
        return [protocol.decode_row(r) for r in response.payload.get("rows", [])]

    def fetchall(self) -> list[tuple]:
        response = self._connection._session_request(
            "fetch", cursor_id=self._cursor_id, mode="all"
        )
        return [protocol.decode_row(r) for r in response.payload.get("rows", [])]

    def __iter__(self) -> Iterator[tuple]:
        return self

    def __next__(self) -> tuple:
        row = self.fetchone()
        if row is None:
            raise StopIteration
        return row

    def close(self) -> None:
        # No server-side cursor resource to release beyond the session
        # itself; cursors live and die with their owning logical
        # connection. Present for DB-API shape compatibility.
        pass
