"""Failure-semantics taxonomy for sqlite-rpc (SR-08).

Every client-visible failure must map to exactly one of these exception
classes so callers can distinguish:
  - the server/network being unreachable,
  - an incompatible wire protocol,
  - a SQL/constraint/busy error raised by SQLite itself,
  - an expired/invalid logical connection or lease, and
  - an uncertain commit outcome (timeout during/after a COMMIT send).

No class here implies an automatic retry. Retrying a mutation blindly after
an uncertain-commit error can double-apply it; callers must reconcile by
reading application state before deciding to retry (see README/protocol
notes, SR-08).
"""
from __future__ import annotations


class SqliteRpcError(Exception):
    """Base class for all sqlite-rpc client-visible errors."""


class Unreachable(SqliteRpcError):
    """The server process / port could not be reached at all.

    Covers connection-refused, DNS/host resolution failure, and connect
    timeouts. No request is known to have reached the server, so retrying
    the same call is safe from a database-state point of view (nothing was
    sent), but reconnection is never automatic - the caller must explicitly
    reconnect and re-open any transaction.
    """


class ProtocolIncompatible(SqliteRpcError):
    """The peer responded, but with a wire format/version this client or
    server does not understand (bad magic, unsupported protocol_version,
    malformed frame). Distinct from Unreachable: a peer answered, it just
    cannot be understood safely.
    """


class SqlError(SqliteRpcError):
    """SQLite itself rejected the statement (syntax error, type error).

    Carries the underlying sqlite3 exception name/message for diagnostics.
    """

    def __init__(self, message: str, sqlite_exception: str | None = None):
        super().__init__(message)
        self.sqlite_exception = sqlite_exception


class ConstraintError(SqlError):
    """SQLite raised an IntegrityError-class constraint violation
    (UNIQUE/FK/NOT NULL/CHECK). Kept distinct from SqlError because
    callers frequently need to branch on constraint violations without
    treating them as a general SQL bug.
    """


class BusyError(SqlError):
    """SQLite returned SQLITE_BUSY / SQLITE_LOCKED - another connection
    holds a conflicting lock. The statement and the surrounding
    transaction were NOT committed. Safe to retry the whole transaction
    from its start after the configured busy timeout, but the caller
    (not sqlite-rpc) owns that retry decision - no blind automatic
    mutation retry happens inside this library (SR-08).
    """


class ConnectionExpired(SqliteRpcError):
    """The logical connection/session referenced by this client is no
    longer valid on the server: its idle lease expired, the server
    restarted, or it was explicitly closed. Any uncommitted work on that
    logical connection has been rolled back by the server's lease cleanup.
    A new connection must be opened; the previous transaction is gone,
    not resumable.
    """


class UncommittedTransactionLost(ConnectionExpired):
    """Same as ConnectionExpired, raised specifically when the server can
    prove (via lease bookkeeping) that an open, uncommitted transaction
    existed on this logical connection at the time it was invalidated.
    """


class UncertainCommit(SqliteRpcError):
    """A COMMIT was sent but the client cannot determine whether it was
    applied before the connection was lost (timeout waiting for the
    server's ack, connection reset mid-response).

    This is NOT the same as a failed commit and NOT the same as a
    confirmed success. Per SR-08, sqlite-rpc never resolves this
    automatically and never retries the mutation blindly - the caller
    must reconnect and read application state to determine whether the
    write landed before deciding what to do next.
    """


class AuthenticationError(SqliteRpcError):
    """The server rejected the credential/token presented at connect
    time, or no credential was presented when one is required (SR-07).
    """


class PayloadTooLarge(SqliteRpcError):
    """A request or response exceeded the server's configured bound
    (SR-07: bounded payloads). Raised client-side when the server closes
    the connection for this reason, and enforced server-side before a
    frame is fully read.
    """


class TooManyConnections(SqliteRpcError):
    """The server rejected a new logical connection because the bounded
    connection-count limit configured for this server was reached
    (SR-07).
    """


class RestrictedOperation(SqliteRpcError):
    """The requested SQL/PRAGMA is on the restricted list: ATTACH DATABASE,
    extension loading, or any operation with filesystem side effects other
    than the one configured database file. Rejected explicitly rather than
    silently ignored (SR-02, SR-07, 'Interface and protocol' restrictions).
    """
