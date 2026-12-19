"""sqlite-rpc: an independent, minimal Python client/server for sharing
one native SQLite database across local execution environments
(e.g. native Windows and WSL).

Public API:
    sqlite_rpc.connect(url, token=None) -> Connection
    sqlite_rpc.server.SQLiteRpcServer, sqlite_rpc.server.ServerConfig
    sqlite_rpc.errors.* (failure-semantics taxonomy, SR-08)

This package has no dependency on Semantier, Livingware, Hermes, Core
service or Governance (SR-01). See docs/REQUIREMENTS_TRACEABILITY.md for
the SR-01..SR-09 acceptance mapping and docs/P3_0_AUDIT.md for the
reuse-vs-build decision record.
"""
from sqlite_rpc.client import Connection, Cursor, connect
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
    UncommittedTransactionLost,
)

__version__ = "0.1.0"

__all__ = [
    "connect",
    "Connection",
    "Cursor",
    "SqliteRpcError",
    "Unreachable",
    "ProtocolIncompatible",
    "SqlError",
    "ConstraintError",
    "BusyError",
    "ConnectionExpired",
    "UncommittedTransactionLost",
    "UncertainCommit",
    "AuthenticationError",
    "PayloadTooLarge",
    "TooManyConnections",
    "RestrictedOperation",
    "__version__",
]
