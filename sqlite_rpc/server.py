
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
- Statements are conservatively treated as write statements unless they
  match a short allow-list of known-read-only forms (SELECT/EXPLAIN/
  PRAGMA-as-query/WITH-...-SELECT). A write statement that is not
  already inside a transaction gets an explicit `BEGIN DEFERRED` first,
  because this server opens sqlite3 with isolation_level=None (manual
  transaction control) rather than relying on sqlite3's own implicit-
  transaction heuristics (which a leading comment or a CTE prefix can
  evade). `DEFERRED` (not `IMMEDIATE`) is deliberate: this server's
  classifier is intentionally conservative and sometimes wraps a
  statement that turns out to do no actual writing (e.g. `PRAGMA
  table_info(t)`, whose parenthesized argument cannot be told apart
  from a parenthesized assignment by pattern alone). `BEGIN IMMEDIATE`
  grabs SQLite's RESERVED write lock immediately, blocking every other
  writer for the rest of the transaction even if this one never writes;
  `BEGIN DEFERRED` takes no lock until the first statement that actually
  needs one, so a misclassified read-only statement costs nothing beyond
  the harmless open transaction itself. This "default to write"
  direction - rather than pattern-
  matching every write keyword - is deliberate: a false positive
  (treating a read as a write) only costs an extra no-op BEGIN; a false
  negative (treating a write as a read) is the rollback-doesn't-work bug
  this exists to prevent (SR-04).
- SQLite's own threading rule - a connection may only be used from the
  thread that created it, when check_same_thread=True - is enforced by
  giving every logical connection its own single-threaded worker that
  BOTH creates and uses that one sqlite3.Connection. The connection is
  opened lazily, as the worker thread's first action, never by the
  thread that requested the session. All SQL operations for a session -
  including the close triggered by idle lease expiry or server shutdown
  - run on that one worker thread via a small command queue. Request-
  handling threads and the reaper thread never touch a session's
  sqlite3.Connection directly; they only post commands to its queue and
  wait for the result.
- Idle lease: if a logical connection sends nothing for
  `idle_timeout_seconds`, the server closes it on its own worker thread,
  rolling back any uncommitted transaction (sqlite3 does this
  automatically on connection.close()), satisfying SR-04's
  disconnect/lease-expiry cleanup requirement.
- Shutdown ordering: `stop()` closes every open client socket and every
  session worker BEFORE calling the TCP server's `shutdown()`/
  `server_close()`. `ThreadingTCPServer.shutdown()` waits for its
  request-handler threads to return, and a handler thread sitting in a
  blocking `recv()` on an open client socket will not return until that
  socket is closed out from under it - so sockets must be force-closed
  first, not asked nicely via the session layer alone.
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

# Known-read-only statement shapes that do NOT need an explicit write
# transaction. Deliberately an allow-list, not a deny-list: anything not
# matched here is treated as a potential write and gets wrapped in a
# transaction, so a comment-prefixed or CTE-prefixed INSERT/UPDATE/DELETE
# (which a deny-list of write keywords would miss) still gets one.
# `re.DOTALL` lets `.*` cross newlines so multi-line leading comments are
# skipped; `[ \t]` is used instead of `\s` right after `--` so the
# comment-body `.*?` doesn't need to also swallow newlines one at a time.
_SQL_LEADING_TRIVIA = r"(?:\s|--[^\n]*\n|/\*.*?\*/)*"

# A SQLite identifier: a bare word, or one of SQLite's three quoted/
# delimited forms (double-quoted, backtick-quoted - MySQL-compatible -
# or square-bracket-quoted - SQL Server-compatible). `PRAGMA
# "user_version" = 42` and `PRAGMA [temp_store_directory] = '/tmp'` are
# both valid SQLite and were previously invisible to every pattern below
# that assumed a pragma/schema name is always a bare `\w+` token - a
# quoted restricted-pragma name bypassed _check_restricted entirely, and
# a quoted assignable-pragma name was misclassified read-only. Doubled
# delimiter characters (`""`, ` `` `) escape a literal delimiter inside
# double-quoted/backtick identifiers; bracket identifiers have no escape
# of their own.
_IDENT = r'(?:\w+|"(?:[^"]|"")*"|`(?:[^`]|``)*`|\[[^\]]*\])'


def _quoted_name_pattern(name: str) -> str:
    """Regex alternation matching a known, fixed pragma/keyword `name`
    either bare or wrapped in any of the three quoting styles above.
    For a closed list of specific names (not an arbitrary identifier
    position), so no escaped-quote handling is needed inside the name.

    The bare alternative carries its own trailing `\\b` (so "optimize"
    doesn't accidentally match as a prefix of some longer identifier);
    the quoted alternatives deliberately do NOT get a trailing `\\b`,
    because their closing delimiter (`"`, `` ` ``, `]`) is itself
    non-word and already an unambiguous boundary - `\\b` immediately
    after a non-word closing delimiter is never satisfied (both sides
    of that position are non-word), so adding one there made every
    quoted form fail to match at all.
    """
    return rf'(?:{name}\b|"{name}"|`{name}`|\[{name}\])'


# Restriction checks (SR-02, SR-07) MUST use the same leading-trivia skip
# as the read-only classifier below: a bare `^\s*` prefix (the previous
# version of these patterns) lets a leading `-- comment` or `/* block */`
# hide a restricted statement from detection entirely, since `\s` does
# not match the comment body itself. Every restriction pattern is anchored
# with `_SQL_LEADING_TRIVIA` for exactly this reason - and critically,
# this includes the gap between the `PRAGMA` keyword and its name, since
# SQLite accepts a comment there too (`PRAGMA /* gap */ temp_store_directory`),
# and every name position uses `_IDENT`/`_quoted_name_pattern` rather
# than a bare `\w+` so a quoted identifier cannot bypass the check either.
_RESTRICTED_SQL_PATTERN = re.compile(
    rf"^{_SQL_LEADING_TRIVIA}(ATTACH|DETACH)\b", re.IGNORECASE | re.DOTALL
)
_RESTRICTED_PRAGMA_NAMES = ("load_extension", "temp_store_directory", "data_store_directory")
_RESTRICTED_PRAGMA_PATTERN = re.compile(
    rf"^{_SQL_LEADING_TRIVIA}PRAGMA{_SQL_LEADING_TRIVIA}"
    rf"(?:{_IDENT}{_SQL_LEADING_TRIVIA}\.{_SQL_LEADING_TRIVIA})?"
    rf"(?:{'|'.join(_quoted_name_pattern(n) for n in _RESTRICTED_PRAGMA_NAMES)}|"
    # No trailing \b here: each alternative inside this group already
    # ends either in _quoted_name_pattern's own internal boundary
    # handling (bare -> \b, quoted -> the closing delimiter itself), so
    # an outer \b would wrongly re-require a word-boundary right after
    # a non-word closing quote/bracket and make every quoted form fail.
    rf"{_quoted_name_pattern('journal_mode')}{_SQL_LEADING_TRIVIA}=(?:{_SQL_LEADING_TRIVIA}|[(]){_SQL_LEADING_TRIVIA}{_quoted_name_pattern('wal2')})",
    re.IGNORECASE | re.DOTALL,
)
# VACUUM INTO writes an arbitrary second file; close that off explicitly
# (SR-02 "no arbitrary ... filesystem operations"). RESTORE/BACKUP are not
# part of standard SQL executed via sqlite3.Cursor.execute, so they are
# not reachable through this path at all. Uses re.search (not match) so
# it does not need its own leading-trivia anchor, but DOTALL is kept so
# "VACUUM" and "INTO" can be separated by a newline.
_RESTRICTED_VACUUM_INTO_PATTERN = re.compile(
    r"\bVACUUM\b.*\bINTO\b", re.IGNORECASE | re.DOTALL
)

# A *query-form* PRAGMA (e.g. "PRAGMA table_info(t)" - argument IS the
# table to describe, not a value being set - or bare "PRAGMA
# user_version") only reads configuration/metadata and is read-only. A
# *set-form* PRAGMA mutates
# persistent database header state and must be treated as a write so a
# rollback() actually undoes it - SQLite does not transactionally guard
# most PRAGMA assignments the way it guards ordinary DML, but this
# server still must not silently let a set-form PRAGMA look committed
# before an explicit commit() the way the SR-04 rollback bug did for
# plain INSERTs.
#
# SQLite accepts TWO assignment syntaxes for a settable pragma:
#   PRAGMA name = value      (e.g. "PRAGMA user_version = 42")
#   PRAGMA name(value)       (e.g. "PRAGMA user_version(42)")
# and the pragma name may be schema-qualified ("PRAGMA main.user_version
# = 42"), with comments/whitespace possibly separating every token
# (keyword, qualifier, name, "=" or "("). A prior version of this check
# only recognized the bare "name = value" form and missed the
# parenthesized form and the schema-qualified form, both of which still
# mutate persistent state and must not be classified read-only.
#
# `PRAGMA name(value)` is genuinely ambiguous in general (some pragmas,
# like `table_info(t)`, take a parenthesized ARGUMENT rather than a
# VALUE being assigned) - but is conservatively still classified as a
# write here: treating an actual query-form call as a write only costs
# a redundant no-op BEGIN, whereas misclassifying a real assignment as
# read-only is the data-loss-on-rollback bug this exists to prevent.
#
# UPDATE: that blanket tradeoff turned out to have a real cost of its
# own - a `BEGIN DEFERRED` opened for a pure metadata query is only
# "no-op" if the caller commits/rolls back promptly, but a caller that
# does several PRAGMA table_info() calls and holds the connection open
# (e.g. introspecting a schema before deciding what to do next) keeps a
# transaction open against the database for that whole time, and
# another connection's write can hit SQLITE_BUSY against it - verified
# directly: a second connection's UPDATE fails with "database is
# locked" while a `table_info(t)` call's transaction is left open. So
# this now explicitly allow-lists the common PRAGMAs whose parenthesized
# argument is ALWAYS a query target, never an assigned value (per
# SQLite's own pragma reference - each of these returns result rows and
# has no corresponding "set" form), and only falls through to the
# conservative "any parens = write" rule for pragma names not on this
# list.
_PRAGMA_QUERY_ONLY_ARG_NAMES = (
    "table_info",
    "table_xinfo",
    "index_info",
    "index_xinfo",
    "index_list",
    "foreign_key_list",
    "foreign_key_check",
    "quick_check",
    "integrity_check",
    "function_list",
    "module_list",
    "pragma_list",
    "collation_list",
    "database_list",
    "compile_options",
)
_PRAGMA_QUERY_ONLY_ARG_PATTERN = re.compile(
    rf"^{_SQL_LEADING_TRIVIA}PRAGMA{_SQL_LEADING_TRIVIA}(?:{_IDENT}{_SQL_LEADING_TRIVIA}\.{_SQL_LEADING_TRIVIA})?"
    # No outer \b: see _quoted_name_pattern's docstring - each
    # alternative already carries the right boundary handling for its
    # own form (bare vs. quoted).
    rf"(?:{'|'.join(_quoted_name_pattern(n) for n in _PRAGMA_QUERY_ONLY_ARG_NAMES)})",
    re.IGNORECASE | re.DOTALL,
)
_PRAGMA_SET_FORM_PATTERN = re.compile(
    rf"^{_SQL_LEADING_TRIVIA}PRAGMA{_SQL_LEADING_TRIVIA}(?:{_IDENT}{_SQL_LEADING_TRIVIA}\.{_SQL_LEADING_TRIVIA})?"
    rf"{_IDENT}{_SQL_LEADING_TRIVIA}[=(]",
    re.IGNORECASE | re.DOTALL,
)
_READ_ONLY_PATTERN = re.compile(
    rf"^{_SQL_LEADING_TRIVIA}(SELECT|EXPLAIN)\b",
    re.IGNORECASE | re.DOTALL,
)
_PRAGMA_PREFIX_PATTERN = re.compile(rf"^{_SQL_LEADING_TRIVIA}PRAGMA{_SQL_LEADING_TRIVIA}", re.IGNORECASE | re.DOTALL)

# Some PRAGMAs perform maintenance with real persistent side effects even
# with NO "=" and NO parenthesized argument at all - "bare PRAGMA is
# read-only" is false for these specifically. Verified directly against
# real sqlite3: PRAGMA incremental_vacuum shrinks the on-disk file size
# in an incremental-auto-vacuum database; PRAGMA wal_checkpoint merges
# the WAL back into the main database file; PRAGMA optimize can write
# ANALYZE-style statistics into the sqlite_stat* tables; PRAGMA
# shrink_memory releases cache memory (not disk-persistent, but still an
# action, not a value query, so it is grouped here out of caution rather
# than asserted risk-free). Each of these names may optionally take a
# parenthesized argument too (e.g. "wal_checkpoint(FULL)"), which the
# set-form pattern already classifies as a write - this list exists for
# the BARE, argument-less invocation that the set-form pattern does not
# match at all.
#
# Deliberately NOT included here: quick_check / integrity_check (and
# their schema-qualified / argument forms) - verified directly against
# real sqlite3 that these only run a read-only consistency scan and
# return result rows; they do not mutate the database.
_PRAGMA_ACTION_NAMES = (
    "incremental_vacuum",
    "optimize",
    "wal_checkpoint",
    "shrink_memory",
)
_PRAGMA_BARE_ACTION_PATTERN = re.compile(
    rf"^{_SQL_LEADING_TRIVIA}PRAGMA{_SQL_LEADING_TRIVIA}(?:{_IDENT}{_SQL_LEADING_TRIVIA}\.{_SQL_LEADING_TRIVIA})?"
    # No outer \b here either, for the same reason as above.
    rf"(?:{'|'.join(_quoted_name_pattern(n) for n in _PRAGMA_ACTION_NAMES)})",
    re.IGNORECASE | re.DOTALL,
)
# A WITH ... SELECT common-table-expression is read-only; WITH ... INSERT/
# UPDATE/DELETE (a writable CTE) is not, so this cannot just allow-list
# "WITH" - it must confirm the statement's final DML-position keyword.
# A simple, deliberately conservative heuristic: if "WITH" leads and the
# statement contains no later INSERT/UPDATE/DELETE/REPLACE keyword at all,
# treat it as read-only; otherwise fall through to "treat as a write".
_WITH_PREFIX_PATTERN = re.compile(rf"^{_SQL_LEADING_TRIVIA}WITH\b", re.IGNORECASE | re.DOTALL)
_WRITE_KEYWORD_PATTERN = re.compile(r"\b(INSERT|UPDATE|DELETE|REPLACE)\b", re.IGNORECASE)
# As with native sqlite3, an explicit BEGIN owns the transaction and
# schema DDL outside one does not silently open a write transaction.
_NO_IMPLICIT_BEGIN_PATTERN = re.compile(
    rf"^{_SQL_LEADING_TRIVIA}(?:BEGIN|CREATE|ALTER|DROP)\b", re.IGNORECASE
)



def _is_read_only_statement(sql: str) -> bool:
    if _READ_ONLY_PATTERN.match(sql):
        return True
    if _PRAGMA_PREFIX_PATTERN.match(sql):
        if _PRAGMA_BARE_ACTION_PATTERN.match(sql):
            return False
        if _PRAGMA_QUERY_ONLY_ARG_PATTERN.match(sql):
            # A known query-only pragma name: its parenthesized argument
            # (if any) is always a query target, never a value being
            # assigned, so it is read-only regardless of "(" presence.
            return True
        # Query-form PRAGMA is read-only; any recognized set-form
        # (name = value, name(value), schema-qualified) is a write.
        return not _PRAGMA_SET_FORM_PATTERN.match(sql)
    if _WITH_PREFIX_PATTERN.match(sql) and not _WRITE_KEYWORD_PATTERN.search(sql):
        return True
    return False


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
    """Owns exactly one sqlite3.Connection and BOTH creates and uses it
    from a single dedicated thread, so SQLite's check_same_thread rule is
    never violated. Critically, the connection is opened lazily by the
    worker thread itself (inside `_run`, as its first queued command),
    never by the thread that asked for a new session - sqlite3 binds a
    connection to its creating thread just as strictly as to any later
    user of it.

    Callers submit a zero-arg callable via `call()` and block for its
    result (or exception) via a per-command Queue(maxsize=1); the worker
    thread itself never blocks on anything but its own command queue.
    """

    def __init__(
        self,
        session_id: str,
        open_connection: Callable[[], sqlite3.Connection],
        command_timeout: float,
    ):
        self.session_id = session_id
        self.conn: sqlite3.Connection | None = None  # set on the worker thread only
        self.cursors: dict[str, sqlite3.Cursor] = {}
        self.last_active = time.monotonic()
        self.in_transaction_since: float | None = None
        self._open_connection = open_connection
        self._command_timeout = command_timeout
        self._inbox: queue.Queue[tuple[Callable[[], Any] | None, "queue.Queue[tuple[bool, Any]]"]] = queue.Queue()
        self._closed = threading.Event()
        self._ready = threading.Event()
        self._startup_error: BaseException | None = None
        self._thread = threading.Thread(
            target=self._run, name=f"sqlite-rpc-session-{session_id[:8]}", daemon=True
        )
        self._thread.start()
        self._ready.wait(timeout=command_timeout)
        if self._startup_error is not None:
            raise self._startup_error

    def _run(self) -> None:
        try:
            self.conn = self._open_connection()
        except BaseException as exc:  # noqa: BLE001
            self._startup_error = exc
            self._ready.set()
            return
        self._ready.set()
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

        def _do_close() -> None:
            try:
                if self.conn is not None:
                    self.conn.close()
            except sqlite3.Error:
                logger.exception("error closing session %s", self.session_id)

        result_box: "queue.Queue[tuple[bool, Any]]" = queue.Queue(maxsize=1)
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
            return
        # Also stop the run loop so the thread exits promptly.
        stop_box: "queue.Queue[tuple[bool, Any]]" = queue.Queue(maxsize=1)
        self._inbox.put((None, stop_box))
        try:
            stop_box.get(timeout=self._command_timeout)
        except queue.Empty:
            pass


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
        self._client_sockets: set[socket.socket] = set()
        self._client_sockets_lock = threading.Lock()
        self._tcp_server: socketserver.ThreadingTCPServer | None = None
        self._reaper_thread: threading.Thread | None = None
        self._stop_event = threading.Event()
        self._serving = False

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
        self._serving = True
        try:
            self._tcp_server.serve_forever()
        finally:
            self._serving = False

    def stop(self) -> None:
        self._stop_event.set()

        # 1. Force-close every open client socket FIRST. A handler thread
        #    blocked in recv_frame()'s blocking recv() only unblocks when
        #    its socket is closed out from under it; asking the session
        #    layer to close nicely is not enough on its own, and doing
        #    this after tcp_server.shutdown() would deadlock, because
        #    shutdown() waits for exactly these handler threads to exit.
        with self._client_sockets_lock:
            sockets = list(self._client_sockets)
        for sock in sockets:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

        # 2. Close every session worker (rolls back uncommitted work).
        with self._sessions_lock:
            workers = list(self._sessions.values())
            self._sessions.clear()
        for worker in workers:
            worker.close()

        # 3. Only now ask the TCP server to stop, since its handler
        #    threads are now unblocked (their sockets are closed) and
        #    shutdown()/server_close() can return promptly. shutdown()
        #    additionally only makes sense once serve_forever() has
        #    actually been entered - calling it before that would itself
        #    block waiting for a serve loop that was never started.
        if self._tcp_server is not None:
            if self._serving:
                self._tcp_server.shutdown()
            self._tcp_server.server_close()

    @property
    def bound_port(self) -> int:
        assert self._tcp_server is not None
        return self._tcp_server.server_address[1]

    # -- session management ---------------------------------------------

    def _open_connection(self) -> sqlite3.Connection:
        # Called ONLY from inside a _SessionWorker's own thread (see
        # _SessionWorker._run) - never from the thread that requests a
        # new session - so the connection it creates is always used from
        # the same thread that created it (SQLite's check_same_thread
        # rule).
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
            # _SessionWorker's constructor starts the worker thread, which
            # opens the sqlite3.Connection itself (see _open_connection's
            # docstring) and only returns once that succeeded or failed.
            worker = _SessionWorker(
                session_id=session_id,
                open_connection=self._open_connection,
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
        if op == "in_transaction":
            return worker.call(lambda: Frame(
                kind="ok", payload={"in_transaction": worker.conn.in_transaction}
            ))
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
        """Open an explicit transaction before a (possible) write
        statement if one is not already open, so a later rollback() can
        undo it (SR-04).

        sqlite3 with isolation_level=None disables its own implicit
        transaction management entirely - every statement would otherwise
        run in autocommit mode, including INSERT/UPDATE/DELETE, which is
        exactly the bug this fixes: without this, a plain INSERT commits
        itself immediately and rollback() has nothing to undo. Statements
        are classified conservatively (see _is_read_only_statement): only
        recognized read-only shapes skip the transaction, so a comment- or
        CTE-prefixed write still gets one.
        """
        if worker.conn.in_transaction:
            return
        if not (_is_read_only_statement(sql) or _NO_IMPLICIT_BEGIN_PATTERN.match(sql)):
            worker.conn.execute("BEGIN DEFERRED")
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
        else:
            worker.in_transaction_since = None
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
                with server_self._client_sockets_lock:
                    server_self._client_sockets.add(sock)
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
                        try:
                            response = server_self.handle_frame(frame)
                            send_frame(sock, response, max_frame_bytes=server_self.config.max_frame_bytes)
                        except (ConnectionError, OSError):
                            break
                finally:
                    with server_self._client_sockets_lock:
                        server_self._client_sockets.discard(sock)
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
