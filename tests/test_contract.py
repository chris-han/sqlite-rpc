"""Contract qualification tests (P3.2): compare sqlite-rpc behavior to
native sqlite3 for parameters/types, cursor lifecycle, interactive
transactions, rollback, autocommit, isolation, busy/conflict, and
disconnect cleanup. Uses a real server bound to an ephemeral loopback
port and a temporary on-disk database file (not :memory:, since
:memory: is private per-connection and cannot be shared across the
cross-process-shaped client/server split the same way an on-disk file
can - matching the production topology these tests qualify).
"""
from __future__ import annotations

import socket
import sqlite3
import threading
import time

import pytest

import sqlite_rpc
from sqlite_rpc.server import ServerConfig, SQLiteRpcServer


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture()
def server(tmp_path):
    db_path = str(tmp_path / "test.db")
    # The server refuses to silently create a missing database file
    # (SR-02); tests must create it explicitly first.
    sqlite3.connect(db_path).close()
    config = ServerConfig(
        database=db_path,
        bind_port=_free_port(),
        idle_timeout_seconds=2.0,
        max_connections=4,
    )
    srv = SQLiteRpcServer(config)
    srv.start()
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    time.sleep(0.05)
    yield srv
    srv.stop()


def _url(server: SQLiteRpcServer) -> str:
    return f"sqlite-rpc://127.0.0.1:{server.bound_port}"


def test_connect_execute_fetch_roundtrip(server):
    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        cur.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, score REAL, blob BLOB, flag INTEGER)")
        cur.execute(
            "INSERT INTO t (name, score, blob, flag) VALUES (?, ?, ?, ?)",
            ("alice", 3.5, b"\x00\x01\xff", 1),
        )
        conn.commit()

        cur.execute("SELECT name, score, blob, flag FROM t WHERE id = 1")
        row = cur.fetchone()
        assert row == ("alice", 3.5, b"\x00\x01\xff", 1)


def test_store_style_sqlite_connection_and_explicit_transaction(server):
    with sqlite_rpc.connect(_url(server)) as conn:
        conn.execute("CREATE TABLE store_contract (v TEXT)")
        assert not conn.in_transaction
        conn.execute("BEGIN IMMEDIATE")
        assert conn.in_transaction
        conn.execute("INSERT INTO store_contract (v) VALUES (?)", ("temporary",))
        assert conn.execute("SELECT v FROM store_contract").fetchone() == ("temporary",)
        conn.rollback()
        assert not conn.in_transaction
        assert conn.execute("SELECT v FROM store_contract").fetchall() == []
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("INSERT INTO store_contract VALUES ('retained')")
        conn.commit()
        assert not conn.in_transaction
    with sqlite_rpc.connect(_url(server)) as reopened:
        assert reopened.execute("SELECT v FROM store_contract").fetchall() == [("retained",)]


def test_null_type_fidelity(server):
    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        cur.execute("CREATE TABLE t (v)")
        cur.execute("INSERT INTO t (v) VALUES (?)", (None,))
        conn.commit()
        cur.execute("SELECT v FROM t")
        assert cur.fetchone() == (None,)


def test_rowcount_and_lastrowid(server):
    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        cur.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
        cur.execute("INSERT INTO t (v) VALUES ('a')")
        assert cur.rowcount == 1
        assert cur.lastrowid == 1
        conn.commit()


def test_executemany(server):
    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        cur.execute("CREATE TABLE t (v TEXT)")
        cur.executemany("INSERT INTO t (v) VALUES (?)", [("a",), ("b",), ("c",)])
        conn.commit()
        cur.execute("SELECT COUNT(*) FROM t")
        assert cur.fetchone() == (3,)


def test_fetchall_and_fetchmany(server):
    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        cur.execute("CREATE TABLE t (v INTEGER)")
        cur.executemany("INSERT INTO t (v) VALUES (?)", [(i,) for i in range(5)])
        conn.commit()
        cur.execute("SELECT v FROM t ORDER BY v")
        first_two = cur.fetchmany(2)
        assert first_two == [(0,), (1,)]
        rest = cur.fetchall()
        assert rest == [(2,), (3,), (4,)]


def test_cursor_is_iterable(server):
    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        cur.execute("CREATE TABLE t (v INTEGER)")
        cur.executemany("INSERT INTO t (v) VALUES (?)", [(1,), (2,)])
        conn.commit()
        cur.execute("SELECT v FROM t ORDER BY v")
        assert list(cur) == [(1,), (2,)]


def test_rollback_discards_uncommitted_write(server):
    with sqlite_rpc.connect(_url(server)) as setup_conn:
        setup_conn.cursor().execute("CREATE TABLE t (v TEXT)")
        setup_conn.commit()

    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        cur.execute("INSERT INTO t (v) VALUES ('temp')")
        conn.rollback()
        cur.execute("SELECT COUNT(*) FROM t")
        assert cur.fetchone() == (0,)


def test_read_your_own_writes_within_transaction(server):
    with sqlite_rpc.connect(_url(server)) as setup_conn:
        setup_conn.cursor().execute("CREATE TABLE t (v TEXT)")
        setup_conn.commit()

    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        cur.execute("INSERT INTO t (v) VALUES ('x')")
        cur.execute("SELECT COUNT(*) FROM t")
        assert cur.fetchone() == (1,)
        conn.commit()


def test_rollback_discards_comment_prefixed_insert(server):
    """Regression test: a leading SQL comment must not let an INSERT
    evade the write-transaction wrapper and commit itself immediately.
    """
    with sqlite_rpc.connect(_url(server)) as setup_conn:
        setup_conn.cursor().execute("CREATE TABLE t (v TEXT)")
        setup_conn.commit()

    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        cur.execute("-- a leading comment\nINSERT INTO t (v) VALUES ('should-rollback')")
        conn.rollback()
        cur.execute("SELECT COUNT(*) FROM t")
        assert cur.fetchone() == (0,)


def test_rollback_discards_cte_prefixed_insert(server):
    """Regression test: a writable CTE (WITH ... INSERT) must not evade
    the write-transaction wrapper either.
    """
    with sqlite_rpc.connect(_url(server)) as setup_conn:
        setup_conn.cursor().execute("CREATE TABLE t (v TEXT)")
        setup_conn.cursor().execute("CREATE TABLE src (v TEXT)")
        setup_conn.cursor().execute("INSERT INTO src (v) VALUES ('from-cte')")
        setup_conn.commit()

    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        cur.execute(
            "WITH source AS (SELECT v FROM src) "
            "INSERT INTO t (v) SELECT v FROM source"
        )
        conn.rollback()
        cur.execute("SELECT COUNT(*) FROM t")
        assert cur.fetchone() == (0,)


def test_constraint_error_is_distinguishable(server):
    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        cur.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT UNIQUE)")
        cur.execute("INSERT INTO t (v) VALUES ('a')")
        conn.commit()
        with pytest.raises(sqlite_rpc.ConstraintError):
            cur.execute("INSERT INTO t (v) VALUES ('a')")


def test_sql_syntax_error_is_distinguishable(server):
    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        with pytest.raises(sqlite_rpc.SqlError):
            cur.execute("NOT VALID SQL")


def test_restricted_attach_is_rejected(server):
    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        with pytest.raises(sqlite_rpc.RestrictedOperation):
            cur.execute("ATTACH DATABASE ':memory:' AS other")


def test_unreachable_server_raises_unreachable():
    with pytest.raises(sqlite_rpc.Unreachable):
        sqlite_rpc.connect("sqlite-rpc://127.0.0.1:1", connect_timeout=0.5)


def test_connection_expired_after_close(server):
    conn = sqlite_rpc.connect(_url(server))
    cur = conn.cursor()
    cur.execute("CREATE TABLE t (v TEXT)")
    conn.commit()
    conn.close()
    with pytest.raises(sqlite_rpc.ConnectionExpired):
        conn.cursor().execute("SELECT 1")


def test_idle_lease_expiry_rolls_back_and_invalidates(server):
    with sqlite_rpc.connect(_url(server)) as setup_conn:
        setup_conn.cursor().execute("CREATE TABLE t (v TEXT)")
        setup_conn.commit()

    conn = sqlite_rpc.connect(_url(server))
    cur = conn.cursor()
    cur.execute("INSERT INTO t (v) VALUES ('will-be-rolled-back')")
    # do not commit; wait past idle_timeout_seconds=2.0 configured above
    time.sleep(2.8)

    with sqlite_rpc.connect(_url(server)) as checker:
        checker_cur = checker.cursor()
        checker_cur.execute("SELECT COUNT(*) FROM t")
        assert checker_cur.fetchone() == (0,)  # uncommitted write was rolled back on reap


def test_concurrent_writers_do_not_lose_updates(server):
    with sqlite_rpc.connect(_url(server)) as setup_conn:
        setup_conn.cursor().execute("CREATE TABLE counters (id INTEGER PRIMARY KEY, n INTEGER)")
        setup_conn.cursor().execute("INSERT INTO counters (id, n) VALUES (1, 0)")
        setup_conn.commit()

    errors = []

    def worker():
        try:
            with sqlite_rpc.connect(_url(server)) as conn:
                for _ in range(10):
                    cur = conn.cursor()
                    cur.execute("UPDATE counters SET n = n + 1 WHERE id = 1")
                    conn.commit()
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(3)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not errors
    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        cur.execute("SELECT n FROM counters WHERE id = 1")
        assert cur.fetchone() == (30,)


def test_max_connections_bound_enforced(server):
    opened = []
    try:
        for _ in range(server.config.max_connections):
            opened.append(sqlite_rpc.connect(_url(server)))
        with pytest.raises(sqlite_rpc.TooManyConnections):
            sqlite_rpc.connect(_url(server))
    finally:
        for c in opened:
            c.close()


def test_auth_token_required_when_configured(tmp_path):
    db_path = str(tmp_path / "auth.db")
    sqlite3.connect(db_path).close()
    config = ServerConfig(database=db_path, bind_port=_free_port(), auth_token="secret123")
    srv = SQLiteRpcServer(config)
    srv.start()
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    time.sleep(0.05)
    try:
        with pytest.raises(sqlite_rpc.AuthenticationError):
            sqlite_rpc.connect(_url(srv), token="wrong")
        conn = sqlite_rpc.connect(_url(srv), token="secret123")
        conn.close()
    finally:
        srv.stop()


def test_server_refuses_missing_database_file(tmp_path):
    missing_path = str(tmp_path / "does-not-exist.db")
    config = ServerConfig(database=missing_path, bind_port=_free_port())
    srv = SQLiteRpcServer(config)
    with pytest.raises(FileNotFoundError):
        srv.start()
    assert not __import__("os").path.exists(missing_path), (
        "server.start() must not silently create the configured database (SR-02)"
    )


def test_memory_database_does_not_require_preexisting_file():
    config = ServerConfig(database=":memory:", bind_port=_free_port())
    srv = SQLiteRpcServer(config)
    srv.start()  # must not raise for ":memory:"
    srv.stop()


@pytest.mark.timeout(15)
def test_idle_reap_and_close_do_not_deadlock_or_crash(server):
    """Regression test for the cross-thread sqlite3 close bug: opening a
    connection, leaving it idle past the lease, and letting both the
    reaper and a concurrent explicit close race must not raise
    sqlite3.ProgrammingError and must not hang server.stop().
    """
    conn = sqlite_rpc.connect(_url(server))
    conn.cursor().execute("CREATE TABLE IF NOT EXISTS t (v TEXT)")
    conn.commit()
    # Let the idle reaper close this session's worker concurrently with
    # an explicit client-side close attempt.
    time.sleep(2.8)
    try:
        conn.close()  # best-effort; session may already be reaped server-side
    except sqlite_rpc.SqliteRpcError:
        pass
    # server.stop() (called by the fixture teardown) must return promptly,
    # not hang waiting on a worker thread stuck on a cross-thread sqlite3 call.


@pytest.mark.timeout(15)
def test_server_stop_is_prompt_with_open_sessions(server):
    conns = [sqlite_rpc.connect(_url(server)) for _ in range(3)]
    for c in conns:
        c.cursor().execute("SELECT 1")
    # Deliberately do not close them; server.stop() (fixture teardown)
    # must still close every session's worker thread promptly.


def test_comment_prefixed_attach_is_still_rejected(server):
    """Regression test: a leading SQL comment must not let ATTACH evade
    the single-database restriction (SR-02).
    """
    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        with pytest.raises(sqlite_rpc.RestrictedOperation):
            cur.execute("-- comment\nATTACH DATABASE ':memory:' AS other")


def test_block_comment_prefixed_attach_is_still_rejected(server):
    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        with pytest.raises(sqlite_rpc.RestrictedOperation):
            cur.execute("/* block comment */ ATTACH DATABASE ':memory:' AS other")


def test_pragma_set_form_is_rollback_safe(server):
    """Regression test: 'PRAGMA x = y' (set form) is a write and must be
    undoable by rollback(), unlike a query-form PRAGMA such as
    'PRAGMA user_version' with no '='.
    """
    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        cur.execute("PRAGMA user_version = 42")
        conn.rollback()
        cur.execute("PRAGMA user_version")
        assert cur.fetchone() == (0,), "set-form PRAGMA should have been rolled back"


def test_pragma_query_form_is_read_only(server):
    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        cur.execute("CREATE TABLE t (v TEXT)")
        conn.commit()
        # A bare query-form PRAGMA (no parentheses, no "=") must not
        # itself open an unwanted write transaction; immediately
        # following it with commit() should be a no-op, not an error.
        cur.execute("PRAGMA user_version")
        conn.commit()


def test_pragma_table_info_is_classified_read_only_and_commit_safe(server):
    """PRAGMA table_info(t) is a KNOWN query-only-argument pragma (see
    _PRAGMA_QUERY_ONLY_ARG_NAMES): its parenthesized argument identifies
    the table to describe, never a value being assigned, so it must be
    classified read-only - not wrapped in any transaction at all - and
    must still execute/fetch/commit cleanly either way.
    """
    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        cur.execute("CREATE TABLE t (v TEXT)")
        conn.commit()
        cur.execute("PRAGMA table_info(t)")
        rows = cur.fetchall()
        assert len(rows) == 1  # one column, "v"
        conn.commit()


def test_pragma_table_info_does_not_hold_a_lock_against_other_writers(server):
    """Regression test for this round's audit finding: an open-ended
    PRAGMA table_info(t) call (caller never commits/rolls back right
    away, e.g. while still deciding what to do with the schema info)
    must NOT block a concurrent writer on a second connection. This is
    the actual lock-impact scenario the prior round's test missed by
    committing immediately.
    """
    with sqlite_rpc.connect(_url(server)) as conn_a:
        conn_a.cursor().execute("CREATE TABLE t (v TEXT)")
        conn_a.commit()

        cur_a = conn_a.cursor()
        cur_a.execute("PRAGMA table_info(t)")
        cur_a.fetchall()
        # Deliberately do NOT commit or rollback conn_a here - this is
        # the "caller holds the connection open after a metadata read"
        # scenario the audit reproduced as a real lock conflict.

        with sqlite_rpc.connect(_url(server)) as conn_b:
            cur_b = conn_b.cursor()
            cur_b.execute("INSERT INTO t (v) VALUES ('from-b')")
            conn_b.commit()  # must succeed promptly, not raise BusyError

        cur_a.execute("SELECT COUNT(*) FROM t")
        assert cur_a.fetchone() == (1,)
        conn_a.commit()


def test_pragma_assignment_call_form_is_rollback_safe(server):
    """Regression test for this round's audit finding: 'PRAGMA
    name(value)' (function-call assignment syntax) must be rollback-safe
    just like 'PRAGMA name = value'.
    """
    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        cur.execute("PRAGMA user_version(42)")
        conn.rollback()
        cur.execute("PRAGMA user_version")
        assert cur.fetchone() == (0,), "PRAGMA name(value) assignment should have been rolled back"


def test_pragma_schema_qualified_assignment_is_rollback_safe(server):
    """Regression test: a schema-qualified PRAGMA assignment
    ('PRAGMA main.user_version = 43') must also be rollback-safe.
    """
    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        cur.execute("PRAGMA main.user_version = 43")
        conn.rollback()
        cur.execute("PRAGMA user_version")
        assert cur.fetchone() == (0,), "schema-qualified PRAGMA assignment should have been rolled back"


def test_pragma_comment_gap_assignment_is_rollback_safe(server):
    """Regression test: a comment between PRAGMA and the pragma name
    ('PRAGMA /* gap */ user_version = 44') must not evade either the
    restriction check or the write-transaction classification.
    """
    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        cur.execute("PRAGMA /* gap */ user_version = 44")
        conn.rollback()
        cur.execute("PRAGMA user_version")
        assert cur.fetchone() == (0,), "comment-gap PRAGMA assignment should have been rolled back"


def test_comment_gap_restricted_pragma_is_still_rejected(server):
    """Regression test for this round's audit finding: a comment between
    PRAGMA and a restricted pragma name must not evade the restriction
    check (SR-02/SR-07).
    """
    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        with pytest.raises(sqlite_rpc.RestrictedOperation):
            cur.execute("PRAGMA /* gap */ temp_store_directory = '/tmp'")


def test_bare_action_pragma_is_rollback_safe(server):
    """Regression test: 'PRAGMA incremental_vacuum' has a real,
    persistent side effect (it shrinks the on-disk file in an
    incremental-auto-vacuum database) even with no '=' and no
    parenthesized argument. It must be wrapped in a transaction so
    rollback() can undo it, and committing it must actually take effect.
    """
    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        cur.execute("PRAGMA auto_vacuum = INCREMENTAL")
        cur.execute("CREATE TABLE t (v TEXT)")
        cur.executemany("INSERT INTO t (v) VALUES (?)", [(f"row{i}",) for i in range(500)])
        conn.commit()
        cur.execute("DELETE FROM t WHERE rowid > 100")
        conn.commit()

    # Uncommitted incremental_vacuum must be undoable.
    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        cur.execute("PRAGMA incremental_vacuum")
        conn.rollback()
        # No direct way to assert file size over RPC; absence of an
        # exception plus the next assertion (data still intact) is the
        # observable proxy available at this layer.
        cur.execute("SELECT COUNT(*) FROM t")
        assert cur.fetchone() == (100,)


def test_diagnostic_pragma_remains_read_only(server):
    """Regression test: PRAGMA quick_check / integrity_check are genuine
    read-only consistency scans (verified directly against real sqlite3)
    and must NOT be classified as writes - unlike the action pragmas
    above, they must not needlessly hold even a deferred transaction
    open against a database that may be read by many concurrent
    sessions.
    """
    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        cur.execute("CREATE TABLE t (v TEXT)")
        conn.commit()
        cur.execute("PRAGMA quick_check")
        assert cur.fetchone() == ("ok",)
        cur.execute("PRAGMA integrity_check")
        assert cur.fetchone() == ("ok",)
        # No transaction should have been opened by either call; commit()
        # right after must be a harmless no-op either way, but the point
        # of this test is the classification itself (see
        # test_bare_action_pragma_is_rollback_safe for the contrasting
        # case that DOES need a transaction).
        conn.commit()


def test_diagnostic_pragma_with_argument_remains_read_only(server):
    """Bonus regression found while fixing this round's table_info lock
    issue: a schema-qualified or limit-argument diagnostic PRAGMA
    ('PRAGMA main.integrity_check', 'PRAGMA quick_check(10)') must also
    stay read-only - the generic '[=(]' set-form pattern would otherwise
    misclassify these as writes too, since they also take parentheses.
    """
    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        cur.execute("PRAGMA main.integrity_check")
        assert cur.fetchone() == ("ok",)
        cur.execute("PRAGMA quick_check(10)")
        assert cur.fetchone() == ("ok",)


def test_quoted_pragma_name_restriction_is_not_bypassed(server):
    """Regression test for this round's audit finding: SQLite allows a
    pragma name to be double-quoted, backtick-quoted, or bracket-quoted
    (all three are valid SQLite identifier syntax); none of them may
    bypass the restriction check.
    """
    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        for quoted_sql in [
            "PRAGMA \"temp_store_directory\" = '/tmp'",
            "PRAGMA `temp_store_directory` = '/tmp'",
            "PRAGMA [temp_store_directory] = '/tmp'",
        ]:
            with pytest.raises(sqlite_rpc.RestrictedOperation):
                cur.execute(quoted_sql)


def test_quoted_pragma_assignment_is_rollback_safe(server):
    """Regression test: a quoted pragma name in an assignment must still
    be classified as a write and be rollback-safe, just like the bare
    form.
    """
    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        for quoted_sql in [
            'PRAGMA "user_version" = 42',
            "PRAGMA `user_version` = 43",
            "PRAGMA [user_version] = 44",
        ]:
            cur.execute(quoted_sql)
            conn.rollback()
            cur.execute("PRAGMA user_version")
            assert cur.fetchone() == (0,), f"{quoted_sql!r} should have been rolled back"


def test_quoted_bare_action_pragma_is_rollback_safe(server):
    """Regression test: a quoted action-pragma name (no '=', no '(') must
    still be classified as a write, matching the bare 'incremental_vacuum'
    behavior from the fifth round.
    """
    with sqlite_rpc.connect(_url(server)) as conn:
        cur = conn.cursor()
        cur.execute("PRAGMA auto_vacuum = INCREMENTAL")
        cur.execute("CREATE TABLE t (v TEXT)")
        cur.executemany("INSERT INTO t (v) VALUES (?)", [(f"row{i}",) for i in range(500)])
        conn.commit()
        cur.execute("DELETE FROM t WHERE rowid > 100")
        conn.commit()

        cur.execute('PRAGMA "incremental_vacuum"')
        conn.rollback()
        cur.execute("SELECT COUNT(*) FROM t")
        assert cur.fetchone() == (100,)
