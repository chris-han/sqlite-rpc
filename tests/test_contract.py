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
