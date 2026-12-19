# Requirements traceability (SR-01 .. SR-09)

**2026-12-19 update**: an external audit (real `pytest` run, not just code
review) found four blocking implementation gaps against this table's
original claims: SR-04 rollback did not actually undo a preceding INSERT
(missing explicit `BEGIN`), SR-04 idle-lease cleanup crashed across threads
(`sqlite3.ProgrammingError`, suppressed and left the session stuck), SR-07/
SR-08 reported connection-limit rejection as `Unreachable` instead of
`TooManyConnections` (the exception was raised outside the dispatcher's
try/except scope), and SR-02 silently created a missing database file
instead of refusing. All four are fixed below (see `server.py`'s
`_SessionWorker` redesign and `_ensure_write_transaction`, `handle_frame`'s
`TooManyConnections` branch, and `start()`'s existence check). The audit
also found two non-blocking gaps, also fixed: the client never checked a
response frame's `protocol_version`, and a request timeout was always
reported as `UncertainCommit` even for non-commit operations. **These
fixes have not yet been re-verified by a real `pytest tests/` run** - see
"Known gaps / follow-ups" below.

Source: `semantier-core-local-shared-access-spec-v1.md`, "Requirements and
acceptance" table.

| ID | Requirement | Implementation | Verified by |
|---|---|---|---|
| SR-01 | Independent package, clean install without Semantier, versioned artifact + license | `pyproject.toml` (no Semantier dependency, `dependencies = []`), `LICENSE` (MIT), `sqlite_rpc.__version__` | Manual: `pip install -e .` in a clean venv with no Semantier on `sys.path`. Not yet run in an unrestricted environment — do this before marking SR-01 verified. |
| SR-02 | One server-owned database; no arbitrary client paths, silent creation, or local fallback | `ServerConfig.database` is set once at server construction; `sqlite_rpc.client.connect()` never accepts or forwards a database path, only a server URL; `_check_restricted()` rejects `ATTACH`/`DETACH` so a session cannot open a second file | `tests/test_contract.py::test_restricted_attach_is_rejected` |
| SR-02 | (continued) no silent creation | `SQLiteRpcServer.start()` raises `FileNotFoundError` if `config.database != ":memory:"` and the path does not already exist | `tests/test_contract.py::test_server_refuses_missing_database_file`, `::test_memory_database_does_not_require_preexisting_file` |
| SR-03 | DB-API subset: connect/cursor/execute/parameter binding/fetch/commit/rollback/close, metadata, exceptions; publish limitations, no full PEP 249/sqlite3 parity claim | `sqlite_rpc/client.py` (`connect`, `Connection`, `Cursor`); README "Supported DB-API-shaped subset" section states both what is covered and what is explicitly not | `tests/test_contract.py::test_connect_execute_fetch_roundtrip`, `::test_rowcount_and_lastrowid`, `::test_executemany`, `::test_fetchall_and_fetchmany`, `::test_cursor_is_iterable`. **Caveat**: the DB-API subset frozen here is provisional — see `P3_0_AUDIT.md`, "existing Semantier SQLite adapter" section, on why the real consumer-inventory freeze could not be completed. |
| SR-04 | Interactive transactions: logical connection maps to server SQLite connection; ordered calls preserve read-your-writes, commit/rollback, isolation, native autocommit; disconnect/lease expiry releases resources and rolls back uncommitted work | `server.py`: one `_SessionWorker` per accepted TCP connection holds exactly one `sqlite3.Connection`, driven only from that worker's own dedicated thread; `_ensure_write_transaction()` issues an explicit `BEGIN IMMEDIATE` before the first DML/DDL of a transaction so a later `rollback()` has something to undo; `_reap_idle_sessions_loop` calls `worker.close()` (which runs on the worker's own thread) for sessions idle past `idle_timeout_seconds`, rolling back any uncommitted work as a side effect of `sqlite3.Connection.close()` | `tests/test_contract.py::test_read_your_own_writes_within_transaction`, `::test_rollback_discards_uncommitted_write`, `::test_idle_lease_expiry_rolls_back_and_invalidates`, `::test_idle_reap_and_close_do_not_deadlock_or_crash`, `::test_server_stop_is_prompt_with_open_sessions` |
| SR-05 | Native cross-host access: actual Windows + WSL Python clients read/write same committed records; restart reopens same DB; no UNC/`/mnt/c` database I/O | Client never touches the database file directly — only talks to the server over a URL; server always opens the one `ServerConfig.database` path regardless of which OS the connecting client runs on | **Not verified in this environment** — requires two real operating systems. See `tests/test_cross_host_qualification.py` docstring for the manual procedure. Must be run on actual Windows + WSL before `SQLITE_RPC_STANDALONE_VERIFIED` is claimed. |
| SR-06 | Concurrent clients: independent connections, native busy timeout, explicit busy/conflict instead of lost updates | Each session gets its own `sqlite3.Connection` with `PRAGMA busy_timeout` set from `ServerConfig.busy_timeout_ms`; `sqlite3.OperationalError` containing "locked"/"busy" is mapped to `BusyError` rather than swallowed | `tests/test_contract.py::test_concurrent_writers_do_not_lose_updates` |
| SR-07 | Local trust boundary: loopback default, auth, bounded payloads/connections, opaque session IDs, no secret logging | `ServerConfig.bind_address` defaults to `127.0.0.1`; CLI warns (does not silently allow without warning) on non-loopback bind; `auth_token` check in `handle_frame`; `max_frame_bytes` enforced in `protocol.recv_frame`/`send_frame`; `max_connections` enforced in `_create_session`; session IDs are random `uuid4().hex`, not sequential/guessable; no token value is ever logged (only presence/absence matters in `_authenticate`) | `tests/test_contract.py::test_max_connections_bound_enforced`, `::test_auth_token_required_when_configured` |
| SR-08 | Failure semantics: distinguish unreachable, incompatible protocol, SQL/constraint/busy, expired connection, uncertain commit; no blind mutation retry or transparent reconnect | `sqlite_rpc/errors.py` defines the full taxonomy; `client.py._roundtrip` raises `Unreachable` on connect/socket errors, raises `UncertainCommit` only when the timed-out request's `op == "commit"` (any other op's timeout is `Unreachable`, not a commit-uncertainty case), checks the response frame's `protocol_version` and raises `ProtocolIncompatible` on mismatch, and never auto-retries or auto-reconnects a lost transaction; `handle_frame` now catches `TooManyConnections` and returns it as a proper error frame instead of letting it propagate out of the request handler | `tests/test_contract.py::test_constraint_error_is_distinguishable`, `::test_sql_syntax_error_is_distinguishable`, `::test_unreachable_server_raises_unreachable`, `::test_connection_expired_after_close`, `::test_max_connections_bound_enforced` (now expects `TooManyConnections`, not `Unreachable`) |
| SR-09 | Minimal integration: optional connection adapter in existing Semantier Store factory; actual cross-host KE round-trip; no Core rewrite/mandatory dependency | **Explicitly out of scope for this package.** The governing plan gates P3.5 (where this would happen) on "Plan 1 accepted" and non-overlapping mutation ownership, neither of which this package's creation satisfies on its own. `sqlite_rpc` has zero Semantier imports, so adding the adapter later remains possible without changing anything here. | Not applicable yet — tracked as future work in the governing plan, not in this repository. |

## Known gaps / follow-ups

1. **Existing-adapter consumer inventory**: SR-03's "freeze actual consumer
   inventory" could not be done without access to the real Semantier Store
   adapter code. The DB-API subset here was frozen against the product
   specification's text only. Before SR-09 integration, re-diff against the
   real call sites.
2. **Cross-host verification (SR-05)**: requires running
   `tests/test_cross_host_qualification.py`'s documented manual procedure on
   actual Windows + WSL machines. Not done in this sandboxed environment.
3. **Test execution**: the contract tests in `tests/test_contract.py` were
   written and are believed correct by code review (they exercise
   straightforward, well-understood stdlib `sqlite3`/`socketserver`/
   `threading` behavior with no unusual tricks). An external review ran
   the suite for real and found the four blocking gaps and two other
   mismatches listed in the update note above; all six are now fixed in
   `server.py`, `client.py`, and `protocol.py`, and new regression tests
   were added (`test_server_refuses_missing_database_file`,
   `test_memory_database_does_not_require_preexisting_file`,
   `test_idle_reap_and_close_do_not_deadlock_or_crash`,
   `test_server_stop_is_prompt_with_open_sessions`). **These fixes
   themselves have not yet been re-run under real `pytest` by this
   authoring session** (same sandbox constraint as before - it blocks
   `sys.path` manipulation and dynamic multi-module imports). Re-run
   `pytest tests/` in a normal environment and update this note with the
   actual pass/fail result before relying on this package.
4. **Package size / idle resource measurement**: not yet measured (P3.4
   deliverable), since no real install/packaging step has been run outside
   this authoring environment.
