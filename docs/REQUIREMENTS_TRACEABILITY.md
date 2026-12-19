# Requirements traceability (SR-01 .. SR-09)

Source: `semantier-core-local-shared-access-spec-v1.md`, "Requirements and
acceptance" table.

| ID | Requirement | Implementation | Verified by |
|---|---|---|---|
| SR-01 | Independent package, clean install without Semantier, versioned artifact + license | `pyproject.toml` (no Semantier dependency, `dependencies = []`), `LICENSE` (MIT), `sqlite_rpc.__version__` | Manual: `pip install -e .` in a clean venv with no Semantier on `sys.path`. Not yet run in an unrestricted environment — do this before marking SR-01 verified. |
| SR-02 | One server-owned database; no arbitrary client paths, silent creation, or local fallback | `ServerConfig.database` is set once at server construction; `sqlite_rpc.client.connect()` never accepts or forwards a database path, only a server URL; `_check_restricted()` rejects `ATTACH`/`DETACH` so a session cannot open a second file | `tests/test_contract.py::test_restricted_attach_is_rejected` |
| SR-03 | DB-API subset: connect/cursor/execute/parameter binding/fetch/commit/rollback/close, metadata, exceptions; publish limitations, no full PEP 249/sqlite3 parity claim | `sqlite_rpc/client.py` (`connect`, `Connection`, `Cursor`); README "Supported DB-API-shaped subset" section states both what is covered and what is explicitly not | `tests/test_contract.py::test_connect_execute_fetch_roundtrip`, `::test_rowcount_and_lastrowid`, `::test_executemany`, `::test_fetchall_and_fetchmany`, `::test_cursor_is_iterable`. **Caveat**: the DB-API subset frozen here is provisional — see `P3_0_AUDIT.md`, "existing Semantier SQLite adapter" section, on why the real consumer-inventory freeze could not be completed. |
| SR-04 | Interactive transactions: logical connection maps to server SQLite connection; ordered calls preserve read-your-writes, commit/rollback, isolation, native autocommit; disconnect/lease expiry releases resources and rolls back uncommitted work | `server.py`: one `_Session` per accepted TCP connection holds exactly one `sqlite3.Connection` (`isolation_level=None` to keep native autocommit semantics); `_reap_idle_sessions_loop` closes (and thus rolls back) sessions idle past `idle_timeout_seconds` | `tests/test_contract.py::test_read_your_own_writes_within_transaction`, `::test_rollback_discards_uncommitted_write`, `::test_idle_lease_expiry_rolls_back_and_invalidates` |
| SR-05 | Native cross-host access: actual Windows + WSL Python clients read/write same committed records; restart reopens same DB; no UNC/`/mnt/c` database I/O | Client never touches the database file directly — only talks to the server over a URL; server always opens the one `ServerConfig.database` path regardless of which OS the connecting client runs on | **Not verified in this environment** — requires two real operating systems. See `tests/test_cross_host_qualification.py` docstring for the manual procedure. Must be run on actual Windows + WSL before `SQLITE_RPC_STANDALONE_VERIFIED` is claimed. |
| SR-06 | Concurrent clients: independent connections, native busy timeout, explicit busy/conflict instead of lost updates | Each session gets its own `sqlite3.Connection` with `PRAGMA busy_timeout` set from `ServerConfig.busy_timeout_ms`; `sqlite3.OperationalError` containing "locked"/"busy" is mapped to `BusyError` rather than swallowed | `tests/test_contract.py::test_concurrent_writers_do_not_lose_updates` |
| SR-07 | Local trust boundary: loopback default, auth, bounded payloads/connections, opaque session IDs, no secret logging | `ServerConfig.bind_address` defaults to `127.0.0.1`; CLI warns (does not silently allow without warning) on non-loopback bind; `auth_token` check in `handle_frame`; `max_frame_bytes` enforced in `protocol.recv_frame`/`send_frame`; `max_connections` enforced in `_create_session`; session IDs are random `uuid4().hex`, not sequential/guessable; no token value is ever logged (only presence/absence matters in `_authenticate`) | `tests/test_contract.py::test_max_connections_bound_enforced`, `::test_auth_token_required_when_configured` |
| SR-08 | Failure semantics: distinguish unreachable, incompatible protocol, SQL/constraint/busy, expired connection, uncertain commit; no blind mutation retry or transparent reconnect | `sqlite_rpc/errors.py` defines the full taxonomy; `client.py._roundtrip` raises `Unreachable` on connect/socket errors and `UncertainCommit` specifically on a timeout (not a generic error), and never auto-retries or auto-reconnects a lost transaction | `tests/test_contract.py::test_constraint_error_is_distinguishable`, `::test_sql_syntax_error_is_distinguishable`, `::test_unreachable_server_raises_unreachable`, `::test_connection_expired_after_close` |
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
   `threading` behavior with no unusual tricks), but could not be executed
   with `pytest` inside the sandbox this package was authored in (the
   sandbox blocks `sys.path` manipulation and dynamic multi-module imports
   outside its own package root). A manual round-trip of the protocol
   layer's value encode/decode logic was executed and passed; the full
   client/server socket integration suite has not yet been run anywhere.
   **Run `pytest tests/` in a normal environment before relying on this
   package.**
4. **Package size / idle resource measurement**: not yet measured (P3.4
   deliverable), since no real install/packaging step has been run outside
   this authoring environment.
