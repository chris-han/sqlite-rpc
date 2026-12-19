# Requirements traceability (SR-01 .. SR-09)

**Note on external references**: this document, and `P3_0_AUDIT.md`, cite
`semantier-core-local-shared-access-spec-v1.md` and the governing plan
document by name. Those are the user-supplied specification/plan files
that this package was built to satisfy; they live in the Semantier
repository/workspace that produced them, not inside this standalone
`sqlite-rpc` repository, and are intentionally not copied in here (this
package has zero Semantier dependency or content, per SR-01). A reviewer
checking this repository out on its own should expect those two
filenames to be absent and treat the citations as external references,
not as broken links within this repo.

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

**2026-12-19 second-pass update**: a second external audit (also a real
`pytest` run) found the first pass's own fix was incomplete: (1) the
SQLite connection was still created on the thread requesting a new
session rather than on the session's own worker thread, so every
operation raised `sqlite3.ProgrammingError` under `check_same_thread`;
(2) `stop()` called `shutdown()`/`server_close()` before closing open
client sockets or session workers, so a handler thread blocked in a
read on an open socket kept `shutdown()` waiting forever; (3) the DML/
DDL keyword matcher missed comment-prefixed and CTE-prefixed write
statements; (4) a connection reset (not just a timeout) during a commit
was still classified as `Unreachable` instead of `UncertainCommit`; (5)
the new in-memory-database test could call `stop()` without
`serve_forever()` ever having run. All five are fixed now: `_SessionWorker`
opens its own connection lazily from inside its own thread;
`SQLiteRpcServer.stop()` force-closes client sockets and session workers
before touching the TCP server, and only calls `shutdown()` if
`serve_forever()` was actually entered; statement classification is now
an allow-list of recognized read-only shapes (anything else is treated
as a write) instead of a deny-list of write keywords; and a connection
reset during a commit now also raises `UncertainCommit`. **These fixes
have likewise not yet been re-verified by a real `pytest tests/` run.**

**2026-12-19 third-pass update**: a third external audit, run after the
second pass's fixes, reported all 24 tests passing (including the new
worker-ownership, shutdown, transaction, and commit-error-classification
regressions) and found two remaining edge-case gaps in statement
classification itself: (1) `_check_restricted`'s ATTACH/DETACH/PRAGMA
patterns anchored on a bare `^\s*` prefix, which does not match a
leading `-- comment` or `/* block */` the way `_is_read_only_statement`'s
`_SQL_LEADING_TRIVIA` prefix does, so a comment-prefixed `ATTACH` passed
the restriction check and actually attached a second database; (2)
`_is_read_only_statement` treated every `PRAGMA` as read-only, but a
set-form PRAGMA (`PRAGMA user_version = 42`) mutates persistent database
state and survived `rollback()`, while a query-form PRAGMA (`PRAGMA
user_version`, no `=`) is genuinely read-only. Both are fixed now: every
restriction pattern uses the same `_SQL_LEADING_TRIVIA` leading-comment
skip, and PRAGMA is split into query-form (read-only) vs. set-form
(treated as a write) by the presence of `=`. **These two fixes have not
yet been re-verified by a real `pytest tests/` run.**

**2026-12-19 fourth-pass update**: a fourth external audit, after the
third pass's fixes, reported 24/24 passing again but found the PRAGMA
fix from the third pass was itself incomplete at the edges: (1)
`_RESTRICTED_PRAGMA_PATTERN` required literal whitespace (`\s+`) between
`PRAGMA` and the pragma name, so `PRAGMA /* gap */ temp_store_directory
= ...` (a comment in that gap) bypassed the restriction entirely; (2)
`_PRAGMA_SET_FORM_PATTERN` only recognized `name = value` and missed
SQLite's equally-valid `name(value)` function-call assignment syntax
(`PRAGMA user_version(42)`) and schema-qualified names (`PRAGMA
main.user_version = 43`), both of which mutate persistent state exactly
like the plain form and must be rollback-safe. Both patterns are now
rewritten to use `_SQL_LEADING_TRIVIA` between every token (not just at
the statement's start) and to recognize both assignment syntaxes and an
optional schema qualifier. A deliberate, documented tradeoff: `PRAGMA
name(value)` is syntactically identical whether `value` is a genuine
assignment or a query argument (e.g. `table_info(t)`), so EVERY
parenthesized PRAGMA call is now conservatively classified as a
potential write (costs one harmless extra `BEGIN`, never a correctness
bug). Verified directly against real `sqlite3` that `PRAGMA
user_version(42)`, `PRAGMA main.user_version = 43`, and `PRAGMA /* gap
*/ user_version = 44` all mutate `PRAGMA user_version` and are all
undone by this server's `BEGIN IMMEDIATE` + `rollback()` wrapping.
**This fix has not yet been re-verified by a real `pytest tests/` run.**

**2026-12-19 fifth-pass update**: a fifth external audit, after the
fourth pass's fixes, reported 33/33 passing and found two further gaps:
(1) `_ensure_write_transaction` used `BEGIN IMMEDIATE`, which grabs
SQLite's RESERVED write lock immediately - so the fourth pass's own
"conservatively treat `PRAGMA name(...)` as a write" tradeoff meant a
genuinely read-only call like `PRAGMA table_info(t)` could hold a write
lock against other connections for as long as the caller stayed in that
transaction, which is a real concurrency regression if the caller
doesn't commit promptly after a metadata read; (2) `PRAGMA
incremental_vacuum` (and the similarly-shaped `optimize`,
`wal_checkpoint`, `shrink_memory`) has a genuine persistent side effect
even with no `=` and no parenthesized argument, and the read-only
classifier let it through uncaught, so it executed outside any
transaction and could not be rolled back. Both are fixed: `BEGIN
IMMEDIATE` -> `BEGIN DEFERRED` (verified directly against real sqlite3
that this does not introduce deadlocks or lost updates under concurrent
writers, and that SQLITE_BUSY still surfaces correctly on a lock-upgrade
conflict with no automatic retry, per SR-08); and a new
`_PRAGMA_BARE_ACTION_PATTERN` allow-list of maintenance-pragma names
(`incremental_vacuum`, `optimize`, `wal_checkpoint`, `shrink_memory`)
that are treated as writes even with no `=`/`(...)` at all. `PRAGMA
quick_check`/`integrity_check` were verified to remain genuinely
read-only (a consistency scan, no mutation) and are deliberately NOT on
that list, so they do not needlessly hold even a deferred transaction
open. **This fix has not yet been re-verified by a real `pytest
tests/` run.**

**2026-12-19 sixth-pass update**: a sixth external audit, after the
fifth pass's `BEGIN IMMEDIATE` -> `BEGIN DEFERRED` fix, reported 35/35
passing and found that `DEFERRED` only narrowed the problem, it did not
remove it: `PRAGMA table_info(t)` is still classified as a potential
write by the generic "any parenthesized PRAGMA" rule, so it still opens
a transaction; if the caller holds that connection open without
committing/rolling back (e.g. while deciding what to do with schema
information just read), a second connection's write can still hit
SQLITE_BUSY against it - verified directly against real sqlite3 that
this reproduces, and that it stops reproducing once `table_info(t)` is
not wrapped in any transaction at all. Root-caused: the actual bug was
never "DEFERRED vs IMMEDIATE", it was wrapping a genuinely read-only
statement in a transaction in the first place. Fixed by adding
`_PRAGMA_QUERY_ONLY_ARG_NAMES`, an explicit allow-list of pragma names
(from SQLite's own pragma reference) whose parenthesized argument is
ALWAYS a query target and never an assigned value - `table_info`,
`table_xinfo`, `index_info`, `index_xinfo`, `index_list`,
`foreign_key_list`, `foreign_key_check`, `quick_check`,
`integrity_check`, `function_list`, `module_list`, `pragma_list`,
`collation_list`, `database_list`, `compile_options` - checked before
the generic set-form pattern, so only pragma names NOT on this list
still fall back to the conservative "any parens = write" rule. As a
side effect this also fixed an un-reported related gap: a
schema-qualified or limit-argument diagnostic pragma (`PRAGMA
main.integrity_check`, `PRAGMA quick_check(10)`) was previously
misclassified as a write by the same generic parenthesized-form rule.
**This fix has not yet been re-verified by a real `pytest tests/` run.**

**2026-12-19 seventh-pass update**: a seventh external audit, after the
sixth pass's query-only-argument allow-list fix, reported 37/37 passing
and found that every pattern in this file assumed a pragma/schema name
is always a bare `\w+` token - but SQLite accepts THREE quoted
identifier forms (`"name"`, `` `name` ``, `[name]`) for any identifier,
including pragma names. Verified directly: `PRAGMA "temp_store_directory"
= '/tmp'` passed the restriction check unflagged and actually changed
the setting; `PRAGMA "user_version" = 42` was classified read-only and
mutated persistent state outside any transaction; a quoted
`"incremental_vacuum"` had the same gap. Fixed by introducing `_IDENT`
(a generic identifier token matching bare-or-any-quoted-form, used for
schema-qualifier and arbitrary-name positions) and `_quoted_name_pattern`
(building a bare-or-quoted alternation for each specific name in a
closed list - the restricted-pragma names, the query-only-argument
names, and the bare-action names) - every pattern in this file now
recognizes all three quoting styles, not just the bare form.

This surfaced a genuine regex pitfall worth recording: the bare form
needs a trailing `\b` to avoid matching as a prefix of a longer
identifier, but a quoted form must NOT get that same trailing `\b` -
its closing delimiter (`"`, `` ` ``, `]`) is itself a non-word
character, so `\b` immediately after it is never satisfied (both sides
of that position are non-word), which silently made every quoted-form
alternative fail to match at all during this fix's first attempt. The
boundary handling is now per-alternative, inside `_quoted_name_pattern`
itself, rather than appended once outside the whole alternation.

This round's fixes were reproduced and verified against hand-extracted
copies of the actual, current `_is_read_only_statement` and
`_check_restricted` source (not a possibly-stale cached helper) before
being written back into `server.py`. **This fix has not yet been
re-verified by a real `pytest tests/` run.**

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
