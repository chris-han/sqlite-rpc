# sqlite-rpc

Independent, minimal Python client/server RPC adapter for sharing **one**
native SQLite database across local execution environments — e.g. a native
Windows Python process and a WSL Python process both talking to the same
SQLite file that physically lives on the WSL ext4 filesystem, without either
side doing cross-filesystem database I/O (no `/mnt/c/...` database access
from WSL, no UNC-path database access from Windows) and without shelling out
to `wsl.exe` per request.

No dependency on Semantier, Livingware, Hermes, Core service, or Governance.
Zero third-party dependencies — stdlib only (`sqlite3`, `socketserver`,
`socket`, `json`, `threading`).

Status: [v0.1.0 is released and independently qualified for native Windows/WSL local use](https://github.com/chris-han/sqlite-rpc/releases/tag/v0.1.0). See [the qualification record](docs/QUALIFICATION-v0.1.0.md). Not published to PyPI.

## Why not just use an existing OSS project?

Audited before writing this (P3.0):

| Candidate | Verdict |
|---|---|
| **ws4sqlite** / its Rust rewrite `sqliterg` | Server is a Go/Rust binary, not a Python package — doesn't satisfy "independent Python client/server package" (SR-01) without wrapping a foreign-language process. |
| **libSQL / sqld** (Turso) | Is a fork of SQLite itself — a new database engine/distribution platform, which the governing spec's non-goals explicitly excludes ("no new SQLite engine"). |
| **sqlite_rx** (`aosingh/sqlite_rx`, MIT) | Closest fit: pure Python client/server, MIT licensed. But its wire API is execute-then-get-result over ZeroMQ/msgpack, not a PEP 249-shaped cursor model, and its error payload does not distinguish the failure classes this spec requires (SR-08). Adopting it as-is would still require a wrapping layer for SR-03/04/08; the dependency (pyzmq, msgpack) also adds a non-stdlib footprint this minimal package avoids. |

Given the required adapter layer was comparable in size to the wrapped
transport itself, and a zero-dependency implementation is simpler to audit
and install than wrapping ZeroMQ, this package implements its own minimal
TCP+JSON transport rather than wrapping `sqlite_rx`. This is recorded as a
reuse/build decision, not an assumption — revisit if a future need
(e.g. performance at higher concurrency) justifies the dependency.

## What this is not

No new SQLite engine, no PostgreSQL changes, no replication, no distributed
consensus, no multi-tenant SQL security boundary, no remote hosting beyond
loopback, no automatic service manager/scheduler, no ORM, no full `sqlite3`
parity claim, no new business state. See the product specification's
"Non-goals and qualification" section.

## Install

```bash
pip install -e .          # editable install from this repository
    # or install the independently qualified wheel:
    pip install https://github.com/chris-han/sqlite-rpc/releases/download/v0.1.0/sqlite_rpc-0.1.0-py3-none-any.whl
```

Requires Python 3.10+. No runtime dependencies.

## Quick start

Server (run once, on the host that owns the database file — e.g. inside WSL):
the database file must already exist (`sqlite-rpc` refuses to silently
create one, SR-02) — create it with `sqlite3 /path/to/shared.db 'VACUUM;'`
or any schema-init step you control before starting the server.

```bash
python -m sqlite_rpc.server --database /path/to/shared.db --bind-address 127.0.0.1 --bind-port 5433
```

or programmatically:

```python
from sqlite_rpc.server import ServerConfig, SQLiteRpcServer

server = SQLiteRpcServer(ServerConfig(database="/path/to/shared.db"))
server.start()
server.serve_forever()
```

Client (run from native Windows Python, WSL Python, or any other local
process that can reach the server's loopback/forwarded port):

```python
import sqlite_rpc

with sqlite_rpc.connect("sqlite-rpc://127.0.0.1:5433") as conn:
    cur = conn.cursor()
    cur.execute("CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY, v TEXT)")
    cur.execute("INSERT INTO t (v) VALUES (?)", ("hello",))
    conn.commit()

    cur.execute("SELECT v FROM t WHERE id = 1")
    print(cur.fetchone())
```

## Supported DB-API-shaped subset (SR-03)

- `connect(url, token=None)` → `Connection`
- `Connection.cursor()`, `.commit()`, `.rollback()`, `.close()`, context manager
- `Cursor.execute(sql, params=None)`, `.executemany(sql, seq_of_params)`
- `Cursor.fetchone()`, `.fetchmany(size)`, `.fetchall()`, iteration
- `Cursor.description`, `.rowcount`, `.lastrowid`
- Parameter binding: positional (sequence) and named (mapping); typed
  NULL / INTEGER / REAL / TEXT / BLOB preserved exactly (bool round-trips
  as Python bool, stored as SQLite 0/1 integer, matching sqlite3's own
  behavior)

**Not supported** (explicit `NotImplementedError`/absence, not a silent
no-op): user-defined functions/aggregates, BLOB incremental I/O, backup
API, custom row factories (rows are always plain tuples), `ATTACH`,
extension loading, filesystem-affecting `PRAGMA`s.

## Failure semantics (SR-08)

All client-visible errors are one of the classes in `sqlite_rpc.errors`:
`Unreachable`, `ProtocolIncompatible`, `SqlError` (and its subclass
`ConstraintError`, and `BusyError`), `ConnectionExpired` (and its subclass
`UncommittedTransactionLost`), `UncertainCommit`, `AuthenticationError`,
`PayloadTooLarge`, `TooManyConnections`, `RestrictedOperation`.

**No class here triggers an automatic retry.** In particular,
`UncertainCommit` means exactly what it says: the client sent a COMMIT and
cannot tell whether the server applied it before the connection was lost.
Blindly re-sending the same mutation after this error can double-apply it.
The caller must reconnect and read application state to decide what to do
next — this library does not do that reconciliation for you.

## Local trust boundary (SR-07)

- Binds to loopback (`127.0.0.1`) by default; the CLI warns (but does not
  block) if given a non-loopback bind address, and makes no automatic
  firewall or public-binding changes.
- Optional bearer-token authentication (`--auth-token` / `token=` kwarg).
  No token configured = no authentication (explicit opt-in required for a
  security boundary, matching "trusted local single-user database only").
- Bounded frame size (default 64 MiB) and bounded connection count
  (default 32), both configurable.
- SQL access over this protocol grants full database-level authority to
  whoever can connect — this is **not** a multi-tenant security boundary;
  restricting `ATTACH`/extension-loading/filesystem PRAGMAs is defense in
  depth, not tenant isolation (per the product spec).

## Running the test suite

```bash
pip install -e ".[dev]"
pytest tests/
```

`tests/test_contract.py` is the P3.2 contract-qualification suite (types,
transactions, rollback, constraint/busy errors, idle-lease cleanup,
concurrent writers, connection-count bound, auth). It runs fully
same-host/same-process and needs no special setup.

`tests/test_cross_host_qualification.py` is a smoke test that the
client/server pair works across a real OS process boundary on one host; it
documents (but cannot itself execute, since it needs two actual operating
systems) the manual native-Windows + WSL procedure required for
`SQLITE_RPC_STANDALONE_VERIFIED`. See the docstring at the top of that file
for the exact steps.

## Repository layout

```
sqlite_rpc/
  __init__.py     public API surface
  errors.py       SR-08 failure-semantics taxonomy
  protocol.py     wire framing + typed value (de)serialization
  server.py       SQLiteRpcServer (single DB owner, session/lease mgmt)
  client.py       connect() + DB-API-shaped Connection/Cursor
tests/
  test_contract.py                  P3.2 contract qualification
  test_cross_host_qualification.py  P3.3 cross-host qualification (+ manual steps)
  _cross_process_client.py          helper used by both the automated smoke
                                     test and the manual cross-host procedure
docs/
  P3_0_AUDIT.md                     reuse-vs-build decision record
  REQUIREMENTS_TRACEABILITY.md      SR-01..SR-09 -> implementation mapping
```

## Status against the product specification's requirements (summary)

See `docs/REQUIREMENTS_TRACEABILITY.md` for the full SR-01..SR-09 mapping.
In short: SR-01 through SR-08 are implemented and covered by
`tests/test_contract.py` (pending a real pytest run in an unrestricted
environment — see that file's notes). SR-09 (minimal Semantier Store
adapter integration) is explicitly **out of scope for this package** per
the governing plan, which gates it on "Plan 1 accepted" and non-overlapping
mutation ownership; nothing here imports or depends on Semantier.

## License

MIT. See `LICENSE`.
