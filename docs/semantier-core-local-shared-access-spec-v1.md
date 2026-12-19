# SQLite RPC — Independent Local Shared Database Product Specification v1

Status: Proposed derived specification, 2026-12-19. Supersedes Core-level RPC at this stable document path. [Plan 3](../plans/backlog/2026-12-19-semantier-core-local-shared-access-v1.md) owns implementation. Proposed independent repository/package name: sqlite-rpc; availability and licensing to be checked. Plan 1b remains embedded with its existing SQLite adapter, without dependency on this product.

## Product outcome

A lightweight independently installable RPC adapter for sharing one native SQLite database across local execution environments. Native Windows and WSL Python clients access one WSL ext4 database without cross-filesystem database I/O or per-request wsl.exe. No Semantier, Livingware, Hermes, Core service or Governance dependency. Prefer existing qualified OSS or a thin wrapper; no reimplementation without demonstrated gap.

## Architecture

```mermaid
flowchart LR
 W[Windows application] --> A[Existing DB adapter]
 L[WSL application] --> B[Existing DB adapter]
 A --> C[sqlite-rpc client]
 B --> D[sqlite-rpc client]
 C -->|Local RPC| R
 D -->|Local RPC| R
 subgraph WSL
 R[sqlite-rpc server] --> M[Connection and transaction owner]
 M --> S[Native SQLite on ext4]
 end
```

Semantier integration is an optional connection adapter at the existing Store boundary. Native SQLite and PostgreSQL remain unchanged. RPC SQLite is an access mode, not another engine.

## Requirements and acceptance

| ID | Requirement | Observable acceptance |
| --- | --- | --- |
| SR-01 | Independent package | Clean install/run without Semantier imports; versioned artifact and license notices. |
| SR-02 | One server-owned database | Explicit configured native WSL database only; no arbitrary client paths, silent creation or local fallback. |
| SR-03 | DB-API subset | Freeze actual consumer inventory; support required connect/cursor/execute/parameter binding/fetch/commit/rollback/close, metadata, exceptions and observed methods. Publish limitations; no full PEP 249 or sqlite3 parity claim. |
| SR-04 | Interactive transactions | Logical connection maps to server SQLite connection; ordered calls across requests preserve read-your-writes, commit/rollback, isolation and native autocommit. Disconnect/lease expiry releases resources and rolls back uncommitted work. |
| SR-05 | Native cross-host access | Actual Windows and WSL Python clients write/read/update same committed records; restart reopens same DB; no UNC or /mnt/c database I/O. |
| SR-06 | Concurrent clients | Independent connections and native busy timeout; writes commit correctly or return explicit busy/conflict; no lost updates. SQLite single-writer semantics remain. |
| SR-07 | Local trust boundary | Loopback default, authentication, bounded payloads/connections, opaque session IDs, no secret logging. SQL access grants database-level authority; trusted single-user database only, no protected production/tenant DB or bypass of application authorization. |
| SR-08 | Failure semantics | Distinguish unreachable, incompatible protocol, SQL/constraint/busy errors, expired connection and uncertain commit. No blind mutation retry or transparent reconnect into lost transaction. |
| SR-09 | Minimal integration | Optional connection adapter in existing Semantier Store factory; actual supported KE round-trip across hosts; no Core rewrite, schema migration or mandatory dependency. |

## Interface and protocol

Illustrative, not implemented: `sqlite_rpc.connect("http://127.0.0.1:<port>", token=credential)` returns a connection exposing the required DB-API subset. Select transport after reviewing ws4sqlite, sqlite_rx/sqlite_server, libSQL and credible alternatives: actual source, licenses, tests, transaction semantics and dependency footprint. HTTP is a candidate, not a mandate. Preserve parameter binding and typed NULL/integer/float/text/BLOB serialization. Freeze required cursor metadata, row factories, context managers, executemany, transaction modes and PRAGMA behavior from consumer inventory. Unsupported operations fail explicitly. Restrict ATTACH, extension loading and filesystem-affecting operations; expose only justified PRAGMA behavior. SQL restrictions are defense in depth, not tenant isolation.

Respect SQLite threading rules, serialize calls within a connection, allow independent connections and bounded native lock waiting. Use bounded idle lease and cleanup. Timeout does not prove rollback or failed commit; reconcile uncertain outcomes by application read before retry. No new durable idempotency ledger. Restart invalidates connections, not committed data. Manual start/stop and explicit server configuration suffice. If localhost forwarding fails, report prerequisite; no automatic public binding or firewall changes.

## Non-goals and qualification

No Core-level RPC, new SQLite engine, PostgreSQL changes, replication, distributed consensus, multi-tenant SQL security, remote hosting, automatic service manager, scheduler, ORM, full sqlite3 emulation, new business state or production data access. No PyPI publication or public repository visibility without appropriate owner authorization; versioned repository artifact and documented install suffice.

Standalone qualification precedes integration. Use disposable native WSL fixture and actual Windows/WSL clients; compare required DB-API behavior against native sqlite3. Focus on transactions, cleanup, type fidelity, concurrent writes, restart and negative access. Measure package size and idle resources if readily available, without performance promises. Reuse existing backend qualification; only affected adapter and one actual cross-host KE witness needed for integration. Consumer inventory and OSS reuse decision remain open until source audit.
