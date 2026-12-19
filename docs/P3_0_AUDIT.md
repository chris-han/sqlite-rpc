# P3.0 — Reuse and Contract Audit

Date: 2026-12-19. Scope: Plan 3 work package P3.0, from the governing plan
document `2026-12-19-semantier-core-local-shared-access-v1.md`. That plan
(and the product specification it implements) live in the Semantier
workspace that produced them, not in this standalone `sqlite-rpc`
repository — they are referenced here by name only. A checkout of this
repository on its own will not contain those files; that is expected, not
a broken link.

## Existing Semantier SQLite adapter

**Not auditable from this environment.** This audit was produced without
access to the Semantier repository referenced by the plan's `spec_sources`
(`AGENTS.md`, `docs/canonical/architecture.md`,
`docs/adr/ADR-0049-semantier-core-governance-responsibility-separation.md`).
No such repository was reachable from the tool/session that produced this
package, and none was found in locally indexed files or connected spaces.

**Action required before P3.5 (minimal integration) can proceed**: inspect
the existing Store adapter's call inventory (which `sqlite3` DB-API surface
it actually exercises), its real transaction/row/error semantics, and its
test suite, then diff that inventory against what `sqlite_rpc.client`
exposes (see `REQUIREMENTS_TRACEABILITY.md`). This package was built to the
*product specification's* declared SR-01..SR-09, not to the existing
adapter's exact call shape, because the latter was unavailable. Treat the
DB-API subset implemented here as a provisional freeze, not the final one
required by SR-03's "freeze actual consumer inventory" language.

## OSS / alternative transport audit

| Candidate | Source checked | License | Tests/activity signal | Verdict |
|---|---|---|---|---|
| **ws4sqlite** (Go) / **sqliterg** (Rust rewrite) | `github.com/proofrock/ws4sqlite`, `github.com/proofrock/sqliterg` | BSD-style permissive license | Active project with versioned releases, Docker images, JVM/Go client libraries | Rejected as the core transport: server implementation is Go/Rust, not Python, so adopting it as "the" independent package would mean either shipping a foreign-language binary or writing a thin Python wrapper process around it. Either path adds more integration surface than building a minimal native-Python transport. Does satisfy "REST/JSON over HTTP" as a protocol *idea*, which validated HTTP-over-JSON as a reasonable framing choice even though this package ultimately uses a simpler length-prefixed JSON-over-TCP framing instead of full HTTP, to avoid pulling in an HTTP server dependency for a loopback-only, single-tenant use case. |
| **libSQL / sqld** (Turso) | `github.com/tursodatabase/libsql`, PyPI `libsql-client` | MIT | Actively maintained, backed by a company (Turso), multi-language clients | Rejected outright: it is a fork of SQLite itself (a distinct engine/distribution), which the product spec's non-goals explicitly excludes ("no new SQLite engine... no reimplementation without demonstrated gap" is about *this* adapter, but adopting a full engine fork is a much larger architectural commitment than the spec's "access mode, not another engine" framing allows). |
| **sqlite_rx** (`aosingh/sqlite_rx`) | `github.com/aosingh/sqlite_rx`, PyPI `sqlite-rx` | MIT (2022, Abhishek Singh & Contributors) | Pure-Python client/server, ZeroMQ transport + msgpack serialization, Tornado event loop server, Docker support, ZAP auth + CurveZMQ encryption built in | **Closest candidate.** Satisfies "Python client/server package" (SR-01) and "non-engine access mode" directly. However: (1) its client API is `client.execute(query) -> {'error': ..., 'items': [...]}`, not a PEP 249 cursor/fetch model, so SR-03's DB-API subset and SR-04's interactive-transaction semantics are not exposed as-is; (2) its documented examples do not show the SR-08 failure-class taxonomy (unreachable vs. protocol-incompatible vs. SQL/busy vs. expired vs. uncertain-commit) this spec requires; (3) adopting it pulls in `pyzmq` and `msgpack` as non-stdlib dependencies. A wrapping adapter layer to bridge these gaps would be comparable in size to a minimal from-scratch transport. |

## Decision

**Build a minimal, zero-dependency, stdlib-only transport** (length-prefixed
JSON frames over TCP) rather than wrap `sqlite_rx` or any of the above. This
is the "smallest missing implementation" path given:

1. None of the audited candidates expose the exact DB-API-subset +
   failure-taxonomy contract the product specification requires without a
   non-trivial wrapping layer.
2. A stdlib-only implementation has zero supply-chain/licensing surface to
   track beyond this package's own MIT license, and is trivially auditable
   end-to-end (two files: `protocol.py`, ~200 lines; `server.py`, ~350
   lines).
3. `sqlite_rx`'s ZeroMQ+msgpack transport is real engineering that this
   decision deliberately does not reuse; if a future need (e.g. sustained
   high-concurrency throughput beyond what a Tornado/threading comparison
   would clarify) demonstrates a gap this minimal transport cannot meet,
   revisit `sqlite_rx` or a similar library at that point rather than
   pre-optimizing now.

This decision is reusable/reversible: `sqlite_rpc.client`'s public surface
(`connect`, `Connection`, `Cursor`) is the contract application code
depends on, not the wire format, so the transport could be swapped later
without changing callers.

## Repository and package naming

Proposed name `sqlite-rpc` (PyPI-style) / `sqlite_rpc` (import name) checked
for obvious collision: PyPI already hosts an unrelated `sqlite-rx` package
(different name, close enough to warrant noting) and the import name
`sqlite_rpc` was not found to collide with any current PyPI package at the
time of this audit. **Owner/visibility check still required** before any
public registration: this package has not been published anywhere; per the
product spec's non-goals, no PyPI/public-repository visibility should be
requested without separate authorization.
