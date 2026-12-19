---
plan_id: 2026-12-19-semantier-core-local-shared-access-v1
plan_governance: governed
status: draft
lifecycle: backlog
priority: P2
implementation_authority: false
created_at: 2026-12-19
activated_at: null
completed_at: null
terminal_disposition: null
current_phase: DESIGN_ONLY
execution_skill: livingware-engineer/executing-plans
execution_workspace_mode: isolated_worktree
integration_target: main
architecture_fitness_required: true
enterprise_architecture_ref: docs/research/2026-09-26-semantier-enterprise-architecture-research-roadmap-v1.md
spec_sources:
  - AGENTS.md
  - docs/canonical/architecture.md
  - docs/adr/ADR-0049-semantier-core-governance-responsibility-separation.md
  - docs/derived/semantier-core-local-shared-access-spec-v1.md
spec_updates: []
implementation_evidence: []
verification: []
---

# Plan 3 — Independent SQLite RPC and Minimal Semantier Integration

**DRAFT / BACKLOG / NOT ACTIVATED.** Separate owner selection required. Plan 1b retains priority and uses existing native SQLite adapter. Standalone development does not require Plan 1b or Plan 2; integration requires accepted Plan 1 CLI and non-overlapping mutation ownership.

## Goal and terminal dispositions

**SQLITE_RPC_STANDALONE_VERIFIED**: independently installable versioned package in separate repository, satisfying SR-01–08 of [product specification](../../derived/semantier-core-local-shared-access-spec-v1.md), actual Windows/WSL clients and native SQLite transaction compatibility. **SEMANTIER_SQLITE_RPC_ADAPTER_VERIFIED**: final integrated goal, additionally SR-09 via minimal optional existing Store adapter and actual cross-host KE reuse. Standalone success remains valid if integration is PARTIAL/BLOCKED; report exact gap and resume condition. No production effects.

## Work packages

| ID | Deliverable and acceptance | Requires |
| --- | --- | --- |
| P3.0 — Reuse and contract audit | Inspect existing SQLite adapter call inventory, actual transaction/row/error semantics and qualified tests; inspect ws4sqlite, sqlite_rx/sqlite_server, libSQL and alternatives source/license/test evidence. Compare reuse, thin wrapper, or smallest missing implementation. Freeze required DB-API subset and cross-host fixture. Check repo/package naming and owner visibility before creation. | Separate activation; existing adapter source |
| P3.1 — Independent repository/package | Create separately authorized repo (proposed sqlite-rpc), versioned Python client/server package, license/provenance and minimal install/start docs. Reuse qualified OSS where possible. Implement only missing transport, parameter/type encoding, connection ownership, transaction/lease cleanup, authentication and bounded error semantics. No Semantier dependency. | P3.0 |
| P3.2 — Contract qualification | Compare required DB-API behavior to native sqlite3: parameters/types, metadata, cursor lifecycle, interactive transactions, rollback, autocommit, isolation, busy/conflict, disconnect cleanup, expired connection and uncertain commit. Reject unauthorized access and prohibited filesystem operations. Use focused tests for successful implementation, not abandoned attempts. | P3.1 |
| P3.3 — Cross-host qualification | Actual native Windows and WSL Python clients against one disposable WSL ext4 database; bidirectional writes/reads, concurrent independent writes, restart, no local fallback or cross-filesystem DB I/O. Verify actual localhost connectivity; no firewall changes or public binding. | P3.2 |
| P3.4 — Independent delivery | Publish versioned repository artifact and installation instructions; verify clean install without Semantier. Record supported subset, known limitations, license and exact revision; measure size/idle resources if readily available. No PyPI/public visibility without authorization. Establish SQLITE_RPC_STANDALONE_VERIFIED. | P3.3 |
| P3.5 — Minimal integration | After accepted Plan 1, add optional RPC connection mode at existing Store factory; preserve native SQLite/PG behavior and authority. Use pinned standalone artifact, actual Windows/WSL Codex KE round-trip through installed CLI/Livingware, same database and project identity. Inherit unaffected backend evidence; verify only changed adapter and cross-host witness. Establish SEMANTIER_SQLITE_RPC_ADAPTER_VERIFIED and safely integrate both repositories. | P3.4, Plan 1 accepted, non-overlapping mutation ownership |

No new Core service, business logic, database engine, schema migration, scheduler or governance changes. No duplicate state. If existing OSS satisfies the contract, independent repo may be a thin integration/distribution wrapper rather than a fork. Preserve independent artifact even if Semantier integration is deferred. No separate executor for subpackages; one accountable owner when activated.

## Architecture Fit

```yaml
original_useful_result: "Independent SQLite RPC package and minimal optional Store adapter allow native Windows and WSL to share one WSL SQLite database."
data_scope: MIXED
consequence: development_only
applicable_principles: "Native reuse; ADR-0049 Core independence; existing Store and semantic authority; minimal transport."
existing_security_boundary: "Trusted local single-user database only; existing application authority unchanged; no protected production database or public network exposure."
new_blocking_gate: NONE
necessity_evidence: NOT_REQUIRED
smaller_compliant_path: "Reuse existing qualified SQLite RPC implementation or thin wrapper; integrate only at existing connection factory."
observed_architecture_delta: "Cross-filesystem IO undesirable; DB-API compatibility and actual cross-host transport unverified."
architecture_decision: EXISTING_DECISION
adr_ref: docs/adr/ADR-0049-semantier-core-governance-responsibility-separation.md
disposition: NARROW_SCOPE
next_user_visible_verification: "Independent Windows/WSL SQLite RPC transaction and persistence witness, then actual Semantier KE reuse."
```

No Plan 1b or Plan 2 scope expansion or dependency. Reuse valid database and CLI evidence; no additional backend campaign.
