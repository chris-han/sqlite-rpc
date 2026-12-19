# SQLite RPC v0.1.0 qualification

Disposition: **SQLITE_RPC_STANDALONE_VERIFIED** (2026-12-19).

- Reused the independent, MIT-licensed, standard-library-only implementation at `3cd2264fbe30bdca30f234f194029876fe9f8a52`.
- Store contract gap: added connection-level execute and transaction-state feedback, with native BEGIN IMMEDIATE and non-transactional DDL outside an explicit transaction. The independent contract suite passed 41 tests after the fix.
- Actual native Windows Python 3.11.9 and WSL Linux Python 3.10.12 clients opened the released dependency-free wheel against one loopback server backed by a disposable ext4 SQLite database. The clients wrote and reopened each other's data, unauthorized access was refused, Windows waited on the WSL writer's immediate reservation, and all four rows survived a server restart. Native SQLite integrity_check was OK.
- Artifact: sqlite_rpc-0.1.0-py3-none-any.whl; SHA-256: dc9ebd1fc1572ae29a58a7af9942413754ce73d3593e537d6851681e3b7cc395. Install from the GitHub release asset with pip; no Semantier or PyPI installation is required.
- Exact supported subset: existing documented cursor and typed-parameter API plus Connection.execute and in_transaction. No managed/tenant database, cross-filesystem database IO, remote exposure, or full sqlite3/PEP 249 parity. Read existing documented failure semantics; do not blindly retry uncertain commits.
- Qualification is independent of the Semantier Store adapter and does not certify it.
