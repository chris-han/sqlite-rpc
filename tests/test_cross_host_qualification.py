"""Cross-host qualification scaffold (P3.3).

This file documents and automates what a *real* cross-host run needs,
but the automated part here only proves the server/client work over a
real TCP loopback socket from a separate OS-level client process (not
just in-process) - it does NOT itself prove native Windows + WSL
interop, because that requires two actual operating systems and one
disposable WSL ext4 database file, which this sandboxed environment
does not have.

Run the manual cross-host procedure below on your own Windows/WSL
machine to establish SQLITE_RPC_STANDALONE_VERIFIED; do not mark that
disposition verified from this automated subprocess test alone.

Manual cross-host procedure:
  1. In WSL, create a disposable ext4-resident database:
       mkdir -p /tmp/sqlite-rpc-qual && cd /tmp/sqlite-rpc-qual
  2. In WSL, start the server bound to loopback only:
       python -m sqlite_rpc.server --database /tmp/sqlite-rpc-qual/shared.db \
         --bind-address 127.0.0.1 --bind-port 5433
     WSL2's localhost forwarding makes 127.0.0.1:5433 reachable from the
     Windows host without any firewall or public-binding change - if it
     is not reachable, that is a WSL networking prerequisite gap to
     report, not something this tool should work around automatically
     (spec: "no automatic public binding or firewall changes").
  3. On native Windows Python, run the client half of this script with
     --role writer.
  4. In WSL Python (or a second native Windows process), run the client
     half with --role reader to confirm the committed row is visible.
  5. Restart the server process; confirm a fresh connection still opens
     the same database and the previously committed row persists, and
     that connections opened before the restart are rejected as
     ConnectionExpired rather than silently reconnected.

This subprocess test below only exercises step 3-4's logic against a
same-host server, as a smoke test that the client/server pair functions
outside the pytest process boundary.
"""
from __future__ import annotations

import socket
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from sqlite_rpc.server import ServerConfig, SQLiteRpcServer


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.mark.timeout(30)
def test_separate_process_client_can_write_and_read_back(tmp_path):
    db_path = tmp_path / "crosshost.db"
    port = _free_port()
    sqlite3.connect(str(db_path)).close()  # SR-02: server refuses a missing file
    config = ServerConfig(database=str(db_path), bind_port=port)
    srv = SQLiteRpcServer(config)
    srv.start()
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    time.sleep(0.05)

    client_script = Path(__file__).parent / "_cross_process_client.py"
    try:
        writer = subprocess.run(
            [sys.executable, str(client_script), "--port", str(port), "--role", "writer"],
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert writer.returncode == 0, writer.stderr

        reader = subprocess.run(
            [sys.executable, str(client_script), "--port", str(port), "--role", "reader"],
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert reader.returncode == 0, reader.stderr
        assert "ROW:('from-writer',)" in reader.stdout
    finally:
        srv.stop()
