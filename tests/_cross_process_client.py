"""Separate-OS-process client used by test_cross_host_qualification.py,
and reusable standalone for the manual native-Windows/WSL procedure
documented there. Deliberately has no pytest dependency so it runs as a
plain script under any Python 3.10+, on Windows or WSL.
"""
from __future__ import annotations

import argparse
import sys

sys.path.insert(0, str(__import__("pathlib").Path(__file__).resolve().parents[1]))

import sqlite_rpc  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--role", choices=["writer", "reader"], required=True)
    args = parser.parse_args()

    url = f"sqlite-rpc://{args.host}:{args.port}"
    with sqlite_rpc.connect(url) as conn:
        cur = conn.cursor()
        if args.role == "writer":
            cur.execute("CREATE TABLE IF NOT EXISTS crosshost (v TEXT)")
            cur.execute("INSERT INTO crosshost (v) VALUES (?)", ("from-writer",))
            conn.commit()
            print("WROTE:ok")
        else:
            cur.execute("SELECT v FROM crosshost ORDER BY rowid DESC LIMIT 1")
            row = cur.fetchone()
            print(f"ROW:{row!r}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
