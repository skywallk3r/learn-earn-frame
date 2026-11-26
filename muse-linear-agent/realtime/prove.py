#!/usr/bin/env python3
"""Driver for the Realtime proof.

  prove.py setup          create the live_events table (PK, no RLS),
                          clear it, insert one seed row
  prove.py insert <body>  insert one row — the 'real change' the
                          subscriber should receive live

Reads DATABASE_URL from ../.env.local (parsed as data, never sourced).
"""
import sys
from pathlib import Path

import psycopg

ENV_FILE = Path(__file__).resolve().parent.parent / ".env.local"


def database_url() -> str:
    for line in ENV_FILE.read_text().splitlines():
        if line.startswith("DATABASE_URL="):
            value = line.split("=", 1)[1].strip()
            if len(value) >= 2 and value.startswith('"') and value.endswith('"'):
                value = value[1:-1]  # neon env pull writes quoted values
            return value
    raise SystemExit("DATABASE_URL not found in .env.local")


def main() -> None:
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    with psycopg.connect(database_url()) as conn, conn.cursor() as cur:
        if cmd == "setup":
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS live_events (
                    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                    body TEXT NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
                )
                """
            )
            cur.execute("TRUNCATE live_events RESTART IDENTITY")
            cur.execute(
                "INSERT INTO live_events (body) VALUES (%s)",
                ("seed row — present before subscribe",),
            )
            conn.commit()
            print("setup done: table ready, seed row inserted")
        elif cmd == "insert" and len(sys.argv) > 2:
            cur.execute("INSERT INTO live_events (body) VALUES (%s)", (sys.argv[2],))
            conn.commit()
            print(f"inserted: {sys.argv[2]}")
        else:
            raise SystemExit("usage: prove.py setup | insert <body>")


if __name__ == "__main__":
    main()
