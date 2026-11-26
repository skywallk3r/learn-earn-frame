# Realtime demo

A minimal Neon Realtime live query, built per the neon-realtime skill:

- **Table** — `live_events(id BIGINT IDENTITY PRIMARY KEY, body TEXT, created_at TIMESTAMPTZ)`.
  A primary key is all Realtime needs; RLS stays off. DDL lives in `prove.py`.
- **Server** — `server.mjs` (trusted code) defines the query with `rawSql`
  and seals it with `NEON_REALTIME_SECRET`; `POST /live-events/live`
  returns the sealed query. Clients can't read or change the SQL.
- **Client** — `client.mjs` fetches the sealed query and subscribes with
  `@neon/realtime/client`, printing every snapshot. It renews the sealed
  query before expiry (~60s lifetime).

## Run it

From the app root (`~/workspace/muse-linear-agent`), with `.env.local`
populated by `neon env pull --service postgres --service realtime`:

```bash
.venv/bin/python realtime/prove.py setup          # table + seed row
node --env-file=.env.local realtime/server.mjs     # terminal 1
node --env-file=.env.local realtime/client.mjs     # terminal 2
.venv/bin/python realtime/prove.py insert "hello"  # watch terminal 2
```

Verified 2026-11-25: subscriber went `live` with the seed row, then
received an inserted row in a new snapshot ~2s after the insert.

## Live queue query (added 2026-11-26)

A live query over the bridge's real table, not a demo table:

- **Query** — `SELECT session_id, action, status, received_at FROM agent_sessions ORDER BY received_at DESC LIMIT 50`. `prompt` is deliberately excluded.
- **Server** — `sessions-server.mjs` seals it; `POST /agent-sessions/live` on 127.0.0.1:8793. In production this endpoint must sit behind the bridge's auth (BRIDGE_SECRET) — do not deploy it open.
- **Client** — `sessions-client.mjs` subscribes and prints snapshots. This is the reactive replacement for polling `/queue` on the 10-minute cron: a watcher can react the moment a session lands.
- **Run** — from the app root: `node --env-file=.env.local realtime/sessions-server.mjs`, then `node --env-file=.env.local realtime/sessions-client.mjs`.

Verified 2026-11-26: initial snapshot `rows=[]`; after inserting a
`status='test'` session via `neon psql`, the subscriber received it in a
new snapshot within seconds; after deleting it, the subscriber received
`rows=[]` again. Test row cleaned up; table left empty. Local only —
not pushed to GitHub/Render.
