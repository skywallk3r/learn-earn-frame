# muse-linear-realtime

Neon Realtime companion service for the deployed Linear bridge
(`muse-linear-agent`, Python on Render). Sealing live queries requires the
`@neon/realtime` server SDK, which the Python bridge cannot do, so this
small Node service shares the bridge's Neon database (hug-bunter) and its
`BRIDGE_SECRET` and provides:

- `GET /health` — public status.
- `POST /agent-sessions/live` — BRIDGE_SECRET-gated; returns a sealed live
  query over `agent_sessions` (`session_id, action, status, received_at`;
  `prompt` deliberately excluded) for programmatic clients.
- `GET /` — a live dashboard page. The operator types the bridge secret
  (kept in sessionStorage, sent only to this service); the page streams
  snapshots from `/agent-sessions/stream`.
- `GET /agent-sessions/stream` — BRIDGE_SECRET-gated SSE. The server
  subscribes server-side (`realtime.subscribe()`, auto-renewing) and
  forwards snapshots, so browsers never see `NEON_REALTIME_SECRET` or a
  sealed query.

Render service: `muse-linear-realtime`, runtime node, repo
skywallk3r/learn-earn-frame (main), build
`npm install --prefix muse-linear-agent/realtime-service`, start
`node muse-linear-agent/realtime-service/server.mjs`.
Env: `DATABASE_URL`, `NEON_REALTIME_URL`, `NEON_REALTIME_SECRET`,
`BRIDGE_SECRET` (same values as the bridge / Neon project hug-bunter).

The bridge links here: `GET /live` on muse-linear-agent redirects to this
service when `REALTIME_DASHBOARD_URL` is set on the bridge.
