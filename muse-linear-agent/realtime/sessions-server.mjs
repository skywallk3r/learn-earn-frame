// Live query over the bridge's real queue table — server side (trusted).
//
// Seals: SELECT session_id, action, status, received_at FROM agent_sessions
// `prompt` is deliberately NOT selected — a queue dashboard/watcher does not
// need the prompt text, and a sealed query should only expose what's needed.
// Authorisation note (per neon-realtime skill): in production this endpoint
// must sit behind the bridge's auth (BRIDGE_SECRET) — locally it binds
// 127.0.0.1 only. Do not deploy it open.
//
// Run from the app root:  node --env-file=.env.local realtime/sessions-server.mjs
import { createServer } from "node:http";
import { createRealtime, rawSql } from "@neon/realtime/server";

const dbName = new URL(process.env.DATABASE_URL).pathname.slice(1);
const realtime = createRealtime({ secret: process.env.NEON_REALTIME_SECRET, db: dbName });

export const sessionsQuery = () =>
  rawSql(
    "SELECT session_id, action, status, received_at FROM agent_sessions ORDER BY received_at DESC LIMIT 50",
    []
  );

const server = createServer(async (req, res) => {
  if (req.method === "POST" && req.url === "/agent-sessions/live") {
    const sealed = await realtime.seal({ query: sessionsQuery() });
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify(sealed));
    return;
  }
  res.writeHead(404, { "content-type": "application/json" });
  res.end(JSON.stringify({ error: "not found" }));
});

const port = Number(process.env.REALTIME_SESSIONS_PORT || 8793);
server.listen(port, "127.0.0.1", () => console.log(`sessions server listening on 127.0.0.1:${port}`));
