// Realtime demo — server side (trusted code).
//
// Defines the live query over `live_events` and seals it with
// NEON_REALTIME_SECRET. Clients can subscribe to the sealed query but
// cannot read or change its SQL. Mirrors the neon-realtime skill's
// endpoint pattern: POST /live-events/live -> SealedLiveQuery JSON.
//
// Run from the app root:  node --env-file=.env.local realtime/server.mjs
import { createServer } from "node:http";
import { createRealtime, rawSql } from "@neon/realtime/server";

const dbName = new URL(process.env.DATABASE_URL).pathname.slice(1);

const realtime = createRealtime({
  secret: process.env.NEON_REALTIME_SECRET,
  db: dbName,
});

// One live query: the 50 most recent events. Read-only, deterministic,
// primary-keyed table (see prove.py for the DDL).
export const liveEventsQuery = () =>
  rawSql(
    "SELECT id, body, created_at FROM live_events ORDER BY id DESC LIMIT 50",
    []
  );

const server = createServer(async (req, res) => {
  if (req.method === "POST" && req.url === "/live-events/live") {
    const sealed = await realtime.seal({ query: liveEventsQuery() });
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify(sealed));
    return;
  }
  res.writeHead(404, { "content-type": "application/json" });
  res.end(JSON.stringify({ error: "not found" }));
});

const port = Number(process.env.REALTIME_DEMO_PORT || 8791);
server.listen(port, "127.0.0.1", () => {
  console.log(`realtime demo server listening on 127.0.0.1:${port}`);
});
