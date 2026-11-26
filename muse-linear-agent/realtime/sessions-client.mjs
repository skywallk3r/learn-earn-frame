// Live query over agent_sessions — client side.
// Subscribes to the sealed query and prints every snapshot. This is the
// reactive replacement for polling /queue: a watcher using this can react
// the moment a session lands, instead of on a 10-minute cron tick.
//
// Run from the app root:  node --env-file=.env.local realtime/sessions-client.mjs
import { createRealtimeClient } from "@neon/realtime/client";

const port = Number(process.env.REALTIME_SESSIONS_PORT || 8793);
async function fetchSealed() {
  const res = await fetch(`http://127.0.0.1:${port}/agent-sessions/live`, { method: "POST" });
  if (!res.ok) throw new Error(`seal fetch failed: ${res.status}`);
  return res.json();
}

const client = createRealtimeClient({ url: process.env.NEON_REALTIME_URL });
const sealed = await fetchSealed();
const subscription = client.subscribe(sealed);

subscription.onStateChange((s) => console.log(`STATE ${s.status}${s.error ? " " + s.error.message : ""}`));
subscription.onChange((snap) => {
  const rows = (snap.data ?? []).map((r) => ({
    session_id: r.session_id, action: r.action, status: r.status,
    received_at: typeof r.received_at === "number" ? new Date(r.received_at * 1000).toISOString() : String(r.received_at),
  }));
  console.log(`SNAPSHOT status=${snap.status} rows=${JSON.stringify(rows)}`);
});

let stopped = false;
(async () => {
  let delay = Math.max(1000, sealed.expiresAt - Date.now() - 10000);
  while (!stopped) {
    await new Promise((r) => setTimeout(r, delay));
    if (stopped) break;
    try { const next = await fetchSealed(); await subscription.renew(next); console.log("RENEWED"); delay = Math.max(1000, next.expiresAt - Date.now() - 10000); }
    catch (e) { console.log(`RENEW FAILED ${e.message}`); delay = 1000; }
  }
})();
process.once("SIGTERM", () => { stopped = true; subscription.unsubscribe(); client.close(); process.exit(0); });
