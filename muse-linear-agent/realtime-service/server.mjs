// muse-linear-realtime — Neon Realtime wiring for the deployed Linear bridge.
//
// The bridge (Python, muse-linear-agent on Render) cannot seal live queries:
// sealing is a capability issued by the @neon/realtime server SDK. This Node
// service is its realtime companion. It shares the bridge's Neon database
// (hug-bunter) and its BRIDGE_SECRET, and provides:
//
//   GET  /health              public: {ok, service, realtime configured}
//   POST /agent-sessions/live BRIDGE_SECRET-gated: returns a sealed live query
//                             over agent_sessions (session_id, action, status,
//                             received_at — prompt deliberately excluded), for
//                             programmatic clients (e.g. Muse's watcher).
//   GET  /                    dashboard page (no data in the page itself)
//   GET  /agent-sessions/stream
//                             BRIDGE_SECRET-gated (x-bridge-secret header):
//                             this server subscribes server-side via
//                             realtime.subscribe() and forwards snapshots as
//                             Server-Sent Events. The dashboard fetches this
//                             with the secret the operator types in — the
//                             secret is never embedded in the page or stored
//                             server-side, and the realtime secret never
//                             leaves this service.
//
// Env: DATABASE_URL, NEON_REALTIME_URL, NEON_REALTIME_SECRET, BRIDGE_SECRET,
// PORT (Render-supplied).
import { createServer } from "node:http";
import { timingSafeEqual } from "node:crypto";
import { createRealtime, rawSql } from "@neon/realtime/server";
import { createRealtimeClient } from "@neon/realtime/client";

const PORT = Number(process.env.PORT || 8793);
const BRIDGE_SECRET = process.env.BRIDGE_SECRET || "";
const configured = Boolean(
  process.env.DATABASE_URL && process.env.NEON_REALTIME_URL && process.env.NEON_REALTIME_SECRET && BRIDGE_SECRET
);

// Seal-only server object (no url): issues capabilities, never subscribes.
// The shared stream subscription uses the client SDK instead of the direct
// server subscription: the direct server's `ws`-package WebSocket ignores
// proxy env vars, which hangs behind egress proxies, while the client's
// WebSocket connects in both environments. Verified locally 2026-11-26.
let realtime = null;
let rtClient = null;
if (configured) {
  const dbName = new URL(process.env.DATABASE_URL).pathname.slice(1);
  realtime = createRealtime({
    secret: process.env.NEON_REALTIME_SECRET,
    db: dbName,
  });
  rtClient = createRealtimeClient({ url: process.env.NEON_REALTIME_URL });
}

export const sessionsQuery = () =>
  rawSql(
    "SELECT session_id, action, status, received_at FROM agent_sessions ORDER BY received_at DESC LIMIT 50",
    []
  );

function authed(req) {
  if (!BRIDGE_SECRET) return false;
  const given =
    req.headers["x-bridge-secret"] ||
    (req.headers.authorization || "").replace(/^Bearer\s+/i, "");
  const a = Buffer.from(String(given));
  const b = Buffer.from(BRIDGE_SECRET);
  return a.length === b.length && timingSafeEqual(a, b);
}

function json(res, code, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(code, { "content-type": "application/json", "content-length": Buffer.byteLength(body) });
  res.end(body);
}

function rowOut(r) {
  return {
    session_id: r.session_id,
    action: r.action,
    status: r.status,
    received_at:
      typeof r.received_at === "number" ? new Date(r.received_at * 1000).toISOString() : String(r.received_at),
  };
}

// --- shared server-side subscription for the SSE stream ---
const streamClients = new Set();
let subscription = null;
let lastSnapshot = null;
let subState = "idle";

let renewTimer = null;
function scheduleRenewal(sealed) {
  clearTimeout(renewTimer);
  const delay = Math.max(1000, sealed.expiresAt - Date.now() - 10000);
  renewTimer = setTimeout(async () => {
    if (!subscription) return;
    try {
      const next = await realtime.seal({ query: sessionsQuery() });
      await subscription.renew(next);
      scheduleRenewal(next);
    } catch {
      renewTimer = setTimeout(() => scheduleRenewal(sealed), 1000);
    }
  }, delay);
}

async function ensureSubscription() {
  if (subscription || !realtime) return;
  const sealed = await realtime.seal({ query: sessionsQuery() });
  subscription = rtClient.subscribe(sealed);
  scheduleRenewal(sealed);
  subscription.onStateChange((s) => {
    subState = s.status;
    if (s.status === "error") {
      // Error is final: drop it so the next stream client resubscribes fresh.
      const dead = subscription;
      subscription = null;
      lastSnapshot = null;
      clearTimeout(renewTimer);
      try { dead.unsubscribe(); } catch {}
    }
    broadcast({ type: "state", status: subState });
  });
  subscription.onChange((snap) => {
    lastSnapshot = snap;
    broadcast({ type: "snapshot", status: snap.status, rows: (snap.data ?? []).map(rowOut) });
  });
}

function broadcast(msg) {
  const data = `data: ${JSON.stringify(msg)}\n\n`;
  for (const res of streamClients) {
    try { res.write(data); } catch { streamClients.delete(res); }
  }
}

const DASHBOARD = `<!doctype html>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Muse — Linear queue (live)</title>
<style>body{font-family:system-ui,sans-serif;margin:2rem auto;max-width:44rem;padding:0 1rem}input,button{font-size:1rem;padding:.4rem .6rem}li{margin:.3rem 0}.muted{color:#777}</style>
<h1>Linear agent queue — live</h1>
<p class="muted">Live query over <code>agent_sessions</code> via Neon Realtime. Enter the bridge secret to connect; it stays in this tab (sessionStorage) and is only sent to this service.</p>
<p><input id="secret" type="password" placeholder="Bridge secret" size="32"> <button id="go">Connect</button> <span id="state" class="muted">disconnected</span></p>
<ul id="rows"></ul>
<script>
const $ = (id) => document.getElementById(id);
const saved = sessionStorage.getItem("bridgeSecret");
if (saved) $("secret").value = saved;
$("go").onclick = async () => {
  const secret = $("secret").value.trim();
  sessionStorage.setItem("bridgeSecret", secret);
  $("state").textContent = "connecting…";
  const res = await fetch("/agent-sessions/stream", { headers: { "x-bridge-secret": secret } });
  if (!res.ok) { $("state").textContent = "auth failed (" + res.status + ")"; return; }
  const reader = res.body.getReader();
  const decoder = new TextDecoder();
  let buf = "";
  for (;;) {
    const { done, value } = await reader.read();
    if (done) { $("state").textContent = "closed"; break; }
    buf += decoder.decode(value, { stream: true });
    let i;
    while ((i = buf.indexOf("\\n\\n")) >= 0) {
      const chunk = buf.slice(0, i); buf = buf.slice(i + 2);
      if (!chunk.startsWith("data: ")) continue;
      const msg = JSON.parse(chunk.slice(6));
      if (msg.type === "state") $("state").textContent = msg.status;
      if (msg.type === "snapshot") {
        $("state").textContent = msg.status + " — " + msg.rows.length + " session(s)";
        $("rows").replaceChildren(...msg.rows.map((r) => {
          const li = document.createElement("li");
          li.textContent = r.received_at + " · " + r.session_id + " · " + (r.action || "") + " · " + r.status;
          return li;
        }));
      }
    }
  }
};
</script>`;

const server = createServer(async (req, res) => {
  const path = new URL(req.url, "http://localhost").pathname;
  if (req.method === "GET" && (path === "/" || path === "/health")) {
    if (path === "/health") return json(res, 200, { ok: true, service: "muse-linear-realtime", realtime: configured, subscription: subState });
    res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
    return res.end(DASHBOARD);
  }
  if (req.method === "POST" && path === "/agent-sessions/live") {
    if (!configured) return json(res, 503, { error: "realtime not configured" });
    if (!authed(req)) return json(res, 401, { error: "bad bridge secret" });
    const sealed = await realtime.seal({ query: sessionsQuery() });
    return json(res, 200, sealed);
  }
  if (req.method === "GET" && path === "/agent-sessions/stream") {
    if (!configured) return json(res, 503, { error: "realtime not configured" });
    if (!authed(req)) return json(res, 401, { error: "bad bridge secret" });
    res.writeHead(200, {
      "content-type": "text/event-stream",
      "cache-control": "no-cache",
      connection: "keep-alive",
    });
    streamClients.add(res);
    req.on("close", () => streamClients.delete(res));
    try {
      await ensureSubscription();
      if (lastSnapshot) {
        res.write(`data: ${JSON.stringify({ type: "snapshot", status: lastSnapshot.status, rows: (lastSnapshot.data ?? []).map(rowOut) })}\n\n`);
      } else {
        res.write(`data: ${JSON.stringify({ type: "state", status: subState })}\n\n`);
      }
    } catch (e) {
      res.write(`data: ${JSON.stringify({ type: "state", status: "error: " + e.message })}\n\n`);
    }
    return;
  }
  return json(res, 404, { error: "not found" });
});

server.listen(PORT, "0.0.0.0", () => console.log(`muse-linear-realtime listening on ${PORT} (configured=${configured})`));
process.once("SIGTERM", () => { try { rtClient?.close(); } catch {} process.exit(0); });
