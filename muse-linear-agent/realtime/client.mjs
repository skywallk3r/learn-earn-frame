// Realtime demo — client side (untrusted code).
//
// Fetches a sealed live query from the demo server and subscribes to it
// with the Realtime client SDK. Prints every snapshot it receives.
// Renews the sealed query before it expires (sealed queries last ~60s).
//
// Run from the app root:  node --env-file=.env.local realtime/client.mjs
import { createRealtimeClient } from "@neon/realtime/client";

const port = Number(process.env.REALTIME_DEMO_PORT || 8791);
const SEAL_URL = `http://127.0.0.1:${port}/live-events/live`;

async function fetchSealed() {
  const res = await fetch(SEAL_URL, { method: "POST" });
  if (!res.ok) throw new Error(`seal fetch failed: ${res.status}`);
  return res.json();
}

const client = createRealtimeClient({ url: process.env.NEON_REALTIME_URL });

const sealed = await fetchSealed();
const subscription = client.subscribe(sealed);

subscription.onStateChange((state) => {
  console.log(`STATE ${state.status}${state.error ? " " + state.error.message : ""}`);
});

subscription.onChange((snapshot) => {
  const rows = (snapshot.data ?? []).map((r) => ({
    id: String(r.id),
    body: r.body,
    created_at: r.created_at instanceof Date ? r.created_at.toISOString() : String(r.created_at),
  }));
  console.log(`SNAPSHOT status=${snapshot.status} rows=${JSON.stringify(rows)}`);
});

// Renew ~10s before expiry, per the skill's renewal pattern.
let stopped = false;
async function renewLoop(current) {
  let delay = Math.max(1000, current.expiresAt - Date.now() - 10_000);
  while (!stopped) {
    await new Promise((r) => setTimeout(r, delay));
    if (stopped) break;
    try {
      const next = await fetchSealed();
      await subscription.renew(next);
      console.log("RENEWED sealed query");
      delay = Math.max(1000, next.expiresAt - Date.now() - 10_000);
    } catch (err) {
      console.log(`RENEW FAILED ${err.message}`);
      delay = 1000;
    }
  }
}
renewLoop(sealed);

process.once("SIGTERM", () => {
  stopped = true;
  subscription.unsubscribe();
  client.close();
  process.exit(0);
});
