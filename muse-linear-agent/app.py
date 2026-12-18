"""Muse agent for Linear - BRIDGED mode.

This service is only a bridge: it receives Linear AgentSessionEvent webhooks,
acknowledges each session with a `thought` activity, and queues the session.
The actual replies are written by Muse (Luke's personal agent, running
outside Linear), which polls /queue, does the work, and posts the reply back
through /respond, which emits it as an agent activity using the app token.
No third-party LLM is called by this service.

The session queue is backed by Neon Postgres when DATABASE_URL is set
(psycopg 3, pooled connection string): queued sessions survive restarts.
Without DATABASE_URL — or if the database is unreachable — it falls back
to the in-memory queue, so the bridge never breaks because of the DB.
"""
import hashlib, hmac, json, os, threading, time, urllib.parse, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

try:
    import psycopg
except ImportError:  # psycopg missing -> in-memory queue only
    psycopg = None

PORT = int(os.environ.get("PORT", "10000"))
BASE = os.environ.get("PUBLIC_BASE_URL") or os.environ.get("RENDER_EXTERNAL_URL", "")
CLIENT_ID = os.environ.get("LINEAR_CLIENT_ID", "")
CLIENT_SECRET = os.environ.get("LINEAR_CLIENT_SECRET", "")
WEBHOOK_SECRET = os.environ.get("LINEAR_WEBHOOK_SECRET", "")
BRIDGE_SECRET = os.environ.get("BRIDGE_SECRET", "")
DATABASE_URL = os.environ.get("DATABASE_URL", "")
STATE = {"access_token": os.environ.get("LINEAR_ACCESS_TOKEN", ""), "oauth_state": ""}
QUEUE = {}  # session_id -> {session_id, action, prompt, received_at, status}
LOCK = threading.Lock()
DB_OK = False  # set True by db_init() when Postgres is reachable

def db_init():
    """Create the queue table if needed and reload pending sessions."""
    global DB_OK
    if not (DATABASE_URL and psycopg):
        print("db: DATABASE_URL unset or psycopg missing; in-memory queue only")
        return
    try:
        with psycopg.connect(DATABASE_URL, connect_timeout=15) as conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS agent_sessions ("
                "session_id TEXT PRIMARY KEY, action TEXT, prompt TEXT, "
                "received_at DOUBLE PRECISION, status TEXT NOT NULL DEFAULT 'pending')"
            )
            rows = conn.execute(
                "SELECT session_id, action, prompt, received_at, status "
                "FROM agent_sessions WHERE status = 'pending'"
            ).fetchall()
        with LOCK:
            for session_id, action, prompt, received_at, status in rows:
                QUEUE[session_id] = {"session_id": session_id, "action": action,
                                      "prompt": prompt, "received_at": received_at,
                                      "status": status}
        DB_OK = True
        print(f"db: connected, {len(rows)} pending session(s) restored")
    except Exception as e:
        print(f"db: init failed, in-memory queue only: {e}")

def db_save(item):
    if not DB_OK:
        return
    try:
        with psycopg.connect(DATABASE_URL, connect_timeout=15) as conn:
            conn.execute(
                "INSERT INTO agent_sessions (session_id, action, prompt, received_at, status) "
                "VALUES (%s, %s, %s, %s, %s) "
                "ON CONFLICT (session_id) DO UPDATE SET action = EXCLUDED.action, "
                "prompt = EXCLUDED.prompt, received_at = EXCLUDED.received_at, "
                "status = EXCLUDED.status",
                (item["session_id"], item["action"], item["prompt"],
                 item["received_at"], item["status"]),
            )
    except Exception as e:
        print(f"db: save failed (queued in memory anyway): {e}")

def db_mark_done(session_id):
    if not DB_OK:
        return
    try:
        with psycopg.connect(DATABASE_URL, connect_timeout=15) as conn:
            conn.execute(
                "UPDATE agent_sessions SET status = 'done' WHERE session_id = %s",
                (session_id,),
            )
    except Exception as e:
        print(f"db: mark-done failed: {e}")

THOUGHT = ("Got it — I'm Muse, Luke's agent. This one's in my queue and I'll "
           "reply here once I've worked it. (I'm bridged, not instant — "
           "delegated issues get picked up on my regular checks.)")

def http_json(url, payload=None, headers=None):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(url, data=data, method="POST" if data else "GET")
    req.add_header("Content-Type", "application/json")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read().decode() or "{}")

def emit(session_id, content):
    token = STATE["access_token"]
    if not token:
        raise RuntimeError("agent not installed yet (no access token)")
    out = http_json("https://api.linear.app/graphql",
        {"query": "mutation AgentActivityCreate($input: AgentActivityCreateInput!) { agentActivityCreate(input: $input) { success } }",
         "variables": {"input": {"agentSessionId": session_id, "content": content}}},
        {"Authorization": f"Bearer {token}"})
    if out.get("errors"):
        raise RuntimeError(f"Linear GraphQL: {out['errors']}")
    return out

def persist_token(token):
    api_key, svc = os.environ.get("RENDER_API_KEY", ""), os.environ.get("RENDER_SERVICE_ID", "")
    if not (api_key and svc):
        return
    try:
        url = f"https://api.render.com/v1/services/{svc}/env-vars"
        req = urllib.request.Request(url, method="GET"); req.add_header("Authorization", f"Bearer {api_key}")
        with urllib.request.urlopen(req, timeout=20) as r:
            merged = {e["envVar"]["key"]: e["envVar"]["value"] for e in json.loads(r.read() or "[]")}
        merged["LINEAR_ACCESS_TOKEN"] = token
        req = urllib.request.Request(url, data=json.dumps([{"key": k, "value": v} for k, v in merged.items()]).encode(), method="PUT")
        req.add_header("Authorization", f"Bearer {api_key}"); req.add_header("Content-Type", "application/json")
        urllib.request.urlopen(req, timeout=20).read()
        print("token persisted to Render env")
    except Exception as e:
        print(f"persist_token failed: {e}")

def ack_and_queue(payload):
    session = payload.get("agentSession") or {}
    session_id = session.get("id")
    if not session_id:
        return
    prompt = session.get("promptContext") or ""
    if payload.get("action") == "prompted":
        body = ((payload.get("agentActivity") or {}).get("body") or "").strip()
        prompt = (prompt + f"\n\n<new-message>{body}</new-message>").strip()
    item = {"session_id": session_id, "action": payload.get("action"),
            "prompt": prompt, "received_at": time.time(), "status": "pending"}
    with LOCK:
        QUEUE[session_id] = item
    db_save(item)
    try:
        emit(session_id, {"type": "thought", "body": THOUGHT})
    except Exception as e:
        print(f"thought emit failed (queued anyway): {e}")

class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def send_json(self, code, obj):
        body = json.dumps(obj).encode()
        self.send_response(code); self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
    def bridge_ok(self):
        return BRIDGE_SECRET and hmac.compare_digest(self.headers.get("X-Bridge-Secret", ""), BRIDGE_SECRET)
    def do_GET(self):
        if self.path in ("/", "/health"):
            with LOCK: pending = sum(1 for q in QUEUE.values() if q["status"] == "pending")
            self.send_json(200, {"ok": True, "service": "muse-linear-agent", "mode": "bridged",
                                 "installed": bool(STATE["access_token"]), "pending": pending,
                                 "db": DB_OK})
        elif self.path.startswith("/live"):
            url = os.environ.get("REALTIME_DASHBOARD_URL", "")
            if not url: return self.send_json(404, {"error": "live dashboard not configured"})
            self.send_response(302); self.send_header("Location", url); self.end_headers()
        elif self.path.startswith("/queue"):
            if not self.bridge_ok(): return self.send_json(401, {"error": "bad bridge secret"})
            with LOCK: items = [q for q in QUEUE.values() if q["status"] == "pending"]
            self.send_json(200, {"pending": items})
        elif self.path.startswith("/oauth/install"):
            import secrets
            STATE["oauth_state"] = secrets.token_urlsafe(16)
            redirect = f"{BASE}/oauth/callback"
            url = ("https://linear.app/oauth/authorize?response_type=code"
                   f"&client_id={CLIENT_ID}&redirect_uri={urllib.parse.quote(redirect, safe='')}"
                   "&scope=read,write,app:assignable,app:mentionable&actor=app"
                   f"&state={STATE['oauth_state']}")
            self.send_response(302); self.send_header("Location", url); self.end_headers()
        elif self.path.startswith("/oauth/callback"):
            q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            code = (q.get("code") or [""])[0]
            if not code: return self.send_json(400, {"error": "missing code"})
            try:
                form = urllib.parse.urlencode({"grant_type": "authorization_code", "code": code,
                    "redirect_uri": f"{BASE}/oauth/callback",
                    "client_id": CLIENT_ID, "client_secret": CLIENT_SECRET}).encode()
                req = urllib.request.Request("https://api.linear.app/oauth/token", data=form, method="POST")
                req.add_header("Content-Type", "application/x-www-form-urlencoded")
                with urllib.request.urlopen(req, timeout=30) as r: tok = json.loads(r.read() or "{}")
                STATE["access_token"] = tok.get("access_token", "")
                if STATE["access_token"]:
                    threading.Thread(target=persist_token, args=(STATE["access_token"],), daemon=True).start()
                    self.send_json(200, {"ok": True, "message": "Muse agent installed. You can close this tab and delegate an issue to Muse in Linear."})
                else:
                    self.send_json(502, {"error": "no access_token in response", "detail": tok})
            except urllib.error.HTTPError as e:
                # Surface Linear's error body (error/error_description) — str(e)
                # alone hid the real reason behind a bare "HTTP Error 400".
                detail = e.read().decode("utf-8", "replace")[:500]
                print(f"oauth token exchange failed: {e.code} {detail}", flush=True)
                self.send_json(502, {"error": f"Linear token exchange HTTP {e.code}", "detail": detail})
            except Exception as e:
                print(f"oauth callback failed: {e}", flush=True)
                self.send_json(502, {"error": str(e)})
        else:
            self.send_json(404, {"error": "not found"})
    def do_POST(self):
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length)
        if self.path.startswith("/webhook"):
            if WEBHOOK_SECRET:
                sig = self.headers.get("Linear-Signature", "")
                calc = hmac.new(WEBHOOK_SECRET.encode(), raw, hashlib.sha256).hexdigest()
                if not hmac.compare_digest(calc, sig): return self.send_json(401, {"error": "bad signature"})
            try: payload = json.loads(raw or "{}")
            except Exception: return self.send_json(400, {"error": "bad json"})
            self.send_json(200, {"ok": True})
            if payload.get("type") == "AgentSessionEvent" or payload.get("agentSession"):
                threading.Thread(target=ack_and_queue, args=(payload,), daemon=True).start()
        elif self.path.startswith("/respond"):
            if not self.bridge_ok(): return self.send_json(401, {"error": "bad bridge secret"})
            try: req = json.loads(raw or "{}")
            except Exception: return self.send_json(400, {"error": "bad json"})
            session_id, body = req.get("session_id", ""), req.get("body", "")
            kind = req.get("type", "response")
            if not session_id or not body: return self.send_json(400, {"error": "session_id and body required"})
            if kind not in ("response", "error", "elicitation", "thought"): return self.send_json(400, {"error": "bad type"})
            try:
                emit(session_id, {"type": kind, "body": body})
                with LOCK:
                    if session_id in QUEUE: QUEUE[session_id]["status"] = "done"
                db_mark_done(session_id)
                self.send_json(200, {"ok": True})
            except Exception as e:
                self.send_json(502, {"error": str(e)})
        else:
            self.send_json(404, {"error": "not found"})

if __name__ == "__main__":
    db_init()
    ThreadingHTTPServer(("0.0.0.0", PORT), H).serve_forever()
