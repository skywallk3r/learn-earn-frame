# Muse agent for Linear (bridged)

A Linear agent app named "Muse" for Luke's Skareluke workspace. This service
is a bridge only - it makes no LLM calls. Linear AgentSessionEvent webhooks
hit `/webhook`; the service acks with a thought activity and queues the
session. Muse (Luke's personal agent) polls `/queue` on a schedule, does the
work, and posts replies through `/respond`, which emits them as agent
activities with the app token.

Routes: `/` health, `/queue` (GET, X-Bridge-Secret), `/respond` (POST,
X-Bridge-Secret), `/oauth/install`, `/oauth/callback`, `/webhook`.

Env: LINEAR_CLIENT_ID, LINEAR_CLIENT_SECRET, LINEAR_WEBHOOK_SECRET,
BRIDGE_SECRET, LINEAR_ACCESS_TOKEN (auto-saved after install when
RENDER_API_KEY + RENDER_SERVICE_ID are present), PUBLIC_BASE_URL,
DATABASE_URL (Neon Postgres, pooled — backs the session queue so pending
sessions survive restarts; optional, the bridge falls back to an in-memory
queue without it).
No secrets in this repo.
