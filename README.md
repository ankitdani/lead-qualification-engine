# Imperion Lead Qualification Engine

A multi-tenant service that takes in lead webhooks, scores each lead with an LLM in the background, and delivers qualified leads to the tenant's CRM without losing or duplicating any. It is built with FastAPI, PostgreSQL (with Row-Level Security), Celery and Redis.

* Design, schema, failure handling and the legacy code audit: [ARCHITECTURE.md](ARCHITECTURE.md)
* How AI was used, and the defects caught in AI-written code: [AI_WORKFLOW.md](AI_WORKFLOW.md)
* The original brief: [ASSIGNMENT.md](ASSIGNMENT.md)

## Quick start

**Requirements:** Docker with Compose v2. Nothing else is needed on the host.

```bash
cp .env.example .env
docker compose up --build -d
docker compose exec api pytest -v
```

`docker compose up` starts the full stack. The one-shot `migrate` service runs `alembic upgrade head` and then upserts the two demo tenants, so no manual database steps are needed. The test suite runs against the live containers; nothing is mocked in-process.

| Service | Port | Role |
|---|---|---|
| `api` | 8000 | FastAPI app (webhook edge, read and replay API, health) |
| `worker` | – | Celery worker (LLM scoring, CRM dispatch) |
| `beat` | – | Celery Beat (reconciliation sweep every 60s) |
| `postgres` | 5432 | PostgreSQL 15 |
| `redis` | 6379 | Celery broker |
| `mock_services` | 8001 | Mock LLM and mock CRM that fail on purpose |
| `migrate` | – | Alembic migrations and demo seed, then exits |

## Common commands

```bash
# Run migrations again (they also run automatically on `up`)
docker compose run --rm migrate

# Check that the models and migrations match
docker compose exec api alembic check

# Re-seed the demo tenants (idempotent)
docker compose exec api python -m scripts.seed_tenants

# Run all tests, or one file
docker compose exec api pytest -v
docker compose exec api pytest -v tests/test_burst.py

# Follow the JSON logs
docker compose logs -f api worker beat

# Readiness check (Postgres, Redis and a Celery worker)
curl -s localhost:8000/health/ready
```

## Demo tenants

| Slug | Webhook secret (HMAC) | API key (read and replay API) |
|---|---|---|
| `tenant-a` | `secret-a` | `key-a` |
| `tenant-b` | `secret-b` | `key-b` |

These are local demo values only. API keys are stored as SHA-256 hashes.

## Trigger a sample webhook

The signature is the HMAC-SHA256 of the **raw body**, keyed with the tenant's secret. The hex digest is sent with an optional `sha256=` prefix.

**bash:**
```bash
BODY='{"external_lead_id":"demo-001","email":"jane@acme.test","name":"Jane Doe","company":"Acme","message":"Need pricing for 200 seats","source":{"channel":"web"}}'
SIG=$(printf '%s' "$BODY" | openssl dgst -sha256 -hmac 'secret-a' | sed 's/^.* //')

curl -s -X POST localhost:8000/v1/webhooks/tenant-a/leads \
  -H "Content-Type: application/json" \
  -H "X-Imperion-Signature: sha256=$SIG" \
  -H "X-Idempotency-Key: demo-001" \
  -H "X-Correlation-ID: demo-trace-1" \
  -d "$BODY"
# -> 202 {"lead_id": "...", "status": "INGESTED", "duplicate": false, ...}
# Send it again -> 200 with the same lead_id and "duplicate": true
```

**PowerShell:**
```powershell
$body = '{"external_lead_id":"demo-001","email":"jane@acme.test","name":"Jane Doe","company":"Acme","message":"Need pricing for 200 seats"}'
$hmac = New-Object System.Security.Cryptography.HMACSHA256
$hmac.Key = [Text.Encoding]::UTF8.GetBytes("secret-a")
$sig = -join ($hmac.ComputeHash([Text.Encoding]::UTF8.GetBytes($body)) | ForEach-Object { $_.ToString("x2") })
Invoke-RestMethod -Method Post -Uri http://localhost:8000/v1/webhooks/tenant-a/leads `
  -Body $body -ContentType "application/json" -Headers @{ "X-Imperion-Signature" = "sha256=$sig" }
```

## Follow the lead

Within a few seconds the lead is scored, then delivered to the mock CRM. The CRM fails twice with 503 before it succeeds.

```bash
curl -s localhost:8000/v1/leads/<lead_id> -H "Authorization: Bearer key-a"
# status: INGESTED -> SCORING -> DISPATCH_PENDING -> DISPATCHED
# "qualification": score, tier, reasoning; "delivery": attempts = 3, X-Delivery-ID

curl -s "localhost:8000/v1/leads?status=DISPATCHED&tier=HOT&limit=20" -H "Authorization: Bearer key-a"
# -> {"items": [...], "next_cursor": "..."}. Pass ?cursor=<next_cursor> for the next page.

curl -s -X POST localhost:8000/v1/leads/<lead_id>/replay -H "Authorization: Bearer key-a"
# 202 for DISPATCH_FAILED leads (CRM delivery is queued again) or FAILED_PERMANENT
# leads (LLM scoring is queued again); 409 otherwise
```

Using `key-b` on a tenant-a lead returns `404`, exactly as for a lead that doesn't exist.

To see dead-lettering, put `TRIGGER_MALFORMED_JSON` in the `message`. The mock LLM then always returns broken JSON, so the lead ends as `FAILED_PERMANENT` after 3 attempts, with the diagnostics in `error_details`.

## API summary

| Method and path | Auth | Purpose |
|---|---|---|
| `POST /v1/webhooks/{tenant_slug}/leads` | `X-Imperion-Signature` (HMAC) | Ingest a lead. Returns 202 if new, 200 if a duplicate, 401 for a bad signature or unknown tenant, 422 for an invalid body |
| `GET /v1/leads` | `Authorization: Bearer <key>` | List leads, newest first, with cursor pagination and `status` and `tier` filters |
| `GET /v1/leads/{lead_id}` | Bearer | Lead, qualification and CRM delivery state |
| `POST /v1/leads/{lead_id}/replay` | Bearer | Re-run the stage that failed |
| `GET /health` | – | Liveness |
| `GET /health/ready` | – | Readiness: Postgres, Redis and at least one Celery worker (503 if any check fails) |

Interactive docs are at http://localhost:8000/docs.

## Configuration

All keys and their safe local defaults are in [.env.example](.env.example). The ones you're most likely to change:

| Key | Default | Meaning |
|---|---|---|
| `OPENAI_API_KEY` | *(empty)* | Empty uses the deterministic mock LLM. Set it to call an OpenAI-compatible API (`OPENAI_BASE_URL`, `LLM_MODEL`) |
| `RECONCILE_INTERVAL_SECONDS` | 60 | How often Beat runs the sweep |
| `LEAD_STUCK_SLA_SECONDS` | 300 | A lead in INGESTED or SCORING for longer than this is queued for scoring again |
| `DISPATCH_STUCK_SLA_SECONDS` | 120 | A PENDING outbox row this far past its next attempt is queued for dispatch again |
| `LOG_LEVEL` | INFO | Level for the JSON logs |

The tests rely on the mock LLM, so leave `OPENAI_API_KEY` empty when you run `pytest`.

## Tests

| File | What it shows |
|---|---|
| `tests/test_burst.py` | 30 parallel identical webhooks create exactly 1 lead row, 1 LLM call and 1 CRM delivery |
| `tests/test_isolation.py` | Tenant A cannot list, fetch or replay Tenant B's leads; raw SQL without tenant context sees 0 rows and cannot write |
| `tests/test_chaos.py` | Malformed LLM output is dead-lettered after the bounded retries; self-correction works; CRM 503 bursts are retried with backoff; the sweep recovers lost hand-offs |
| `tests/test_read_api.py` | Cursor pagination, filters, replay rules, readiness check, signature rejection |
| `tests/test_units.py` | Signature check, backoff bounds, LLM error classification, schema validation, JSON log fields |

The mock services expose read-only counters (`/mock-llm/stats`, `/mock-crm/stats`) that the tests use to count LLM calls and CRM deliveries. Their failure behaviour is unchanged.

## Project layout

```
app/
  main.py               FastAPI app, middleware, health and readiness
  routers/webhooks.py   Signed, idempotent webhook edge
  routers/leads.py      Tenant-scoped read and replay API
  deps.py               API-key auth and RLS-bound session dependency
  db.py                 Engine, tenant_session() (SET LOCAL), system_session()
  models.py             SQLAlchemy 2.0 models
  tasks.py              Celery: qualify, dispatch (outbox), reconcile
  llm.py                Mock or OpenAI client, output validation, error classes
  logging_config.py     JSON logs and correlation, tenant and lead context
  services/legacy_processor.py   Audited legacy module: lead upsert and CRM payload
alembic/versions/       0001 schema, 0002 RLS, 0003 error details, 0004 stuck-lead finder, 0005 API keys
scripts/seed_tenants.py Demo tenants
tests/                  Live-stack pytest suite
mock_services/          Mock LLM and CRM
```
