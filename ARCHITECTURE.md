# Architecture

## 1. System diagram

```mermaid
flowchart LR
    S[Webhook sender] -- "POST /v1/webhooks/{slug}/leads<br/>X-Imperion-Signature (HMAC)" --> API
    C[Tenant client] -- "GET/POST /v1/leads…<br/>Bearer API key" --> API

    subgraph Stack[docker compose]
      API[api<br/>FastAPI]
      PG[(postgres<br/>RLS)]
      R[(redis<br/>broker)]
      W[worker<br/>Celery]
      B[beat<br/>Celery Beat]
      M[mock_services<br/>LLM + CRM]
      MIG[migrate<br/>Alembic + seed]
    end

    API -- "INSERT … ON CONFLICT DO NOTHING<br/>(tenant_session)" --> PG
    API -- "leads.qualify<br/>(after commit)" --> R
    R --> W
    W -- "claim → score → outbox<br/>(tenant_session)" --> PG
    W -- "POST /mock-llm/qualify" --> M
    W -- "POST /mock-crm/leads<br/>X-Delivery-ID, X-Correlation-ID" --> M
    B -- "outbox.reconcile every 60s" --> R
    W -- "app_stuck_leads()<br/>app_stuck_dispatches()" --> PG
    MIG --> PG
```

ASCII view of one lead's journey:

```
 sender ──HMAC──► api ──① INSERT (ON CONFLICT DO NOTHING) ──► postgres  [INGESTED]
                   │
                   └─② after commit: leads.qualify ──► redis ──► worker
                                                                 │
          ③ claim row FOR UPDATE, short txn ─────────────────────┤        [SCORING]
          ④ LLM call (no DB txn open), ≤2 self-corrections ──────┤
          ⑤ ONE txn: qualification_results + outbox_events(PENDING)
                     + lead.status ──────────────────────────────┤        [DISPATCH_PENDING]
          ⑥ outbox.dispatch_crm ──► POST CRM (X-Delivery-ID) ────┤
          ⑦ ONE txn: outbox DISPATCHED + lead.status ─────────────┘        [DISPATCHED]

 beat ──every 60s──► outbox.reconcile: re-queue leads stuck past their SLA (⑤ or ② lost)
```

| Container | Responsibility |
|---|---|
| `api` | Edge: authenticate, validate, persist and enqueue in a few ms. Also the tenant read and replay API and the health checks. Never calls the LLM or the CRM. |
| `worker` | All slow and unreliable I/O: LLM scoring and CRM delivery, with retries, backoff and dead-lettering. |
| `beat` | Periodic reconciliation sweep that guarantees nothing stays stuck. |
| `postgres` | The source of truth. Tenant isolation is enforced here, not in Python. |
| `redis` | Celery broker only. Losing a message costs latency, never data (see §4). |
| `migrate` | `alembic upgrade head` plus an idempotent demo seed, then exits. `api`, `worker` and `beat` wait for it. |

## 2. Data model

| Table | Key columns | Notes |
|---|---|---|
| `tenants` | `id`, `slug` (unique), `webhook_secret`, `crm_webhook_url`, `api_key_hash` (unique) | The secret is kept recoverable because HMAC needs it. The API key is stored only as a SHA-256 hash. |
| `leads` | `tenant_id`, `external_lead_id`, `idempotency_key`, `raw_payload` JSONB, `source` JSONB, `status`, `correlation_id`, `error_details` JSONB | `UNIQUE (tenant_id, external_lead_id)`, `UNIQUE (tenant_id, idempotency_key)`, index `(tenant_id, status, created_at)` |
| `qualification_results` | `lead_id` (unique), `score` CHECK 0–100, `tier` enum, `intent_category`, `reasoning` CHECK ≤250, `model`, `attempts` | One result per lead |
| `outbox_events` | `lead_id`, `event_type`, `delivery_id` (unique), `payload` JSONB, `status`, `attempts`, `next_attempt_at`, `last_error`, `dispatched_at` | Transactional outbox, index `(status, next_attempt_at)` |
| `lead_notes` | `tenant_id`, `lead_id`, `content` | Carried over from the legacy CRM contract |

Every tenant-owned table carries `tenant_id` (including child tables), so each RLS policy is a simple column comparison, with no joins inside policies.

Migrations are hand-written Alembic revisions (`0001`–`0005`), and `alembic check` passes. `create_all()` is never used.

### Lead state machine

```
INGESTED ──► SCORING ──► DISPATCH_PENDING ──► DISPATCHED
   ▲           │   │            │    ▲
   │           │   │            │    └── replay (DISPATCH_FAILED → DISPATCH_PENDING)
   │           │   │            └──► DISPATCH_FAILED   (CRM 4xx, or 8 transient retries exhausted)
   │           │   └──► FAILED_PERMANENT (DLQ: malformed ×3, LLM 4xx, or 5 transient retries exhausted)
   └───────────┴──── replay (FAILED_PERMANENT → INGESTED) / sweep re-queues INGESTED or SCORING
```

The enum keeps `SCORED` from the brief. In practice the "scored" moment is the commit that writes the score **and** the outbox row together, so a lead goes straight from `SCORING` to `DISPATCH_PENDING`. There is no window where a scored lead exists without a pending delivery.

## 3. Tenant isolation (RLS)

**Two database roles.**
* `imperion` is the schema owner and a superuser. Migrations, the seed and test arrangement use it.
* `imperion_app` is created by migration `0002` as `NOSUPERUSER NOBYPASSRLS`. The API and the worker connect **only** as this role.

This matters because superusers bypass RLS even with `FORCE`. Running the app as the owner would make every policy decorative.

**Policies.** Every tenant table has `ENABLE` and `FORCE ROW LEVEL SECURITY` and one policy:

```sql
CREATE POLICY tenant_isolation ON leads
  USING      (tenant_id = app_current_tenant_id())
  WITH CHECK (tenant_id = app_current_tenant_id());
-- app_current_tenant_id() = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid
```

If the setting is missing the function returns NULL, so the policy matches **zero rows**. Isolation fails closed: forgetting the context yields empty results and rejected writes, never another tenant's data.

**Transaction-scoped context.** `app.db.tenant_session(tenant_id)` opens a transaction and runs `SELECT set_config('app.current_tenant_id', :tid, true)`. The third argument, `true`, is `SET LOCAL`: the value disappears at commit or rollback, so a pooled connection can never carry one tenant's context into the next request. That is also why nothing inside a `tenant_session` may call `commit()`.

**Where the tenant comes from.**

| Path | Tenant source |
|---|---|
| Webhook | `app_resolve_tenant(slug)`, then HMAC check. Unknown slug and bad signature return the same 401. |
| Read and replay API | `Authorization: Bearer <key>`, SHA-256 hashed, then `app_tenant_by_api_key(hash)`. `deps.tenant_db` yields an RLS-bound session. |
| Celery tasks | `tenant_id` is an explicit task argument. Each task opens its own `tenant_session(tenant_id)`. Workers have no ambient tenant. |

**Pre-context entry points.** Three paths legitimately run before any tenant is known: tenant resolution, API-key lookup and the reconciliation sweep. Each is served by a narrow `SECURITY DEFINER` function with a pinned `search_path`, `EXECUTE` revoked from `PUBLIC` and granted only to `imperion_app`. Each returns only ids (plus the secret, for the HMAC check). The app role never gets broad cross-tenant `SELECT`.

**Result.** A cross-tenant id lookup returns the same `404` body as a non-existent id, so tenants cannot even infer that other tenants' records exist. The read API deliberately has **no** `WHERE tenant_id = …`: RLS is the only filter, so the isolation tests exercise RLS itself. `tests/test_isolation.py` also connects as `imperion_app` with no context and checks that all five tables look empty and that inserts fail with `row-level security`.

## 4. Edge idempotency and concurrency

* **Race-free dedupe.** The webhook does `INSERT … ON CONFLICT DO NOTHING RETURNING id` against both unique constraints. Under 30 or 50 concurrent identical requests Postgres serializes on the unique index: exactly one insert returns an id, the rest return nothing and read the existing row (200, `duplicate: true`). There is no check-then-insert window and no `IntegrityError`.
* **Exactly one job.** Only the request that got an id back publishes `leads.qualify`, and only **after** its transaction committed, so the worker can always see the row.
* **Non-blocking edge.** The edge does one tenant lookup, one insert and one Redis publish. The publish is blocking I/O, so it runs in the threadpool (`run_in_threadpool`). The edge never calls the LLM or the CRM.
* **Duplicates never mutate.** A replayed webhook cannot overwrite a stored lead.
* **Worker claim.** `qualify` locks the lead `FOR UPDATE` in a short transaction, moves it to `SCORING`, and commits **before** calling the LLM. No database transaction is ever held open across network I/O.

## 5. Dual-write durability (transactional outbox)

The two writes, "score stored in Postgres" and "lead created in the CRM", cannot be one atomic operation. Instead:

1. The score, an `outbox_events` row (`PENDING`, deterministic `delivery_id = uuid5(lead_id, "crm.lead_qualified")`) and `lead.status = DISPATCH_PENDING` are committed in **one** transaction.
2. `outbox.dispatch_crm` delivers the outbox payload with `X-Delivery-ID: <delivery_id>` on every attempt.
3. On the outcome, the outbox row and the lead status are updated in **one** transaction.

### Failure matrix

| Failure | What happens | Why nothing is lost or duplicated |
|---|---|---|
| Redis down when the webhook enqueues | 202 is still returned, the lead stays `INGESTED`, `lead.enqueue_failed` is logged | Sweep: `app_stuck_leads` (INGESTED/SCORING older than `LEAD_STUCK_SLA_SECONDS`) queues scoring again |
| Worker crashes mid-scoring | `acks_late` + `reject_on_worker_lost` redeliver the job, and the claim accepts `SCORING` | Same sweep as a backstop |
| Crash after the outbox commit, before dispatch is enqueued | Outbox row stays `PENDING` | Sweep: `app_stuck_dispatches` (PENDING past `next_attempt_at` + `DISPATCH_STUCK_SLA_SECONDS`) queues dispatch again |
| CRM 503/429/5xx/timeout | Retry with exponential backoff and jitter (`ceiling = min(60, 2·2ⁿ)`, delay uniform in `[ceiling/2, ceiling]`), `last_error` and `next_attempt_at` recorded | Same `X-Delivery-ID`, so the CRM dedupes |
| CRM processed the request but the response was lost | The retry gets `409 duplicate` | 409 is treated as success, so there is no second CRM record |
| CRM 4xx, or 8 retries exhausted | `DISPATCH_FAILED`, outbox `FAILED` with `last_error` | Visible through the API. `POST /v1/leads/{id}/replay` sets the row back to `PENDING` with the **same** delivery id |
| LLM 429/502/503/504/timeout | Celery retry with backoff and jitter, at most 5 | Then `FAILED_PERMANENT` with `kind: transient_retries_exhausted` |
| LLM returns malformed JSON or an invalid schema | Up to 2 self-correction attempts; the validation error is sent back to the model | Then the DLQ: `FAILED_PERMANENT` with every attempt's error and raw output in `error_details` |
| Duplicate tasks (redelivery and sweep together) | Both check current status first; inserts use `ON CONFLICT DO NOTHING` on `lead_id` and `delivery_id` | Idempotent end state |

**Celery settings.**
* Delivery: `acks_late=True`, `task_reject_on_worker_lost=True`, `prefetch_multiplier=1`.
* Time limits: 30s soft (raised inside the task, treated as transient) and 60s hard.
* Serialization: JSON only (`accept_content=["json"]`).
* Broker: `visibility_timeout` 3600s, which is longer than any countdown.

Each task runs its async code with `asyncio.run`, so the worker uses `NullPool`. Pooled asyncpg connections are bound to the event loop that created them.

## 6. Read and replay API

* `GET /v1/leads`: keyset pagination on `(created_at DESC, id DESC)` with an opaque base64 cursor. It stays stable under concurrent inserts and costs the same at any depth, unlike OFFSET. Filters are `status` and `tier` (join on `qualification_results`). `limit` is 1–100.
* `GET /v1/leads/{id}`: the lead with its qualification and latest delivery (status, attempts, `last_error`, delivery id).
* `POST /v1/leads/{id}/replay`:
  * `DISPATCH_FAILED` queues CRM delivery again.
  * `FAILED_PERMANENT` clears `error_details` and queues scoring again.
  * Any other status returns `409`.

  The endpoint locks the lead row, commits, and only then publishes the task. It deliberately does not use the request-scoped `tenant_db` dependency, which commits only after the handler returns.

## 7. Observability

* **JSON logs** (`app/logging_config.py`) come from the API, the worker and beat. Every line has `timestamp`, `level`, `event`, `correlation_id`, `tenant_id` and `lead_id`, plus extra fields such as `duration_ms`, `retry` and `delay_s`. The ids are held in `contextvars`, so library logs (uvicorn, Celery) carry them too.
* **Correlation id flow:**
  1. `X-Correlation-ID` request header, or a generated UUID, is set by a pure-ASGI middleware and echoed in the response.
  2. It is stored on the lead and travels in the **Celery task header** `x_correlation_id`. It is set explicitly at the edge and injected by `before_task_publish` for every other publish, including retries.
  3. `task_prerun` binds it in the worker.
  4. It is sent to the CRM as `X-Correlation-ID`.

  Jobs re-queued by the sweep fall back to the id stored on the lead. The header is named `x_correlation_id` because Celery/AMQP already use `correlation_id` for the task id.
* **`GET /health/ready`** runs three checks concurrently, each with a 3s timeout: Postgres `SELECT 1`, Redis `PING`, and a Celery `control.ping` that needs at least one worker reply. It returns 200, or 503 with a per-check error. `GET /health` is liveness only.

## 8. Legacy processor audit (`app/services/legacy_processor.py`)

The original `process_legacy_lead_forward(session, tenant_id, raw_payload, correlation_id)` parsed the payload, looked up the tenant, upserted the lead, committed, read `lead.notes`, then `requests.post`-ed the lead to the CRM. The file was kept and refactored:
* Its lead-upsert logic became `upsert_lead()`, used by the webhook router.
* Its outbound payload became `build_crm_payload()`, used by the worker when writing the outbox.
* Forwarding moved into the outbox dispatcher.

| # | Defect | Category | Impact | Resolution |
|---|---|---|---|---|
| 1 | `requests.post(..., timeout=5)` inside `async def` | Async safety | Blocks the event loop for up to 5s; every other request on that worker stalls | No network I/O in the request path. Delivery uses `httpx.AsyncClient` in the worker (`tasks._dispatch`). |
| 2 | Synchronous CRM forwarding inside the webhook flow | Latency / architecture | Edge latency tied to CRM latency and outages; impossible to stay under 50ms | Forwarding moved to the transactional outbox and Celery |
| 3 | `except Exception` logs a warning yet returns `"forwarded": True` | Reliability | A CRM outage silently drops the lead: split-brain between the database and the CRM | Delivery state is persisted (outbox + lead status), retried with backoff, ends in visible `DISPATCH_FAILED`, and can be replayed |
| 4 | No `X-Delivery-ID` header | Idempotency | The mock CRM rejects every call with 400 (so forwarding never worked), and real retries would create duplicate CRM records | Deterministic `uuid5(lead_id, event)` sent on every attempt; 409 treated as already delivered |
| 5 | Check-then-insert (`SELECT` then `session.add`) | Concurrency | Concurrent duplicates race: `IntegrityError` (500) or double rows and double jobs | `INSERT … ON CONFLICT DO NOTHING RETURNING` against `UNIQUE(tenant_id, external_lead_id)` and `UNIQUE(tenant_id, idempotency_key)` |
| 6 | Existing lead looked up by `external_lead_id` **without** `tenant_id` | Security (tenant isolation) | Two tenants using the same external id collide. On a session without RLS, tenant A's webhook overwrites tenant B's lead and gets B's `lead_id` back | Lookup scoped by `tenant_id` and run in an RLS-bound `tenant_session`; uniqueness is per tenant |
| 7 | A duplicate webhook overwrites name, company, email and message | Idempotency / integrity | Retried or stale webhooks mutate stored data | Duplicates return the existing row unchanged (`UpsertResult.created=False`) |
| 8 | `await session.commit()` inside the helper | Session lifecycle | Takes transaction ownership away from the caller. With `SET LOCAL` tenant context, every statement after the commit runs **without** tenant context | The module never commits; the caller's `tenant_session` owns the transaction |
| 9 | `lead.notes` lazy-loaded after commit in async code | Async safety | Implicit lazy I/O in asyncio raises `MissingGreenlet` (a crash on every call) | Notes loaded with an explicit `SELECT` inside the open transaction; all relationships set to `lazy="raise"` so implicit I/O fails loudly in development |
| 10 | Required `raw_payload` (NOT NULL) never set; `source`, `idempotency_key` and `correlation_id` not stored | Data integrity | Every new lead fails with `IntegrityError`; no audit trail of the raw event | The raw event and all metadata are persisted |
| 11 | Ad-hoc parsing: `str(raw_payload.get(...))` turns `None` or dicts into `"None"` or `"{...}"`; no email validation or length limits; the outbound payload used the raw unvalidated values, not the stored ones | Validation | Garbage stored and forwarded; database and CRM can disagree | `LeadWebhookPayload` (Pydantic, with limits and an email pattern) validated after authentication; the CRM payload is built from the stored row |
| 12 | Trusts any `tenant_id` passed in; no authentication; `Unknown tenant: <id>` error | Security | The caller picks the tenant; error messages reveal which tenants exist | The tenant is derived only from the slug plus a valid HMAC signature (constant-time compare); unknown tenant and bad signature give the same 401 |
| 13 | `status="INGESTED"` raw string | Type safety | Bypasses the enum, so typos only fail at the database | `LeadStatus.INGESTED` |

## 9. Trade-offs and known limitations

* **Webhook secrets are stored recoverably.** HMAC verification needs the raw secret. In production they would be encrypted with a KMS or held in a secret manager. API keys, which only need comparing, are hashed.
* **No signature timestamp.** A captured request could be replayed. Idempotency makes that harmless for existing leads. A production version would sign `timestamp.body` and reject stale timestamps.
* **Duplicate scoring is possible in a rare race.** If a redelivered job and a sweep re-queue overlap on a `SCORING` lead, the LLM may be called twice. The end state stays correct thanks to the `ON CONFLICT` inserts. A lease column (`claimed_until`) would remove the extra call. The SLA (300s) is set well above the task time limit to make the overlap unlikely.
* **The sweep runs in one worker.** A per-run `LIMIT` of 100 bounds it. For high volume it would page through results or shard by tenant.
* **Mock instrumentation.** `/mock-llm/stats` and `/mock-crm/stats` (read-only counters) were added so the tests can count LLM calls and CRM deliveries. The mocks' failure behaviour is unchanged.
