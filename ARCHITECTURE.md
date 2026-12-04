# Architecture

## 1. System diagram

```mermaid
flowchart LR
    Sender["Webhook sender"]
    Client["Tenant API client"]

    subgraph compose["docker compose"]
        subgraph api["api : FastAPI, port 8000"]
            MW["RequestContextMiddleware<br/>X-Correlation-ID, JSON request log"]
            WH["routers/webhooks.py<br/>POST /v1/webhooks/{tenant_slug}/leads"]
            LeadsAPI["routers/leads.py<br/>GET /v1/leads, GET /v1/leads/{id}<br/>POST /v1/leads/{id}/replay"]
            HR["main.py<br/>GET /health, GET /health/ready"]
            LP["services/legacy_processor.py<br/>upsert_lead()"]
        end

        subgraph pg["postgres 15"]
            TBL[("tenants, leads, lead_notes,<br/>qualification_results, outbox_events<br/>RLS: ENABLE + FORCE, tenant_isolation")]
            FN["SECURITY DEFINER functions<br/>app_resolve_tenant, app_tenant_by_api_key,<br/>app_stuck_leads, app_stuck_dispatches"]
        end

        Redis[("redis<br/>Celery broker")]

        subgraph worker["worker : Celery, NullPool"]
            QualifyTask["leads.qualify"]
            DispatchTask["outbox.dispatch_crm"]
            ReconcileTask["outbox.reconcile"]
        end

        Beat["beat : Celery Beat<br/>reconcile-stuck-leads every 60s"]

        subgraph mocks["mock_services, port 8001"]
            MLLM["POST /mock-llm/qualify<br/>every 7th reply malformed"]
            MCRM["POST /mock-crm/leads<br/>503, 503, 200, then 409 per X-Delivery-ID"]
        end

        Migrate["migrate (one-shot)<br/>alembic upgrade head + seed_tenants"]
    end

    Sender -->|"signed raw body<br/>X-Imperion-Signature"| MW
    Client -->|"Authorization: Bearer key"| MW
    MW --> WH
    MW --> LeadsAPI
    MW --> HR

    WH -->|"system_session"| FN
    WH --> LP
    LP -->|"tenant_session<br/>INSERT ON CONFLICT DO NOTHING"| TBL
    WH -->|"apply_async after commit<br/>header x_correlation_id"| Redis

    LeadsAPI -->|"system_session"| FN
    LeadsAPI -->|"tenant_session (RLS)"| TBL
    LeadsAPI -->|"replay: re-queue qualify or dispatch"| Redis

    HR -.->|"SELECT 1"| TBL
    HR -.->|"PING"| Redis
    HR -.->|"control.ping"| worker

    Beat -->|"publish outbox.reconcile"| Redis
    Redis --> QualifyTask
    Redis --> DispatchTask
    Redis --> ReconcileTask

    QualifyTask -->|"claim FOR UPDATE, then one txn:<br/>score + outbox row + DISPATCH_PENDING"| TBL
    QualifyTask -->|"lead fields"| MLLM
    QualifyTask -->|"dispatch_crm.delay"| Redis
    DispatchTask -->|"read outbox, record attempt and outcome"| TBL
    DispatchTask -->|"X-Delivery-ID, X-Correlation-ID"| MCRM
    ReconcileTask -->|"system_session"| FN
    ReconcileTask -->|"re-queue stuck leads"| Redis

    Migrate -->|"schema, RLS, app role, demo tenants"| pg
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

```mermaid
stateDiagram-v2
    [*] --> INGESTED : webhook, first insert wins (upsert_lead)

    INGESTED --> SCORING : leads.qualify claims row FOR UPDATE
    INGESTED --> INGESTED : sweep re-queues qualify after LEAD_STUCK_SLA_SECONDS

    SCORING --> SCORING : LLM 429/502/503/504 or timeout, retry with backoff (max 5)
    SCORING --> SCORING : redelivered job or sweep re-claims
    SCORING --> SCORED : valid QualificationOutput (after at most 2 self-corrections)
    SCORING --> FAILED_PERMANENT : malformed 3 times, LLM 4xx, or 5 transient retries exhausted

    SCORED --> DISPATCH_PENDING : same transaction writes score + outbox row PENDING
    note right of SCORED
        Not persisted. LeadStatus.SCORED exists in the enum,
        but the score, the outbox row and DISPATCH_PENDING
        commit together, so the database moves straight
        from SCORING to DISPATCH_PENDING.
    end note

    DISPATCH_PENDING --> DISPATCH_PENDING : CRM 408/425/429/5xx or network error, retry (max 8)
    DISPATCH_PENDING --> DISPATCH_PENDING : sweep re-queues after DISPATCH_STUCK_SLA_SECONDS
    DISPATCH_PENDING --> DISPATCHED : CRM 2xx, or 409 already delivered
    DISPATCH_PENDING --> DISPATCH_FAILED : CRM non-retryable 4xx, or 8 retries exhausted

    DISPATCH_FAILED --> DISPATCH_PENDING : POST /replay, outbox back to PENDING, same X-Delivery-ID
    FAILED_PERMANENT --> INGESTED : POST /replay, error_details cleared, qualify re-queued

    DISPATCHED --> [*]
```

`FAILED_PERMANENT` is the dead-letter state. `error_details` stores the kind (`malformed_output`, `llm_permanent_error` or `transient_retries_exhausted`) and, for malformed output, every attempt's validation error and raw reply. Because the score and the outbox row commit together, a scored lead can never exist without a pending delivery.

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

### Webhook to CRM, with a CRM 503 retry

The mock CRM answers 503 to the first two attempts for each `X-Delivery-ID`, then 200. Backoff is `ceiling = min(60, 2·2ⁿ)` with the delay drawn uniformly from `[ceiling/2, ceiling]`: 1–2s after the first failure and 2–4s after the second.

```mermaid
sequenceDiagram
    autonumber
    participant S as Webhook sender
    participant A as api (FastAPI)
    participant P as Postgres (RLS)
    participant R as Redis
    participant W as worker (Celery)
    participant L as Mock LLM
    participant C as Mock CRM

    S->>A: POST /v1/webhooks/tenant-a/leads<br/>X-Imperion-Signature, X-Idempotency-Key, X-Correlation-ID
    A->>P: system_session: app_resolve_tenant(slug)
    P-->>A: tenant id + webhook_secret
    A->>A: verify_signature (HMAC-SHA256, compare_digest)<br/>then validate LeadWebhookPayload
    A->>P: tenant_session: set_config(app.current_tenant_id)<br/>INSERT leads ON CONFLICT DO NOTHING RETURNING id
    P-->>A: new lead id, status INGESTED, commit
    A->>R: leads.qualify(tenant_id, lead_id)<br/>header x_correlation_id
    A-->>S: 202 Accepted (lead_id, INGESTED, duplicate false)
    Note over S,A: A duplicate webhook gets nothing from RETURNING,<br/>reads the existing row and returns 200, duplicate true, no job

    R->>W: leads.qualify
    W->>P: tenant_session: SELECT lead FOR UPDATE<br/>status SCORING, commit
    W->>L: POST /mock-llm/qualify (no DB transaction open)
    L-->>W: JSON reply, validated as QualificationOutput
    W->>P: one transaction: qualification_results +<br/>outbox_events PENDING (delivery_id = uuid5) + DISPATCH_PENDING
    W->>R: outbox.dispatch_crm(tenant_id, lead_id), same header

    loop Attempts 1 and 2: CRM unavailable
        R->>W: outbox.dispatch_crm
        W->>P: read outbox row, attempts + 1, commit
        W->>C: POST /mock-crm/leads<br/>X-Delivery-ID, X-Correlation-ID
        C-->>W: 503 Service Unavailable
        W->>P: outbox last_error = CRM HTTP 503,<br/>next_attempt_at = now + delay
        W->>R: self.retry(countdown = backoff_with_jitter(n))
    end

    R->>W: outbox.dispatch_crm (attempt 3)
    W->>P: read outbox row, attempts + 1, commit
    W->>C: POST /mock-crm/leads, same X-Delivery-ID
    C-->>W: 200 synced
    W->>P: one transaction: outbox DISPATCHED + dispatched_at,<br/>lead DISPATCHED
    Note over W,C: Had attempt 2 landed but its reply been lost,<br/>attempt 3 would get 409 duplicate, which also counts as delivered
```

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
