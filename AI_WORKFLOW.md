# AI-Assisted Engineering Workflow

**Tool:** Claude Code (VS Code extension).

**How I worked:** I set the architecture and constraints first, then built the system in small, verifiable steps. After each step I ran the stack and checked the behaviour myself (curl/PowerShell scripts, `psql` queries, worker logs) before committing. The git history mirrors those steps.

## 1. Architecture before prompting

Before any implementation code was generated, I fixed these decisions and gave them to the assistant as constraints.

**Schema**
* `tenants`, `leads`, `qualification_results`, `outbox_events` and `lead_notes`.
* Every tenant-owned table carries `tenant_id`, even child tables, so RLS policies are plain column checks.
* Idempotency lives in the database: `UNIQUE(tenant_id, external_lead_id)` and `UNIQUE(tenant_id, idempotency_key)`.
* The outbox has a unique, deterministic `delivery_id` per (lead, event).

**State machine**
* `INGESTED → SCORING → DISPATCH_PENDING → DISPATCHED`
* Terminal failures: `DISPATCH_FAILED` and `FAILED_PERMANENT` (the DLQ).
* The score, the outbox row and `DISPATCH_PENDING` commit in **one** transaction, so a "scored but not queued for delivery" state can't exist.

**Isolation**
* Postgres RLS with `FORCE`.
* A dedicated `NOBYPASSRLS` application role.
* Tenant context only via transaction-scoped `set_config(..., true)` (`SET LOCAL`).
* A missing context matches zero rows (fail closed).
* Narrow `SECURITY DEFINER` functions for the few pre-tenant lookups.

**Locking and concurrency**
* **Edge dedupe:** `INSERT … ON CONFLICT DO NOTHING`, with no check-then-insert. Only the inserting request enqueues, and only after commit.
* **Worker claim:** `SELECT … FOR UPDATE` in a short transaction. No database transaction is held across LLM or CRM calls.
* **Duplicate jobs are tolerated:** every task re-checks status, and inserts are `ON CONFLICT`.

**Delivery guarantees**
* At-least-once delivery from the outbox, with the deterministic `X-Delivery-ID`.
* 409 means "already delivered".
* Celery Beat sweeps anything stuck past an SLA.

**Delivery plan:** 11 steps, each ending in a manual verification and a commit:
1. Git setup
2. Schema and RLS
3. Webhook
4. Workers
5. LLM
6. Outbox and CRM, plus the sweep
7. Read and replay API
8. Legacy fix
9. Logging and health
10. Tests
11. Docs

## 2. Prompt and session logs

The exported transcripts of the Claude Code sessions are in [`docs/ai-sessions/`](docs/ai-sessions/).

<!-- TODO(author): export each session with /export in Claude Code and save the files
     into docs/ai-sessions/ before submitting. Remove this comment afterwards. -->

Key prompts, in order:
1. Repository audit: "Give me an overview of this repo: purpose, folder structure, entry points, services… List what is implemented and what looks broken. Don't change any files." This found the legacy processor's defects before any code was written.
2. "Here is the rule: you have to tell me what to do from now onwards." For most of the build the assistant explained each step, and I typed, ran, verified and committed it myself.
3. Step-by-step builds:
   * migrations and RLS
   * HMAC webhook with a concurrency burst check
   * Celery worker
   * LLM scoring with retries and the DLQ
   * outbox dispatch
   * reconciliation sweep, verified by stopping Redis to strand a lead
4. "Please complete the project." Steps 7–11 were generated in one pass against the agreed architecture, then reviewed and tested.

## 3. AI critique and defect catch log

These are real cases from this project where code or instructions produced by the AI were wrong, unsafe or misleading.

### 3.1 Celery header name would have broken correlation propagation
**What the AI proposed:** put the correlation id into the Celery message headers under the key `correlation_id`.

**The flaw:** Celery/AMQP already use `correlation_id` for the task id, as a message property and on `task.request`. The custom value would have been shadowed by the task id, so every log line and CRM call would have carried a task UUID instead of the webhook's correlation id. The logs would still have looked plausible.

**Fix:** the header is named `x_correlation_id` (`CORRELATION_HEADER` in `app/logging_config.py`). `before_task_publish` injects it and `task_prerun` reads it back.

### 3.2 Replay endpoint would have published before committing
**What the AI proposed:** the first draft of `POST /v1/leads/{id}/replay` used the request-scoped `tenant_db` dependency and called `apply_async` inside the handler.

**The flaw:** a `yield` dependency commits only **after** the handler returns. The task could therefore reach the worker before the outbox row was set back to `PENDING`. The worker would read the old `FAILED` state, return without doing anything, and the replay would silently fail. This only happens under timing pressure.

**Fix:** the replay handler opens its own `tenant_session`, locks the lead `FOR UPDATE`, commits, and only then publishes (`app/routers/leads.py`). The `tenant_db` docstring now warns about this.

### 3.3 Context variables set inside `asyncio.run()` don't come back out
**What the AI proposed:** bind the lead's stored correlation id (needed when the sweep re-queues a job without headers) inside the async `_qualify()` coroutine.

**The flaw:** `asyncio.run()` runs the coroutine in a **copy** of the current context. A value set inside it is gone by the time the synchronous task body calls `dispatch_crm.delay()`. The CRM would have received no `X-Correlation-ID` for every swept lead.

**Fix:** `_qualify()` returns the correlation id, and the synchronous task body binds it before publishing (`app/tasks.py`).

### 3.4 A verification step that checked too early
**What the AI instructed:** the transient-failure (LLM outage) test told me to look at the lead's status straight after restoring the service.

**The flaw:** I saw `SCORING` and it looked like a stuck lead, but the job was simply mid-backoff (retries at 1s, 3s and 8s). The instruction didn't account for the backoff window. The same thing happened again in the reconciliation test, where the check ran before Beat's next 60-second tick.

**Fix:** I waited out the window and re-checked. Both cases then showed recovery: the worker logs showed the retries, and the sweep logged `reconcile requeued qualify=1`. Verification steps now include an explicit wait.

### 3.5 Starter-code defects the AI found during the audit
The first audit prompt found the legacy processor's defects before any code was written:
* the lazy-loading `lead.notes` crash in async code
* blocking `requests` inside `async def`
* the check-then-insert race
* the missing tenant filter

The full list is in [ARCHITECTURE.md §8](ARCHITECTURE.md#8-legacy-processor-audit-appserviceslegacy_processorpy). I kept the file and fixed it rather than replacing it.

<!-- TODO(author): add any further issues you spotted yourself while reviewing AI output. -->
