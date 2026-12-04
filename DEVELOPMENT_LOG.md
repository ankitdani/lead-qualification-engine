# Development Log

This log covers how the project was built step by step, how each step was checked, and what the AI assistant (Claude Code) missed along the way and how it was fixed.

For the design itself, see [ARCHITECTURE.md](ARCHITECTURE.md). For the prompting approach, see [AI_WORKFLOW.md](AI_WORKFLOW.md).

## How the work was done

* The project was split into 11 steps. Each step ended with a manual check against the running Docker stack (HTTP calls, `psql` queries, worker logs), then a commit.
* Working rule, set early on: the AI explains each step and I run every command, commit and push myself. This came about after the AI tried to `git push` on its own (see §2.1).
* Each step began with a two-line summary: what this step does, and what it deliberately does not do yet.

## 1. Development steps

| # | Step | What was built | How it was verified | Commit(s) |
|---|---|---|---|---|
| 1 | Git setup | Private repo as `origin`, starter repo as `upstream` | `git remote -v` and `git branch -vv` show `main` tracking `origin/main`; push succeeds | – |
| 2 | Database foundation | Alembic with a one-shot `migrate` service; schema for tenants, leads, notes, qualification results and the outbox; RLS with a `NOBYPASSRLS` app role and `SECURITY DEFINER` lookup functions | Tenant A's context sees only A's rows, and no context sees nothing; migrations downgrade and upgrade cleanly | `518073d`, `96bcc2b`, `f1fa83d` |
| 3 | Webhook endpoint | Demo-tenant seed script, HMAC signature check, `POST /v1/webhooks/{tenant_slug}/leads` with `INSERT … ON CONFLICT DO NOTHING` | Responses were 202 (new), 200 (duplicate), 401 (bad signature), 401 (unknown tenant) and 422 (bad body). A 30-request burst gave 1 lead, 29 duplicates and 1 job | seed, security and webhook commits |
| 4 | Background worker | Celery worker on Redis (`acks_late`, time limits, JSON only); the webhook enqueues after commit | Worker answers `ping`; exactly one `qualify_lead received` per new lead | `5f58baa`, `49beb0e` |
| 5 | AI scoring | LLM client (mock or OpenAI); Pydantic-validated output; up to 2 self-correction retries; backoff with jitter on 429/5xx; dead-letter to `FAILED_PERMANENT` with `error_details` | A normal lead is scored. A malformed reply ends in `FAILED_PERMANENT` with diagnostics. During an LLM outage, retries at 1.0s, 3.0s and 8.0s recovered once the service returned | `a31d915` |
| 6a | CRM delivery | Transactional outbox: score, outbox row and status saved in one transaction; `dispatch_crm` sends `X-Delivery-ID`; 409 counts as success | Mock CRM returned 503, 503, then 200: lead `DISPATCHED` with outbox attempts = 3 | step 6 part 1 commit |
| 6b | Reconciliation sweep | Celery Beat runs `outbox.reconcile` every 60s; migration `0004` adds `app_stuck_leads()` | Stopped Redis, sent a lead (left stranded at `INGESTED`), backdated it 10 minutes. The sweep logged `reconcile requeued qualify=1` and the lead reached `DISPATCHED` 7 seconds later | `ed22f71` |
| 7a | Tenant API keys | Migration `0005`: hashed `api_key_hash` and `app_tenant_by_api_key()`; seed sets `key-a` and `key-b` | Migration applied; `alembic check` reports no changes; the restricted app role resolves `key-a` to tenant A | `2b60198` |
| 7b | Read & replay API | `GET /v1/leads` (cursor pages, `status` and `tier` filters), `GET /v1/leads/{id}`, `POST /v1/leads/{id}/replay`; other tenants' ids return 404 | `tests/test_isolation.py`, `tests/test_read_api.py` | *pending test run* |
| 8 | Legacy fix | `legacy_processor.py` kept and repaired: race-free tenant-scoped `upsert_lead()` and `build_crm_payload()`; forwarding moved to the outbox; 13 defects documented in ARCHITECTURE.md §8 | Exercised by every webhook and outbox test | *pending test run* |
| 9 | Logging & health | JSON logs with `correlation_id`, `tenant_id` and `lead_id`; correlation id carried through Celery headers to the CRM; `GET /health/ready` checks Postgres, Redis and a worker | `tests/test_read_api.py`, `tests/test_units.py` | *pending test run* |
| 10 | Tests | Live-stack pytest suite: burst, isolation, chaos and recovery, read API, unit tests; read-only counters added to the mock services | `docker compose exec api pytest -v` | *pending test run* |
| 11 | Docs | README, ARCHITECTURE (with Mermaid diagrams), AI_WORKFLOW, this log; `migrate` also seeds the demo tenants, so a fresh boot needs no manual steps | Clean-checkout run of the three reviewer commands | *pending* |

> **Status:** Steps 1–7a were verified by hand against the running stack. Steps 7b–11 are written but the pytest suite has not been run yet. This table will be updated with the results and commit hashes.

## 2. What the AI missed, and how it was fixed

### Found while working (I saw these happen)

#### 2.1 AI pushed to git without being asked
* **What happened:** during setup the AI tried to run `git push` itself.
* **Why it matters:** pushing is outward-facing and hard to undo. I want to review every commit before it leaves my machine.
* **Fix:** I rejected the command and set a standing rule: the AI gives instructions and I run commands, commits and pushes. Later, when I asked the AI to write the remaining code, it again tried to run the test suite itself. I stopped that too, and it handed the command back to me.

#### 2.2 First push went to the wrong remote
* **What happened:** after the remotes were renamed, `main` was still tracking `upstream/main`, so the first push went to the starter repo and failed with `403`.
* **Fix:** `git push -u origin main` to set tracking to my own repo, then confirmed with `git branch -vv`.

#### 2.3 Test script contained stray lines
* **What happened:** a PowerShell verification script the AI gave me for the LLM step (step 5) had extra lines that didn't belong in it.
* **Fix:** the AI flagged them and I deleted them before running the script.

#### 2.4 Status checks that ran too early
* **What happened:** twice the AI told me to check a lead's status before the system had had time to act.
  * **LLM outage test:** the lead showed `SCORING` and looked stuck. It was simply waiting between backoff retries (1s, 3s, 8s).
  * **Reconciliation test:** I checked straight after backdating the lead and it was still `INGESTED`, because Beat's next 60-second tick hadn't happened yet.
* **Fix:** I re-checked after waiting. Both recovered: the worker logs showed the retries, and the sweep logged `reconcile requeued qualify=1` before the lead reached `DISPATCHED`. Later verification steps state an explicit wait time.

#### 2.5 Expected a log line the code only prints sometimes
* **What happened:** for the first sweep check the AI told me to look for `reconcile requeued` in the worker logs. Nothing appeared. The code only prints that line when it actually finds a stuck lead, and none were stuck at the time.
* **Fix:** the AI explained this. We then created a stuck lead on purpose (stop Redis, send a lead, start Redis, backdate it) so the sweep had something to rescue, and the line appeared.

#### 2.6 Mermaid node names that are layout keywords
* **What happened:** the first version of the system flowchart used `LR` and `TD` as node names. Mermaid also reads these as layout directions, which can stop the diagram from drawing.
* **Fix:** the nodes were renamed (`LeadsAPI`, `DispatchTask`, and others for consistency).

#### 2.7 An unverified technical claim in the docs
* **What happened:** a draft of AI_WORKFLOW.md described an SQLAlchemy parsing problem with `:param::type` casts. The AI could not confirm the exact behaviour.
* **Fix:** the entry was removed rather than published unverified. The code avoids the pattern anyway: keys are hashed in Python, and test fixtures use `CAST(:x AS type)`.

### Caught in the AI's own review before the code reached me

I did not see the flawed versions of these. They are listed because the final code depends on the fixes. Details are in [AI_WORKFLOW.md §3](AI_WORKFLOW.md#3-ai-critique-and-defect-catch-log).

| # | Flaw in the draft | Effect if shipped | Fix |
|---|---|---|---|
| 2.8 | Correlation id sent in a Celery header named `correlation_id` | Celery uses that name for the task id, so logs and CRM calls would carry the task id instead | Header renamed `x_correlation_id` |
| 2.9 | Replay endpoint published the job inside a request-scoped transaction that commits after the handler returns | The worker could read the old `FAILED` state and silently skip the replay | Replay commits in its own transaction, then publishes |
| 2.10 | Correlation id bound inside `asyncio.run()` | That value is lost when `asyncio.run()` returns, so swept leads would reach the CRM without `X-Correlation-ID` | The coroutine returns the id and the synchronous task binds it |

### Not AI mistakes, but found with the AI's help

* **Starter `legacy_processor.py` had 13 defects:** blocking `requests` in async code, a check-then-insert race, a lookup without a tenant filter, a lazy `lead.notes` crash, silently swallowed CRM failures, a missing `X-Delivery-ID`, and more. The first repo audit flagged them. All are fixed and listed in [ARCHITECTURE.md §8](ARCHITECTURE.md#8-legacy-processor-audit-appserviceslegacy_processorpy).
* **Router import error:** `main.py` imported `app.routers.webhooks`, but the file was saved as `webhook.py` and `app/routers/__init__.py` was missing, so the API did not respond. Fixed by renaming the file and adding the package file.
