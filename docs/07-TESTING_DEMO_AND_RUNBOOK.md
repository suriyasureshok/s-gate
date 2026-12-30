# S-Gate: Repository Structure, Verification Plan, Runbook & Build Schedule

| Field | Value |
|---|---|
| **Document ID** | `SGATE-OPS-007` |
| **Version** | `1.0.0` |
| **Related Docs** | [01-PRD.md](./01-PRD.md) · [02-ARCHITECTURE.md](./02-ARCHITECTURE.md) · [04-API_SPEC.md](./04-API_SPEC.md) · [05-WORKER_AND_RESILIENCE.md](./05-WORKER_AND_RESILIENCE.md) · [06-AI_OPS_AND_COMPLIANCE.md](./06-AI_OPS_AND_COMPLIANCE.md) |

---

## 1. Canonical Repository Structure

```text
S-Gate/
├── docker-compose.yml               # 4-service orchestration, health checks, auto-restart, stop_grace_period
├── Dockerfile                       # Shared Python 3.12-slim image for API & Worker
├── requirements.txt                 # Pinned FastAPI, asyncpg, Redis, httpx, Pydantic, Gemini deps
├── init.sql                         # 3-table ACID/Outbox/DLQ schema, partial indexes, seed data
├── demo.sh                          # 1-command end-to-end outage, AI triage & recovery demo runner
├── app/
│   ├── __init__.py
│   ├── main.py                      # FastAPI endpoints, idempotent core, mock partner, AI ops & resolve-dlq
│   ├── worker.py                    # Async SKIP LOCKED poller, IN_PROGRESS claim, SIGTERM drain, circuit breaker
│   └── core_utils.py                # Pure Python CPU helpers (mask_pii — ready for Rust/PyO3 swap)
├── tests/
│   └── chaos_test.py                # Concurrency, duplicate flood, worker crash & ledger audit test
└── docs/
    ├── PRODUCT_DETAILS.md           # Master Documentation Index
    ├── 01-PRD.md                    # Product Requirements Document
    ├── 02-ARCHITECTURE.md           # System Architecture & Cloud Blueprint
    ├── 03-DATABASE_SCHEMA.md        # PostgreSQL Schema, SQL Patterns & Redis Keys
    ├── 04-API_SPEC.md               # Complete REST API Contract
    ├── 05-WORKER_AND_RESILIENCE.md  # Worker Poll Loop, Circuit Breaker & Backoff
    ├── 06-AI_OPS_AND_COMPLIANCE.md  # AI Ops Guardrails, mask_pii() & Prompt Spec
    ├── 07-TESTING_DEMO_AND_RUNBOOK.md # Testing, Demo, Runbook & 2-Day Build Plan
    └── DIAGRAMS.md                  # Legacy standalone Mermaid diagrams
```

---

## 2. Automated Verification Specification (`tests/chaos_test.py`)

`tests/chaos_test.py` proves the gateway survives real BFSI failure modes with **exact paisa conservation**.

### 2.1 Test Scenarios & Assertions

| Test Case | Action | Expected Result / Hard Assertion |
|---|---|---|
| **TC-1: Duplicate Flood ("Ghost Timeout")** | Fire `50–100` concurrent `POST /v1/settle` requests via `asyncio.gather` using the **same** `Idempotency-Key` (`amount = 100.00`). | Exactly **1** row inserted into `transactions` and `outbox_events`. All other responses are either `200 OK` (Redis replay hit) or `409 Conflict` (in-flight race). Account balance debited **once** (`-100.00`). |
| **TC-2: Unique Concurrent Batch** | Fire `20` unique concurrent `POST /v1/settle` transfers (mixing `A→B` and `B→A` to stress row locking). | Zero PostgreSQL deadlocks (`DeadlockDetectedError`). All `20` succeed with `ACCEPTED` and `20` corresponding `outbox_events` created. |
| **TC-3: Worker Mid-Batch Kill (`docker kill`)** | Kill the `worker` container (`docker kill`) mid-batch while events are draining; wait for auto-restart / manual restart. | Zero lost transactions. Every valid outbox event eventually reaches `SETTLED`. |
| **TC-4: Partner Outage & Circuit Breaker** | Point/toggle partner simulator to `?fail_mode=500` or `?fail_mode=timeout`. | Worker times out at `3.0s`, applies backoff + jitter, trips `circuit:partner_bank = OPEN` at `5` consecutive failures, and escalates events to `DEAD_LETTER` at `3` retries. |
| **TC-5: Exact Paisa Conservation Audit** | Query PostgreSQL after all tests finish. | `SUM(accounts.balance) == Decimal("105000.00")` **exact to the paisa**. Zero negative balances. |
| **TC-6: Closed-Loop DLQ Recovery** | Run `POST /v1/ops/triage-dlq`, then `POST /v1/ops/resolve-dlq/{event_id}` for both Path A (`REPLAY`) and Path B (`REFUND`). | Replay resets event to `PENDING` and later settles (`SETTLED`); Refund marks original tx `REVERSED`, inserts compensating credit row, and preserves `SUM(balance) == 105000.00`. |

---

## 3. End-to-End Demo Runner Specification (`demo.sh`)

`demo.sh` is a single-command walkthrough script suitable for live interviews and smoke checks:

1. **Reset State:** Truncate/re-seed PostgreSQL tables (`accounts` reset to `100000.00` / `5000.00`) and flush Redis idempotency/circuit keys.
2. **Normal Settlements:** Send healthy `POST /v1/settle` requests (including one duplicate retry to prove `<2ms` Redis hit) and confirm worker marks them `SETTLED`.
3. **Inject Partner Outage:** Simulate downstream failure (`?fail_mode=500` and `?fail_mode=invalid_account`) so outbox events retry and land in `DEAD_LETTER`.
4. **Run AI Triage:** Invoke `POST /v1/ops/triage-dlq` (uses `MOCK_MODE` offline if `GEMINI_API_KEY` is unset) and print the structured JSON audit report.
5. **Execute Closed-Loop Recovery:** Call `POST /v1/ops/resolve-dlq/{event_id}` for both:
   * Safe-to-replay outage event → `PENDING` → `SETTLED`
   * Invalid-account rejection → `REVERSED` + compensating refund credit
6. **Print Final Audit:** Call `GET /v1/ops/dashboard` and `GET /v1/ops/incident-brief` and print final `SUM(balance) == 105000.00` verification.

---

## 4. Operational Runbook

| Symptom | Check | Action |
|---|---|---|
| **`circuit:partner_bank` is `OPEN`** | `GET /v1/ops/dashboard` → inspect `ttl_seconds` & `fail_count`. | Do **not** blindly flush circuit while partner is still returning 5xx. Confirm partner bank health first; let 30s TTL expire naturally or `DEL circuit:partner_bank` once verified healthy. |
| **Events accumulating in `DEAD_LETTER`** | `GET /v1/ops/incident-brief` | Run `POST /v1/ops/triage-dlq`. For `is_safe_to_replay: true`, replay after partner recovers. For `is_safe_to_replay: false`, run compensating refund via `POST /v1/ops/resolve-dlq/{event_id}`. |
| **Row stuck in `IN_PROGRESS` after crash** | `SELECT * FROM outbox_events WHERE status = 'IN_PROGRESS';` | Verify no worker is actively calling partner for that row, then reset to `status = 'PENDING', next_retry_at = NOW()`. |
| **Row stuck in `PROCESSING` in `transactions`** | `SELECT * FROM transactions WHERE status = 'PROCESSING';` | Indicates API process crashed mid-commit (PostgreSQL normally rolls back automatically). Check `pg_stat_activity`; inspect before clearing. |
| **Redis flushed / unavailable** | `GET /health` | PostgreSQL `UNIQUE` constraint on `idempotency_key` still prevents double debits even during Redis outage. Restore Redis before resuming high traffic. |

---

## 5. 2-Day Sprint Execution Plan & Milestones

### Day 1 — Fault Tolerance Core (Zero AI)

| Slot | Duration | Deliverables | Exit Criteria |
|---|---|---|---|
| **Morning** | 2–3 hrs | Scaffold repo, `requirements.txt`, `Dockerfile`, `docker-compose.yml`, and `init.sql`. Boot stack and verify health checks. Build `POST /v1/settle` with Redis fast-gate, `PROCESSING` conflict guard, alphabetical row locking, atomic ledger + outbox commit, and 24h `SETEX`. | `docker compose up --build` healthy; `POST /v1/settle` commits atomically; repeat request returns cached Redis response. |
| **Afternoon** | 3 hrs | Build `POST /mock-partner-bank` chaos toggles and `app/worker.py` (`circuit:partner_bank`, `SKIP LOCKED` + `IN_PROGRESS` lock release, `httpx` `3.0s` timeout, exponential backoff + jitter, `DEAD_LETTER` at `3` retries, `SIGTERM` graceful drain). | Healthy settlements reach `SETTLED`; `fail_mode=500` trips breaker and lands rows in `DEAD_LETTER`. |
| **Evening** | 1.5 hrs | Implement and run `tests/chaos_test.py` with duplicate flood, reciprocal transfers, and mid-batch `docker kill`. | Zero duplicate debits, zero deadlocks, `SUM(balance) == 105000.00`. |

### Day 2 — AI Ops & Interview Polish

| Slot | Duration | Deliverables | Exit Criteria |
|---|---|---|---|
| **Morning** | 2–3 hrs | Build `mask_pii()` in `app/core_utils.py`, `POST /v1/ops/triage-dlq` (with `MOCK_MODE`), and `POST /v1/ops/resolve-dlq/{event_id}` (Replay vs. Compensating Refund). | PII stripped before LLM call; both Path A (Replay) and Path B (Refund) verified end-to-end. |
| **Afternoon** | 2 hrs | Add `GET /v1/ops/dashboard`, `GET /v1/ops/incident-brief`, and `demo.sh`. | `./demo.sh` runs cleanly from empty DB to final audit report. |
| **Evening** | 1 hr | Rehearse live walkthrough using Swagger UI (`http://localhost:8000/docs`) and review cloud mapping blueprint in `02-ARCHITECTURE.md`. | Full end-to-end story deliverable in under 10 minutes. |
