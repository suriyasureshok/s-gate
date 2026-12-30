# S-Gate -- Documentation Index

A fault-tolerant, event-driven settlement gateway and post-failure AI incident-triage engine built for BFSI workloads. It sits between an **Upstream Payment Initiator** (mobile app or merchant portal) and a **Downstream Core Banking / Partner Settlement API** (e.g., IOB), combining deterministic backend resilience (`FastAPI`, `PostgreSQL`, `Redis`) with an isolated AI Ops layer (`Gemini` structured JSON with offline `MOCK_MODE`).

> **This file is the master index.** The original combined specification has been split into modular, engineering-ready Product Specification Sheets inside `docs/`. Together they contain everything required to build, test, operate, and demo S-Gate end-to-end.

---

## Specification Suite

| # | Document | Doc ID | What It Covers |
|---|---|---|---|
| **01** | [01-PRD.md](./01-PRD.md) | `SGATE-PRD-001` | Executive summary, 4 BFSI failure modes, personas, Functional Requirements (`FR-001`–`FR-022`), Non-Functional SLOs (`NFR-001`–`NFR-008`), canonical status glossary (`ACCEPTED` vs `SETTLED`), scope & non-goals, and interview positioning. |
| **02** | [02-ARCHITECTURE.md](./02-ARCHITECTURE.md) | `SGATE-ARCH-002` | 4 runtime lanes, local Docker architecture & Phase 1–3 sequence diagrams, Two-Plane Cloud Blueprint (AWS Free Tier + Databricks Free Edition), exact `requirements.txt`, `Dockerfile`, `docker-compose.yml`, and environment variables matrix. |
| **03** | [03-DATABASE_SCHEMA.md](./03-DATABASE_SCHEMA.md) | `SGATE-DATA-003` | Full `init.sql`, ER diagram, column dictionary, state transition matrices, partial indexes, deadlock-free SQL, lock-free worker claim SQL, compensating refund SQL, reconciliation audit queries, and Redis keyspace/TTL schema. |
| **04** | [04-API_SPEC.md](./04-API_SPEC.md) | `SGATE-API-004` | Complete REST contract: headers, error envelope, HTTP status matrix, and exact request/response JSON schemas for `/health`, `/v1/settle`, `/mock-partner-bank`, `/v1/ops/triage-dlq`, `/v1/ops/resolve-dlq/{event_id}`, `/v1/ops/incident-brief`, and `/v1/ops/dashboard`. |
| **05** | [05-WORKER_AND_RESILIENCE.md](./05-WORKER_AND_RESILIENCE.md) | `SGATE-WRK-005` | Async poll loop pseudocode, `SKIP LOCKED` + `IN_PROGRESS` lock release, Redis circuit breaker state machine, exponential backoff + jitter formula & schedule table, DLQ escalation, stale-lease crash recovery, `SIGTERM`/`SIGINT` graceful drain, and structured logging contract. |
| **06** | [06-AI_OPS_AND_COMPLIANCE.md](./06-AI_OPS_AND_COMPLIANCE.md) | `SGATE-AI-006` | AI isolation policy, `MOCK_MODE` vs live Gemini (`google-genai`), `mask_pii()` redaction rules (Rust/PyO3 seam), strict JSON output schema, prompt template, failure-category → recovery mapping, and compliance checklist. |
| **07** | [07-TESTING_DEMO_AND_RUNBOOK.md](./07-TESTING_DEMO_AND_RUNBOOK.md) | `SGATE-OPS-007` | Canonical repository tree, `tests/chaos_test.py` scenarios & assertions (`TC-1`–`TC-6`), `demo.sh` walkthrough flow, operational runbook, and 2-day sprint schedule with exit criteria. |

### Companion File
* [DIAGRAMS.md](./DIAGRAMS.md) — Standalone Mermaid diagram archive (note: uses legacy label `COMPLETED` in two places; `ACCEPTED` is the canonical status enforced across `01`–`07` and `init.sql`).

---

## Recommended Reading Order for Implementation

1. **Product & Rules:** [01-PRD.md](./01-PRD.md) → understand failure modes, invariants, and status naming.
2. **Infrastructure & Data:** [02-ARCHITECTURE.md](./02-ARCHITECTURE.md) + [03-DATABASE_SCHEMA.md](./03-DATABASE_SCHEMA.md) → scaffold Docker, `init.sql`, and Redis keys.
3. **API & Worker Build (Day 1):** [04-API_SPEC.md](./04-API_SPEC.md) + [05-WORKER_AND_RESILIENCE.md](./05-WORKER_AND_RESILIENCE.md) → build `app/main.py` and `app/worker.py`.
4. **AI Ops Build (Day 2):** [06-AI_OPS_AND_COMPLIANCE.md](./06-AI_OPS_AND_COMPLIANCE.md) → build `app/core_utils.py`, triage, and recovery endpoints.
5. **Verify & Demo:** [07-TESTING_DEMO_AND_RUNBOOK.md](./07-TESTING_DEMO_AND_RUNBOOK.md) → run `tests/chaos_test.py` and `demo.sh`.
