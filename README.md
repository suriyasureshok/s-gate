# S-Gate — Fault-Tolerant Settlement & Reconciliation Gateway

A production-grade, event-driven BFSI settlement gateway and post-failure AI Incident Commander. S-Gate guarantees **exact paisa conservation** across duplicate retries, mid-flight crashes, and partner bank outages by combining deterministic backend resilience (**FastAPI**, **Neon PostgreSQL**, **Upstash Redis**, **AWS SQS/Lambda/S3**) with an isolated, PII-masked **Gemini AI Ops** layer and a **Databricks Lakeflow Medallion Lakehouse**.

---

## Architecture Overview

```mermaid
flowchart TB
    Client["Upstream Payment Initiator<br/>(Mobile / Merchant Portal)"]
    API["FastAPI API / AWS Lambda (Mangum)<br/>app/main.py · app/lambda_api.py"]
    Redis[("Upstash Redis / Redis 7<br/>idem:{key} (24h TTL)<br/>circuit:partner_bank (30s TTL)")]
    Neon[("Neon Serverless PostgreSQL<br/>accounts · transactions · outbox_events<br/>FOR NO KEY UPDATE + NUMERIC(12,2)")]
    Worker["Async Worker / SQS Lambda<br/>app/worker.py · app/lambda_worker.py"]
    SQS["Amazon SQS + DLQ<br/>(maxReceiveCount = 3)"]
    Bank["Partner Bank API (IOB)<br/>/mock-partner-bank simulator"]
    S3[("Amazon S3 Audit Bucket<br/>7-day auto-expiry lifecycle")]
    AI["PII-Masked AI Ops<br/>mask_pii() → Gemini / MOCK_MODE"]
    DBX["Databricks Lakeflow Medallion<br/>Bronze → Silver → Gold<br/>workspace.sgate"]

    Client -->|"POST /v1/settle + Idempotency-Key"| API
    API <-->|"Fast-gate (<1ms server)"| Redis
    API <-->|"Atomic ACID tx + Outbox"| Neon
    API -.->|"Optional publish"| SQS
    Worker <--> Neon
    Worker <--> Redis
    SQS --> Worker
    Worker -->|"httpx timeout 3.0s"| Bank
    Worker -.-> S3
    Neon -->|"DEAD_LETTER + mask_pii()"| AI
    Neon -->|"NDJSON export"| DBX
```

---

## SOLID Modular Repository Layout

```text
S-Gate/
├── app/
│   ├── config.py                    # Centralized env vars & resilience constants
│   ├── core_utils.py                # Pure stdlib CPU helpers (mask_pii, format_json_log)
│   ├── domain/
│   │   ├── models.py                # Pydantic schemas (Decimal money rules, TriageReport)
│   │   └── interfaces.py            # Protocols: LedgerRepo, CacheStore, EventPublisher, BankClient
│   ├── services/
│   │   ├── settlement_service.py    # Idempotency fast-gate + ACID commit + DLQ replay/refund
│   │   ├── worker_service.py        # Circuit breaker + jittered backoff + DLQ escalation
│   │   └── triage_service.py        # PII redaction + Gemini LIVE (w/ retry) / MOCK triage
│   ├── adapters/
│   │   ├── neon_repo.py             # asyncpg LedgerRepo (PgBouncer statement_cache_size=0)
│   │   ├── upstash_cache.py         # Upstash REST + redis.asyncio CacheStore
│   │   ├── partner_bank_http.py     # httpx BankClient
│   │   ├── sqs_publisher.py         # boto3 SQS EventPublisher
│   │   └── s3_archiver.py           # boto3 S3 audit archiver
│   ├── static/dashboard.html        # Dark-mode live operations & AI triage console
│   ├── main.py                      # FastAPI HTTP entrypoint
│   ├── worker.py                    # Async worker loop (SIGTERM/SIGINT graceful drain)
│   ├── lambda_api.py                # AWS Lambda API handler via Mangum(app)
│   └── lambda_worker.py             # AWS Lambda SQS batch handler (ReportBatchItemFailures)
├── databricks/
│   └── lakeflow_medallion.sql       # Bronze / Silver / Gold Lakeflow pipeline (workspace.sgate)
├── scripts/
│   ├── migrate_neon.py              # Direct-URL Neon schema migration runner
│   └── export_to_databricks.py      # Neon → NDJSON → Unity Catalog Volume uploader
├── tests/
│   ├── chaos_test.py                # 50x duplicate flood + mid-batch worker kill audit
│   ├── stress_and_ai_test.py        # 20x outage + circuit breaker + MOCK AI triage test
│   ├── load_test.py                 # 500-req async RPS/p50/p95 + conservation benchmark
│   └── e2e_showcase.py              # Full reset → Scenarios A–E → Databricks trigger
├── docs/                            # Complete PRD, Architecture, DB, API, Worker, AI & Metrics specs
├── docker-compose.yml               # Local runtime (cloud-backed default, optional --profile local-db)
├── Dockerfile                       # Python 3.12-slim shared image
├── init.sql                         # ACID ledger, outbox, DLQ schema & partial indexes
└── requirements.txt                 # Pinned Python dependencies
```

---

## Core Engineering Guarantees

| Failure Mode | Protection Implemented |
|---|---|
| **Ghost Timeout (Duplicate Retries)** | Redis/Upstash fast-gate (`idem:{key}`, 24h TTL) + PostgreSQL `UNIQUE(idempotency_key)` + `409 Conflict` race guard |
| **Mid-Air Crash (Dual Write)** | Transactional Outbox commits balances, `transactions` (`ACCEPTED`), and `outbox_events` (`PENDING`) atomically |
| **Deadlocks Under Concurrency** | Alphabetical row locking (`ORDER BY account_id ASC FOR NO KEY UPDATE`) avoiding FK lock-upgrade deadlocks |
| **Flaky Partner Bank** | `SKIP LOCKED` + immediate `IN_PROGRESS` lock release, `3.0s` `httpx` timeout, jittered backoff, Redis circuit breaker |
| **Unstructured DLQ Triage** | Strict hot-path AI isolation; `mask_pii()` redacts account IDs/names/emails before Gemini structured JSON analysis |

---

## Quickstart (Local Docker)

```bash
cp .env.example .env
# Populate DATABASE_URL (Neon), REDIS_REST_URL/REDIS_REST_TOKEN (Upstash), and optional GEMINI_API_KEY

docker compose up -d --build
```

* **Operations Dashboard:** http://localhost:8000/dashboard
* **Interactive Swagger UI:** http://localhost:8000/docs

*(To run entirely offline with local Postgres and Redis containers, pass `--profile local-db`.)*

---

## AWS Serverless Deployment Summary (`ap-south-1`)

* **Compute:** `sgate-api` (`app.lambda_api.handler`, public Function URL, `python3.12`, 256MB) and `sgate-worker` (`app.lambda_worker.handler`, SQS trigger with `ReportBatchItemFailures`, batch size `5`).
* **Queueing:** `sgate-settlement-queue` (`VisibilityTimeout=30s`) with `RedrivePolicy` (`maxReceiveCount=3`) → `sgate-settlement-dlq`.
* **Storage:** `sgate-audit-archive-<account-id>` S3 bucket with 7-day auto-expiry lifecycle rule.
* **IAM:** `sgate-lambda-role` (`AWSLambdaBasicExecutionRole`, `AmazonSQSFullAccess`, `AmazonS3FullAccess`).

---

## Databricks Lakeflow Medallion Lakehouse (`workspace.sgate`)

1. Export Neon settlement + outbox records to Unity Catalog Volume:
   ```bash
   python scripts/export_to_databricks.py
   ```
2. Run [databricks/lakeflow_medallion.sql](./databricks/lakeflow_medallion.sql) as a Lakeflow Declarative Pipeline:
   * **Bronze (`bronze_settlement_events`):** Incremental `STREAM read_files(...)` ingestion from `/Volumes/workspace/sgate/raw_events/`.
   * **Silver (`silver_reconciled_ledger`):** Data quality expectations (`amount > 0` drop, `tx_id IS NOT NULL` fail), `DECIMAL(12,2)` cast, PII masking (`ACC_****XX`), and `idempotency_key` deduplication.
   * **Gold (`gold_settlement_kpis`, `gold_dlq_summary`):** Aggregated KPIs, INR volume, retry metrics, and parsed AI triage summaries.

---

## Verified Benchmarks & Documentation

* Full verification report: [E2E_TEST_REPORT.md](./E2E_TEST_REPORT.md)
* Performance & chaos metrics (`171.65 RPS` tuned, `0.60 ms` server Redis cache-hit p50, `100%` money conservation): [docs/METRICS.md](./docs/METRICS.md)
* Complete specification suite: [docs/PRODUCT_DETAILS.md](./docs/PRODUCT_DETAILS.md)
