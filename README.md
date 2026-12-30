# S-Gate — Fault-Tolerant BFSI Settlement & Reconciliation Gateway

**S-Gate is a fault-tolerant BFSI settlement middleware sitting between Merchant Apps (submitting customer payout instructions) and Clearing Banks (executing intra-bank & inter-bank transfers). It guarantees zero duplicate charges and zero lost rupees during network drops or bank outages, using AI strictly post-failure for PII-masked incident triage.**

---

## Domain Boundary & Transfer Model

1. **Merchant App (Instruction Origin):** Institutional apps (`LIC_TREASURY`, `NSE_CLEARING`, `TATA_STEEL_ERP`, `BAJAJ_FIN_DISB`, `TCS_BANCS_HUB`) submit customer payout instructions (`POST /v1/settle` with `Idempotency-Key`) to S-Gate.
2. **S-Gate Reliability Boundary:** S-Gate deduplicates retries via Redis, reserves funds atomically in Neon PostgreSQL (`FOR NO KEY UPDATE` + Transactional Outbox), emits to AWS SQS, and protects downstream connections with a circuit breaker.
3. **Executing Bank (Clearing Rail):** Downstream partner banks (`IOB`, `SBI`, `HDFC`, `ICICI`, `AXIS`) execute either:
   * **`INTRA_BANK`** (`source_bank == destination_bank`, e.g., `IOB → IOB`) — Same-bank internal book transfer (`~120ms` SLA).
   * **`INTER_BANK`** (`source_bank != destination_bank`, e.g., `HDFC → IOB`) — NEFT/RTGS cross-bank clearing rail (`~450ms` SLA).

---

## 4-Stage Pipeline & Architecture Diagram

```text
[1. Merchant Customer Request (Idempotency-Key)]
        │
        ▼
[2. Redis Fast-Gate (<1ms) + Neon ACID Outbox (accounts + transactions + outbox_events)]
        │
        ▼
[3. AWS SQS + Worker Lambda (Circuit Breaker & INTRA/INTER_BANK Clearing Rail) ──► S3 Audit]
        │  (after maxReceiveCount=3 failures -> SQS DLQ / Neon DEAD_LETTER)
        ▼
[4. Post-Failure AI Triage (mask_pii() -> Gemini) ──► Replay (PENDING) or Compensating Refund]
```

```mermaid
flowchart TB
    Client["Merchant App (Instruction Origin)<br/>LIC_TREASURY · NSE_CLEARING · TATA_STEEL_ERP · BAJAJ_FIN_DISB · TCS_BANCS_HUB"]
    API["FastAPI API / AWS Lambda (Mangum)<br/>app/main.py · app/lambda_api.py"]
    Redis[("Upstash Redis / Redis 7<br/>idem:{key} (24h TTL)<br/>circuit:partner_bank (30s TTL)")]
    Neon[("Neon Serverless PostgreSQL<br/>accounts · merchants · partner_banks · merchant_bank_routes<br/>transactions · outbox_events")]
    Worker["Async Worker / SQS Lambda<br/>app/worker.py · app/lambda_worker.py"]
    SQS["Amazon SQS + DLQ<br/>(maxReceiveCount = 3)"]
    Bank["Executing Clearing Banks<br/>IOB · SBI · HDFC · ICICI · AXIS<br/>(INTRA_BANK ~120ms | INTER_BANK ~450ms)"]
    S3[("Amazon S3 Audit Archive<br/>7-day auto-expiry lifecycle")]
    AI["PII-Masked AI Ops<br/>mask_pii() → Gemini / MOCK_MODE"]
    DBX["Databricks Lakeflow Medallion<br/>Bronze → Silver → Gold (workspace.sgate)"]

    Client -->|"POST /v1/settle + Idempotency-Key"| API
    API <-->|"Fast-gate (<1ms)"| Redis
    API <-->|"Atomic ACID tx + Outbox"| Neon
    API -->|"Publish event"| SQS
    Worker <--> Neon
    Worker <--> Redis
    SQS --> Worker
    Worker -->|"httpx timeout 3.0s"| Bank
    Worker -->|"Write audit JSON"| S3
    Neon -->|"DEAD_LETTER + mask_pii()"| AI
    Neon -->|"NDJSON export"| DBX
```

---

## Live Cloud Endpoints

* **AWS Lambda Operations Console (`ap-south-1`):** https://4f6dslvuag6n2uzwzkjw3qowu40azlgk.lambda-url.ap-south-1.on.aws/dashboard
* **AWS Lambda Swagger Docs (`ap-south-1`):** https://4f6dslvuag6n2uzwzkjw3qowu40azlgk.lambda-url.ap-south-1.on.aws/docs
* **Databricks Lakeflow Medallion Pipeline (`workspace.sgate`):** https://dbc-f1608197-cd73.cloud.databricks.com/pipelines/04ed5745-7ac0-4d0c-9ffc-b7d33563789b

---

## SOLID Modular Repository Layout

```text
S-Gate/
├── app/
│   ├── config.py                    # Centralized env vars & resilience constants
│   ├── core_utils.py                # Pure stdlib CPU helpers (mask_pii, format_json_log)
│   ├── domain/
│   │   ├── models.py                # SettleRequest (INTRA/INTER_BANK), TriageReport, DomainError
│   │   └── interfaces.py            # Protocols: LedgerRepo, CacheStore, EventPublisher, BankClient
│   ├── services/
│   │   ├── settlement_service.py    # Idempotency fast-gate + ACID commit + SQS emit + dashboard
│   │   ├── worker_service.py        # Circuit breaker + jittered backoff + DLQ escalation
│   │   └── triage_service.py        # PII redaction + Gemini LIVE (w/ retry) / MOCK triage
│   ├── adapters/
│   │   ├── neon_repo.py             # asyncpg LedgerRepo (PgBouncer statement_cache_size=0)
│   │   ├── upstash_cache.py         # Upstash REST + redis.asyncio CacheStore
│   │   ├── cloudwatch_metrics.py    # boto3 CloudWatch telemetry w/ 30s cache & local fallback
│   │   ├── partner_bank_http.py     # httpx BankClient
│   │   ├── sqs_publisher.py         # boto3 SQS EventPublisher
│   │   └── s3_archiver.py           # boto3 S3 audit archiver
│   ├── static/dashboard.html        # Monochrome AWS Console Operations & Analytics UI
│   ├── main.py                      # FastAPI HTTP entrypoint
│   ├── worker.py                    # Async worker loop (SIGTERM/SIGINT graceful drain)
│   ├── lambda_api.py                # AWS Lambda API handler via Mangum(app)
│   └── lambda_worker.py             # AWS Lambda SQS batch handler (ReportBatchItemFailures)
├── databricks/
│   └── lakeflow_medallion.sql       # Bronze / Silver / Gold Lakeflow pipeline (workspace.sgate)
├── scripts/
│   ├── migrate_neon.py              # Direct-URL Neon schema migration runner
│   └── export_to_databricks.py      # Neon → NDJSON → Unity Catalog Volume uploader
├── tests/                           # Chaos, stress/AI, load benchmark, and e2e showcase suites
└── docs/                            # Complete PRD, Architecture, DB, API, Worker, AI & Metrics specs
```

---

## Quickstart (Local Docker Preview)

```bash
cp .env.example .env
docker compose up -d --build
```

* **Local Operations Console:** http://localhost:8000/dashboard
* **Local Swagger UI:** http://localhost:8000/docs

---

## Verified Benchmarks & Reports

* **End-to-End Cloud Report:** [E2E_TEST_REPORT.md](./E2E_TEST_REPORT.md)
* **Load & Chaos Metrics (`171.65 RPS`, `0.60 ms` Redis gate, `100%` balance conservation):** [docs/METRICS.md](./docs/METRICS.md)
* **Product Specification Suite:** [docs/PRODUCT_DETAILS.md](./docs/PRODUCT_DETAILS.md)
