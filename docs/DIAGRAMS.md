```mermaid
flowchart TB
    %% Upstream
    subgraph Edge["Upstream Edge"]
        Client["Upstream Payment Initiator<br/>(Mobile App / Merchant Portal)"]
    end

    %% Hot Path
    subgraph HotPath["Hot Path — Synchronous & Deterministic"]
        API["API Service (FastAPI)<br/>app/main.py · Python 3.12 · :8000"]
        Redis[("Redis 7<br/>Fast-Gate & Circuit State · :6379<br/>idem:{key} (24h TTL)<br/>circuit:partner_bank (30s TTL)")]
        PG[("PostgreSQL 16 — ACID Ledger<br/>init.sql · :5432<br/>accounts · transactions · outbox_events<br/>Partial Indexes: PENDING / DLQ / PROCESSING / FAILED")]
    end

    %% Settlement Path
    subgraph SettlementPath["Settlement Path — Async & Self-Healing"]
        Worker["Background Worker<br/>app/worker.py · stop_grace_period: 15s<br/>SIGTERM / SIGINT Graceful Drain"]
        Partner["Downstream Partner Bank API<br/>PARTNER_BANK_URL<br/>(/mock-partner-bank simulator)"]
    end

    %% Intelligence Path
    subgraph AIOps["Intelligence Path — Post-Failure AIOps"]
        PII["PII Redaction Layer<br/>app/core_utils.py · mask_pii()<br/>(Pure Python · Rust/PyO3 Seam)"]
        LLM["Gemini AI Ops / MOCK_MODE<br/>google-genai · Structured JSON"]
    end

    %% Verification
    subgraph Verification["Verification & Tooling"]
        Chaos["Chaos Test & Demo Scripts<br/>tests/chaos_test.py · demo.sh"]
    end

    %% Edges: Hot Path
    Client -->|"POST /v1/settle<br/>Idempotency-Key"| API
    API -->|"1. Check / SETEX idem:{key} (<2ms)"| Redis
    API -->|"2. Atomic ACID Tx (A-Z Row Lock,<br/>Ledger, PROCESSING/COMPLETED, Outbox PENDING)"| PG

    %% Edges: Settlement Path
    Worker -->|"Check circuit:partner_bank /<br/>Incr fail counter"| Redis
    Worker -->|"Poll 500ms (SKIP LOCKED,<br/>ORDER BY next_retry_at, created_at)"| PG
    Worker -->|"HTTP POST (httpx timeout 3.0s,<br/>backoff + jitter)"| Partner

    %% Edges: AIOps Path
    PG -->|"Fetch DEAD_LETTER (summary IS NULL)<br/>+ last_error + trace_id logs"| PII
    PII -->|"Scrubbed payload<br/>(ACCT_****1234, [REDACTED])"| LLM
    LLM -->|"Persist ai_triage_summary JSONB"| PG
    Redis -.->|"Error metrics for<br/>GET /v1/ops/incident-brief"| LLM

    %% Edges: Verification
    Chaos -.->|"50–100x duplicate flood<br/>+ failure mode toggles"| API
    Chaos -.->|"Mid-batch docker kill<br/>/ SIGTERM recovery test"| Worker
```

```mermaid
flowchart LR
    subgraph AWS["AWS Operational Plane (Zero-Cost OLTP · Real-Time)"]
        CC["Payment Request<br/>(Mobile / Merchant / Paytm)"]
        LA["AWS Lambda — API<br/>(FastAPI · Function URL)"]
        Upstash[("Upstash Redis<br/>Idempotency & Circuit Breaker")]
        Neon[("Neon PostgreSQL<br/>ACID Ledger")]
        SQS["Amazon SQS + Native DLQ<br/>(maxReceiveCount = 3)"]
        LW["AWS Lambda — Worker<br/>(Settlement Consumer)"]
        Bank["Partner Bank API<br/>(Core Banking / IOB)"]
        CW["Amazon CloudWatch<br/>(DLQ Alarm > 1 min)"]
        S3[("Amazon S3 Audit Bucket<br/>5 GB Free · Raw JSON")]

        CC --> LA
        LA <--> Upstash
        LA <--> Neon
        LA --> SQS
        LA -.->|"Raw audit JSON"| S3
        SQS --> LW
        LW --> Bank
        SQS -.->|"DLQ > 1 min"| CW
        LW -.->|"Archive settled / DLQ JSON"| S3
    end

    subgraph DBX["Databricks Free Edition Plane (OLAP Lakehouse & AI Analytics)"]
        Vol[("Unity Catalog Volume<br/>/Volumes/workspace/<br/>settlement_prod/raw_events")]
        Bronze["Bronze Table<br/>bronze_settlement_events<br/>(read_files + _rescued_data)"]
        Silver["Silver Table<br/>silver_reconciled_ledger<br/>(DECIMAL(12,2), dedup, PII mask,<br/>EXPECT amount > 0 DROP ROW)"]
        Gold["Gold Tables<br/>gold_partner_sla_metrics<br/>gold_dlq_summary"]
        AISQL["ai_query() / AI Playground<br/>(DLQ Root-Cause Triage)"]
        Genie["SQL Dashboard & AI Genie<br/>(2X-Small Serverless SQL Warehouse)"]

        Vol --> Bronze --> Silver --> Gold
        Gold --> AISQL --> Genie
        Gold --> Genie
    end

    S3 ==>|"Databricks SDK / REST API<br/>(No direct external mount on Free Edition)"| Vol
```

```mermaid
sequenceDiagram
    autonumber
    actor Client as Mobile / Merchant App
    participant API as FastAPI (app/main.py)
    participant Redis as Redis 7
    participant PG as PostgreSQL 16

    Client->>API: POST /v1/settle (Idempotency-Key: req_998877)
    API->>Redis: GET idem:req_998877

    alt Cache Hit (Ghost Timeout Retry)
        Redis-->>API: Cached response JSON
        API-->>Client: 200 OK (< 2ms, no DB hit)
    else Cache Miss
        Redis-->>API: nil
        API->>PG: BEGIN — INSERT transactions (status='PROCESSING')
        alt In-Flight Duplicate Race (~1ms apart)
            PG-->>API: UniqueViolationError
            API-->>Client: 409 Conflict (Request in progress)
        else First Request
            API->>PG: SELECT accounts ORDER BY account_id FOR UPDATE (A-Z lock)
            API->>PG: Deduct sender, credit receiver (NUMERIC 12,2)
            API->>PG: UPDATE transactions SET status='COMPLETED', response_payload
            API->>PG: INSERT outbox_events (status='PENDING')
            API->>PG: COMMIT (Atomic — avoids dual-write)
            API->>Redis: SETEX idem:req_998877 (TTL 24h)
            API-->>Client: 200 OK (Committed response)
        end
    end
```

```mermaid
sequenceDiagram
    autonumber
    participant Worker as Worker (app/worker.py)
    participant Redis as Redis 7
    participant PG as PostgreSQL 16
    participant Bank as Partner Bank API (IOB)

    loop Every 500ms (until SIGTERM/SIGINT graceful drain)
        Worker->>Redis: GET circuit:partner_bank
        alt Circuit is OPEN
            Redis-->>Worker: OPEN
            Note over Worker: Sleep 5s and skip polling
        else Circuit is CLOSED
            Redis-->>Worker: CLOSED / nil
            Worker->>PG: Claim batch (FOR UPDATE SKIP LOCKED)<br/>& immediately mark 'IN_PROGRESS' (releases DB lock)
            PG-->>Worker: Claimed batch of events (up to 10)
            
            loop For each event in batch
                Worker->>Bank: HTTP POST settlement (httpx timeout 3.0s)

                alt Partner Returns 200 OK
                    Bank-->>Worker: 200 OK
                    Worker->>PG: UPDATE outbox_events SET status='SETTLED'
                    Worker->>Redis: DEL fail_count:partner_bank
                else Partner Fails (500 / Timeout / Error)
                    Bank-->>Worker: Error / Timeout
                    Worker->>Redis: INCR fail_count:partner_bank
                    opt Consecutive Failures >= 5
                        Worker->>Redis: SETEX circuit:partner_bank = OPEN (TTL 30s)
                    end
                    alt retry_count < 3
                        Note over Worker: delay = 2^retry_count + Uniform(0.1, 0.5)s
                        Worker->>PG: UPDATE outbox_events SET status='PENDING',<br/>retry_count += 1, next_retry_at
                    else retry_count >= 3 (Exhausted)
                        Worker->>PG: UPDATE outbox_events SET status='DEAD_LETTER', last_error
                    end
                end
            end
        end
    end

```

```mermaid
sequenceDiagram
    autonumber
    actor Ops as Ops Engineer / Trigger
    participant API as FastAPI (app/main.py)
    participant PG as PostgreSQL 16
    participant PII as mask_pii() (core_utils.py)
    participant LLM as Gemini / MOCK_MODE

    Ops->>API: POST /v1/ops/triage-dlq (or Event-Driven Trigger)
    API->>PG: SELECT * FROM outbox_events<br/>WHERE status='DEAD_LETTER' AND ai_triage_summary IS NULL
    PG-->>API: Raw DLQ rows + last_error + trace_id logs
    API->>PII: mask_pii(payload)
    PII-->>API: Scrubbed payload (ACCT_****1234, [REDACTED])
    API->>LLM: Analyze failure & enforce JSON schema
    LLM-->>API: {failure_category, is_safe_to_replay,<br/>root_cause_summary, compliance_audit_note}
    API->>PG: UPDATE outbox_events SET ai_triage_summary = JSONB
    API-->>Ops: Structured Triage & Audit Report
```