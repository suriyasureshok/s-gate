# S-Gate: Verified Performance, Chaos & Reliability Metrics

> **Environment:** Local Docker Compose stack (`postgres:16-alpine`, `redis:7-alpine`, Python 3.12 FastAPI + Worker). All PostgreSQL metrics below were measured against local Docker PostgreSQL (prior to Neon cloud migration).

---

## 1. Load & Conservation Benchmark (`tests/load_test.py`)

Workload: **500 requests** (**350 unique ₹1.00 settlements** + **150 duplicate retries**) at **concurrency 25**, using `httpx.AsyncClient` keep-alive pooling.

### 1.1 Before vs. After Tuning

| Metric | Baseline (1 Worker, 1 Hot Row) | Tuned (4 Workers, 20 Account Pairs) | Improvement |
|---|---|---|---|
| **Uvicorn Workers** | `1` | `4` (`--workers 4`) | `4×` processes |
| **Account Distribution** | `1` hot pair (`ACC_MERCHANT_01` → `ACC_VENDOR_99`) | `20` pairs (`ACC_BENCH_M01..20` → `ACC_BENCH_V01..20`) | Eliminated single-row lock queue |
| **Total Duration (s)** | `5.19 s` | **`2.91 s`** | **`1.78×` faster** |
| **Total Throughput (RPS)** | `96.41 RPS` | **`171.65 RPS`** | **`+78%`** |
| **Client Cache-Hit p50 / p95 (ms)** | `274.85 / 847.03 ms` | **`124.71 / 253.79 ms`** | **`-55% p50 / -70% p95`** |
| **Client Commit p50 / p95 (ms)** | `183.67 / 481.07 ms` | **`118.79 / 285.67 ms`** | **`-35% p50 / -41% p95`** |
| **Server `CACHE_HIT` p50 / p95 (ms)** | `~0.49 – 0.66 ms` (sampled) | **`0.60 / 1.75 ms`** | **Sub-millisecond Redis gate** |
| **Server `LEDGER_COMMITTED` p50 / p95 (ms)** | *(not aggregated)* | **`10.33 / 107.91 ms`** | Full ACID + Outbox commit |
| **HTTP Status Breakdown** | `{200: 500}` | **`{200: 500}`** | Zero errors |
| **Total System Money (Before → After)** | `105000.00 → 105000.00` | **`325000.00 → 325000.00`** | **100% conserved** |
| **Benchmark Merchant Debit (exp `350.00`)** | `350.00` | **`350.00`** | **Exact to ₹0.00** |

---

## 2. How to Explain Client-Side vs. Server-Side Latency

If an interviewer asks: *"Why is client-side Cache-Hit p50 `124.71 ms` (or `274.85 ms` baseline) when Redis takes `< 1 ms`?"*

1. **Server-Side Proof (`0.60 ms` p50 / `1.75 ms` p95):** Structured JSON logs measured directly inside FastAPI confirm the Redis fast-gate (`GET idem:{key}`) finishes in **under 1 millisecond** without touching PostgreSQL.
2. **Client-Side Queuing & Contention:** In the baseline test, all 350 unique writes locked the exact same sender/receiver row (`ACC_MERCHANT_01` → `ACC_VENDOR_99`) inside a single Uvicorn process sharing the local Docker VM CPU with the load generator. Requests queued behind row locks and the event loop before their HTTP response was read by the client.
3. **Scaling Proof:** Adding `--workers 4` and spreading load across 20 account pairs immediately nearly **doubled throughput** (`96.41` → `171.65 RPS`) and cut client p95 cache-hit latency by **70%** (`847.03` → `253.79 ms`).

---

## 3. Fault Tolerance, Chaos & AI Ops Verification Results

| Test Suite | Scenario | Measured Result | Status |
|---|---|---|---|
| **Chaos Test A** (`tests/chaos_test.py`) | 50x concurrent duplicate `Idempotency-Key` flood (`₹500.00`) | `statuses={409: 49, 200: 1}`, `unique_tx_ids=1`, `db_rows=1`, `merchant_delta=500.00` | **PASS** |
| **Chaos Test B** (`tests/chaos_test.py`) | 15 unique `₹100.00` transfers + mid-batch `docker compose kill worker` | `settled=15/15`, `total_system_balance=105000.00` | **PASS** |
| **Mock Bank Outage** | `mode=500`, 6 settlements | `circuit:partner_bank=OPEN` (TTL `26s`), `6/6` escalated to `DEAD_LETTER` after 3 retries | **PASS** |
| **Closed-Loop DLQ Recovery** | `POST /v1/ops/dlq/{event_id}/replay` & `/refund` | Replay → `ACCEPTED / SETTLED`; Refund → `REVERSED / REFUNDED`, balance exact | **PASS** |
| **Stress & AI Triage** (`tests/stress_and_ai_test.py`) | 20 concurrent outage requests + `X-AI-Mode: MOCK` | `accepted=20/20`, breaker `OPEN`, `triaged=10`, `valid_schema=True`, `masked_ids=True`, `/dashboard=200` | **PASS** |

---

## 4. Notable Production Bug Caught & Fixed Under Load

* **PostgreSQL FK Lock-Upgrade Deadlock (`DeadlockDetectedError`):** Under 15 concurrent unique transfers, `INSERT INTO transactions` acquired `FOR KEY SHARE` locks on both referenced `accounts` rows via foreign keys. The subsequent `SELECT ... ORDER BY account_id ASC FOR UPDATE` attempted to upgrade `FOR KEY SHARE` → `FOR UPDATE` simultaneously across transactions, causing a deadlock.
* **Fix:** Switched the balance lock in `app/main.py` from `FOR UPDATE` to **`FOR NO KEY UPDATE`** (since settlement and refund updates only modify `balance`, never the PK `account_id`). Zero deadlocks occurred across all subsequent 50x duplicate floods and 500-request load runs.

---

## 5. Sample Structured JSON Logs

```json
{"timestamp": "2026-12-30T06:50:26.898571+00:00", "service": "api", "level": "INFO", "event": "CACHE_HIT", "trace_id": "trc_476c26d0766c", "idempotency_key": "load_b843e5c2_u280", "duration_ms": 0.66}
{"timestamp": "2026-12-30T06:50:26.263257+00:00", "service": "worker", "level": "INFO", "event": "BANK_SETTLED", "trace_id": "trc_c26c4f0210aa", "event_id": "4db73678-34f5-4702-8a96-c91680cf65ce", "duration_ms": 4.6}
```

---

## 6. Reproducing the Benchmark

```bash
docker compose up -d --build
python tests/load_test.py
python tests/chaos_test.py
python tests/stress_and_ai_test.py
```
