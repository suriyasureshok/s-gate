# S-Gate End-to-End Test & Cloud Verification Report

**Date:** 2026-12-30  
**Script:** `tests/e2e_showcase.py`  
**Stack:** FastAPI (`--workers 4`) + Async Outbox Worker + **Neon PostgreSQL** (`dawn-cherry-74475409`) + **Upstash Redis** (`sgate-redis`) + **Gemini AI** (`mode=LIVE`) + **Databricks Lakeflow Medallion Pipeline** (`workspace.sgate`)

---

## 1. Executive Summary

| Stage | Result | Notes |
|---|---|---|
| **Step 1 — Clean Reset (Neon + Upstash)** | **PASS** | `TRUNCATE TABLE outbox_events, transactions RESTART IDENTITY CASCADE`, balances reset (`100000.00` / `5000.00`), Upstash Redis `FLUSHDB` via REST API. |
| **Scenario A — Healthy Settlements (6 payouts)** | **PASS** | All 6 payouts (`1250.00`, `3400.50`, `890.00`, `5000.00`, `420.00`, `2150.75`) reached `SETTLED`. |
| **Scenario B — Ghost Timeout Duplicate Protection** | **PASS** | 3 duplicate retries on `show_f46dde_ok_1` returned identical `tx_id=b8934513-5114-4022-9e73-f59af998bf31` from Upstash Redis with zero extra debit. |
| **Scenario C — Outage → DLQ → Replay Recovery** | **PASS** | `1500.00` and `2500.00` exhausted retries to `DEAD_LETTER`; replaying `1500.00` settled cleanly to `SETTLED`. |
| **Scenario D — 3 DLQ Incidents → Live AI Triage → Refund** | **PASS** | All 3 `DEAD_LETTER` incidents (`2500.00`, `950.00`, `1800.00`) triaged in **`mode=LIVE`** via Gemini; compensating refund executed for `950.00` (`REVERSED` / `REFUNDED`). |
| **Scenario E — Financial Conservation Audit** | **PASS (100%)** | `81088.75 + 23911.25 = 105000.00` (exact to ₹0.00). |
| **Step 3A — Databricks Volume NDJSON Upload** | **PASS** | Uploaded 10 showcase records to `/Volumes/workspace/sgate/raw_events/settlement_batch_20261230_135206.json`. |
| **Step 3B — Databricks Job `sgate-end-to-end-reconciliation`** | **PARTIAL** | Task `ingest_neon` exited with `SIGABRT` in Databricks serverless, skipping downstream tasks (see note below). |
| **Step 3C — Lakeflow Medallion Pipeline Direct Trigger** | **PASS** | `sgate-medallion-pipeline` full refresh finished with **`UpdateInfoState.COMPLETED`**, updating Bronze/Silver/Gold tables. |

---

## 2. Scenario Details

### Scenario A — Healthy Settlements
| Key | Amount (INR) | Trace ID | Final Outbox Status |
|---|---:|---|---|
| `show_f46dde_ok_1` | `1250.00` | `trc_357222957390` | `SETTLED` |
| `show_f46dde_ok_2` | `3400.50` | `trc_1747bcd36afc` | `SETTLED` |
| `show_f46dde_ok_3` | `890.00` | `trc_840cd82c6d6e` | `SETTLED` |
| `show_f46dde_ok_4` | `5000.00` | `trc_22d5e52d3cd2` | `SETTLED` |
| `show_f46dde_ok_5` | `420.00` | `trc_0fe9932ea5b8` | `SETTLED` |
| `show_f46dde_ok_6` | `2150.75` | `trc_bab8767eecad` | `SETTLED` |

### Scenario B — Ghost Timeout Duplicate Protection
* Retried `show_f46dde_ok_1` (`1250.00`) **3 times**.
* All 3 responses returned the cached receipt (`tx_id=b8934513-5114-4022-9e73-f59af998bf31`) from Upstash Redis.
* `ACC_MERCHANT_01` balance before and after retries matched identically (zero extra deduction).

### Scenario C — Transient Outage → DLQ → Replay
* Switched mock bank to `500`, sent `1500.00` and `2500.00` → both exhausted retries into `DEAD_LETTER`.
* Restored mock bank to `healthy`, triggered `POST /v1/ops/dlq/bebd34d6-90d1-4bc7-8ec1-a3c5e83fa019/replay` (`1500.00`).
* Background worker picked up and transitioned `1500.00` to `SETTLED`.

### Scenario D — AI Triage (`mode=LIVE`) → Compensating Refund
* Generated 2 more `DEAD_LETTER` incidents (`950.00`, `1800.00`) alongside `2500.00` (3 total in DLQ).
* Called `POST /v1/ops/triage-dlq`: **`Triaged 3 DLQ events in mode=LIVE`** (real Gemini API, PII-masked).
* Triggered `POST /v1/ops/dlq/8eccd90d-c371-46bd-8d62-72507f8160d4/refund` (`950.00`) → transaction marked `REVERSED`, outbox marked `REFUNDED`, funds reversed cleanly.

---

## 3. Financial Conservation Audit (Neon PostgreSQL)

```text
+--------------------------+------------------------------------------------+
| Metric                   | Value                                          |
+--------------------------+------------------------------------------------+
| ACC_MERCHANT_01 Balance  | INR     81088.75                               |
| ACC_VENDOR_99 Balance    | INR     23911.25                               |
| Total System Money       | INR    105000.00                               |
| Expected System Money    | INR    105000.00                               |
| Conservation Check       | PASS (100%)                                    |
| Outbox Counts            | {'DEAD_LETTER': 2, 'REFUNDED': 1, 'SETTLED': 7}|
| Transaction Counts       | {'ACCEPTED': 9, 'REVERSED': 1}                 |
+--------------------------+------------------------------------------------+
```

---

## 4. Databricks Run Details & Links

* **Uploaded Showcase Batch (Unity Catalog Volume):**  
  `/Volumes/workspace/sgate/raw_events/settlement_batch_20261230_135206.json` (`10` records)
* **Lakeflow Job Run (`sgate-end-to-end-reconciliation`, `job_id=701824734131426`, `run_id=457468591626581`):**  
  https://dbc-f1608197-cd73.cloud.databricks.com/jobs/701824734131426/runs/457468591626581
  * *Issue observed:* Task `ingest_neon` terminated with `INTERNAL_ERROR` (`SIGABRT`) inside Databricks serverless (trace ID: `7474653780610965/701824734131426/457468591626581/402799715127333`).
  * *Recommended follow-up:* Because `scripts/export_to_databricks.py` already uploads the NDJSON batch from your local/app host reliably into `/Volumes/workspace/sgate/raw_events/`, you can disable or inspect the `ingest_neon` native driver task inside the Databricks job (often caused by native `asyncpg`/`psycopg` binaries on Databricks serverless) so the job triggers `sgate-medallion-pipeline` directly.
* **Lakeflow Medallion Pipeline Direct Run (`sgate-medallion-pipeline`, `pipeline_id=04ed5745-7ac0-4d0c-9ffc-b7d33563789b`):**  
  **Status:** `UpdateInfoState.COMPLETED`  
  https://dbc-f1608197-cd73.cloud.databricks.com/pipelines/04ed5745-7ac0-4d0c-9ffc-b7d33563789b/updates/94f04f8f-a003-45a4-8e4d-2fd8fd69b56c
