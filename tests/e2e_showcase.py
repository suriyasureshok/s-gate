"""Clean reset-and-seed end-to-end showcase for S-Gate (Neon + Upstash + Gemini + Databricks).

Steps:
1. Clean reset of Neon (transactions, outbox_events, balances) and Upstash Redis (FLUSHDB).
2. Run 5 real-world business scenarios against live FastAPI endpoints (A-E).
3. Upload showcase NDJSON & trigger Databricks Lakeflow Job `sgate-end-to-end-reconciliation`
   (falling back to uploading NDJSON + triggering pipeline `sgate-medallion-pipelinene` /
   `sgate-medallion-pipeline` if the job is not found).
"""

import asyncio
import io
import json
import os
import time
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import asyncpg
import httpx
from databricks.sdk import WorkspaceClient
from dotenv import load_dotenv

API_BASE_URL = "http://localhost:8000"
VOLUME_DIR = "/Volumes/workspace/sgate/raw_events"
TARGET_JOB_NAME = "sgate-end-to-end-reconciliation"
FALLBACK_PIPELINE_NAMES = ("sgate-medallion-pipelinene", "sgate-medallion-pipeline")

EXPORT_QUERY = """
SELECT
    t.tx_id::text,
    t.idempotency_key,
    t.trace_id,
    t.from_account,
    t.to_account,
    t.amount::text,
    t.status AS tx_status,
    o.event_id::text,
    o.status AS outbox_status,
    o.retry_count,
    o.last_error,
    o.ai_triage_summary::text,
    t.created_at::text
FROM transactions t
INNER JOIN outbox_events o ON t.tx_id = o.tx_id
ORDER BY t.created_at ASC;
"""


async def upstash_exec(
    client: httpx.AsyncClient, rest_url: str, rest_token: str, *cmd: str
):
    resp = await client.post(
        rest_url.rstrip("/"),
        headers={"Authorization": f"Bearer {rest_token}"},
        json=list(cmd),
    )
    resp.raise_for_status()
    return resp.json().get("result")


async def flush_redis() -> None:
    rest_url = (
        os.getenv("REDIS_REST_URL") or os.getenv("UPSTASH_REDIS_REST_URL") or ""
    ).strip()
    rest_token = (
        os.getenv("REDIS_REST_TOKEN") or os.getenv("UPSTASH_REDIS_REST_TOKEN") or ""
    ).strip()
    if rest_url and rest_token:
        async with httpx.AsyncClient(timeout=15.0) as client:
            await upstash_exec(client, rest_url, rest_token, "FLUSHDB")
        print("[RESET] Upstash Redis flushed via REST API (FLUSHDB).")
        return

    redis_url = os.getenv("REDIS_URL", "").strip()
    if redis_url:
        import redis.asyncio as aioredis

        r = aioredis.from_url(redis_url, decode_responses=True)
        try:
            await r.flushdb()
        finally:
            await r.aclose()
        print("[RESET] Redis flushed via REDIS_URL (FLUSHDB).")
    else:
        print("[RESET] No Redis URL found; skipped FLUSHDB.")


async def clear_circuit_breaker() -> None:
    rest_url = (
        os.getenv("REDIS_REST_URL") or os.getenv("UPSTASH_REDIS_REST_URL") or ""
    ).strip()
    rest_token = (
        os.getenv("REDIS_REST_TOKEN") or os.getenv("UPSTASH_REDIS_REST_TOKEN") or ""
    ).strip()
    if rest_url and rest_token:
        async with httpx.AsyncClient(timeout=10.0) as client:
            await upstash_exec(
                client,
                rest_url,
                rest_token,
                "DEL",
                "circuit:partner_bank",
                "fail_count:partner_bank",
            )


async def wait_for_statuses(
    conn: asyncpg.Connection,
    trace_ids: list[str],
    expected_status: str,
    timeout_s: float = 45.0,
    fast_forward_retries: bool = False,
) -> int:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        count = await conn.fetchval(
            """
            SELECT COUNT(*)
            FROM outbox_events
            WHERE trace_id = ANY($1) AND status = $2
            """,
            trace_ids,
            expected_status,
        )
        if count == len(trace_ids):
            return count
        if fast_forward_retries:
            await clear_circuit_breaker()
            await conn.execute(
                """
                UPDATE outbox_events
                SET next_retry_at = NOW()
                WHERE trace_id = ANY($1) AND status = 'PENDING'
                """,
                trace_ids,
            )
        await asyncio.sleep(1.0)
    raise TimeoutError(
        f"Timed out waiting for {len(trace_ids)} events to reach {expected_status}"
    )


async def send_settlement(
    client: httpx.AsyncClient, idem_key: str, amount: str
) -> dict:
    resp = await client.post(
        f"{API_BASE_URL}/v1/settle",
        headers={"Idempotency-Key": idem_key},
        json={
            "from_account": "ACC_MERCHANT_01",
            "to_account": "ACC_VENDOR_99",
            "amount": amount,
        },
    )
    resp.raise_for_status()
    return resp.json()


def trigger_databricks(records: list[dict]) -> None:
    host = (os.getenv("DATABRICKS_HOST") or "").strip()
    token = (os.getenv("DATABRICKS_TOKEN") or "").strip()
    if not host or not token:
        print("[DATABRICKS] DATABRICKS_HOST or DATABRICKS_TOKEN missing; skipping.")
        return

    w = WorkspaceClient(host=host, token=token)

    # Always upload fresh NDJSON batch so the Lakeflow pipeline sees the clean showcase dataset
    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    ndjson_path = f"{VOLUME_DIR}/settlement_batch_{ts}.json"
    ndjson_bytes = (
        "\n".join(json.dumps(r, default=str) for r in records) + "\n"
    ).encode("utf-8")
    w.files.upload(ndjson_path, io.BytesIO(ndjson_bytes), overwrite=True)
    print(f"[DATABRICKS] Uploaded {len(records)} showcase record(s) to {ndjson_path}")

    # Look up the Lakeflow Job first
    jobs = list(w.jobs.list(name=TARGET_JOB_NAME))
    if jobs:
        job_id = jobs[0].job_id
        print(
            f"[DATABRICKS] Found job '{TARGET_JOB_NAME}' (job_id={job_id}). Triggering run_now..."
        )
        waiter = w.jobs.run_now(job_id=job_id)
        run_id = waiter.run_id
        print(
            f"[DATABRICKS] Job run started (run_id={run_id}). Waiting for completion..."
        )
        finished = waiter.result()
        state = finished.state
        run_url = (
            finished.run_page_url or f"{host.rstrip('/')}/#job/{job_id}/run/{run_id}"
        )
        print(
            f"[DATABRICKS] Job run completed: "
            f"life_cycle_state={state.life_cycle_state}, result_state={state.result_state}"
        )
        print(f"[DATABRICKS] Run Status URL: {run_url}")
        return

    # Fallback: trigger the ETL pipeline directly
    print(
        f"[DATABRICKS] Job '{TARGET_JOB_NAME}' not found; looking for pipeline fallback..."
    )
    matched_pipeline = None
    for p in w.pipelines.list_pipelines():
        if p.name in FALLBACK_PIPELINE_NAMES:
            matched_pipeline = p
            break

    if not matched_pipeline:
        print(
            f"[DATABRICKS] Neither job '{TARGET_JOB_NAME}' nor pipeline "
            f"{FALLBACK_PIPELINE_NAMES} was found."
        )
        return

    pid = matched_pipeline.pipeline_id
    print(
        f"[DATABRICKS] Triggering pipeline '{matched_pipeline.name}' (pipeline_id={pid})..."
    )
    update = w.pipelines.start_update(pipeline_id=pid, full_refresh=True)
    uid = update.update_id
    deadline = time.monotonic() + 300.0
    final_state = "UNKNOWN"
    while time.monotonic() < deadline:
        info = w.pipelines.get_update(pipeline_id=pid, update_id=uid)
        final_state = str(info.update.state)
        if any(s in final_state for s in ("COMPLETED", "FAILED", "CANCELED")):
            break
        time.sleep(5.0)
    pipeline_url = f"{host.rstrip('/')}/pipelines/{pid}/updates/{uid}"
    print(f"[DATABRICKS] Pipeline update finished: state={final_state}")
    print(f"[DATABRICKS] Pipeline URL: {pipeline_url}")


async def main() -> None:
    root = Path(__file__).resolve().parent.parent
    load_dotenv(root / ".env")

    db_url = os.getenv("DATABASE_URL")
    if not db_url:
        raise SystemExit("ERROR: DATABASE_URL is missing from .env")

    print("=== S-Gate End-to-End Showcase ===")
    run_tag = uuid4().hex[:6]

    conn = await asyncpg.connect(dsn=db_url, statement_cache_size=0)
    try:
        # ------------------------------------------------------------------
        # Step 1 — Clean Reset (Neon + Upstash)
        # ------------------------------------------------------------------
        print("\n--- Step 1: Clean Reset (Neon + Upstash) ---")
        await conn.execute(
            "TRUNCATE TABLE outbox_events, transactions RESTART IDENTITY CASCADE;"
        )
        await conn.execute(
            "UPDATE accounts SET balance = 100000.00, updated_at = NOW() WHERE account_id = 'ACC_MERCHANT_01';"
        )
        await conn.execute(
            "UPDATE accounts SET balance = 5000.00, updated_at = NOW() WHERE account_id = 'ACC_VENDOR_99';"
        )
        print(
            "[RESET] Neon truncated & balances reset (Merchant=100000.00, Vendor=5000.00)."
        )
        await flush_redis()

        async with httpx.AsyncClient(timeout=30.0) as client:
            # --------------------------------------------------------------
            # Scenario A — Healthy Settlements (6 payouts)
            # --------------------------------------------------------------
            print("\n--- Scenario A: Healthy Settlements ---")
            await client.post(f"{API_BASE_URL}/mock-partner-bank/mode?mode=healthy")
            healthy_amounts = [
                "1250.00",
                "3400.50",
                "890.00",
                "5000.00",
                "420.00",
                "2150.75",
            ]
            healthy_keys = [
                f"show_{run_tag}_ok_{i+1}" for i in range(len(healthy_amounts))
            ]
            healthy_txs = []
            for key, amt in zip(healthy_keys, healthy_amounts):
                tx = await send_settlement(client, key, amt)
                healthy_txs.append(tx)
                print(f"  [OK] {key} | INR {amt} -> {tx['trace_id']}")

            await wait_for_statuses(
                conn, [t["trace_id"] for t in healthy_txs], "SETTLED"
            )
            print("[PASS] Scenario A: All 6 healthy settlements reached SETTLED.")

            # --------------------------------------------------------------
            # Scenario B — Ghost Timeout Duplicate Protection (3 retries)
            # --------------------------------------------------------------
            print("\n--- Scenario B: Ghost Timeout Duplicate Protection ---")
            dup_key = healthy_keys[0]
            orig_tx_id = healthy_txs[0]["tx_id"]
            bal_before_dup = await conn.fetchval(
                "SELECT balance FROM accounts WHERE account_id = 'ACC_MERCHANT_01';"
            )
            for attempt in range(1, 4):
                replay = await send_settlement(client, dup_key, "1250.00")
                assert (
                    replay["tx_id"] == orig_tx_id
                ), f"Duplicate created new tx_id: {replay}"
                print(
                    f"  [CACHE_HIT] Retry {attempt}/3 -> same tx_id={replay['tx_id']}"
                )
            bal_after_dup = await conn.fetchval(
                "SELECT balance FROM accounts WHERE account_id = 'ACC_MERCHANT_01';"
            )
            assert (
                bal_before_dup == bal_after_dup
            ), "Balance changed during duplicate retries!"
            print(
                "[PASS] Scenario B: 3 duplicate retries replayed with zero extra deduction."
            )

            # --------------------------------------------------------------
            # Scenario C — Transient Bank Outage -> DLQ -> Replay Recovery
            # --------------------------------------------------------------
            print("\n--- Scenario C: Outage -> DLQ -> Replay Recovery ---")
            await client.post(f"{API_BASE_URL}/mock-partner-bank/mode?mode=500")
            await clear_circuit_breaker()
            tx_1500 = await send_settlement(
                client, f"show_{run_tag}_replay_1500", "1500.00"
            )
            tx_2500 = await send_settlement(
                client, f"show_{run_tag}_dlq_2500", "2500.00"
            )

            await wait_for_statuses(
                conn,
                [tx_1500["trace_id"], tx_2500["trace_id"]],
                "DEAD_LETTER",
                timeout_s=60.0,
                fast_forward_retries=True,
            )
            print("  [DLQ] 1500.00 and 2500.00 exhausted retries into DEAD_LETTER.")

            await client.post(f"{API_BASE_URL}/mock-partner-bank/mode?mode=healthy")
            await clear_circuit_breaker()
            ev_1500 = await conn.fetchval(
                "SELECT event_id::text FROM outbox_events WHERE trace_id = $1;",
                tx_1500["trace_id"],
            )
            rep_resp = await client.post(f"{API_BASE_URL}/v1/ops/dlq/{ev_1500}/replay")
            rep_resp.raise_for_status()
            await wait_for_statuses(conn, [tx_1500["trace_id"]], "SETTLED")
            print(f"[PASS] Scenario C: Replayed 1500.00 ({ev_1500}) settled cleanly.")

            # --------------------------------------------------------------
            # Scenario D — 3 DLQ Incidents -> AI Triage -> Compensating Refund
            # --------------------------------------------------------------
            print("\n--- Scenario D: 3 DLQ Incidents -> AI Triage -> Refund ---")
            await client.post(f"{API_BASE_URL}/mock-partner-bank/mode?mode=500")
            await clear_circuit_breaker()
            tx_950 = await send_settlement(
                client, f"show_{run_tag}_refund_950", "950.00"
            )
            tx_1800 = await send_settlement(
                client, f"show_{run_tag}_dlq_1800", "1800.00"
            )

            await wait_for_statuses(
                conn,
                [tx_950["trace_id"], tx_1800["trace_id"]],
                "DEAD_LETTER",
                timeout_s=60.0,
                fast_forward_retries=True,
            )
            print(
                "  [DLQ] Queue now holds 3 distinct DEAD_LETTER incidents (2500.00, 950.00, 1800.00)."
            )

            # Attempt live Gemini triage; fall back cleanly to MOCK if API error
            triage_resp = await client.post(f"{API_BASE_URL}/v1/ops/triage-dlq")
            if triage_resp.status_code != 200:
                print(
                    f"  [WARN] Live triage returned HTTP {triage_resp.status_code}; "
                    "falling back to X-AI-Mode: MOCK."
                )
                triage_resp = await client.post(
                    f"{API_BASE_URL}/v1/ops/triage-dlq",
                    headers={"X-AI-Mode": "MOCK"},
                )
                triage_resp.raise_for_status()
            triage_data = triage_resp.json()
            print(
                f"  [AI] Triaged {triage_data['triaged_count']} DLQ events "
                f"in mode={triage_data['mode']}."
            )

            ev_950 = await conn.fetchval(
                "SELECT event_id::text FROM outbox_events WHERE trace_id = $1;",
                tx_950["trace_id"],
            )
            refund_resp = await client.post(
                f"{API_BASE_URL}/v1/ops/dlq/{ev_950}/refund"
            )
            refund_resp.raise_for_status()
            print(
                f"[PASS] Scenario D: Compensating refund executed for 950.00 ({ev_950})."
            )

            # Restore mock bank healthy and clear circuit breaker
            await client.post(f"{API_BASE_URL}/mock-partner-bank/mode?mode=healthy")
            await clear_circuit_breaker()

        # ------------------------------------------------------------------
        # Scenario E — Financial Conservation Audit
        # ------------------------------------------------------------------
        print("\n--- Scenario E: Financial Conservation Audit ---")
        m_bal = Decimal(
            await conn.fetchval(
                "SELECT balance FROM accounts WHERE account_id = 'ACC_MERCHANT_01';"
            )
        )
        v_bal = Decimal(
            await conn.fetchval(
                "SELECT balance FROM accounts WHERE account_id = 'ACC_VENDOR_99';"
            )
        )
        total = m_bal + v_bal
        counts = {
            r["status"]: r["cnt"]
            for r in await conn.fetch(
                "SELECT status, COUNT(*) AS cnt FROM outbox_events GROUP BY status ORDER BY status;"
            )
        }
        tx_counts = {
            r["status"]: r["cnt"]
            for r in await conn.fetch(
                "SELECT status, COUNT(*) AS cnt FROM transactions GROUP BY status ORDER BY status;"
            )
        }

        print("+--------------------------+------------------+")
        print("| Metric                   | Value            |")
        print("+--------------------------+------------------+")
        print(f"| ACC_MERCHANT_01 Balance  | INR {m_bal:>12.2f} |")
        print(f"| ACC_VENDOR_99 Balance    | INR {v_bal:>12.2f} |")
        print(f"| Total System Money       | INR {total:>12.2f} |")
        print(f"| Expected System Money    | INR {Decimal('105000.00'):>12.2f} |")
        print(
            f"| Conservation Check       | {'PASS (100%)' if total == Decimal('105000.00') else 'FAIL':<16} |"
        )
        print(f"| Outbox Counts            | {str(counts):<16} |")
        print(f"| Transaction Counts       | {str(tx_counts):<16} |")
        print("+--------------------------+------------------+")

        assert total == Decimal("105000.00"), f"Money conservation violated: {total}"

        # Fetch clean showcase records for Databricks
        rows = await conn.fetch(EXPORT_QUERY)
        records = [dict(r) for r in rows]
    finally:
        await conn.close()

    # ----------------------------------------------------------------------
    # Step 3 — Trigger Databricks Lakeflow Job
    # ----------------------------------------------------------------------
    print("\n--- Step 3: Trigger Databricks Lakeflow Job ---")
    trigger_databricks(records)
    print("\n=== E2E Showcase Complete ===")


if __name__ == "__main__":
    asyncio.run(main())
