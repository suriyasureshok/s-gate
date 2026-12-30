import asyncio
import json
import subprocess
import time
from uuid import uuid4

import httpx

API_BASE_URL = "http://localhost:8000"
REQUIRED_TRIAGE_FIELDS = {
    "failure_category",
    "is_safe_to_replay",
    "root_cause_summary",
    "compliance_audit_note",
}


def psql_scalar(query: str) -> str:
    result = subprocess.run(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "postgres",
            "psql",
            "-U",
            "bank_admin",
            "-d",
            "settlement_db",
            "-tAc",
            query,
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    return result.stdout.strip()


def redis_cmd(*args: str) -> str:
    result = subprocess.run(
        ["docker", "compose", "exec", "-T", "redis", "redis-cli", *args],
        capture_output=True,
        text=True,
        check=True,
    )
    return result.stdout.strip()


async def main() -> None:
    print("=== S-Gate Mock-Only Stress & AI Triage Verification ===")
    results: list[tuple[str, bool, str]] = []

    async with httpx.AsyncClient(timeout=20.0) as client:
        # 1. Simulate IOB outage (mode=500) and reset circuit counter
        await client.post(f"{API_BASE_URL}/mock-partner-bank/mode?mode=500")
        redis_cmd("DEL", "circuit:partner_bank", "fail_count:partner_bank")

        # 2. Fire 20 concurrent settlement requests
        batch_prefix = f"stress_ai_{uuid4().hex[:8]}"
        tasks = [
            client.post(
                f"{API_BASE_URL}/v1/settle",
                headers={"Idempotency-Key": f"{batch_prefix}_{i:02d}"},
                json={
                    "from_account": "ACC_MERCHANT_01",
                    "to_account": "ACC_VENDOR_99",
                    "amount": "50.00",
                },
            )
            for i in range(20)
        ]
        responses = await asyncio.gather(*tasks)
        ok_count = sum(1 for r in responses if r.status_code == 200)
        trace_ids = [r.json()["trace_id"] for r in responses if r.status_code == 200]
        results.append(
            (
                "20 Concurrent Outage Settlements",
                ok_count == 20,
                f"accepted={ok_count}/20",
            )
        )

        # 3. Verify Circuit Breaker opens
        circuit_opened = False
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            if redis_cmd("GET", "circuit:partner_bank") == "OPEN":
                circuit_opened = True
                break
            await asyncio.sleep(0.5)
        results.append(
            (
                "Circuit Breaker Trip",
                circuit_opened,
                f"circuit:partner_bank={'OPEN' if circuit_opened else 'NOT_OPEN'}",
            )
        )

        # 4. Wait for events to exhaust retries and land in DEAD_LETTER
        # Fast-forward next_retry_at & clear circuit TTL only after verifying breaker tripped
        # so the stress test finishes quickly while exercising the real worker retry -> DLQ path.
        in_clause = ", ".join(f"'{tid}'" for tid in trace_ids)
        dlq_count = 0
        dlq_deadline = time.monotonic() + 60.0
        while time.monotonic() < dlq_deadline:
            dlq_count = int(
                psql_scalar(
                    f"SELECT COUNT(*) FROM outbox_events "
                    f"WHERE trace_id IN ({in_clause}) AND status = 'DEAD_LETTER';"
                )
            )
            if dlq_count >= 10:
                break
            redis_cmd("DEL", "circuit:partner_bank")
            psql_scalar(
                f"UPDATE outbox_events SET next_retry_at = NOW() "
                f"WHERE trace_id IN ({in_clause}) AND status = 'PENDING';"
            )
            await asyncio.sleep(1.0)
        results.append(
            (
                "DLQ Escalation",
                dlq_count >= 10,
                f"dead_lettered={dlq_count}/20",
            )
        )

        # 5. Trigger POST /v1/ops/triage-dlq strictly with X-AI-Mode: MOCK
        triage_resp = await client.post(
            f"{API_BASE_URL}/v1/ops/triage-dlq",
            headers={"X-AI-Mode": "MOCK"},
        )
        triage_json = triage_resp.json()
        triaged_list = triage_json.get("results", [])

        valid_schema = True
        has_masked_ids = False
        for item in triaged_list:
            summary = item.get("ai_triage_summary", {})
            if not REQUIRED_TRIAGE_FIELDS.issubset(summary.keys()):
                valid_schema = False
            serialized = json.dumps(summary)
            if "****" in serialized:
                has_masked_ids = True

        ai_ok = (
            triage_resp.status_code == 200
            and triage_json.get("mode") == "MOCK"
            and len(triaged_list) >= 1
            and valid_schema
            and has_masked_ids
        )
        results.append(
            (
                "Mock AI DLQ Triage & PII Masking",
                ai_ok,
                f"mode={triage_json.get('mode')}, triaged={len(triaged_list)}, "
                f"valid_schema={valid_schema}, masked_ids={has_masked_ids}",
            )
        )

        # 6. Verify Dashboard & Dashboard Data return 200 OK
        dash_html = await client.get(f"{API_BASE_URL}/dashboard")
        dash_data = await client.get(f"{API_BASE_URL}/v1/ops/dashboard-data")
        dash_ok = dash_html.status_code == 200 and dash_data.status_code == 200
        results.append(
            (
                "Dashboard Endpoints (200 OK)",
                dash_ok,
                f"/dashboard={dash_html.status_code}, /v1/ops/dashboard-data={dash_data.status_code}",
            )
        )

        # 7. Restore mock bank to healthy
        await client.post(f"{API_BASE_URL}/mock-partner-bank/mode?mode=healthy")
        redis_cmd("DEL", "circuit:partner_bank", "fail_count:partner_bank")

    for name, passed, detail in results:
        print(f"[{'PASS' if passed else 'FAIL'}] {name}: {detail}")

    all_passed = all(p for _, p, _ in results)
    print(f"Overall Result: {'ALL CHECKS PASSED' if all_passed else 'FAILED'}")
    if not all_passed:
        raise SystemExit(1)


if __name__ == "__main__":
    asyncio.run(main())
