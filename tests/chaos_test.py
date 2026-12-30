import asyncio
import subprocess
import time
from decimal import Decimal
from uuid import uuid4

import httpx

API_BASE_URL = "http://localhost:8000"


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


async def post_settle(
    client: httpx.AsyncClient,
    idem_key: str,
    amount: str,
    from_account: str = "ACC_MERCHANT_01",
    to_account: str = "ACC_VENDOR_99",
) -> httpx.Response:
    return await client.post(
        f"{API_BASE_URL}/v1/settle",
        headers={"Idempotency-Key": idem_key},
        json={
            "from_account": from_account,
            "to_account": to_account,
            "amount": amount,
        },
    )


async def test_a_duplicate_race_flood(client: httpx.AsyncClient) -> tuple[bool, str]:
    idem_key = f"chaos_dup_{uuid4().hex[:10]}"
    balance_before = Decimal(
        psql_scalar(
            "SELECT balance FROM accounts WHERE account_id = 'ACC_MERCHANT_01';"
        )
    )

    # Fire 50 concurrent requests with the exact same Idempotency-Key for ₹500.00
    tasks = [post_settle(client, idem_key, "500.00") for _ in range(50)]
    responses = await asyncio.gather(*tasks)

    status_counts: dict[int, int] = {}
    tx_ids: set[str] = set()
    for resp in responses:
        status_counts[resp.status_code] = status_counts.get(resp.status_code, 0) + 1
        if resp.status_code == 200:
            tx_ids.add(resp.json()["tx_id"])

    db_tx_count = int(
        psql_scalar(
            f"SELECT COUNT(*) FROM transactions WHERE idempotency_key = '{idem_key}';"
        )
    )
    balance_after = Decimal(
        psql_scalar(
            "SELECT balance FROM accounts WHERE account_id = 'ACC_MERCHANT_01';"
        )
    )
    delta = balance_before - balance_after

    only_valid_statuses = set(status_counts.keys()).issubset({200, 409})
    ok_200_count = status_counts.get(200, 0)
    passed = (
        only_valid_statuses
        and ok_200_count >= 1
        and len(tx_ids) == 1
        and db_tx_count == 1
        and delta == Decimal("500.00")
    )
    detail = (
        f"statuses={status_counts}, unique_tx_ids={len(tx_ids)}, "
        f"db_rows={db_tx_count}, merchant_delta={delta}"
    )
    return passed, detail


async def test_b_worker_kill_and_recovery(
    client: httpx.AsyncClient,
) -> tuple[bool, str]:
    # Ensure mock partner bank is healthy and circuit breaker is clear
    await client.post(f"{API_BASE_URL}/mock-partner-bank/mode?mode=healthy")
    redis_cmd("DEL", "circuit:partner_bank", "fail_count:partner_bank")

    batch_prefix = f"chaos_kill_{uuid4().hex[:8]}"
    keys = [f"{batch_prefix}_{i:02d}" for i in range(15)]

    # Fire 15 unique ₹100.00 settlements
    responses = await asyncio.gather(*(post_settle(client, k, "100.00") for k in keys))
    ok_count = sum(1 for r in responses if r.status_code == 200)
    if ok_count != 15:
        return False, f"Expected 15/15 200 OK submissions, got {ok_count}/15"

    trace_ids = [r.json()["trace_id"] for r in responses]
    in_clause = ", ".join(f"'{tid}'" for tid in trace_ids)

    # Immediately kill worker mid-batch
    subprocess.run(["docker", "compose", "kill", "worker"], check=True)

    # Wait 4 seconds for Docker's restart: unless-stopped to resurrect the worker
    await asyncio.sleep(4.0)

    # Check if worker auto-restarted (Docker's `docker kill` counts as a stop on some engines)
    ps_out = subprocess.run(
        ["docker", "compose", "ps", "--status", "running", "--services"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    auto_restarted = "worker" in ps_out.split()

    if not auto_restarted:
        # Log Docker Engine behavior and start worker so full drain & ledger check can complete
        subprocess.run(["docker", "compose", "start", "worker"], check=True)

    # Poll PostgreSQL until all 15 events reach 'SETTLED' (max 60s)
    settled = 0
    deadline = time.monotonic() + 60.0
    while time.monotonic() < deadline:
        settled = int(
            psql_scalar(
                f"SELECT COUNT(*) FROM outbox_events "
                f"WHERE trace_id IN ({in_clause}) AND status = 'SETTLED';"
            )
        )
        if settled == 15:
            break
        await asyncio.sleep(1.0)

    total_balance = Decimal(psql_scalar("SELECT SUM(balance) FROM accounts;"))
    passed = settled == 15 and total_balance == Decimal("105000.00")
    restart_note = "auto-restarted" if auto_restarted else "manual-start-after-sigkill"
    detail = (
        f"settled={settled}/15, worker_restart={restart_note}, "
        f"total_system_balance={total_balance}"
    )
    return passed, detail


async def main() -> None:
    print("=== S-Gate Chaos Verification Suite ===")
    async with httpx.AsyncClient(timeout=15.0) as client:
        pass_a, detail_a = await test_a_duplicate_race_flood(client)
        print(
            f"[{'PASS' if pass_a else 'FAIL'}] Test A (Duplicate Race Flood): {detail_a}"
        )

        pass_b, detail_b = await test_b_worker_kill_and_recovery(client)
        print(
            f"[{'PASS' if pass_b else 'FAIL'}] Test B (Worker Kill & Recovery): {detail_b}"
        )

    print("=== Audit Summary ===")
    total_balance = Decimal(psql_scalar("SELECT SUM(balance) FROM accounts;"))
    print(f"Total System Balance: {total_balance} (expected: 105000.00)")
    all_passed = pass_a and pass_b and total_balance == Decimal("105000.00")
    print(f"Overall Result: {'ALL CHECKS PASSED' if all_passed else 'FAILED'}")
    if not all_passed:
        raise SystemExit(1)


if __name__ == "__main__":
    asyncio.run(main())
