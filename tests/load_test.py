import asyncio
import json
import math
import random
import subprocess
import time
from decimal import Decimal
from uuid import uuid4

import httpx

API_BASE_URL = "http://localhost:8000"
NUM_MERCHANT_PAIRS = 20
TOTAL_UNIQUE = 350
TOTAL_DUPLICATES = 150
TOTAL_REQUESTS = TOTAL_UNIQUE + TOTAL_DUPLICATES
CONCURRENCY = 25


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


def seed_benchmark_accounts() -> None:
    sql = """
    INSERT INTO accounts (account_id, owner_name, balance)
    SELECT 'ACC_BENCH_M' || LPAD(g::text, 2, '0'), 'Benchmark Merchant ' || g, 10000.00
    FROM generate_series(1, 20) AS g
    ON CONFLICT (account_id) DO NOTHING;

    INSERT INTO accounts (account_id, owner_name, balance)
    SELECT 'ACC_BENCH_V' || LPAD(g::text, 2, '0'), 'Benchmark Vendor ' || g, 1000.00
    FROM generate_series(1, 20) AS g
    ON CONFLICT (account_id) DO NOTHING;
    """
    psql_scalar(sql)


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    rank = (pct / 100.0) * (len(ordered) - 1)
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return ordered[low]
    weight = rank - low
    return ordered[low] * (1.0 - weight) + ordered[high] * weight


def collect_server_latencies(prefix: str) -> tuple[list[float], list[float]]:
    out = subprocess.run(
        ["docker", "compose", "logs", "--no-color", "--tail=2000", "api"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    cache_ms: list[float] = []
    commit_ms: list[float] = []
    for line in out.splitlines():
        idx = line.find("{")
        if idx == -1:
            continue
        try:
            rec = json.loads(line[idx:])
        except json.JSONDecodeError:
            continue
        idem = str(rec.get("idempotency_key", ""))
        event = rec.get("event")
        dur = rec.get("duration_ms")
        if not isinstance(dur, (int, float)):
            continue
        if event == "CACHE_HIT" and idem.startswith(prefix):
            cache_ms.append(float(dur))
        elif event == "LEDGER_COMMITTED":
            commit_ms.append(float(dur))
    return cache_ms, commit_ms


async def main() -> None:
    print(
        "=== S-Gate Realistic Load & Conservation Benchmark (4 workers, 20 pairs) ==="
    )

    seed_benchmark_accounts()
    async with httpx.AsyncClient(timeout=10.0) as setup_client:
        await setup_client.post(f"{API_BASE_URL}/mock-partner-bank/mode?mode=healthy")
    redis_cmd("DEL", "circuit:partner_bank", "fail_count:partner_bank")

    total_before = Decimal(psql_scalar("SELECT SUM(balance) FROM accounts;"))
    merchants_before = Decimal(
        psql_scalar(
            "SELECT SUM(balance) FROM accounts WHERE account_id LIKE 'ACC_BENCH_M%';"
        )
    )

    batch_prefix = f"load_{uuid4().hex[:8]}"
    unique_jobs = [
        (
            f"{batch_prefix}_u{i:03d}",
            f"ACC_BENCH_M{(i % NUM_MERCHANT_PAIRS) + 1:02d}",
            f"ACC_BENCH_V{(i % NUM_MERCHANT_PAIRS) + 1:02d}",
        )
        for i in range(TOTAL_UNIQUE)
    ]

    committed_jobs: list[tuple[str, str, str]] = []
    commit_ready = asyncio.Event()

    commit_latencies_ms: list[float] = []
    cache_hit_latencies_ms: list[float] = []
    status_counts: dict[int, int] = {}
    errors: list[str] = []

    semaphore = asyncio.Semaphore(CONCURRENCY)
    limits = httpx.Limits(
        max_connections=CONCURRENCY,
        max_keepalive_connections=CONCURRENCY,
    )

    async def send_new(
        client: httpx.AsyncClient, idem_key: str, src: str, dst: str
    ) -> None:
        async with semaphore:
            t0 = time.perf_counter()
            try:
                resp = await client.post(
                    f"{API_BASE_URL}/v1/settle",
                    headers={"Idempotency-Key": idem_key},
                    json={"from_account": src, "to_account": dst, "amount": "1.00"},
                )
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                status_counts[resp.status_code] = (
                    status_counts.get(resp.status_code, 0) + 1
                )
                if resp.status_code == 200:
                    commit_latencies_ms.append(elapsed_ms)
                    committed_jobs.append((idem_key, src, dst))
                    if not commit_ready.is_set():
                        commit_ready.set()
                else:
                    errors.append(f"NEW {idem_key} -> HTTP {resp.status_code}")
            except Exception as exc:
                errors.append(f"NEW {idem_key} -> {type(exc).__name__}: {exc}")

    async def send_duplicate(client: httpx.AsyncClient) -> None:
        await commit_ready.wait()
        idem_key, src, dst = random.choice(committed_jobs)
        async with semaphore:
            t0 = time.perf_counter()
            try:
                resp = await client.post(
                    f"{API_BASE_URL}/v1/settle",
                    headers={"Idempotency-Key": idem_key},
                    json={"from_account": src, "to_account": dst, "amount": "1.00"},
                )
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                status_counts[resp.status_code] = (
                    status_counts.get(resp.status_code, 0) + 1
                )
                if resp.status_code == 200:
                    cache_hit_latencies_ms.append(elapsed_ms)
                else:
                    errors.append(f"DUP {idem_key} -> HTTP {resp.status_code}")
            except Exception as exc:
                errors.append(f"DUP {idem_key} -> {type(exc).__name__}: {exc}")

    async with httpx.AsyncClient(timeout=30.0, limits=limits) as client:
        tasks = [send_new(client, k, src, dst) for k, src, dst in unique_jobs]
        tasks.extend(send_duplicate(client) for _ in range(TOTAL_DUPLICATES))
        random.shuffle(tasks)

        bench_start = time.perf_counter()
        await asyncio.gather(*tasks)
        bench_duration_s = time.perf_counter() - bench_start

    total_after = Decimal(psql_scalar("SELECT SUM(balance) FROM accounts;"))
    merchants_after = Decimal(
        psql_scalar(
            "SELECT SUM(balance) FROM accounts WHERE account_id LIKE 'ACC_BENCH_M%';"
        )
    )
    merchant_debit = merchants_before - merchants_after
    total_rps = TOTAL_REQUESTS / bench_duration_s

    cache_p50 = percentile(cache_hit_latencies_ms, 50)
    cache_p95 = percentile(cache_hit_latencies_ms, 95)
    commit_p50 = percentile(commit_latencies_ms, 50)
    commit_p95 = percentile(commit_latencies_ms, 95)

    srv_cache_ms, srv_commit_ms = collect_server_latencies(batch_prefix)
    srv_cache_p50 = percentile(srv_cache_ms, 50)
    srv_cache_p95 = percentile(srv_cache_ms, 95)
    srv_commit_p50 = percentile(srv_commit_ms, 50)
    srv_commit_p95 = percentile(srv_commit_ms, 95)

    conserved = total_before == total_after
    exact_debit = merchant_debit == Decimal("350.00")
    no_errors = len(errors) == 0

    print("\n+---------------------------------------+----------------------+")
    print("| Metric                                | Value                |")
    print("+---------------------------------------+----------------------+")
    print(
        f"| Total Requests (Unique / Duplicates)  | {TOTAL_REQUESTS} ({TOTAL_UNIQUE} / {TOTAL_DUPLICATES})      |"
    )
    print(f"| Uvicorn Workers / Account Pairs       | 4 / {NUM_MERCHANT_PAIRS:<16} |")
    print(f"| Concurrency                           | {CONCURRENCY:<20} |")
    print(f"| Total Duration (s)                    | {bench_duration_s:<20.2f} |")
    print(f"| Total Throughput (RPS)                | {total_rps:<20.2f} |")
    print(
        f"| Client Cache-Hit p50 / p95 (ms)       | {cache_p50:>6.2f} / {cache_p95:<11.2f} |"
    )
    print(
        f"| Client Commit p50 / p95 (ms)          | {commit_p50:>6.2f} / {commit_p95:<11.2f} |"
    )
    print(
        f"| Server CACHE_HIT p50 / p95 (ms)       | {srv_cache_p50:>6.2f} / {srv_cache_p95:<11.2f} |"
    )
    print(
        f"| Server LEDGER_COMMIT p50 / p95 (ms)   | {srv_commit_p50:>6.2f} / {srv_commit_p95:<11.2f} |"
    )
    print(f"| HTTP Status Breakdown                 | {str(status_counts):<20} |")
    print(
        f"| Total System Money (Before -> After)  | {total_before} -> {total_after} |"
    )
    print(f"| Benchmark Merchant Debit (exp 350.00) | {str(merchant_debit):<20} |")
    print(
        f"| Conservation Check                    | {'PASS (100%)' if conserved and exact_debit else 'FAIL':<20} |"
    )
    print("+---------------------------------------+----------------------+")

    if errors:
        print(f"Errors ({len(errors)}): {errors[:5]}")
    overall = conserved and exact_debit and no_errors
    print(f"\nOverall Result: {'ALL CHECKS PASSED' if overall else 'FAILED'}")
    if not overall:
        raise SystemExit(1)


if __name__ == "__main__":
    asyncio.run(main())
