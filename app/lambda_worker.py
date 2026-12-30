"""AWS Lambda SQS event batch handler for asynchronous partner bank settlement."""

import asyncio
import json
import logging
import os
import time
from typing import Any

import httpx

from app.adapters.neon_repo import NeonLedgerRepo
from app.adapters.s3_archiver import S3AuditArchiver
from app.adapters.upstash_cache import create_cache_store
from app.config import (
    CIRCUIT_FAILURE_THRESHOLD,
    CIRCUIT_KEY,
    CIRCUIT_OPEN_TTL_SECONDS,
    DATABASE_URL,
    FAIL_COUNT_KEY,
    MAX_RETRIES,
    PARTNER_BANK_URL,
    PARTNER_TIMEOUT_SECONDS,
)
from app.core_utils import format_json_log

logging.basicConfig(level=logging.INFO, format="%(message)s")
logger = logging.getLogger("s_gate.lambda_worker")

S3_BUCKET_NAME = os.getenv("S3_BUCKET_NAME", "").strip()


async def _process_batch(records: list[dict[str, Any]]) -> dict[str, Any]:
    """Process an SQS Lambda batch with partial failure reporting and S3 audit archival."""
    if not records:
        return {"batchItemFailures": []}

    repo = await NeonLedgerRepo.create(DATABASE_URL)
    cache = create_cache_store()
    archiver = S3AuditArchiver(S3_BUCKET_NAME) if S3_BUCKET_NAME else None
    batch_item_failures: list[dict[str, str]] = []

    try:
        async with httpx.AsyncClient(timeout=PARTNER_TIMEOUT_SECONDS) as client:
            for rec in records:
                message_id = rec["messageId"]
                receive_count = int(
                    rec.get("attributes", {}).get("ApproximateReceiveCount", 1)
                )
                raw_body = rec.get("body", "{}")
                payload = (
                    json.loads(raw_body)
                    if isinstance(raw_body, str)
                    else dict(raw_body)
                )
                trace_id = payload.get("trace_id")
                event_id = payload.get("event_id")
                start = time.perf_counter()

                circuit_state = await cache.get(CIRCUIT_KEY)
                if circuit_state == "OPEN":
                    err_msg = "Circuit breaker OPEN (partner bank degraded)"
                    await _sync_failure_to_neon(repo, event_id, receive_count, err_msg)
                    batch_item_failures.append({"itemIdentifier": message_id})
                    continue

                try:
                    resp = await client.post(PARTNER_BANK_URL, json=payload)
                    duration_ms = round((time.perf_counter() - start) * 1000.0, 2)
                    if resp.status_code == 200:
                        if event_id:
                            await repo.mark_event_settled(event_id)
                        await cache.delete(FAIL_COUNT_KEY)
                        if archiver:
                            await archiver.archive(
                                {
                                    "event": "BANK_SETTLED",
                                    "message_id": message_id,
                                    "trace_id": trace_id,
                                    "payload": payload,
                                }
                            )
                        logger.info(
                            format_json_log(
                                service="lambda_worker",
                                level="INFO",
                                event="BANK_SETTLED",
                                trace_id=trace_id,
                                message_id=message_id,
                                duration_ms=duration_ms,
                            )
                        )
                    else:
                        err_msg = f"HTTP {resp.status_code}: {resp.text[:250]}"
                        await _record_failure(
                            repo,
                            cache,
                            event_id,
                            receive_count,
                            message_id,
                            trace_id,
                            err_msg,
                            duration_ms,
                        )
                        batch_item_failures.append({"itemIdentifier": message_id})
                except (httpx.TimeoutException, httpx.RequestError) as exc:
                    duration_ms = round((time.perf_counter() - start) * 1000.0, 2)
                    err_msg = f"{type(exc).__name__}: {exc}"
                    await _record_failure(
                        repo,
                        cache,
                        event_id,
                        receive_count,
                        message_id,
                        trace_id,
                        err_msg,
                        duration_ms,
                    )
                    batch_item_failures.append({"itemIdentifier": message_id})
    finally:
        await cache.aclose()
        await repo.close()

    return {"batchItemFailures": batch_item_failures}


async def _sync_failure_to_neon(
    repo: NeonLedgerRepo,
    event_id: str | None,
    receive_count: int,
    error_message: str,
) -> None:
    """Keep Neon outbox_events synchronized with SQS RedrivePolicy (maxReceiveCount=3)."""
    if not event_id:
        return
    if receive_count >= MAX_RETRIES:
        await repo.mark_event_dead_letter(event_id, error_message)
    else:
        await repo.schedule_event_retry(
            event_id, float(2**receive_count), error_message
        )


async def _record_failure(
    repo: NeonLedgerRepo,
    cache: Any,
    event_id: str | None,
    receive_count: int,
    message_id: str,
    trace_id: str | None,
    error: str,
    duration_ms: float,
) -> None:
    failures = await cache.incr(FAIL_COUNT_KEY)
    if failures >= CIRCUIT_FAILURE_THRESHOLD:
        await cache.setex(CIRCUIT_KEY, CIRCUIT_OPEN_TTL_SECONDS, "OPEN")
        logger.warning(
            format_json_log(
                service="lambda_worker",
                level="WARNING",
                event="CIRCUIT_OPENED",
                trace_id=trace_id,
                fail_count=failures,
                ttl_seconds=CIRCUIT_OPEN_TTL_SECONDS,
            )
        )
    await _sync_failure_to_neon(repo, event_id, receive_count, error)
    logger.warning(
        format_json_log(
            service="lambda_worker",
            level="WARNING",
            event="SQS_ITEM_FAILED",
            trace_id=trace_id,
            message_id=message_id,
            receive_count=receive_count,
            duration_ms=duration_ms,
            error=error,
        )
    )


def handler(event: dict[str, Any], _context: Any) -> dict[str, Any]:
    """AWS Lambda SQS batch entrypoint with partial batch failure reporting."""
    records = event.get("Records", [])
    return asyncio.run(_process_batch(records))
