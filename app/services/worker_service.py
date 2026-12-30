"""Background settlement delivery, circuit breaker, retry, and DLQ service."""

import json
import logging
import random
import time
from typing import Any

import httpx

from app.config import (
    CIRCUIT_FAILURE_THRESHOLD,
    CIRCUIT_KEY,
    CIRCUIT_OPEN_TTL_SECONDS,
    FAIL_COUNT_KEY,
    MAX_RETRIES,
)
from app.core_utils import format_json_log
from app.domain.interfaces import BankClient, CacheStore, LedgerRepo

logger = logging.getLogger("s_gate.worker")


class WorkerService:
    """Processes claimed outbox events with circuit breaking, jittered backoff, and DLQ."""

    def __init__(
        self, repo: LedgerRepo, cache: CacheStore, bank_client: BankClient
    ) -> None:
        self._repo = repo
        self._cache = cache
        self._bank = bank_client

    async def is_circuit_open(self) -> bool:
        return (await self._cache.get(CIRCUIT_KEY)) == "OPEN"

    async def reclaim_and_claim(self) -> list[dict[str, Any]]:
        await self._repo.reclaim_stale_events()
        if await self.is_circuit_open():
            return []
        return await self._repo.claim_pending_batch()

    async def process_event(self, row: dict[str, Any]) -> None:
        event_id = row["event_id"]
        trace_id = row["trace_id"]
        retry_count = row["retry_count"]
        raw_payload = row["payload"]
        payload = (
            json.loads(raw_payload) if isinstance(raw_payload, str) else raw_payload
        )
        start_time = time.perf_counter()

        try:
            status_code, body_preview = await self._bank.send_settlement(payload)
            duration_ms = round((time.perf_counter() - start_time) * 1000.0, 2)
            if status_code == 200:
                await self._repo.mark_event_settled(event_id)
                await self._cache.delete(FAIL_COUNT_KEY)
                logger.info(
                    format_json_log(
                        service="worker",
                        level="INFO",
                        event="BANK_SETTLED",
                        trace_id=trace_id,
                        event_id=str(event_id),
                        duration_ms=duration_ms,
                    )
                )
            else:
                error_msg = f"HTTP {status_code}: {body_preview}"
                await self._handle_failure(
                    event_id, trace_id, retry_count, error_msg, duration_ms
                )
        except (httpx.TimeoutException, httpx.RequestError) as exc:
            duration_ms = round((time.perf_counter() - start_time) * 1000.0, 2)
            error_msg = f"{type(exc).__name__}: {exc}"
            await self._handle_failure(
                event_id, trace_id, retry_count, error_msg, duration_ms
            )

    async def _handle_failure(
        self,
        event_id: Any,
        trace_id: str,
        retry_count: int,
        error_message: str,
        duration_ms: float,
    ) -> None:
        failures = await self._cache.incr(FAIL_COUNT_KEY)
        if failures >= CIRCUIT_FAILURE_THRESHOLD:
            await self._cache.setex(CIRCUIT_KEY, CIRCUIT_OPEN_TTL_SECONDS, "OPEN")
            logger.warning(
                format_json_log(
                    service="worker",
                    level="WARNING",
                    event="CIRCUIT_OPENED",
                    trace_id=trace_id,
                    event_id=str(event_id),
                    fail_count=failures,
                    ttl_seconds=CIRCUIT_OPEN_TTL_SECONDS,
                    duration_ms=duration_ms,
                )
            )

        if retry_count < MAX_RETRIES:
            delay = (2**retry_count) + random.uniform(0.1, 0.5)
            await self._repo.schedule_event_retry(event_id, delay, error_message)
            logger.warning(
                format_json_log(
                    service="worker",
                    level="WARNING",
                    event="RETRY_SCHEDULED",
                    trace_id=trace_id,
                    event_id=str(event_id),
                    retry_count=retry_count + 1,
                    delay_seconds=round(delay, 2),
                    duration_ms=duration_ms,
                    error=error_message,
                )
            )
        else:
            await self._repo.mark_event_dead_letter(event_id, error_message)
            logger.error(
                format_json_log(
                    service="worker",
                    level="ERROR",
                    event="MOVED_TO_DLQ",
                    trace_id=trace_id,
                    event_id=str(event_id),
                    retry_count=retry_count,
                    duration_ms=duration_ms,
                    error=error_message,
                )
            )
