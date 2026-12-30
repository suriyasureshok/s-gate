"""Settlement, DLQ recovery, and dashboard orchestration service."""

import json
import logging
import time
from decimal import Decimal
from typing import Any
from uuid import uuid4

from app.config import (
    CIRCUIT_KEY,
    FAIL_COUNT_KEY,
    IDEMPOTENCY_TTL_SECONDS,
    MOCK_BANK_MODE_KEY,
)
from app.core_utils import format_json_log, mask_pii
from app.domain.interfaces import CacheStore, LedgerRepo
from app.domain.models import DomainError, SettleRequest

logger = logging.getLogger("s_gate.api")


class SettlementService:
    """Orchestrates Redis idempotency fast-gate, ACID ledger commit, and ops actions."""

    def __init__(self, repo: LedgerRepo, cache: CacheStore) -> None:
        self._repo = repo
        self._cache = cache

    async def settle(self, payload: SettleRequest, idempotency_key: str) -> str:
        cache_key = f"idem:{idempotency_key}"
        start_time = time.perf_counter()

        # Step 1 — Redis Fast Gate
        cached_response = await self._cache.get(cache_key)
        if cached_response is not None:
            duration_ms = round((time.perf_counter() - start_time) * 1000.0, 2)
            try:
                cached_trace_id = json.loads(cached_response).get("trace_id")
            except (ValueError, TypeError):
                cached_trace_id = None
            logger.info(
                format_json_log(
                    service="api",
                    level="INFO",
                    event="CACHE_HIT",
                    trace_id=cached_trace_id,
                    idempotency_key=idempotency_key,
                    duration_ms=duration_ms,
                )
            )
            return cached_response

        # Normalize Decimal to exact 2 decimal places (never float)
        amount = payload.amount.quantize(Decimal("0.01"))
        tx_id = str(uuid4())
        trace_id = f"trc_{uuid4().hex[:12]}"

        # Step 2 — Atomic ACID commit + in-flight conflict guard
        try:
            response_dict = await self._repo.commit_settlement(
                tx_id=tx_id,
                trace_id=trace_id,
                idempotency_key=idempotency_key,
                from_account=payload.from_account,
                to_account=payload.to_account,
                amount=amount,
            )
        except DomainError as exc:
            if exc.status_code == 409:
                duration_ms = round((time.perf_counter() - start_time) * 1000.0, 2)
                logger.warning(
                    format_json_log(
                        service="api",
                        level="WARNING",
                        event="IN_FLIGHT_CONFLICT",
                        trace_id=trace_id,
                        idempotency_key=idempotency_key,
                        duration_ms=duration_ms,
                    )
                )
            raise

        json_response = json.dumps(response_dict)

        # Step 3 — Populate Redis Cache & return JSON string
        await self._cache.setex(cache_key, IDEMPOTENCY_TTL_SECONDS, json_response)
        duration_ms = round((time.perf_counter() - start_time) * 1000.0, 2)
        logger.info(
            format_json_log(
                service="api",
                level="INFO",
                event="LEDGER_COMMITTED",
                trace_id=trace_id,
                tx_id=tx_id,
                amount=str(amount),
                duration_ms=duration_ms,
            )
        )
        return json_response

    async def replay_dlq(self, event_id: Any) -> dict[str, str]:
        return await self._repo.replay_dlq_event(event_id)

    async def refund_dlq(self, event_id: Any) -> dict[str, str]:
        return await self._repo.refund_dlq_event(event_id)

    async def get_dashboard_data(self) -> dict[str, Any]:
        circuit_raw = await self._cache.get(CIRCUIT_KEY)
        fail_count_raw = await self._cache.get(FAIL_COUNT_KEY)
        mock_bank_mode = await self._cache.get(MOCK_BANK_MODE_KEY) or "healthy"
        snapshot = await self._repo.fetch_dashboard_snapshot()

        tx_counts = {"ACCEPTED": 0, "REVERSED": 0}
        for r in snapshot["tx_rows"]:
            tx_counts[r["status"]] = r["cnt"]

        outbox_counts = {
            "PENDING": 0,
            "IN_PROGRESS": 0,
            "SETTLED": 0,
            "DEAD_LETTER": 0,
            "REFUNDED": 0,
        }
        for r in snapshot["outbox_rows"]:
            outbox_counts[r["status"]] = r["cnt"]

        balances = {"ACC_MERCHANT_01": "0.00", "ACC_VENDOR_99": "0.00"}
        for r in snapshot["acct_rows"]:
            balances[r["account_id"]] = str(r["balance"].quantize(Decimal("0.01")))

        dlq_events = []
        for r in snapshot["dlq_rows"]:
            raw_p = r["payload"]
            p_dict = json.loads(raw_p) if isinstance(raw_p, str) else dict(raw_p)
            raw_s = r["ai_triage_summary"]
            s_dict = json.loads(raw_s) if isinstance(raw_s, str) else raw_s
            dlq_events.append(
                {
                    "event_id": str(r["event_id"]),
                    "tx_id": str(r["tx_id"]),
                    "trace_id": r["trace_id"],
                    "retry_count": r["retry_count"],
                    "last_error": r["last_error"],
                    "masked_payload": mask_pii(p_dict),
                    "ai_triage_summary": s_dict,
                    "actions": {
                        "replay_url": f"/v1/ops/dlq/{r['event_id']}/replay",
                        "refund_url": f"/v1/ops/dlq/{r['event_id']}/refund",
                    },
                }
            )

        return {
            "circuit_breaker": {
                "status": "OPEN" if circuit_raw == "OPEN" else "CLOSED",
                "fail_count": int(fail_count_raw) if fail_count_raw else 0,
            },
            "mock_bank_mode": mock_bank_mode,
            "account_balances": balances,
            "transaction_counts": tx_counts,
            "outbox_counts": outbox_counts,
            "dead_letter_events": dlq_events,
        }
