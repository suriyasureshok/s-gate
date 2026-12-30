"""Settlement, DLQ recovery, and dashboard orchestration service."""

import json
import logging
import time
from decimal import Decimal
from typing import Any
from uuid import uuid4

from app.adapters.cloudwatch_metrics import CloudWatchTelemetryAdapter
from app.config import (
    CIRCUIT_KEY,
    FAIL_COUNT_KEY,
    IDEMPOTENCY_TTL_SECONDS,
    MOCK_BANK_MODE_KEY,
)
from app.core_utils import format_json_log, mask_pii
from app.domain.interfaces import CacheStore, EventPublisher, LedgerRepo
from app.domain.models import DomainError, SettleRequest

logger = logging.getLogger("s_gate.api")

ARCHITECTURE_GUIDE = {
    "purpose": (
        "S-Gate is a fault-tolerant BFSI settlement middleware sitting between Merchant Apps "
        "(submitting customer payout instructions) and Clearing Banks (executing intra-bank & "
        "inter-bank transfers). It guarantees zero duplicate charges and zero lost rupees during "
        "network drops or bank outages, using AI strictly post-failure for PII-masked incident triage."
    ),
    "pipeline_stages": [
        "1. Merchant Customer Request (Idempotency-Key)",
        "2. Redis Fast-Gate + Neon ACID Outbox",
        "3. AWS SQS + Worker Lambda (Circuit Breaker & Bank Rail)",
        "4. Post-Failure AI Triage & Compensating Refund",
    ],
    "transfer_modes": {
        "INTRA_BANK": "Same-Bank Internal Book Transfer (~120ms SLA)",
        "INTER_BANK": "NEFT/RTGS Cross-Bank Clearing Rail (~450ms SLA)",
    },
}


class SettlementService:
    """Orchestrates Redis idempotency fast-gate, ACID commit, SQS emit, and ops telemetry."""

    def __init__(
        self,
        repo: LedgerRepo,
        cache: CacheStore,
        cloudwatch: CloudWatchTelemetryAdapter | None = None,
        event_publisher: EventPublisher | None = None,
    ) -> None:
        self._repo = repo
        self._cache = cache
        self._cloudwatch = cloudwatch or CloudWatchTelemetryAdapter()
        self._publisher = event_publisher

    async def settle(self, payload: SettleRequest, idempotency_key: str) -> str:
        cache_key = f"idem:{idempotency_key}"
        start_time = time.perf_counter()

        # Step 1 — Redis Fast Gate
        cached_response = await self._cache.get(cache_key)
        if cached_response is not None:
            duration_ms = round((time.perf_counter() - start_time) * 1000.0, 2)
            cached_merchant_id = payload.merchant_id
            try:
                cached_obj = json.loads(cached_response)
                cached_trace_id = cached_obj.get("trace_id")
                cached_merchant_id = cached_obj.get("merchant_id") or cached_merchant_id
            except (ValueError, TypeError):
                cached_trace_id = None
            await self._cache.incr(f"dup_blocked:{cached_merchant_id}")
            logger.info(
                format_json_log(
                    service="api",
                    level="INFO",
                    event="CACHE_HIT",
                    trace_id=cached_trace_id,
                    idempotency_key=idempotency_key,
                    merchant_id=cached_merchant_id,
                    duration_ms=duration_ms,
                )
            )
            return cached_response

        # Normalize Decimal to exact 2 decimal places (never float)
        amount = payload.amount.quantize(Decimal("0.01"))
        tx_id = str(uuid4())
        trace_id = f"trc_{uuid4().hex[:12]}"
        src_bank, dst_bank, transfer_type, _sla = payload.resolved_banks()

        # Step 2 — Atomic ACID commit + in-flight conflict guard
        try:
            response_dict = await self._repo.commit_settlement(
                tx_id=tx_id,
                trace_id=trace_id,
                idempotency_key=idempotency_key,
                from_account=payload.from_account,
                to_account=payload.to_account,
                amount=amount,
                merchant_id=payload.merchant_id,
                bank_id=dst_bank,
                source_bank=src_bank,
                destination_bank=dst_bank,
                transfer_type=transfer_type,
            )
        except DomainError as exc:
            if exc.status_code == 409:
                await self._cache.incr(f"dup_blocked:{payload.merchant_id}")
                duration_ms = round((time.perf_counter() - start_time) * 1000.0, 2)
                logger.warning(
                    format_json_log(
                        service="api",
                        level="WARNING",
                        event="IN_FLIGHT_CONFLICT",
                        trace_id=trace_id,
                        idempotency_key=idempotency_key,
                        merchant_id=payload.merchant_id,
                        duration_ms=duration_ms,
                    )
                )
            raise

        json_response = json.dumps(response_dict)

        # Step 3 — Populate Redis Cache, optionally emit to SQS, & return JSON string
        await self._cache.setex(cache_key, IDEMPOTENCY_TTL_SECONDS, json_response)
        if self._publisher is not None:
            await self._publisher.publish(response_dict)
        duration_ms = round((time.perf_counter() - start_time) * 1000.0, 2)
        logger.info(
            format_json_log(
                service="api",
                level="INFO",
                event="LEDGER_COMMITTED",
                trace_id=trace_id,
                tx_id=tx_id,
                transfer_type=transfer_type,
                source_bank=src_bank,
                destination_bank=dst_bank,
                amount=str(amount),
                duration_ms=duration_ms,
            )
        )
        return json_response

    async def replay_dlq(self, event_id: Any) -> dict[str, str]:
        result = await self._repo.replay_dlq_event(event_id)
        if self._publisher is not None:
            event_payload = await self._repo.fetch_event_for_publish(event_id)
            if event_payload:
                await self._publisher.publish(event_payload)
        return result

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

        merchant_dec = Decimal(balances["ACC_MERCHANT_01"])
        vendor_dec = Decimal(balances["ACC_VENDOR_99"])
        total_dec = merchant_dec + vendor_dec
        expected_dec = Decimal("105000.00")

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
                    "merchant_id": r.get("merchant_id")
                    or p_dict.get("merchant_id")
                    or "TCS_BANCS_HUB",
                    "bank_id": r.get("bank_id") or p_dict.get("bank_id") or "IOB",
                    "source_bank": r.get("source_bank")
                    or p_dict.get("source_bank")
                    or r.get("bank_id")
                    or "IOB",
                    "destination_bank": r.get("destination_bank")
                    or p_dict.get("destination_bank")
                    or r.get("bank_id")
                    or "IOB",
                    "transfer_type": r.get("transfer_type")
                    or p_dict.get("transfer_type")
                    or "INTRA_BANK",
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

        active_clients = snapshot.get("client_rows", [])
        active_routes = snapshot.get("route_rows", [])

        routes_by_merchant: dict[str, list[str]] = {}
        for rt in active_routes:
            routes_by_merchant.setdefault(rt["merchant_id"], []).append(rt["bank_id"])

        recent_by_merchant: dict[str, list[dict[str, Any]]] = {}
        for tx in snapshot.get("recent_tx_rows", []):
            mid = tx.get("merchant_id") or "TCS_BANCS_HUB"
            bucket = recent_by_merchant.setdefault(mid, [])
            if len(bucket) < 5:
                bucket.append(
                    {
                        "trace_id": tx["trace_id"],
                        "bank_id": tx.get("bank_id") or "IOB",
                        "source_bank": tx.get("source_bank")
                        or tx.get("bank_id")
                        or "IOB",
                        "destination_bank": tx.get("destination_bank")
                        or tx.get("bank_id")
                        or "IOB",
                        "transfer_type": tx.get("transfer_type") or "INTRA_BANK",
                        "amount": str(Decimal(tx["amount"]).quantize(Decimal("0.01"))),
                        "tx_status": tx["tx_status"],
                        "outbox_status": tx.get("outbox_status") or "PENDING",
                    }
                )

        merchants_summary = []
        for m in snapshot.get("merchant_agg_rows", []):
            mid = m["merchant_id"]
            dup_raw = await self._cache.get(f"dup_blocked:{mid}")
            merchants_summary.append(
                {
                    "merchant_id": mid,
                    "name": m["name"],
                    "code": m["code"],
                    "sector": m["sector"],
                    "status": m["status"],
                    "connected_banks": routes_by_merchant.get(mid, []),
                    "total_tx_count": int(m["total_tx_count"]),
                    "settled_amount": str(
                        Decimal(m["settled_amount"]).quantize(Decimal("0.01"))
                    ),
                    "pending_or_dlq_amount": str(
                        Decimal(m["pending_or_dlq_amount"]).quantize(Decimal("0.01"))
                    ),
                    "duplicate_blocked_count": int(dup_raw) if dup_raw else 0,
                    "recent_transactions": recent_by_merchant.get(mid, []),
                }
            )

        banks_summary = []
        for b in snapshot.get("bank_rows", []):
            total_ev = int(b.get("total_bank_events", 0))
            dlq_cnt = int(b["dlq_count"])
            err_rate = round((dlq_cnt / total_ev) * 100.0, 1) if total_ev > 0 else 0.0
            banks_summary.append(
                {
                    "bank_id": b["bank_id"],
                    "name": b["name"],
                    "ifsc_prefix": b["ifsc_prefix"],
                    "health_mode": b["health_mode"],
                    "sla_ms": b["sla_ms"],
                    "connected_clients": int(b["connected_clients"]),
                    "connected_merchants_count": int(b["connected_clients"]),
                    "settled_count": int(b["settled_count"]),
                    "settled_volume": str(
                        Decimal(b["settled_volume"]).quantize(Decimal("0.01"))
                    ),
                    "dlq_count": dlq_cnt,
                    "failed_dlq_count": dlq_cnt,
                    "error_rate_pct": err_rate,
                    "circuit_state": (
                        "DEGRADED" if b["health_mode"] != "healthy" else "CLOSED"
                    ),
                }
            )

        total_tx = sum(tx_counts.values())
        cloudwatch = await self._cloudwatch.get_metrics(
            cache=self._cache,
            fallback_invocations=total_tx,
            fallback_dlq=outbox_counts["DEAD_LETTER"],
        )

        return {
            "architecture_guide": ARCHITECTURE_GUIDE,
            "circuit_breaker": {
                "status": "OPEN" if circuit_raw == "OPEN" else "CLOSED",
                "fail_count": int(fail_count_raw) if fail_count_raw else 0,
            },
            "mock_bank_mode": mock_bank_mode,
            "account_balances": balances,
            "ledger_conservation": {
                "total_balance": str(total_dec.quantize(Decimal("0.01"))),
                "expected_balance": str(expected_dec),
                "balanced": total_dec == expected_dec,
            },
            "active_clients_count": len(active_clients),
            "connected_banks_count": len(banks_summary),
            "active_routes_count": len(active_routes),
            "routing_clients": active_clients,
            "routing_rails": active_routes,
            "merchants_summary": merchants_summary,
            "banks_summary": banks_summary,
            "bank_matrix": banks_summary,
            "cloudwatch": cloudwatch,
            "transaction_counts": tx_counts,
            "outbox_counts": outbox_counts,
            "dead_letter_events": dlq_events,
        }
