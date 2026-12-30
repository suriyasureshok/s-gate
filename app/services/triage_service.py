"""PII-masked AI Incident Commander triage service (Gemini LIVE / MOCK mode)."""

import asyncio
import json
import logging
import random
import time
from typing import Any

from app.config import AI_MODE_ENV, GEMINI_API_KEY, GEMINI_MODEL
from app.core_utils import format_json_log, mask_pii
from app.domain.interfaces import LedgerRepo
from app.domain.models import TriageReport

logger = logging.getLogger("s_gate.api")


class TriageService:
    """Runs PII redaction before invoking Gemini structured root-cause analysis."""

    def __init__(self, repo: LedgerRepo) -> None:
        self._repo = repo

    @staticmethod
    def resolve_ai_mode(x_ai_mode: str | None) -> str:
        if x_ai_mode and x_ai_mode.strip().upper() == "MOCK":
            return "MOCK"
        if AI_MODE_ENV == "MOCK":
            return "MOCK"
        if not GEMINI_API_KEY or GEMINI_API_KEY == "MOCK_MODE":
            return "MOCK"
        return "LIVE"

    @staticmethod
    def _mock_triage_report(
        masked_payload: dict[str, Any], last_error: str
    ) -> TriageReport:
        err_lower = (last_error or "").lower()
        src = masked_payload.get("from_account", "ACC_****01")
        dst = masked_payload.get("to_account", "ACC_****99")
        amount = masked_payload.get("amount", "0.00")

        if (
            "timeout" in err_lower
            or "readtimeout" in err_lower
            or "connect" in err_lower
        ):
            return TriageReport(
                failure_category="TRANSIENT_NETWORK",
                is_safe_to_replay=True,
                root_cause_summary=(
                    f"Settlement of INR {amount} from {src} to {dst} timed out while awaiting partner bank response. "
                    "No data corruption or schema mismatch occurred, so the event is safe to replay once connectivity stabilizes."
                ),
                compliance_audit_note=(
                    f"Audit verified zero funds lost for {src} -> {dst}; PII redaction applied before triage."
                ),
            )
        if (
            "invalid" in err_lower
            or "422" in err_lower
            or "400" in err_lower
            or "schema" in err_lower
        ):
            return TriageReport(
                failure_category="CLIENT_SCHEMA_ERROR",
                is_safe_to_replay=False,
                root_cause_summary=(
                    f"Partner bank permanently rejected the transfer of INR {amount} from {src} to {dst} due to a validation or account error. "
                    "Retrying will not succeed; execute a compensating refund to restore sender balance."
                ),
                compliance_audit_note=(
                    f"Audit confirmed funds for {src} -> {dst} remained safely reserved with PII masked prior to analysis."
                ),
            )
        return TriageReport(
            failure_category="DOWNSTREAM_OUTAGE",
            is_safe_to_replay=True,
            root_cause_summary=(
                f"Partner bank returned repeated server errors for INR {amount} ({src} -> {dst}) until all 3 retries were exhausted. "
                "No client payload error was detected, so the event is safe to replay once the circuit breaker closes."
            ),
            compliance_audit_note=(
                f"Audit verified zero lost or double-debited funds for {src} -> {dst}; all PII masked prior to triage."
            ),
        )

    @staticmethod
    def _call_gemini_triage(
        masked_payload: dict[str, Any], last_error: str
    ) -> TriageReport:
        from google import genai
        from google.genai import errors, types

        client = genai.Client(api_key=GEMINI_API_KEY)
        prompt = (
            "You are an enterprise BFSI AI Incident Commander. "
            "Analyze this PII-masked DEAD_LETTER settlement event and return structured JSON matching TriageReport. "
            "Keep root_cause_summary to 2 plain-English sentences and reference only the masked account IDs.\n\n"
            f"last_error: {last_error}\n"
            f"masked_payload: {json.dumps(masked_payload)}"
        )

        max_attempts = 3
        last_exc: Exception | None = None
        for attempt in range(max_attempts):
            try:
                response = client.models.generate_content(
                    model=GEMINI_MODEL,
                    contents=prompt,
                    config=types.GenerateContentConfig(
                        response_mime_type="application/json",
                        response_schema=TriageReport,
                    ),
                )
                return TriageReport.model_validate_json(response.text)
            except errors.APIError as exc:
                last_exc = exc
                code = getattr(exc, "code", None)
                if code in (429, 500, 502, 503, 504) and attempt < max_attempts - 1:
                    delay = (2**attempt) + random.uniform(0.1, 0.5)
                    logger.warning(
                        format_json_log(
                            service="api",
                            level="WARNING",
                            event="GEMINI_RETRY",
                            attempt=attempt + 1,
                            status_code=code,
                            delay_seconds=round(delay, 2),
                        )
                    )
                    time.sleep(delay)
                    continue
                raise
        if last_exc is not None:
            raise last_exc
        raise RuntimeError("Gemini triage failed without response")

    async def triage_dlq(self, x_ai_mode: str | None = None) -> dict[str, Any]:
        mode = self.resolve_ai_mode(x_ai_mode)
        rows = await self._repo.fetch_untriaged_dlq()

        results: list[dict[str, Any]] = []
        for row in rows:
            raw_payload = row["payload"]
            payload_dict = (
                json.loads(raw_payload)
                if isinstance(raw_payload, str)
                else dict(raw_payload)
            )
            masked_payload = mask_pii(payload_dict)
            last_error = row["last_error"] or "Unknown error"

            if mode == "MOCK":
                report = self._mock_triage_report(masked_payload, last_error)
            else:
                report = await asyncio.to_thread(
                    self._call_gemini_triage, masked_payload, last_error
                )

            summary_dict = report.model_dump()
            await self._repo.save_triage_summary(
                row["event_id"], json.dumps(summary_dict)
            )
            results.append(
                {
                    "event_id": str(row["event_id"]),
                    "tx_id": str(row["tx_id"]),
                    "trace_id": row["trace_id"],
                    "masked_payload": masked_payload,
                    "ai_triage_summary": summary_dict,
                }
            )

        return {
            "mode": mode,
            "triaged_count": len(results),
            "results": results,
        }
