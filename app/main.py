"""FastAPI HTTP entrypoint wiring domain, adapters, and application services."""

import asyncio
import logging
import os
from contextlib import asynccontextmanager
from typing import Any, Literal
from uuid import UUID

from fastapi import FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.responses import FileResponse, JSONResponse

from app.adapters.neon_repo import NeonLedgerRepo
from app.adapters.sqs_publisher import SqsEventPublisher
from app.adapters.upstash_cache import create_cache_store
from app.config import DASHBOARD_HTML_PATH, DATABASE_URL, MOCK_BANK_MODE_KEY
from app.domain.models import DomainError, SettleRequest
from app.services.settlement_service import SettlementService
from app.services.triage_service import TriageService

logging.basicConfig(level=logging.INFO, format="%(message)s")


@asynccontextmanager
async def lifespan(app: FastAPI):
    repo = await NeonLedgerRepo.create(DATABASE_URL)
    cache = create_cache_store()
    sqs_queue_url = os.getenv("SQS_QUEUE_URL", "").strip()
    publisher = SqsEventPublisher(sqs_queue_url) if sqs_queue_url else None

    app.state.repo = repo
    app.state.cache = cache
    app.state.settlement_service = SettlementService(
        repo=repo, cache=cache, event_publisher=publisher
    )
    app.state.triage_service = TriageService(repo=repo)

    try:
        yield
    finally:
        await cache.aclose()
        await repo.close()


app = FastAPI(
    title="S-Gate: Settlement & Reconciliation Gateway",
    version="1.0.0",
    lifespan=lifespan,
)


@app.exception_handler(DomainError)
async def domain_error_handler(_request: Request, exc: DomainError) -> JSONResponse:
    return JSONResponse(
        status_code=exc.status_code,
        content={"detail": exc.detail},
    )


@app.exception_handler(Exception)
async def unhandled_error_handler(_request: Request, exc: Exception) -> JSONResponse:
    logging.getLogger("s_gate.api").exception("unhandled_error=%s", exc)
    return JSONResponse(
        status_code=500,
        content={"detail": f"Internal error: {type(exc).__name__}"},
    )


@app.post("/v1/settle")
async def settle(
    payload: SettleRequest,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> Response:
    if not idempotency_key or not idempotency_key.strip():
        raise HTTPException(
            status_code=400,
            detail="Missing required Idempotency-Key header",
        )
    service: SettlementService = request.app.state.settlement_service
    json_response = await service.settle(payload, idempotency_key)
    return Response(
        content=json_response,
        status_code=200,
        media_type="application/json",
    )


@app.post("/v1/ops/banks/{bank_id}/mode")
async def set_bank_mode(
    bank_id: str,
    request: Request,
    mode: Literal["healthy", "500", "timeout"] = Query(...),
) -> dict[str, str]:
    cache = request.app.state.cache
    repo: NeonLedgerRepo = request.app.state.repo
    target_bank = bank_id.upper()

    await cache.set(f"{MOCK_BANK_MODE_KEY}:{target_bank}", mode)
    await repo.set_bank_health_mode(target_bank, mode)
    if target_bank == "IOB":
        await cache.set(MOCK_BANK_MODE_KEY, mode)
    return {"bank_id": target_bank, "health_mode": mode, "mock_bank_mode": mode}


@app.post("/mock-partner-bank/mode")
async def set_mock_bank_mode(
    request: Request,
    mode: Literal["healthy", "500", "timeout"] = Query(...),
    bank_id: str | None = Query(default=None),
) -> dict[str, str]:
    return await set_bank_mode(bank_id or "IOB", request, mode)


@app.post("/mock-partner-bank")
async def mock_partner_bank(request: Request) -> JSONResponse:
    body = await request.json()
    bank_id = str(body.get("destination_bank") or body.get("bank_id") or "IOB").upper()
    cache = request.app.state.cache
    repo: NeonLedgerRepo = request.app.state.repo

    fail_mode = await cache.get(f"{MOCK_BANK_MODE_KEY}:{bank_id}")
    if not fail_mode:
        fail_mode = (
            await cache.get(MOCK_BANK_MODE_KEY)
            if bank_id == "IOB"
            else await repo.get_bank_health_mode(bank_id)
        )
    fail_mode = fail_mode or "healthy"

    if fail_mode == "500":
        return JSONResponse(
            status_code=500,
            content={"error": f"{bank_id} Core Banking Unavailable"},
        )
    if fail_mode == "timeout":
        await asyncio.sleep(4.0)
        return JSONResponse(
            status_code=504,
            content={"error": f"{bank_id} Core Banking Timeout"},
        )
    return JSONResponse(
        status_code=200,
        content={"status": f"SETTLED_BY_{bank_id}", "bank_id": bank_id},
    )


@app.post("/v1/ops/dlq/{event_id}/replay")
async def replay_dlq_event(event_id: UUID, request: Request) -> dict[str, str]:
    service: SettlementService = request.app.state.settlement_service
    return await service.replay_dlq(event_id)


@app.post("/v1/ops/dlq/{event_id}/refund")
async def refund_dlq_event(event_id: UUID, request: Request) -> dict[str, str]:
    service: SettlementService = request.app.state.settlement_service
    return await service.refund_dlq(event_id)


@app.post("/v1/ops/triage-dlq")
async def triage_dlq(
    request: Request,
    x_ai_mode: str | None = Header(default=None, alias="X-AI-Mode"),
) -> dict[str, Any]:
    service: TriageService = request.app.state.triage_service
    return await service.triage_dlq(x_ai_mode=x_ai_mode)


@app.get("/v1/ops/dashboard-data")
async def get_dashboard_data(request: Request) -> dict[str, Any]:
    service: SettlementService = request.app.state.settlement_service
    return await service.get_dashboard_data()


@app.get("/dashboard", include_in_schema=False)
async def serve_dashboard() -> FileResponse:
    return FileResponse(DASHBOARD_HTML_PATH, media_type="text/html")
