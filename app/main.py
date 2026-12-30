"""FastAPI HTTP entrypoint wiring domain, adapters, and application services."""

import asyncio
import logging
from contextlib import asynccontextmanager
from typing import Any, Literal
from uuid import UUID

from fastapi import FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.responses import FileResponse, JSONResponse

from app.adapters.neon_repo import NeonLedgerRepo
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

    app.state.repo = repo
    app.state.cache = cache
    app.state.settlement_service = SettlementService(repo=repo, cache=cache)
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


@app.post("/mock-partner-bank/mode")
async def set_mock_bank_mode(
    request: Request,
    mode: Literal["healthy", "500", "timeout"] = Query(...),
) -> dict[str, str]:
    cache = request.app.state.cache
    await cache.set(MOCK_BANK_MODE_KEY, mode)
    return {"mock_bank_mode": mode}


@app.post("/mock-partner-bank")
async def mock_partner_bank(request: Request) -> JSONResponse:
    _ = await request.json()
    cache = request.app.state.cache
    fail_mode = await cache.get(MOCK_BANK_MODE_KEY) or "healthy"

    if fail_mode == "500":
        return JSONResponse(
            status_code=500,
            content={"error": "IOB Core Banking Unavailable"},
        )
    if fail_mode == "timeout":
        await asyncio.sleep(4.0)
        return JSONResponse(
            status_code=504,
            content={"error": "IOB Core Banking Timeout"},
        )
    return JSONResponse(
        status_code=200,
        content={"status": "SETTLED_BY_IOB"},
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
