"""Thin async background worker entrypoint with SIGTERM/SIGINT graceful drain."""

import asyncio
import logging
import signal

from app.adapters.neon_repo import NeonLedgerRepo
from app.adapters.partner_bank_http import PartnerBankHttpClient
from app.adapters.upstash_cache import create_cache_store
from app.config import (
    CIRCUIT_OPEN_SLEEP_SECONDS,
    DATABASE_URL,
    PARTNER_BANK_URL,
    PARTNER_TIMEOUT_SECONDS,
    POLL_INTERVAL_SECONDS,
)
from app.services.worker_service import WorkerService

logging.basicConfig(level=logging.INFO, format="%(message)s")
logger = logging.getLogger("s_gate.worker")


def register_signal_handlers(shutdown_event: asyncio.Event) -> None:
    loop = asyncio.get_running_loop()

    def _request_shutdown() -> None:
        if not shutdown_event.is_set():
            logger.info("shutdown_signal_received draining_active_batch")
            shutdown_event.set()

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, _request_shutdown)
        except NotImplementedError:
            signal.signal(sig, lambda _s, _f: _request_shutdown())


async def _sleep_or_shutdown(event: asyncio.Event, timeout: float) -> None:
    try:
        await asyncio.wait_for(event.wait(), timeout=timeout)
    except asyncio.TimeoutError:
        pass


async def run_worker() -> None:
    shutdown_event = asyncio.Event()
    register_signal_handlers(shutdown_event)

    repo = await NeonLedgerRepo.create(DATABASE_URL)
    cache = create_cache_store()
    bank = PartnerBankHttpClient(
        partner_url=PARTNER_BANK_URL,
        timeout_seconds=PARTNER_TIMEOUT_SECONDS,
    )
    service = WorkerService(repo=repo, cache=cache, bank_client=bank)

    logger.info(
        "worker_started partner_url=%s timeout=%.1fs",
        PARTNER_BANK_URL,
        PARTNER_TIMEOUT_SECONDS,
    )

    try:
        while not shutdown_event.is_set():
            if await service.is_circuit_open():
                logger.info("circuit_open sleeping=%.1fs", CIRCUIT_OPEN_SLEEP_SECONDS)
                await _sleep_or_shutdown(shutdown_event, CIRCUIT_OPEN_SLEEP_SECONDS)
                continue

            batch = await service.reclaim_and_claim()
            if not batch:
                await _sleep_or_shutdown(shutdown_event, POLL_INTERVAL_SECONDS)
                continue

            for row in batch:
                await service.process_event(row)
    finally:
        logger.info("worker_shutting_down closing_clients")
        await bank.aclose()
        await cache.aclose()
        await repo.close()
        logger.info("worker_stopped")


if __name__ == "__main__":
    asyncio.run(run_worker())
