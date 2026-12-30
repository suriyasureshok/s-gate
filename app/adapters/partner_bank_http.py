"""httpx implementation of BankClient for downstream partner bank settlements."""

from typing import Any

import httpx


class PartnerBankHttpClient:
    """Async HTTP client wrapping outbound partner settlement calls."""

    def __init__(self, partner_url: str, timeout_seconds: float = 3.0) -> None:
        self._partner_url = partner_url
        self._client = httpx.AsyncClient(timeout=timeout_seconds)

    async def send_settlement(self, payload: dict[str, Any]) -> tuple[int, str]:
        resp = await self._client.post(self._partner_url, json=payload)
        return resp.status_code, resp.text[:500]

    async def aclose(self) -> None:
        await self._client.aclose()
