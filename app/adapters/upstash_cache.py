"""Upstash REST API and redis.asyncio CacheStore implementations."""

import os
from typing import Any

import httpx
import redis.asyncio as aioredis


class UpstashRestCache:
    """Async CacheStore backed by the Upstash HTTPS REST API."""

    def __init__(self, rest_url: str, rest_token: str) -> None:
        self._rest_url = rest_url.rstrip("/")
        self._client = httpx.AsyncClient(
            headers={"Authorization": f"Bearer {rest_token}"},
            timeout=10.0,
        )

    async def _exec(self, *command: Any) -> Any:
        resp = await self._client.post(
            self._rest_url,
            json=[str(part) for part in command],
        )
        resp.raise_for_status()
        data = resp.json()
        if isinstance(data, dict) and data.get("error"):
            raise RuntimeError(f"Upstash Redis error: {data['error']}")
        return data.get("result")

    async def get(self, key: str) -> str | None:
        result = await self._exec("GET", key)
        return None if result is None else str(result)

    async def set(self, key: str, value: Any) -> Any:
        return await self._exec("SET", key, value)

    async def setex(self, key: str, seconds: int, value: Any) -> Any:
        return await self._exec("SETEX", key, int(seconds), value)

    async def delete(self, *keys: str) -> int:
        if not keys:
            return 0
        result = await self._exec("DEL", *keys)
        return int(result or 0)

    async def incr(self, key: str) -> int:
        result = await self._exec("INCR", key)
        return int(result)

    async def aclose(self) -> None:
        await self._client.aclose()


def create_cache_store() -> UpstashRestCache | aioredis.Redis:
    """Return an Upstash REST cache when REST credentials exist, else redis.asyncio."""
    rest_url = (
        os.getenv("REDIS_REST_URL") or os.getenv("UPSTASH_REDIS_REST_URL") or ""
    ).strip()
    rest_token = (
        os.getenv("REDIS_REST_TOKEN") or os.getenv("UPSTASH_REDIS_REST_TOKEN") or ""
    ).strip()
    if rest_url and rest_token:
        return UpstashRestCache(rest_url=rest_url, rest_token=rest_token)

    redis_url = os.getenv("REDIS_URL", "redis://redis:6379/0")
    return aioredis.from_url(redis_url, decode_responses=True)
