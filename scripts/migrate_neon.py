"""Apply idempotent init.sql schema upgrade to Neon DB via DATABASE_URL_UNPOOLED."""

import asyncio
import os
from pathlib import Path

import asyncpg
from dotenv import load_dotenv


async def main() -> None:
    """Connect directly to Neon and run idempotent schema creation/upgrades."""
    root = Path(__file__).resolve().parent.parent
    load_dotenv(root / ".env")

    direct_url = os.getenv("DATABASE_URL_UNPOOLED") or os.getenv("DATABASE_URL")
    if not direct_url:
        raise RuntimeError("DATABASE_URL_UNPOOLED or DATABASE_URL must be set in .env")

    conn = await asyncpg.connect(dsn=direct_url, statement_cache_size=0)
    try:
        sql = (root / "init.sql").read_text(encoding="utf-8")
        await conn.execute(sql)

        tables = [
            row["tablename"]
            for row in await conn.fetch(
                "SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY tablename"
            )
        ]
        clients = await conn.fetchval("SELECT COUNT(*) FROM merchants")
        banks = await conn.fetchval("SELECT COUNT(*) FROM partner_banks")
        routes = await conn.fetchval("SELECT COUNT(*) FROM merchant_bank_routes")
        tx_count = await conn.fetchval("SELECT COUNT(*) FROM transactions")
        print(f"Tables: {tables}")
        print(f"Institutional clients: {clients}")
        print(f"Partner banks: {banks}")
        print(f"Routing rails (M:N): {routes}")
        print(f"Existing transactions preserved: {tx_count}")
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
