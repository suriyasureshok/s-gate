"""Apply init.sql to Neon DB using the direct (unpooled) DATABASE_URL_UNPOOLED."""

import asyncio
import os
from pathlib import Path

import asyncpg


def load_env_file(path: Path) -> None:
    if not path.exists():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


async def main() -> None:
    root = Path(__file__).resolve().parent.parent
    load_env_file(root / ".env")

    direct_url = os.environ.get("DATABASE_URL_UNPOOLED")
    if not direct_url:
        raise RuntimeError("DATABASE_URL_UNPOOLED is not set in .env or environment")

    conn = await asyncpg.connect(dsn=direct_url)
    try:
        tables = [
            row["tablename"]
            for row in await conn.fetch(
                "SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY tablename"
            )
        ]
        print(f"Existing tables: {tables}")

        if "accounts" in tables:
            print("Schema already exists; skipping init.sql execution.")
        else:
            sql = (root / "init.sql").read_text(encoding="utf-8")
            await conn.execute(sql)
            print("Applied init.sql successfully.")

        tables_after = [
            row["tablename"]
            for row in await conn.fetch(
                "SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY tablename"
            )
        ]
        acct_count = await conn.fetchval("SELECT COUNT(*) FROM accounts")
        total_bal = await conn.fetchval("SELECT SUM(balance) FROM accounts")
        print(f"Tables: {tables_after}")
        print(f"Accounts seeded: {acct_count}")
        print(f"Total balance: {total_bal}")
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
