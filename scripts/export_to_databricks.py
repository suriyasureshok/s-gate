"""Export Neon PostgreSQL settlement records as NDJSON into a Databricks Unity Catalog Volume."""

import asyncio
import io
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import asyncpg
from databricks.sdk import WorkspaceClient
from dotenv import load_dotenv

VOLUME_DIR = "/Volumes/workspace/sgate/raw_events"

EXPORT_QUERY = """
SELECT
    t.tx_id::text,
    t.idempotency_key,
    t.trace_id,
    t.from_account,
    t.to_account,
    t.amount::text,
    t.status AS tx_status,
    o.event_id::text,
    o.status AS outbox_status,
    o.retry_count,
    o.last_error,
    o.ai_triage_summary::text,
    t.created_at::text
FROM transactions t
INNER JOIN outbox_events o ON t.tx_id = o.tx_id
ORDER BY t.created_at ASC;
"""


def _is_placeholder(value: str | None) -> bool:
    if not value:
        return True
    cleaned = value.strip()
    if not cleaned:
        return True
    lower = cleaned.lower()
    return (
        lower.startswith("<")
        or lower.startswith("your-")
        or lower.startswith("your_")
        or "replace_me" in lower
        or "placeholder" in lower
    )


async def fetch_records(database_url: str) -> list[dict]:
    conn = await asyncpg.connect(dsn=database_url, statement_cache_size=0)
    try:
        rows = await conn.fetch(EXPORT_QUERY)
        return [dict(row) for row in rows]
    finally:
        await conn.close()


def upload_ndjson(host: str, token: str, records: list[dict]) -> str:
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    target_path = f"{VOLUME_DIR}/settlement_batch_{timestamp}.json"

    ndjson_body = "\n".join(json.dumps(rec, default=str) for rec in records) + "\n"
    payload = io.BytesIO(ndjson_body.encode("utf-8"))

    client = WorkspaceClient(host=host, token=token)
    client.files.upload(target_path, payload, overwrite=True)
    return target_path


async def main() -> None:
    root = Path(__file__).resolve().parent.parent
    load_dotenv(root / ".env")

    database_url = os.getenv("DATABASE_URL")
    databricks_host = os.getenv("DATABRICKS_HOST")
    databricks_token = os.getenv("DATABRICKS_TOKEN")

    if _is_placeholder(database_url):
        raise SystemExit(
            "ERROR: DATABASE_URL is missing or still a placeholder in .env."
        )
    if _is_placeholder(databricks_host):
        raise SystemExit(
            "ERROR: DATABRICKS_HOST is missing or still a placeholder in .env. "
            "Set your Databricks workspace URL before running export_to_databricks.py."
        )
    if _is_placeholder(databricks_token):
        raise SystemExit(
            "ERROR: DATABRICKS_TOKEN is missing or still a placeholder in .env. "
            "Generate a Personal Access Token in Databricks and set it in .env."
        )

    records = await fetch_records(database_url)
    if not records:
        raise SystemExit("ERROR: Neon returned 0 settlement records to export.")

    target_path = upload_ndjson(databricks_host, databricks_token, records)
    print(f"Uploaded {len(records)} record(s) to {target_path}")


if __name__ == "__main__":
    asyncio.run(main())
