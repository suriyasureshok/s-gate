"""boto3 S3 audit log writer adapter."""

import asyncio
import json
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

import boto3


class S3AuditArchiver:
    def __init__(self, bucket_name: str, region_name: str = "ap-south-1") -> None:
        self._bucket = bucket_name
        self._client = boto3.client("s3", region_name=region_name)

    async def archive(self, record: dict[str, Any]) -> None:
        date_prefix = datetime.now(timezone.utc).strftime("%Y/%m/%d")
        key = f"audit/{date_prefix}/{record.get('trace_id') or uuid4().hex}.json"
        body = json.dumps(record, default=str).encode("utf-8")
        await asyncio.to_thread(
            self._client.put_object,
            Bucket=self._bucket,
            Key=key,
            Body=body,
            ContentType="application/json",
        )
