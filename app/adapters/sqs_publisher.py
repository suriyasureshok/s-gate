"""boto3 SQS implementation of EventPublisher."""

import asyncio
import json
from typing import Any

import boto3


class SqsEventPublisher:
    def __init__(self, queue_url: str, region_name: str = "ap-south-1") -> None:
        self._queue_url = queue_url
        self._client = boto3.client("sqs", region_name=region_name)

    async def publish(self, event: dict[str, Any]) -> None:
        body = json.dumps(event, default=str)
        await asyncio.to_thread(
            self._client.send_message,
            QueueUrl=self._queue_url,
            MessageBody=body,
        )
