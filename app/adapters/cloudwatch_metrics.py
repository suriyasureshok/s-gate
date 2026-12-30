"""Amazon CloudWatch telemetry adapter with Redis 30s caching and graceful fallback."""

import asyncio
import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from app.domain.interfaces import CacheStore

logger = logging.getLogger("s_gate.cloudwatch")

CACHE_KEY = "cloudwatch:telemetry:cache"
CACHE_TTL_SECONDS = 30


class CloudWatchTelemetryAdapter:
    """Fetches Lambda & SQS CloudWatch metrics with 30s cache and safe offline fallback."""

    def __init__(self, region_name: str = "ap-south-1") -> None:
        self._region = region_name

    def _fetch_sync(self) -> dict[str, Any]:
        import boto3

        cw = boto3.client("cloudwatch", region_name=self._region)
        end_time = datetime.now(timezone.utc)
        start_time = end_time - timedelta(hours=1)

        queries = [
            {
                "Id": "api_invocations",
                "MetricStat": {
                    "Metric": {
                        "Namespace": "AWS/Lambda",
                        "MetricName": "Invocations",
                        "Dimensions": [{"Name": "FunctionName", "Value": "sgate-api"}],
                    },
                    "Period": 3600,
                    "Stat": "Sum",
                },
            },
            {
                "Id": "api_errors",
                "MetricStat": {
                    "Metric": {
                        "Namespace": "AWS/Lambda",
                        "MetricName": "Errors",
                        "Dimensions": [{"Name": "FunctionName", "Value": "sgate-api"}],
                    },
                    "Period": 3600,
                    "Stat": "Sum",
                },
            },
            {
                "Id": "api_duration",
                "MetricStat": {
                    "Metric": {
                        "Namespace": "AWS/Lambda",
                        "MetricName": "Duration",
                        "Dimensions": [{"Name": "FunctionName", "Value": "sgate-api"}],
                    },
                    "Period": 3600,
                    "Stat": "Average",
                },
            },
            {
                "Id": "worker_invocations",
                "MetricStat": {
                    "Metric": {
                        "Namespace": "AWS/Lambda",
                        "MetricName": "Invocations",
                        "Dimensions": [
                            {"Name": "FunctionName", "Value": "sgate-worker"}
                        ],
                    },
                    "Period": 3600,
                    "Stat": "Sum",
                },
            },
            {
                "Id": "sqs_visible",
                "MetricStat": {
                    "Metric": {
                        "Namespace": "AWS/SQS",
                        "MetricName": "ApproximateNumberOfMessagesVisible",
                        "Dimensions": [
                            {"Name": "QueueName", "Value": "sgate-settlement-queue"}
                        ],
                    },
                    "Period": 300,
                    "Stat": "Maximum",
                },
            },
            {
                "Id": "sqs_dlq_visible",
                "MetricStat": {
                    "Metric": {
                        "Namespace": "AWS/SQS",
                        "MetricName": "ApproximateNumberOfMessagesVisible",
                        "Dimensions": [
                            {"Name": "QueueName", "Value": "sgate-settlement-dlq"}
                        ],
                    },
                    "Period": 300,
                    "Stat": "Maximum",
                },
            },
        ]

        resp = cw.get_metric_data(
            MetricDataQueries=queries,
            StartTime=start_time,
            EndTime=end_time,
        )
        values: dict[str, float] = {}
        for res in resp.get("MetricDataResults", []):
            vals = res.get("Values", [])
            values[res["Id"]] = float(vals[0]) if vals else 0.0

        api_inv = int(values.get("api_invocations", 0))
        api_err = int(values.get("api_errors", 0))
        err_rate = round((api_err / api_inv) * 100.0, 2) if api_inv > 0 else 0.0

        return {
            "source": "AWS_CLOUDWATCH",
            "region": self._region,
            "api_invocations": api_inv,
            "api_errors": api_err,
            "api_error_rate_pct": err_rate,
            "api_avg_duration_ms": round(values.get("api_duration", 0.0), 1),
            "worker_invocations": int(values.get("worker_invocations", 0)),
            "sqs_queue_depth": int(values.get("sqs_visible", 0)),
            "sqs_dlq_depth": int(values.get("sqs_dlq_visible", 0)),
        }

    async def get_metrics(
        self,
        cache: CacheStore,
        fallback_invocations: int,
        fallback_dlq: int,
    ) -> dict[str, Any]:
        """Return cached CloudWatch telemetry or fall back gracefully to local metrics."""
        cached = await cache.get(CACHE_KEY)
        if cached:
            try:
                return json.loads(cached)
            except (ValueError, TypeError):
                pass

        try:
            data = await asyncio.to_thread(self._fetch_sync)
        except Exception as exc:
            logger.debug("cloudwatch_fallback reason=%s", exc)
            data = {
                "source": "LOCAL_FALLBACK",
                "region": self._region,
                "api_invocations": fallback_invocations,
                "api_errors": 0,
                "api_error_rate_pct": 0.0,
                "api_avg_duration_ms": 0.0,
                "worker_invocations": fallback_invocations,
                "sqs_queue_depth": 0,
                "sqs_dlq_depth": fallback_dlq,
            }

        await cache.setex(CACHE_KEY, CACHE_TTL_SECONDS, json.dumps(data))
        return data
