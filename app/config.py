"""Centralized runtime configuration loaded from environment variables."""

import os
from pathlib import Path

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://bank_admin:secret_password@postgres:5432/settlement_db",
)
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
PARTNER_BANK_URL = os.getenv(
    "PARTNER_BANK_URL",
    "http://api:8000/mock-partner-bank",
)

GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "MOCK_MODE")
AI_MODE_ENV = os.getenv("AI_MODE", "").strip().upper()
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.5-flash-lite")

IDEMPOTENCY_TTL_SECONDS = 86400
MOCK_BANK_MODE_KEY = "mock_bank:fail_mode"
CIRCUIT_KEY = "circuit:partner_bank"
FAIL_COUNT_KEY = "fail_count:partner_bank"

POLL_INTERVAL_SECONDS = 0.5
CIRCUIT_OPEN_SLEEP_SECONDS = 5.0
PARTNER_TIMEOUT_SECONDS = 3.0
CIRCUIT_FAILURE_THRESHOLD = 5
CIRCUIT_OPEN_TTL_SECONDS = 30
MAX_RETRIES = 3

DASHBOARD_HTML_PATH = Path(__file__).parent / "static" / "dashboard.html"
