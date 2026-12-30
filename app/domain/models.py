"""Domain Pydantic schemas, Decimal money rules, and domain errors."""

from decimal import Decimal
from typing import Literal

from pydantic import BaseModel, Field, model_validator


class DomainError(Exception):
    """Base error raised by domain/service layer and mapped to HTTP status codes."""

    status_code: int = 400

    def __init__(self, detail: str, status_code: int | None = None) -> None:
        super().__init__(detail)
        self.detail = detail
        if status_code is not None:
            self.status_code = status_code


class SettleRequest(BaseModel):
    from_account: str = Field(..., min_length=1, max_length=50)
    to_account: str = Field(..., min_length=1, max_length=50)
    amount: Decimal = Field(..., gt=0, max_digits=12, decimal_places=2)

    @model_validator(mode="after")
    def validate_distinct_accounts(self) -> "SettleRequest":
        if self.from_account == self.to_account:
            raise ValueError("from_account and to_account must be different")
        return self


class TriageReport(BaseModel):
    failure_category: Literal[
        "TRANSIENT_NETWORK", "DOWNSTREAM_OUTAGE", "CLIENT_SCHEMA_ERROR"
    ]
    is_safe_to_replay: bool
    root_cause_summary: str
    compliance_audit_note: str
