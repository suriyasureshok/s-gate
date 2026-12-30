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
    """Inbound customer settlement instruction submitted by a Merchant App."""

    from_account: str = Field(..., min_length=1, max_length=50)
    to_account: str = Field(..., min_length=1, max_length=50)
    amount: Decimal = Field(..., gt=0, max_digits=12, decimal_places=2)
    merchant_id: str = Field(default="TCS_BANCS_HUB", min_length=1, max_length=50)
    bank_id: str = Field(default="IOB", min_length=1, max_length=20)
    source_bank: str | None = Field(default=None, min_length=1, max_length=20)
    destination_bank: str | None = Field(default=None, min_length=1, max_length=20)

    @model_validator(mode="after")
    def validate_distinct_accounts(self) -> "SettleRequest":
        if self.from_account == self.to_account:
            raise ValueError("from_account and to_account must be different")
        return self

    def resolved_banks(self) -> tuple[str, str, str, int]:
        """Return (source_bank, destination_bank, transfer_type, sla_ms).

        Same-bank routes (source_bank == destination_bank) are INTRA_BANK (~120ms);
        cross-bank routes are INTER_BANK (~450ms). Both are explicitly permitted.
        """
        dst = (self.destination_bank or self.bank_id or "IOB").upper()
        src = (self.source_bank or dst).upper()
        if src == dst:
            return src, dst, "INTRA_BANK", 120
        return src, dst, "INTER_BANK", 450


class TriageReport(BaseModel):
    failure_category: Literal[
        "TRANSIENT_NETWORK", "DOWNSTREAM_OUTAGE", "CLIENT_SCHEMA_ERROR"
    ]
    is_safe_to_replay: bool
    root_cause_summary: str
    compliance_audit_note: str
