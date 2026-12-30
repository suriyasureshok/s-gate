# S-Gate: AI Ops Layer, PII Guardrails & Compliance Specification

| Field | Value |
|---|---|
| **Document ID** | `SGATE-AI-006` |
| **Version** | `1.0.0` |
| **Modules** | `app/core_utils.py`, `app/main.py` (AI Ops endpoints) |
| **SDK / Model** | `google-genai==0.3.0` (Gemini) with mandatory offline `MOCK_MODE` |
| **Related Docs** | [01-PRD.md](./01-PRD.md) · [04-API_SPEC.md](./04-API_SPEC.md) · [07-TESTING_DEMO_AND_RUNBOOK.md](./07-TESTING_DEMO_AND_RUNBOOK.md) |

---

## 1. Core Architectural Rule: Strict Isolation

> **The LLM is strictly forbidden from entering the synchronous money-moving path.**

| Allowed Uses (Post-Failure AI Ops) | Forbidden Uses (Must Stay Deterministic) |
|---|---|
| Classifying unstructured partner bank rejections & stack traces | Approving or rejecting live settlements |
| Writing plain-English root-cause summaries for on-call ops | Computing balances, totals, or refund math |
| Drafting compliance audit notes for `DEAD_LETTER` records | Checking idempotency keys or database constraints |
| Summarizing Redis error trends for `GET /v1/ops/incident-brief` | Mutating account balances directly without deterministic endpoints |

---

## 2. Operating Modes

S-Gate runs in two AI Ops modes controlled by the `GEMINI_API_KEY` environment variable:

1. **`MOCK_MODE` (Default when `GEMINI_API_KEY` is unset or equals `"MOCK_MODE"`):**
   * Performs **zero external HTTP calls**.
   * Returns deterministic, schema-compliant JSON keyed by inspecting `last_error` (e.g., `"timeout"` → `TRANSIENT_NETWORK`, `"500"` / `"outage"` → `DOWNSTREAM_OUTAGE`, `"invalid_account"` / `"schema"` → `CLIENT_SCHEMA_ERROR`).
   * Guarantees offline demo reliability and reproducible automated tests.
2. **Live Gemini Mode (When `GEMINI_API_KEY` is set to a valid key):**
   * Invokes `google-genai` structured JSON output against the **PII-masked** payload only.
   * Validates the model response strictly through Pydantic before saving to `outbox_events.ai_triage_summary`.
   * On any LLM timeout, quota error, or JSON parse failure, fails safely (logs error, leaves `ai_triage_summary` unchanged or falls back cleanly) without affecting the financial ledger.

---

## 3. PII Redaction Specification (`mask_pii()` in `app/core_utils.py`)

`app/core_utils.py` is intentionally **pure Python with zero database or web framework imports** so it can later be compiled as a Rust/PyO3 native extension for high-throughput masking without modifying `main.py` or `worker.py`.

### 3.1 Redaction Rules

| Data Pattern | Example Input | Masked Output | Rule |
|---|---|---|---|
| **Account IDs** | `ACC_MERCHANT_01`, `ACC_VENDOR_99`, `123456789012` | `ACCT_****T_01` / `ACCT_****1234` | Preserve last 4 characters only; mask prefix/middle. |
| **Owner / Customer Names** | `"Apex Retail Pvt Ltd"` | `"[REDACTED]"` | Drop or replace `owner_name` / `customer_name` keys completely. |
| **Email Addresses** | `ops@merchant.in` | `"[REDACTED_EMAIL]"` | Regex match & replace. |
| **Phone Numbers (IN/Global)** | `+91-9876543210` | `"[REDACTED_PHONE]"` | Regex match & replace. |
| **Secrets / Tokens / PAN** | `Bearer eyJ...`, `ABCDE1234F` | `"[REDACTED]"` | Regex match & replace. |

### 3.2 Function Contract

```python
def mask_pii(data: dict | str) -> dict | str:
    """
    Pure Python CPU-bound PII redaction helper (Rust/PyO3 optimization seam).
    Recursively scrubs dicts/lists or applies regex masking to raw log strings
    before any external LLM prompt is constructed.
    """
```

---

## 4. Mode 1: DLQ Triage Agent (`POST /v1/ops/triage-dlq`)

### 4.1 Inputs Passed to LLM (After `mask_pii()`)
* `event_id` (UUID)
* `trace_id` (correlation ID)
* `retry_count` (int)
* `last_error` (masked string)
* `payload` (masked JSON settlement payload)
* `recent_logs` (up to last 5 masked log lines tied to `trace_id`, if available)

### 4.2 Strict Output JSON Schema (`TriageSummary`)

```json
{
  "failure_category": "TRANSIENT_NETWORK | DOWNSTREAM_OUTAGE | CLIENT_SCHEMA_ERROR",
  "is_safe_to_replay": true,
  "root_cause_summary": "Two-sentence plain-English explanation of what failed and why.",
  "compliance_audit_note": "Audit summary confirming settlement paused safely with zero funds lost."
}
```

| Field | Type | Allowed Values / Constraints |
|---|---|---|
| `failure_category` | `Literal` | `"TRANSIENT_NETWORK"`, `"DOWNSTREAM_OUTAGE"`, `"CLIENT_SCHEMA_ERROR"` |
| `is_safe_to_replay` | `bool` | `true` for transient/outage errors; `false` for invalid account/schema errors |
| `root_cause_summary` | `str` | Concise 1–2 sentence plain-English explanation |
| `compliance_audit_note` | `str` | Audit statement confirming funds safety & no double debit |

*(Optional extended dashboard fields allowed in enriched views: `severity`, `recommended_fix`, `is_retryable`, `executive_summary`.)*

### 4.3 Canonical Prompt Template (Live Gemini Mode)

```text
You are an enterprise BFSI Site Reliability & Compliance AI Ops Co-Pilot.
Analyze the following PII-masked DEAD_LETTER settlement event and return ONLY valid JSON
matching the exact schema below. Do not invent account numbers or financial amounts.

Schema:
{
  "failure_category": "TRANSIENT_NETWORK" | "DOWNSTREAM_OUTAGE" | "CLIENT_SCHEMA_ERROR",
  "is_safe_to_replay": boolean,
  "root_cause_summary": "Two-sentence plain-English explanation of what failed and why.",
  "compliance_audit_note": "Audit summary confirming settlement paused safely with zero funds lost."
}

Classification Guidance:
- Timeout, connection reset, DNS blip -> TRANSIENT_NETWORK (is_safe_to_replay: true)
- Partner HTTP 500/502/503/504 -> DOWNSTREAM_OUTAGE (is_safe_to_replay: true)
- Invalid/frozen account, HTTP 400/422, schema mismatch -> CLIENT_SCHEMA_ERROR (is_safe_to_replay: false)

Event Data (PII-Masked):
{masked_event_json}
```

### 4.4 Failure Category → Closed-Loop Recovery Mapping

| `failure_category` | `is_safe_to_replay` | Automated Action via `POST /v1/ops/resolve-dlq/{event_id}` |
|---|---|---|
| `TRANSIENT_NETWORK` | `true` | **Path A — Replay:** Reset `outbox_events` to `PENDING`, `retry_count = 0`. Original `ACCEPTED` transaction preserved. |
| `DOWNSTREAM_OUTAGE` | `true` | **Path A — Replay:** Wait for `circuit:partner_bank` to close, then reset to `PENDING`, `retry_count = 0`. |
| `CLIENT_SCHEMA_ERROR` | `false` | **Path B — Compensating Refund:** Mark original `transactions` row `REVERSED`, credit sender `+amount`, insert refund ledger entry, record reversal webhook. |

---

## 5. Mode 2: Live Health & Anomaly Digest (`GET /v1/ops/incident-brief`)

### 5.1 Inputs
* Current Redis state: `circuit:partner_bank` (`CLOSED` / `OPEN`), `fail_count:partner_bank`.
* Count and failure-category breakdown of recent `DEAD_LETTER` rows (with masked payloads).

### 5.2 Expected Output Contract
* `severity`: `"LOW" | "MEDIUM" | "HIGH" | "CRITICAL"`
* `executive_summary`: Short plain-English answer to *"What is breaking right now across partner banks?"*
* `recommended_actions`: Ordered list of concrete ops steps (e.g., replay safe rows, issue compensating refunds for permanent errors).

---

## 6. Compliance & Audit Checklist

- [ ] Every LLM prompt is produced **after** calling `mask_pii()`.
- [ ] Raw unmasked `owner_name` and full account numbers never leave the local process.
- [ ] `ai_triage_summary` is persisted directly alongside the `outbox_events` row for auditability.
- [ ] `MOCK_MODE` produces identical schema compliance to live Gemini responses.
- [ ] LLM outputs are strictly validated via Pydantic before persistence or actioning.
- [ ] Human/ops endpoint (`POST /v1/ops/resolve-dlq/{event_id}`) explicitly governs state transitions — the AI never silently reverses funds on its own.
