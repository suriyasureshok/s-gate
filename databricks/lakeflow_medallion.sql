-- =============================================================================
-- S-Gate Lakeflow Declarative Pipelines (Medallion Architecture)
-- Target Unity Catalog Schema: workspace.sgate
-- Raw Volume Source:           /Volumes/workspace/sgate/raw_events/
-- =============================================================================

-- -----------------------------------------------------------------------------
-- 1. BRONZE LAYER — Incremental Raw Ingestion
-- -----------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE workspace.sgate.bronze_settlement_events
COMMENT "Raw NDJSON settlement & outbox events ingested incrementally from Unity Catalog Volume."
AS
SELECT
  *,
  current_timestamp() AS ingested_at,
  _metadata.file_path AS source_file
FROM STREAM read_files(
  '/Volumes/workspace/sgate/raw_events/',
  format => 'json'
);

-- -----------------------------------------------------------------------------
-- 2. SILVER LAYER — Reconciled, PII-Masked & Deduplicated Ledger
--    NOTE: On some Lakeflow runtimes, window/QUALIFY deduplication requires a
--    MATERIALIZED VIEW or AUTO CDC (APPLY CHANGES INTO) instead of a streaming
--    window query. If your pipeline runtime flags QUALIFY on STREAM, switch
--    this definition to CREATE OR REFRESH MATERIALIZED VIEW.
-- -----------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE workspace.sgate.silver_reconciled_ledger (
  CONSTRAINT valid_amount EXPECT (amount > 0) ON VIOLATION DROP ROW,
  CONSTRAINT valid_tx_id EXPECT (tx_id IS NOT NULL) ON VIOLATION FAIL UPDATE
)
COMMENT "Cleaned, PII-masked, fixed-point DECIMAL(12,2) settlement ledger deduplicated by idempotency_key."
AS
SELECT
  tx_id,
  idempotency_key,
  trace_id,
  concat('ACC_****', right(from_account, 2)) AS from_account,
  concat('ACC_****', right(to_account, 2)) AS to_account,
  CAST(amount AS DECIMAL(12, 2)) AS amount,
  tx_status,
  event_id,
  outbox_status,
  CAST(retry_count AS INT) AS retry_count,
  last_error,
  ai_triage_summary,
  CAST(created_at AS TIMESTAMP) AS created_at,
  ingested_at,
  source_file
FROM STREAM workspace.sgate.bronze_settlement_events
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY idempotency_key
  ORDER BY ingested_at DESC
) = 1;

-- -----------------------------------------------------------------------------
-- 3A. GOLD LAYER — Settlement KPIs by Outbox Status
-- -----------------------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW workspace.sgate.gold_settlement_kpis
COMMENT "Aggregated settlement counts, total INR volume, and average retries by outbox_status."
AS
SELECT
  outbox_status,
  COUNT(*) AS event_count,
  SUM(amount) AS total_inr_volume,
  ROUND(AVG(retry_count), 2) AS avg_retry_count,
  MIN(created_at) AS first_event_at,
  MAX(created_at) AS latest_event_at
FROM workspace.sgate.silver_reconciled_ledger
GROUP BY outbox_status;

-- -----------------------------------------------------------------------------
-- 3B. GOLD LAYER — Dead Letter Queue (DLQ) & Parsed AI Triage Summary
-- -----------------------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW workspace.sgate.gold_dlq_summary
COMMENT "DEAD_LETTER settlement events with parsed AI Incident Commander triage fields."
AS
SELECT
  event_id,
  tx_id,
  trace_id,
  from_account,
  to_account,
  amount,
  tx_status,
  retry_count,
  last_error,
  get_json_object(ai_triage_summary, '$.failure_category') AS failure_category,
  CAST(get_json_object(ai_triage_summary, '$.is_safe_to_replay') AS BOOLEAN) AS is_safe_to_replay,
  get_json_object(ai_triage_summary, '$.root_cause_summary') AS root_cause_summary,
  get_json_object(ai_triage_summary, '$.compliance_audit_note') AS compliance_audit_note,
  created_at,
  ingested_at
FROM workspace.sgate.silver_reconciled_ledger
WHERE outbox_status = 'DEAD_LETTER';
