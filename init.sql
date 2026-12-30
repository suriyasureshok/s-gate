CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- 1. Accounts Ledger
CREATE TABLE accounts (
    account_id VARCHAR(50) PRIMARY KEY,
    owner_name VARCHAR(100) NOT NULL,
    balance NUMERIC(12, 2) NOT NULL CHECK (balance >= 0),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- 2. Idempotent Transactions Log
CREATE TABLE transactions (
    tx_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    idempotency_key VARCHAR(100) UNIQUE NOT NULL,
    trace_id VARCHAR(100) NOT NULL,
    from_account VARCHAR(50) REFERENCES accounts(account_id),
    to_account VARCHAR(50) REFERENCES accounts(account_id),
    amount NUMERIC(12, 2) NOT NULL CHECK (amount > 0),
    status VARCHAR(20) NOT NULL
        CHECK (status IN ('PROCESSING', 'ACCEPTED', 'COMPLETED', 'FAILED', 'REVERSED')),
    response_payload JSONB,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- 3. Transactional Outbox & Dead Letter Queue (DLQ)
CREATE TABLE outbox_events (
    event_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    tx_id UUID REFERENCES transactions(tx_id),
    trace_id VARCHAR(100) NOT NULL,
    payload JSONB NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'IN_PROGRESS', 'SETTLED', 'DEAD_LETTER', 'REFUNDED')),
    retry_count INT NOT NULL DEFAULT 0,
    next_retry_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    last_error TEXT,
    ai_triage_summary JSONB,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- Refined Partial Indexes (tiny, cache-resident, matched to query ORDER BY)
CREATE INDEX idx_outbox_poll
    ON outbox_events (next_retry_at, created_at)
    WHERE status = 'PENDING';

CREATE INDEX idx_outbox_dlq_untriaged
    ON outbox_events (created_at)
    WHERE status = 'DEAD_LETTER' AND ai_triage_summary IS NULL;

CREATE INDEX idx_tx_processing
    ON transactions (created_at)
    WHERE status = 'PROCESSING';

CREATE INDEX idx_tx_failed
    ON transactions (created_at)
    WHERE status = 'FAILED';

-- Seed test accounts for immediate verification (Total liquidity = 105,000.00)
INSERT INTO accounts (account_id, owner_name, balance) VALUES
('ACC_MERCHANT_01', 'Apex Retail Pvt Ltd', 100000.00),
('ACC_VENDOR_99', 'Global Logistics Corp', 5000.00);

-- Seed 20 merchant/vendor account pairs for realistic multi-account load benchmarks
INSERT INTO accounts (account_id, owner_name, balance)
SELECT
    'ACC_BENCH_M' || LPAD(g::text, 2, '0'),
    'Benchmark Merchant ' || g,
    10000.00
FROM generate_series(1, 20) AS g
ON CONFLICT (account_id) DO NOTHING;

INSERT INTO accounts (account_id, owner_name, balance)
SELECT
    'ACC_BENCH_V' || LPAD(g::text, 2, '0'),
    'Benchmark Vendor ' || g,
    1000.00
FROM generate_series(1, 20) AS g
ON CONFLICT (account_id) DO NOTHING;
