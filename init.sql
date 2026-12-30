CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- 1. Accounts Ledger
CREATE TABLE IF NOT EXISTS accounts (
    account_id VARCHAR(50) PRIMARY KEY,
    owner_name VARCHAR(100) NOT NULL,
    balance NUMERIC(12, 2) NOT NULL CHECK (balance >= 0),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- 2. Institutional Clients (Many-to-Many Originators)
CREATE TABLE IF NOT EXISTS merchants (
    merchant_id VARCHAR(50) PRIMARY KEY,
    name VARCHAR(120) NOT NULL,
    code VARCHAR(30) UNIQUE NOT NULL,
    sector VARCHAR(60) NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'ACTIVE'
        CHECK (status IN ('ACTIVE', 'PAUSED', 'SUSPENDED'))
);

-- 3. Downstream Clearing Partner Banks
CREATE TABLE IF NOT EXISTS partner_banks (
    bank_id VARCHAR(20) PRIMARY KEY,
    name VARCHAR(120) NOT NULL,
    ifsc_prefix VARCHAR(10) NOT NULL,
    health_mode VARCHAR(20) NOT NULL DEFAULT 'healthy'
        CHECK (health_mode IN ('healthy', '500', 'timeout')),
    sla_ms INT NOT NULL DEFAULT 1500
);

-- 4. Many-to-Many Routing Rails (Institutional Client <-> Clearing Bank)
CREATE TABLE IF NOT EXISTS merchant_bank_routes (
    route_id SERIAL PRIMARY KEY,
    merchant_id VARCHAR(50) NOT NULL REFERENCES merchants(merchant_id),
    bank_id VARCHAR(20) NOT NULL REFERENCES partner_banks(bank_id),
    priority INT NOT NULL DEFAULT 1,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    UNIQUE (merchant_id, bank_id)
);

-- 5. Idempotent Transactions Log
CREATE TABLE IF NOT EXISTS transactions (
    tx_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    idempotency_key VARCHAR(100) UNIQUE NOT NULL,
    trace_id VARCHAR(100) NOT NULL,
    from_account VARCHAR(50) REFERENCES accounts(account_id),
    to_account VARCHAR(50) REFERENCES accounts(account_id),
    merchant_id VARCHAR(50) DEFAULT 'TCS_BANCS_HUB',
    bank_id VARCHAR(20) DEFAULT 'IOB',
    source_bank VARCHAR(20) DEFAULT 'IOB',
    destination_bank VARCHAR(20) DEFAULT 'IOB',
    transfer_type VARCHAR(20) DEFAULT 'INTRA_BANK',
    amount NUMERIC(12, 2) NOT NULL CHECK (amount > 0),
    status VARCHAR(20) NOT NULL
        CHECK (status IN ('PROCESSING', 'ACCEPTED', 'COMPLETED', 'FAILED', 'REVERSED')),
    response_payload JSONB,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- 6. Transactional Outbox & Dead Letter Queue (DLQ)
CREATE TABLE IF NOT EXISTS outbox_events (
    event_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    tx_id UUID REFERENCES transactions(tx_id),
    trace_id VARCHAR(100) NOT NULL,
    merchant_id VARCHAR(50) DEFAULT 'TCS_BANCS_HUB',
    bank_id VARCHAR(20) DEFAULT 'IOB',
    source_bank VARCHAR(20) DEFAULT 'IOB',
    destination_bank VARCHAR(20) DEFAULT 'IOB',
    transfer_type VARCHAR(20) DEFAULT 'INTRA_BANK',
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

-- Safe column upgrades for existing databases
ALTER TABLE transactions ADD COLUMN IF NOT EXISTS merchant_id VARCHAR(50) DEFAULT 'TCS_BANCS_HUB';
ALTER TABLE transactions ADD COLUMN IF NOT EXISTS bank_id VARCHAR(20) DEFAULT 'IOB';
ALTER TABLE transactions ADD COLUMN IF NOT EXISTS source_bank VARCHAR(20) DEFAULT 'IOB';
ALTER TABLE transactions ADD COLUMN IF NOT EXISTS destination_bank VARCHAR(20) DEFAULT 'IOB';
ALTER TABLE transactions ADD COLUMN IF NOT EXISTS transfer_type VARCHAR(20) DEFAULT 'INTRA_BANK';
ALTER TABLE outbox_events ADD COLUMN IF NOT EXISTS merchant_id VARCHAR(50) DEFAULT 'TCS_BANCS_HUB';
ALTER TABLE outbox_events ADD COLUMN IF NOT EXISTS bank_id VARCHAR(20) DEFAULT 'IOB';
ALTER TABLE outbox_events ADD COLUMN IF NOT EXISTS source_bank VARCHAR(20) DEFAULT 'IOB';
ALTER TABLE outbox_events ADD COLUMN IF NOT EXISTS destination_bank VARCHAR(20) DEFAULT 'IOB';
ALTER TABLE outbox_events ADD COLUMN IF NOT EXISTS transfer_type VARCHAR(20) DEFAULT 'INTRA_BANK';

UPDATE transactions SET merchant_id = 'TCS_BANCS_HUB' WHERE merchant_id IS NULL;
UPDATE transactions SET bank_id = 'IOB' WHERE bank_id IS NULL;
UPDATE outbox_events SET merchant_id = 'TCS_BANCS_HUB' WHERE merchant_id IS NULL;
UPDATE outbox_events SET bank_id = 'IOB' WHERE bank_id IS NULL;

-- Refined Partial Indexes (tiny, cache-resident, matched to query ORDER BY)
CREATE INDEX IF NOT EXISTS idx_outbox_poll
    ON outbox_events (next_retry_at, created_at)
    WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_outbox_dlq_untriaged
    ON outbox_events (created_at)
    WHERE status = 'DEAD_LETTER' AND ai_triage_summary IS NULL;

CREATE INDEX IF NOT EXISTS idx_tx_processing
    ON transactions (created_at)
    WHERE status = 'PROCESSING';

CREATE INDEX IF NOT EXISTS idx_tx_failed
    ON transactions (created_at)
    WHERE status = 'FAILED';

-- Seed test accounts (idempotent)
INSERT INTO accounts (account_id, owner_name, balance) VALUES
('ACC_MERCHANT_01', 'Apex Retail Pvt Ltd', 100000.00),
('ACC_VENDOR_99', 'Global Logistics Corp', 5000.00)
ON CONFLICT (account_id) DO NOTHING;

-- Seed 20 benchmark merchant/vendor account pairs
INSERT INTO accounts (account_id, owner_name, balance)
SELECT 'ACC_BENCH_M' || LPAD(g::text, 2, '0'), 'Benchmark Merchant ' || g, 10000.00
FROM generate_series(1, 20) AS g
ON CONFLICT (account_id) DO NOTHING;

INSERT INTO accounts (account_id, owner_name, balance)
SELECT 'ACC_BENCH_V' || LPAD(g::text, 2, '0'), 'Benchmark Vendor ' || g, 1000.00
FROM generate_series(1, 20) AS g
ON CONFLICT (account_id) DO NOTHING;

-- Seed 5 authentic TCS BFSI Institutional Clients
INSERT INTO merchants (merchant_id, name, code, sector, status) VALUES
('LIC_TREASURY', 'LIC Claim & Annuity Payouts', 'LIC-TRSY', 'Insurance', 'ACTIVE'),
('NSE_CLEARING', 'NSE Clearing Corp Settlements', 'NSE-CLRG', 'Capital Markets', 'ACTIVE'),
('TATA_STEEL_ERP', 'Tata Steel Vendor Treasury', 'TSTL-ERP', 'Enterprise ERP', 'ACTIVE'),
('BAJAJ_FIN_DISB', 'Bajaj Finserv Loan Disbursals', 'BJFN-DSB', 'NBFC Lending', 'ACTIVE'),
('TCS_BANCS_HUB', 'TCS BaNCS Corporate Gateway', 'BANCS-GW', 'Core Banking Switch', 'ACTIVE')
ON CONFLICT (merchant_id) DO UPDATE SET
    name = EXCLUDED.name,
    sector = EXCLUDED.sector,
    status = EXCLUDED.status;

-- Seed 5 Downstream Clearing Banks
INSERT INTO partner_banks (bank_id, name, ifsc_prefix, health_mode, sla_ms) VALUES
('IOB', 'Indian Overseas Bank', 'IOBA', 'healthy', 1200),
('SBI', 'State Bank of India', 'SBIN', 'healthy', 1400),
('HDFC', 'HDFC Bank Clearing', 'HDFC', 'healthy', 900),
('ICICI', 'ICICI Bank Corporate', 'ICIC', 'healthy', 1000),
('AXIS', 'Axis Bank Settlement', 'UTIB', 'healthy', 1100)
ON CONFLICT (bank_id) DO UPDATE SET
    name = EXCLUDED.name,
    ifsc_prefix = EXCLUDED.ifsc_prefix,
    sla_ms = EXCLUDED.sla_ms;

-- Seed 12 Many-to-Many Institutional Client -> Clearing Bank routing rails
INSERT INTO merchant_bank_routes (merchant_id, bank_id, priority, is_active) VALUES
('LIC_TREASURY', 'IOB', 1, TRUE),
('LIC_TREASURY', 'SBI', 2, TRUE),
('LIC_TREASURY', 'HDFC', 3, TRUE),
('NSE_CLEARING', 'HDFC', 1, TRUE),
('NSE_CLEARING', 'ICICI', 2, TRUE),
('TATA_STEEL_ERP', 'SBI', 1, TRUE),
('TATA_STEEL_ERP', 'AXIS', 2, TRUE),
('BAJAJ_FIN_DISB', 'ICICI', 1, TRUE),
('BAJAJ_FIN_DISB', 'AXIS', 2, TRUE),
('BAJAJ_FIN_DISB', 'HDFC', 3, TRUE),
('TCS_BANCS_HUB', 'IOB', 1, TRUE),
('TCS_BANCS_HUB', 'SBI', 2, TRUE)
ON CONFLICT (merchant_id, bank_id) DO NOTHING;
