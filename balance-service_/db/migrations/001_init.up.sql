CREATE TABLE IF NOT EXISTS balance_view (
    user_id VARCHAR(36) PRIMARY KEY,
    balance NUMERIC NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS balance_history (
    id SERIAL PRIMARY KEY,
    user_id VARCHAR(36) NOT NULL,
    type VARCHAR(10) NOT NULL CHECK (type IN ('CREATE', 'CREDIT', 'DEBIT')),
    amount NUMERIC NOT NULL DEFAULT 0,
    timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_history_user_id ON balance_history(user_id);