
CREATE TABLE IF NOT EXISTS market_trades (
    time        TIMESTAMPTZ NOT NULL,
    symbol      TEXT NOT NULL,
    side        TEXT NOT NULL,
    price       DOUBLE PRECISION NOT NULL,
    qty         DOUBLE PRECISION NOT NULL,
    trade_id    BIGINT NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

SELECT create_hypertable(
    'market_trades',
    'time',
    if_not_exists => TRUE
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_market_trades_unique
ON market_trades (time, symbol, trade_id);
