CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE IF NOT EXISTS assets (
    id SERIAL PRIMARY KEY,
    symbol TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    asset_class TEXT NOT NULL,
    source TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS prices (
    time TIMESTAMPTZ NOT NULL,
    asset_id INTEGER NOT NULL REFERENCES assets(id),
    open DOUBLE PRECISION,
    high DOUBLE PRECISION,
    low DOUBLE PRECISION,
    close DOUBLE PRECISION,
    volume DOUBLE PRECISION,
    PRIMARY KEY (time, asset_id)
);

SELECT create_hypertable('prices', 'time', if_not_exists => TRUE);

CREATE TABLE IF NOT EXISTS returns (
    time TIMESTAMPTZ NOT NULL,
    asset_id INTEGER NOT NULL REFERENCES assets(id),
    log_return DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (time, asset_id)
);

SELECT create_hypertable('returns', 'time', if_not_exists => TRUE);

CREATE TABLE IF NOT EXISTS correlations (
    time TIMESTAMPTZ NOT NULL,
    asset_a_id INTEGER NOT NULL REFERENCES assets(id),
    asset_b_id INTEGER NOT NULL REFERENCES assets(id),
    window_days INTEGER NOT NULL,
    correlation DOUBLE PRECISION NOT NULL,
    zscore      DOUBLE PRECISION,
    PRIMARY KEY (time, asset_a_id, asset_b_id, window_days)
);

SELECT create_hypertable('correlations', 'time', if_not_exists => TRUE);

INSERT INTO assets (symbol, name, asset_class, source) VALUES
    ('SPY',  'S&P 500 ETF',         'equity',    'yahoo'),
    ('QQQ',  'Nasdaq 100 ETF',      'equity',    'yahoo'),
    ('GLD',  'Gold ETF',            'commodity', 'yahoo'),
    ('TLT',  'US 20Y Treasury ETF', 'equity',    'yahoo'),
    ('DX-Y.NYB', 'US Dollar Index', 'macro',     'yahoo'),
    ('BTC-USD',  'Bitcoin',         'crypto',    'yahoo'),
    ('USO',  'Oil ETF',             'commodity', 'yahoo'),
    ('VIX',  '^VIX',               'macro',     'yahoo')
ON CONFLICT (symbol) DO NOTHING;