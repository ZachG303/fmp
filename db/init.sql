-- ============================================================
-- Financial Data Dashboard — PostgreSQL Schema
-- ============================================================

CREATE TABLE IF NOT EXISTS fmp_companies (
    symbol         TEXT PRIMARY KEY,
    company_name   TEXT NOT NULL,
    exchange       TEXT,
    sector         TEXT,
    industry       TEXT,
    market_cap     NUMERIC(20,2),
    price          NUMERIC(14,4),
    beta           NUMERIC(10,4),
    volume         NUMERIC(20,2),
    first_inserted TIMESTAMPTZ DEFAULT NOW(),
    last_updated   TIMESTAMPTZ DEFAULT NOW(),
    is_active      BOOLEAN DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS valuation_metrics (
    id                SERIAL PRIMARY KEY,
    symbol            TEXT NOT NULL REFERENCES fmp_companies(symbol),
    date              DATE NOT NULL,
    market_cap        NUMERIC(20,2),
    enterprise_value  NUMERIC(20,2),
    pe_ratio          NUMERIC(10,4),
    pb_ratio          NUMERIC(10,4),
    ps_ratio          NUMERIC(10,4),
    ev_to_ebitda      NUMERIC(10,4),
    ev_to_revenue     NUMERIC(10,4),
    price_to_free_cf  NUMERIC(10,4),
    dividend_yield    NUMERIC(10,6),
    return_on_equity  NUMERIC(10,6),
    return_on_assets  NUMERIC(10,6),
    debt_to_equity    NUMERIC(10,4),
    current_ratio     NUMERIC(10,4),
    eps               NUMERIC(14,4),
    first_inserted    TIMESTAMPTZ DEFAULT NOW(),
    last_updated      TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE(symbol, date)
);

CREATE TABLE IF NOT EXISTS sec_filings (
    id            SERIAL PRIMARY KEY,
    symbol        TEXT NOT NULL REFERENCES fmp_companies(symbol),
    filing_type   TEXT NOT NULL,
    filing_date   DATE NOT NULL,
    sec_url       TEXT,
    description   TEXT,
    report_period TEXT,
    first_inserted TIMESTAMPTZ DEFAULT NOW(),
    last_updated   TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE(symbol, filing_type, filing_date, sec_url)
);

-- Quarterly earnings transcripts
CREATE TABLE IF NOT EXISTS transcripts (
    id             SERIAL PRIMARY KEY,
    symbol         TEXT NOT NULL REFERENCES fmp_companies(symbol),
    year_qtr       TEXT NOT NULL,           -- e.g. '2025Q1', '2024Q3'
    year           INTEGER NOT NULL,
    quarter        INTEGER NOT NULL CHECK (quarter BETWEEN 1 AND 4),
    date           DATE,
    content        TEXT,
    first_inserted TIMESTAMPTZ DEFAULT NOW(),
    last_updated   TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE(symbol, year_qtr)
);

-- Indexes for fast dashboard queries
CREATE INDEX IF NOT EXISTS idx_companies_sector    ON fmp_companies(sector);
CREATE INDEX IF NOT EXISTS idx_companies_industry  ON fmp_companies(industry);
CREATE INDEX IF NOT EXISTS idx_companies_mktcap    ON fmp_companies(market_cap DESC);
CREATE INDEX IF NOT EXISTS idx_valuation_symbol    ON valuation_metrics(symbol);
CREATE INDEX IF NOT EXISTS idx_valuation_date      ON valuation_metrics(date DESC);
CREATE INDEX IF NOT EXISTS idx_filings_symbol_date ON sec_filings(symbol, filing_date DESC);
CREATE INDEX IF NOT EXISTS idx_filings_type        ON sec_filings(filing_type);
CREATE INDEX IF NOT EXISTS idx_transcripts_symbol  ON transcripts(symbol);
CREATE INDEX IF NOT EXISTS idx_transcripts_year_qtr ON transcripts(year_qtr);

-- Dashboard helper: latest valuation per company
CREATE OR REPLACE VIEW latest_valuations AS
SELECT DISTINCT ON (v.symbol)
    v.symbol,
    c.company_name,
    c.sector,
    c.industry,
    c.market_cap,
    c.price,
    c.beta,
    v.date,
    v.pe_ratio,
    v.pb_ratio,
    v.ps_ratio,
    v.ev_to_ebitda,
    v.dividend_yield,
    v.return_on_equity,
    v.return_on_assets,
    v.debt_to_equity,
    v.current_ratio,
    v.eps
FROM valuation_metrics v
JOIN fmp_companies c ON c.symbol = v.symbol
ORDER BY v.symbol, v.date DESC;