#!/usr/bin/env python3
"""
FMP Base URL for financial data API.

Usage:
    export FMP_API_KEY="your_key_here"
    python fmp_data_pipeline.py

Gathers companies from S&P 500, NASDAQ, and Dow Jones constituents,
profiles them, and keeps those with market cap < $10B (any industry).
Then pulls quarterly financials, TTM ratios, SEC filings, and transcripts.

Requires:
    pip install requests psycopg2-binary
"""

import os
import sys
import time
import logging
from datetime import datetime, timedelta

import requests
import psycopg2
from psycopg2.extras import execute_values

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("fmp_pipeline")

FMP_API_KEY = os.environ.get("FMP_API_KEY", "")
FMP_BASE = "https://financialmodelingprep.com/stable"
REQUEST_DELAY = 0.35
DATABASE_URL = os.environ.get(
    "DATABASE_URL",
    "postgresql://agent_puller:agent_puller_secret@localhost:5432/agent_puller_db"
)

# ── Curated ticker list (used as fallback / initial set) ──
TICKERS = [
    "FLR","PWR","J","KBR","TTEK","EME","MTZ","ACA","APG","PRIM",
    "MYRG","FIX","STN","GVA","DY","TPC","LMB","POWL","IESC","PRLB",
    "NVEE","PSN","WSC","BLD","HIL","ABM","ARMK","BV","CBZ","CNM",
    "CR","CRAI","CSWI","DNOW","EAF","ESAB","EXPO","FELE","FLS",
    "FSS","FTI","GATX","GMS","GNRC","GWW","HAYN","HURN","KAI",
    "KEX","LECO","MSA","MWA","RBC","ROCK","RPM","SCL","SITE",
    "SXI","SXT","WMS","TREX","AAON","ALG","AMRC","APOG","BCC",
    "BLDR","CSTE","ECOL","ESE","FSTR","GFF","GPRE","HWKN","KLIC",
    "MATW","MLI","NPO","NSSC","NVRI","NWPX","NX","PESI","PLPC",
    "TEX","TILE","TNC","USLM","WTS","ZEUS","MDU","MEC","MSEX",
    "WDFC","WOR","HY",
]
TICKERS = list(dict.fromkeys(TICKERS))

MAX_COMPANIES = 200               # max companies to process
TRANSCRIPT_RECENT_QUARTERS = 2    # only pull the 2 most recent completed quarters
MAX_MARKET_CAP = 10_000_000_000   # $10B maximum — companies BELOW this threshold
# No industry restriction — any industry qualifies

# ── FMP API Client ──

class FMPClient:
    def __init__(self, api_key):
        self.api_key = api_key
        self.session = requests.Session()
        self.session.params = {"apikey": api_key}

    def _get(self, path, params=None):
        url = f"{FMP_BASE}/{path.lstrip('/')}"
        time.sleep(REQUEST_DELAY)
        resp = self.session.get(url, params=params, timeout=30)
        return resp

    def get_profile(self, symbol):
        try:
            resp = self._get("profile", {"symbol": symbol})
            if resp.status_code != 200:
                return None
            data = resp.json()
            return data[0] if isinstance(data, list) and len(data) > 0 else None
        except Exception:
            return None

    def get_index_constituents(self, index_name: str = "sp500"):
        """
        Fetch index constituent symbols.
        Supported: sp500-constituent, nasdaq-constituent, dowjones-constituent
        """
        try:
            resp = self._get(f"{index_name}-constituent")
            if resp.status_code != 200:
                log.warning("Index %s returned %s", index_name, resp.status_code)
                return []
            data = resp.json()
            return data if isinstance(data, list) else []
        except Exception as e:
            log.warning("Index %s error: %s", index_name, e)
            return []

    def get_stock_list(self):
        """Fetch the full universe of ticker symbols (no market cap data)."""
        try:
            resp = self._get("stock-list")
            if resp.status_code != 200:
                return []
            data = resp.json()
            return data if isinstance(data, list) else []
        except Exception as e:
            log.warning("stock-list error: %s", e)
            return []

    def get_key_metrics(self, symbol, limit=1):
        """Fetch key metrics TTM (EV/Sales, EV/EBITDA, ROE, ROA, FCF Yield, Current Ratio).
        Uses the TTM endpoint for proper annualized metrics."""
        try:
            resp = self._get("key-metrics-ttm", {"symbol": symbol})
            if resp.status_code != 200:
                return []
            data = resp.json()
            return data if isinstance(data, list) else []
        except Exception:
            return []

    def get_ratios(self, symbol, limit=1):
        """Fetch financial ratios TTM (P/E, P/B, P/S, PEG, P/CF, P/FCF, D/E, margins).
        Uses the TTM endpoint for proper annualized multiples."""
        try:
            resp = self._get("ratios-ttm", {"symbol": symbol})
            if resp.status_code != 200:
                return []
            data = resp.json()
            return data if isinstance(data, list) else []
        except Exception:
            return []

    def get_income_statement(self, symbol, limit=1):
        """Fetch income statement (netIncome, etc.)."""
        try:
            resp = self._get("income-statement", {"symbol": symbol, "limit": limit, "period": "quarter"})
            if resp.status_code != 200:
                return []
            data = resp.json()
            return data if isinstance(data, list) else []
        except Exception:
            return []

    def get_cash_flow_statement(self, symbol, limit=1):
        """Fetch cash flow statement (operatingCashFlow, etc.)."""
        try:
            resp = self._get("cash-flow-statement", {"symbol": symbol, "limit": limit, "period": "quarter"})
            if resp.status_code != 200:
                return []
            data = resp.json()
            return data if isinstance(data, list) else []
        except Exception:
            return []

    def get_financial_growth(self, symbol, limit=1):
        """Fetch financial growth (epsgrowth, revenueGrowth, etc.)."""
        try:
            resp = self._get("financial-growth", {"symbol": symbol, "limit": limit, "period": "quarter"})
            if resp.status_code != 200:
                return []
            data = resp.json()
            return data if isinstance(data, list) else []
        except Exception:
            return []

    def get_analyst_estimates(self, symbol, limit=2):
        """Fetch analyst estimates (forward EPS estimates)."""
        try:
            resp = self._get("analyst-estimates", {"symbol": symbol, "limit": limit, "period": "annual"})
            if resp.status_code != 200:
                return []
            data = resp.json()
            return data if isinstance(data, list) else []
        except Exception:
            return []

    def get_balance_sheet(self, symbol, limit=1):
        """Fetch balance sheet (cashAndCashEquivalents)."""
        try:
            resp = self._get("balance-sheet-statement", {"symbol": symbol, "limit": limit, "period": "quarter"})
            if resp.status_code != 200:
                return []
            data = resp.json()
            return data if isinstance(data, list) else []
        except Exception:
            return []

    def get_sec_filings(self, symbol, limit=20):
        try:
            fd = (datetime.now() - timedelta(days=730)).strftime("%Y-%m-%d")
            td = datetime.now().strftime("%Y-%m-%d")
            resp = self._get("sec-filings-search/symbol", {
                "symbol": symbol, "from": fd, "to": td, "limit": limit,
            })
            if resp.status_code != 200:
                return []
            data = resp.json()
            return data if isinstance(data, list) else []
        except Exception:
            return []

    def get_transcript(self, symbol, year, quarter):
        """Fetch a single quarterly earnings transcript."""
        try:
            resp = self._get("earning-call-transcript", {
                "symbol": symbol, "year": year, "quarter": quarter,
            })
            if resp.status_code != 200:
                return None
            data = resp.json()
            return data[0] if isinstance(data, list) and len(data) > 0 else None
        except Exception:
            return None


# ── Field Name Normalizer ──
# FMP's /stable/ API uses different field names than the older /api/v3/ endpoint.
# This maps the actual /stable/ field names to the camelCase names our upsert expects.

FMP_FIELD_MAP = {
    # ── Ratios TTM endpoint (primary source for valuation multiples) ──
    "priceToEarningsRatioTTM": "peRatio",
    "priceToBookRatioTTM": "pbRatio",
    "priceToSalesRatioTTM": "psRatio",
    "priceToEarningsGrowthRatioTTM": "pegRatio",
    "priceToOperatingCashFlowRatioTTM": "priceCashFlowRatio",
    "priceToFreeCashFlowRatioTTM": "priceToFreeCashFlows",
    "debtToEquityRatioTTM": "debtToEquity",
    "enterpriseValueMultipleTTM": "evToEBITDA",
    "grossProfitMarginTTM": "grossProfitMargin",
    "operatingProfitMarginTTM": "operatingProfitMargin",
    "netProfitMarginTTM": "netProfitMargin",
    "dividendYieldTTM": "dividendYield",
    # ── Key Metrics TTM endpoint ──
    "evToSalesTTM": "evToSales",
    "evToEBITDATTM": "evToEBITDA",
    "currentRatioTTM": "currentRatio",
    "returnOnEquityTTM": "returnOnEquity",
    "returnOnAssetsTTM": "returnOnAssets",
    "freeCashFlowYieldTTM": "freeCashFlowYield",
    "enterpriseValueTTM": "enterpriseValue",
    # ── Ratios endpoint (non-TTM fallback) ──
    "priceToEarningsRatio": "peRatio",
    "priceToBookRatio": "pbRatio",
    "priceToSalesRatio": "psRatio",
    "priceToEarningsGrowthRatio": "pegRatio",
    "priceToOperatingCashFlowRatio": "priceCashFlowRatio",
    "priceToFreeCashFlowRatio": "priceToFreeCashFlows",
    "debtToEquityRatio": "debtToEquity",
    "enterpriseValueMultiple": "evToEBITDA",
    "grossProfitMargin": "grossProfitMargin",
    "operatingProfitMargin": "operatingProfitMargin",
    "netProfitMargin": "netProfitMargin",
    "freeCashFlowYield": "freeCashFlowYield",
    # ── Financial growth endpoint (quarterly Y/Y) ──
    "epsgrowth": "epsGrowth",
    "revenueGrowth": "revenueGrowth",
    # ── Income / Cash flow statements (quarterly) ──
    "netIncome": "netIncome",
    "operatingCashFlow": "operatingCashFlow",
    # ── Balance sheet ──
    "cashAndCashEquivalents": "cashAndCashEquivalents",
}


def normalize_fmp_record(record):
    """Rename FMP /stable/ API keys to the camelCase names our upsert expects."""
    if not record:
        return record
    normalized = {}
    for key, value in record.items():
        if key in FMP_FIELD_MAP:
            normalized[FMP_FIELD_MAP[key]] = value
        else:
            normalized[key] = value
    return normalized


# ── Database Helpers ──

class Database:
    def __init__(self, dsn):
        self.conn = psycopg2.connect(dsn)
        self.conn.autocommit = False

    def close(self):
        self.conn.close()

    def upsert_companies(self, rows):
        if not rows:
            return
        sql = """
            INSERT INTO fmp_companies
                (symbol, company_name, exchange, sector, industry,
                 market_cap, price, beta, volume)
            VALUES %s
            ON CONFLICT (symbol) DO UPDATE SET
                company_name = EXCLUDED.company_name,
                exchange     = EXCLUDED.exchange,
                sector       = EXCLUDED.sector,
                industry     = EXCLUDED.industry,
                market_cap   = EXCLUDED.market_cap,
                price        = EXCLUDED.price,
                beta         = EXCLUDED.beta,
                volume       = EXCLUDED.volume,
                last_updated = NOW(),
                is_active    = TRUE
        """
        values = [(r["symbol"], r["company_name"], r.get("exchange"),
                   r.get("sector"), r.get("industry"),
                   r.get("market_cap"), r.get("price"), r.get("beta"),
                   r.get("volume")) for r in rows]
        with self.conn.cursor() as cur:
            execute_values(cur, sql, values, page_size=100)
        self.conn.commit()
        log.info("Upserted %d companies", len(rows))

    def upsert_valuations(self, rows):
        if not rows:
            return
        sql = """
            INSERT INTO valuation_metrics
                (symbol, date, market_cap, enterprise_value, pe_ratio, pb_ratio,
                 ps_ratio, ev_to_ebitda, ev_to_revenue, price_to_free_cf,
                 dividend_yield, return_on_equity, return_on_assets, debt_to_equity,
                 current_ratio, eps,
                 peg_ratio, price_cash_flow_ratio, fcf_yield,
                 gross_profit_margin, operating_profit_margin, net_profit_margin,
                 net_income, operating_cash_flow, eps_growth, revenue_growth,
                 forward_pe, price_to_cash)
            VALUES %s
            ON CONFLICT (symbol, date) DO UPDATE SET
                market_cap       = COALESCE(EXCLUDED.market_cap, valuation_metrics.market_cap),
                enterprise_value = COALESCE(EXCLUDED.enterprise_value, valuation_metrics.enterprise_value),
                pe_ratio         = COALESCE(EXCLUDED.pe_ratio, valuation_metrics.pe_ratio),
                pb_ratio         = COALESCE(EXCLUDED.pb_ratio, valuation_metrics.pb_ratio),
                ps_ratio         = COALESCE(EXCLUDED.ps_ratio, valuation_metrics.ps_ratio),
                ev_to_ebitda     = COALESCE(EXCLUDED.ev_to_ebitda, valuation_metrics.ev_to_ebitda),
                ev_to_revenue    = COALESCE(EXCLUDED.ev_to_revenue, valuation_metrics.ev_to_revenue),
                price_to_free_cf = COALESCE(EXCLUDED.price_to_free_cf, valuation_metrics.price_to_free_cf),
                dividend_yield   = COALESCE(EXCLUDED.dividend_yield, valuation_metrics.dividend_yield),
                return_on_equity = COALESCE(EXCLUDED.return_on_equity, valuation_metrics.return_on_equity),
                return_on_assets = COALESCE(EXCLUDED.return_on_assets, valuation_metrics.return_on_assets),
                debt_to_equity   = COALESCE(EXCLUDED.debt_to_equity, valuation_metrics.debt_to_equity),
                current_ratio    = COALESCE(EXCLUDED.current_ratio, valuation_metrics.current_ratio),
                eps              = COALESCE(EXCLUDED.eps, valuation_metrics.eps),
                peg_ratio                = COALESCE(EXCLUDED.peg_ratio, valuation_metrics.peg_ratio),
                price_cash_flow_ratio    = COALESCE(EXCLUDED.price_cash_flow_ratio, valuation_metrics.price_cash_flow_ratio),
                fcf_yield                = COALESCE(EXCLUDED.fcf_yield, valuation_metrics.fcf_yield),
                gross_profit_margin      = COALESCE(EXCLUDED.gross_profit_margin, valuation_metrics.gross_profit_margin),
                operating_profit_margin  = COALESCE(EXCLUDED.operating_profit_margin, valuation_metrics.operating_profit_margin),
                net_profit_margin        = COALESCE(EXCLUDED.net_profit_margin, valuation_metrics.net_profit_margin),
                net_income               = COALESCE(EXCLUDED.net_income, valuation_metrics.net_income),
                operating_cash_flow      = COALESCE(EXCLUDED.operating_cash_flow, valuation_metrics.operating_cash_flow),
                eps_growth               = COALESCE(EXCLUDED.eps_growth, valuation_metrics.eps_growth),
                revenue_growth           = COALESCE(EXCLUDED.revenue_growth, valuation_metrics.revenue_growth),
                forward_pe               = COALESCE(EXCLUDED.forward_pe, valuation_metrics.forward_pe),
                price_to_cash            = COALESCE(EXCLUDED.price_to_cash, valuation_metrics.price_to_cash),
                last_updated     = NOW()
        """
        values = []
        for r in rows:
            dv = r.get("date", datetime.now().strftime("%Y-%m-%d"))
            values.append((
                r["symbol"], dv, r.get("marketCap"), r.get("enterpriseValue"),
                r.get("peRatio"), r.get("pbRatio"), r.get("psRatio"),
                r.get("evToEBITDA"), r.get("evToSales"), r.get("priceToFreeCashFlows"),
                r.get("dividendYield"), r.get("returnOnEquity"),
                r.get("returnOnAssets"), r.get("debtToEquity"),
                r.get("currentRatio"), r.get("eps"),
                r.get("pegRatio"),
                r.get("priceCashFlowRatio"),
                r.get("freeCashFlowYield"),
                r.get("grossProfitMargin"),
                r.get("operatingProfitMargin"),
                r.get("netProfitMargin"),
                r.get("netIncome"),
                r.get("operatingCashFlow"),
                r.get("epsGrowth"),
                r.get("revenueGrowth"),
                r.get("forwardPe"),
                r.get("priceToCash"),
            ))
        with self.conn.cursor() as cur:
            execute_values(cur, sql, values, page_size=100)
        self.conn.commit()
        log.info("Upserted %d valuation rows", len(rows))

    def upsert_sec_filings(self, rows):
        if not rows:
            return
        sql = """
            INSERT INTO sec_filings
                (symbol, filing_type, filing_date, sec_url, description, report_period)
            VALUES %s
            ON CONFLICT (symbol, filing_type, filing_date, sec_url) DO UPDATE SET
                description   = COALESCE(EXCLUDED.description, sec_filings.description),
                report_period = COALESCE(EXCLUDED.report_period, sec_filings.report_period),
                last_updated  = NOW()
        """
        values = []
        for r in rows:
            url = r.get("link") or r.get("finalLink") or r.get("secUrl", "") or ""
            values.append((
                r["symbol"], r.get("formType", r.get("filing_type", "")),
                r.get("filingDate", r.get("filing_date", "")), url,
                r.get("description"),
                r.get("reportPeriod") or r.get("periodOfReport"),
            ))
        with self.conn.cursor() as cur:
            execute_values(cur, sql, values, page_size=100)
        self.conn.commit()
        log.info("Upserted %d SEC filings", len(rows))

    def upsert_transcripts(self, rows):
        """Upsert transcripts keyed by (symbol, year_qtr)."""
        if not rows:
            return
        sql = """
            INSERT INTO transcripts
                (symbol, year_qtr, year, quarter, date, content)
            VALUES %s
            ON CONFLICT (symbol, year_qtr) DO UPDATE SET
                content      = EXCLUDED.content,
                date         = EXCLUDED.date,
                last_updated = NOW()
        """
        values = [(r["symbol"], r["year_qtr"], r["year"], r["quarter"],
                   r.get("date"), r.get("content")) for r in rows]
        with self.conn.cursor() as cur:
            execute_values(cur, sql, values, page_size=100)
        self.conn.commit()
        log.info("Upserted %d transcripts", len(rows))


# ── Main Pipeline ──

def main():
    if not FMP_API_KEY:
        log.error("FMP_API_KEY not set")
        sys.exit(1)

    fmp = FMPClient(FMP_API_KEY)
    db = Database(DATABASE_URL)

    # ── Step 1: Build ticker universe from index constituents ──
    log.info("Building ticker universe from S&P 500 + NASDAQ + Dow Jones constituents")
    universe = {}   # symbol -> {name, sector, ...}

    for idx in ["sp500", "nasdaq", "dowjones"]:
        constituents = fmp.get_index_constituents(idx)
        log.info(f"  {idx}: {len(constituents)} constituents")
        for c in constituents:
            sym = c.get("symbol")
            if sym and sym not in universe:
                universe[sym] = c

    log.info(f"Unique tickers in universe: {len(universe)}")

    # ── Step 1b: Fetch profiles to get market cap, then filter < $10B ──
    log.info(f"Fetching profiles and filtering to market cap < ${MAX_MARKET_CAP/1e9:.0f}B ...")
    qualified = []
    skipped_too_large = 0
    skipped_no_profile = 0

    symbols = list(universe.keys())
    for i, sym in enumerate(symbols):
        if len(qualified) >= MAX_COMPANIES:
            log.info(f"Reached limit of {MAX_COMPANIES} companies — stopping")
            break

        profile = fmp.get_profile(sym)
        if not profile:
            skipped_no_profile += 1
            continue

        market_cap = profile.get("marketCap") or 0
        if market_cap >= MAX_MARKET_CAP:
            skipped_too_large += 1
            continue

        qualified.append({
            "symbol":        sym,
            "company_name":  profile.get("companyName", ""),
            "exchange":      profile.get("exchange", ""),
            "sector":        profile.get("sector", ""),
            "industry":      profile.get("industry", ""),
            "market_cap":    market_cap,
            "price":         profile.get("price"),
            "beta":          profile.get("beta"),
            "volume":        profile.get("volume"),
        })

        if len(qualified) % 25 == 0:
            log.info(f"  ... {len(qualified)} qualified so far ({i+1}/{len(symbols)} scanned)")

    log.info(f"\n{'='*60}")
    log.info(f"  Universe:         {len(universe)} tickers")
    log.info(f"  No profile:       {skipped_no_profile}")
    log.info(f"  ≥$10B (skipped):  {skipped_too_large}")
    log.info(f"  Qualified (<$10B): {len(qualified)}")
    log.info(f"{'='*60}")

    # Print top 20 smallest (closest to $10B ceiling is most interesting for SMID)
    for c in sorted(qualified, key=lambda x: x["market_cap"] or 0, reverse=True)[:20]:
        ms = f"${c['market_cap']/1e9:.2f}B"
        log.info(f"  ✓ {c['symbol']:6s} {c['company_name']:40s} {ms:>10s}  {c.get('sector',''):20s}")

    if not qualified:
        log.warning("No qualifying companies found.")
        db.close()
        return

    db.upsert_companies(qualified)

    # ── Step 2: Fetch supplemental data per company ──
    total_valuations = 0
    total_filings = 0
    total_transcripts = 0

    # Calculate the 2 most recent completed quarters
    now = datetime.now()
    current_q = (now.month - 1) // 3 + 1
    recent_quarters = []
    y, q = now.year, current_q
    for _ in range(TRANSCRIPT_RECENT_QUARTERS):
        q -= 1
        if q < 1:
            q = 4
            y -= 1
        recent_quarters.append((y, q))
    # recent_quarters is now [(2026, 1), (2025, 4)] for example
    log.info(f"Target transcripts: {TRANSCRIPT_RECENT_QUARTERS} most recent quarters: {[f'{y}Q{q}' for y,q in recent_quarters]}")

    for i, c in enumerate(qualified):
        sym = c["symbol"]
        log.info(f"  [{i+1}/{len(qualified)}] {sym}")

        # ── Step A: Quarterly financial statements (create the base row) ──
        sym_metrics = 0

        # Income Statement (quarterly — gives us Net Income, EPS, date)
        try:
            income = fmp.get_income_statement(sym)
            if income:
                for x in income:
                    x["symbol"] = sym
                income = [normalize_fmp_record(x) for x in income]
                db.upsert_valuations(income)
                sym_metrics += len(income)
        except Exception as e:
            log.warning(f"    income-statement: {e}")

        # Cash Flow Statement (quarterly — gives us Operating Cash Flow)
        try:
            cash_flow = fmp.get_cash_flow_statement(sym)
            if cash_flow:
                for x in cash_flow:
                    x["symbol"] = sym
                cash_flow = [normalize_fmp_record(x) for x in cash_flow]
                db.upsert_valuations(cash_flow)
                sym_metrics += len(cash_flow)
        except Exception as e:
            log.warning(f"    cash-flow-statement: {e}")

        # Financial Growth (quarterly Y/Y — EPS growth, Revenue growth)
        try:
            growth = fmp.get_financial_growth(sym)
            if growth:
                for x in growth:
                    x["symbol"] = sym
                growth = [normalize_fmp_record(x) for x in growth]
                db.upsert_valuations(growth)
                sym_metrics += len(growth)
        except Exception as e:
            log.warning(f"    financial-growth: {e}")

        # ── Step B: TTM valuation multiples & margins (merge into latest row) ──
        # These are annualized metrics that should NOT come from a single quarter.
        # We UPDATE the most recent row created above with TTM data.

        # Helper: update the latest row for this symbol
        def _update_latest(col_updates):
            """Update the latest valuation row for sym with a dict of {col: value}."""
            if not col_updates:
                return 0
            sets = ", ".join(f"{col} = %s" for col in col_updates)
            vals = list(col_updates.values())
            vals.extend([sym, sym])
            with db.conn.cursor() as cur:
                cur.execute(f"""
                    UPDATE valuation_metrics
                    SET {sets}, last_updated = NOW()
                    WHERE symbol = %s
                    AND date = (SELECT date FROM valuation_metrics
                                WHERE symbol = %s ORDER BY date DESC LIMIT 1)
                """, vals)
                cnt = cur.rowcount
                if cnt > 0:
                    db.conn.commit()
                return cnt

        # Ratios TTM (P/E, P/B, P/S, PEG, P/CF, P/FCF, D/E, margins)
        try:
            ratios = fmp.get_ratios(sym)
            if ratios and len(ratios) > 0:
                r = normalize_fmp_record(ratios[0])
                updates = {}
                for api_key, db_col in [
                    ("peRatio", "pe_ratio"), ("pbRatio", "pb_ratio"),
                    ("psRatio", "ps_ratio"), ("pegRatio", "peg_ratio"),
                    ("priceCashFlowRatio", "price_cash_flow_ratio"),
                    ("priceToFreeCashFlows", "price_to_free_cf"),
                    ("debtToEquity", "debt_to_equity"),
                    ("grossProfitMargin", "gross_profit_margin"),
                    ("operatingProfitMargin", "operating_profit_margin"),
                    ("netProfitMargin", "net_profit_margin"),
                    ("dividendYield", "dividend_yield"),
                ]:
                    val = r.get(api_key)
                    if val is not None:
                        updates[db_col] = val
                if updates:
                    cnt = _update_latest(updates)
                    sym_metrics += cnt
        except Exception as e:
            log.warning(f"    ratios-ttm: {e}")

        # Key Metrics TTM (EV/Sales, EV/EBITDA, ROE, ROA, FCF Yield, Current Ratio)
        try:
            key_metrics = fmp.get_key_metrics(sym)
            if key_metrics and len(key_metrics) > 0:
                km = normalize_fmp_record(key_metrics[0])
                updates = {}
                for api_key, db_col in [
                    ("evToSales", "ev_to_revenue"),
                    ("evToEBITDA", "ev_to_ebitda"),
                    ("currentRatio", "current_ratio"),
                    ("returnOnEquity", "return_on_equity"),
                    ("returnOnAssets", "return_on_assets"),
                    ("freeCashFlowYield", "fcf_yield"),
                    ("enterpriseValue", "enterprise_value"),
                    ("marketCap", "market_cap"),
                ]:
                    val = km.get(api_key)
                    if val is not None:
                        updates[db_col] = val
                if updates:
                    cnt = _update_latest(updates)
                    sym_metrics += cnt
        except Exception as e:
            log.warning(f"    key-metrics-ttm: {e}")

        # ── Forward P/E from Analyst Estimates ──
        # Forward P/E = Price / estimated EPS (next fiscal year)
        try:
            estimates = fmp.get_analyst_estimates(sym, limit=3)
            if estimates and len(estimates) > 0:
                today = datetime.now().date()
                best = None
                for est in reversed(estimates):
                    est_date = est.get("date", "")
                    try:
                        ed = datetime.strptime(est_date, "%Y-%m-%d").date()
                        if ed >= today:
                            best = est
                            break
                    except ValueError:
                        continue
                if best is None:
                    best = estimates[-1]
                eps_est = best.get("epsAvg")
                if eps_est and eps_est > 0:
                    price = c.get("price", 0) or 0
                    forward_pe = round(price / eps_est, 4) if price > 0 else None
                    if forward_pe is not None:
                        _update_latest({"forward_pe": forward_pe})
                        sym_metrics += 1
        except Exception as e:
            log.warning(f"    forward-pe: {e}")

        # ── Price-to-Cash from Balance Sheet ──
        try:
            bs = fmp.get_balance_sheet(sym, limit=1)
            if bs and len(bs) > 0:
                cash = bs[0].get("cashAndCashEquivalents", 0) or 0
                mcap = c.get("market_cap", 0) or 0
                price_to_cash = round(mcap / cash, 4) if cash > 0 else None
                if price_to_cash is not None:
                    _update_latest({"price_to_cash": price_to_cash})
                    sym_metrics += 1
        except Exception as e:
            log.warning(f"    price-to-cash: {e}")

        # SEC filings
        filings_count = 0
        try:
            f = fmp.get_sec_filings(sym, limit=20)
            if f:
                for x in f:
                    x["symbol"] = sym
                db.upsert_sec_filings(f)
                filings_count = len(f)
                total_filings += filings_count
        except Exception as e:
            log.warning(f"    filings: {e}")

        # Quarterly transcripts (2 most recent completed quarters)
        sym_transcripts = 0
        for year, quarter in recent_quarters:
            try:
                t = fmp.get_transcript(sym, year, quarter)
                if t:
                    content = t.get("content") or ""
                    yq = f"{year}Q{quarter}"
                    db.upsert_transcripts([{
                        "symbol": sym,
                        "year_qtr": yq,
                        "year": year,
                        "quarter": quarter,
                        "date": t.get("date"),
                        "content": content,
                    }])
                    sym_transcripts += 1
                    total_transcripts += 1
                    log.info(f"    transcript {yq}: {len(content)} chars")
            except Exception as e:
                log.warning(f"    transcript {year}Q{quarter}: {e}")

        total_valuations += sym_metrics
        log.info(f"    → {sym_metrics} valuation rows, {filings_count} filings, {sym_transcripts} transcripts")

    db.close()
    log.info(f"\n{'='*60}")
    log.info(f"Pipeline complete!")
    log.info(f"  Companies:   {len(qualified)}")
    log.info(f"  Valuations:  {total_valuations}")
    log.info(f"  Filings:     {total_filings}")
    log.info(f"  Transcripts: {total_transcripts}")
    log.info(f"{'='*60}")


if __name__ == "__main__":
    main()
