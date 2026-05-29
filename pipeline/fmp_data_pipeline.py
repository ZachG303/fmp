#!/usr/bin/env python3
"""
FMP Data Pipeline — Engineering & Construction / Industrial Services
--------------------------------------------------------------------
Pulls company profiles from Financial Modeling Prep (free tier) for
Engineering & Construction and Industrial Services companies with
market cap $0-$10B. Limit 65, no sorting — first matching tickers
from the curated list are used.

Usage:
    export FMP_API_KEY="your_key_here"
    python fmp_data_pipeline.py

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

# ── Curated ticker list (in desired insertion order ── no sorting applied) ──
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

MAX_COMPANIES = 65
TRANSCRIPT_RECENT_QUARTERS = 2  # only pull the 2 most recent completed quarters
TARGET_INDUSTRIES = [
    "Engineering & Construction",
    "Industrial Services",
    "Industrial - Infrastructure Operations",
    "Building Materials",
    "Construction Materials",
    "Engineering",
    "Construction",
    "Heavy Civil & Construction",
    "Industrial Distribution",
    "Specialty Industrial Machinery",
]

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

    def get_key_metrics(self, symbol, limit=4):
        try:
            resp = self._get("key-metrics", {"symbol": symbol, "limit": limit})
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


# ── Database Helpers ──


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
                 current_ratio, eps)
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


# ── Industry matching ──

def industry_matches(industry):
    """Check if a company's industry name matches our targets."""
    if not industry:
        return False
    ind_lower = industry.lower()
    for target in TARGET_INDUSTRIES:
        if target.lower() in ind_lower or ind_lower in target.lower():
            return True
    return False


# ── Main Pipeline ──

def main():
    if not FMP_API_KEY:
        log.error("FMP_API_KEY not set")
        sys.exit(1)

    fmp = FMPClient(FMP_API_KEY)
    db = Database(DATABASE_URL)

    log.info(f"Scanning {len(TICKERS)} candidate tickers for matching industry + cap≤$10B")
    log.info(f"Target industries: {TARGET_INDUSTRIES}")
    log.info(f"Limit: {MAX_COMPANIES} companies (first matches, no sort)")

    qualified = []
    skipped_industry = 0
    skipped_cap = 0
    skipped_no_profile = 0
    seen_symbols = set()

    for i, ticker in enumerate(TICKERS):
        if len(qualified) >= MAX_COMPANIES:
            log.info(f"Reached limit of {MAX_COMPANIES} companies — stopping early")
            break

        profile = fmp.get_profile(ticker)
        if not profile:
            skipped_no_profile += 1
            continue

        industry = profile.get("industry", "")
        sector = profile.get("sector", "")
        market_cap = profile.get("marketCap", 0) or 0

        # Check industry match
        if not industry_matches(industry) and not industry_matches(sector):
            skipped_industry += 1
            continue

        # Check market cap
        if market_cap > 10_000_000_000:
            skipped_cap += 1
            ms = f"${market_cap/1e9:.2f}B"
            log.debug(f"  -> {ticker:6s} exceeds $10B ({ms}) — skipped")
            continue

        if ticker in seen_symbols:
            continue
        seen_symbols.add(ticker)

        qualified.append({
            "symbol": ticker,
            "company_name": profile.get("companyName", ""),
            "exchange": profile.get("exchange", ""),
            "sector": sector,
            "industry": industry,
            "market_cap": market_cap,
            "price": profile.get("price"),
            "beta": profile.get("beta"),
            "volume": profile.get("volume"),
        })

        ms = f"${market_cap/1e9:.2f}B" if market_cap >= 1e9 else f"${market_cap/1e6:.1f}M"
        log.info(f"  ✓ {ticker:6s} {profile.get('companyName',''):35s} | "
                 f"{industry:35s} | {ms:>10s}")

    log.info(f"\n{'='*60}")
    log.info(f"  Scanned:     {len(TICKERS)}")
    log.info(f"  No profile:  {skipped_no_profile}")
    log.info(f"  Wrong ind:   {skipped_industry}")
    log.info(f"  >$10B:       {skipped_cap}")
    log.info(f"  Qualified:   {len(qualified)}")
    log.info(f"{'='*60}")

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

        # Key metrics
        try:
            m = fmp.get_key_metrics(sym, limit=4)
            if m:
                for x in m:
                    x["symbol"] = sym
                db.upsert_valuations(m)
                total_valuations += len(m)
        except Exception as e:
            log.warning(f"    metrics: {e}")

        # SEC filings
        try:
            f = fmp.get_sec_filings(sym, limit=20)
            if f:
                for x in f:
                    x["symbol"] = sym
                db.upsert_sec_filings(f)
                total_filings += len(f)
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

        log.info(f"    → {len(m) if m else 0} metrics, {len(f) if f else 0} filings, {sym_transcripts} transcripts")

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
