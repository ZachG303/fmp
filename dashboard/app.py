#!/usr/bin/env python3
"""
Financial Data Dashboard — Flask Web Application
-------------------------------------------------
Displays company data, valuation metrics, and SEC filings
from the PostgreSQL database populated by the FMP pipeline.

Usage:
    export DATABASE_URL="postgresql://..."
    python app.py
"""

import os
import json
from datetime import datetime, timedelta

from flask import Flask, jsonify, render_template, request
import psycopg2
import psycopg2.extras

app = Flask(__name__)

DATABASE_URL = os.environ.get(
    "DATABASE_URL",
    "postgresql://agent_puller:agent_puller_secret@localhost:5432/agent_puller_db"
)


def get_db():
    """Get a database connection with dict cursor."""
    conn = psycopg2.connect(DATABASE_URL)
    conn.autocommit = True
    return conn


def query_db(sql, params=None, fetch_all=True):
    """Execute a query and return results as list of dicts."""
    conn = get_db()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, params)
            if fetch_all:
                return cur.fetchall()
            return cur.fetchone()
    finally:
        conn.close()


# ──────────────────────────────────────────────
# Routes — Data API
# ──────────────────────────────────────────────

@app.route("/")
def index():
    """Render the main dashboard page."""
    return render_template("dashboard.html")


@app.route("/api/summary")
def api_summary():
    """Aggregate summary statistics for the dashboard."""
    data = query_db("""
        SELECT
            COUNT(*)                                           AS total_companies,
            COUNT(*) FILTER (WHERE market_cap >= 1e9)          AS over_1b,
            ROUND(AVG(market_cap) FILTER (WHERE market_cap > 0) / 1e6)::BIGINT  AS avg_market_cap_m,
            COUNT(DISTINCT industry)                           AS distinct_industries,
            COUNT(DISTINCT sector)                             AS distinct_sectors
        FROM fmp_companies
        WHERE is_active = TRUE
    """, fetch_all=False)
    return jsonify(data)


@app.route("/api/companies")
def api_companies():
    """List all active companies with latest price/market cap."""
    search = request.args.get("search", "").strip()
    sector = request.args.get("sector", "").strip()
    sort_by = request.args.get("sort_by", "market_cap")
    sort_dir = request.args.get("sort_dir", "desc")

    allowed_sort = {
        "market_cap": "market_cap", "price": "price",
        "company_name": "company_name", "beta": "beta",
        "pe_ratio": "pe_ratio", "symbol": "symbol"
    }
    order_col = allowed_sort.get(sort_by, "market_cap")
    order_dir = "DESC" if sort_dir == "desc" else "ASC"

    where = ["c.is_active = TRUE"]
    params = []

    if search:
        where.append("(c.symbol ILIKE %s OR c.company_name ILIKE %s)")
        params.extend([f"%{search}%", f"%{search}%"])
    if sector:
        where.append("c.sector = %s")
        params.append(sector)

    sql = f"""
        SELECT
            c.symbol, c.company_name, c.sector, c.industry,
            c.market_cap, c.price, c.beta, c.volume,
            lv.pe_ratio, lv.pb_ratio, lv.ps_ratio,
            lv.ev_to_ebitda, lv.dividend_yield,
            lv.return_on_equity, lv.return_on_assets,
            lv.debt_to_equity, lv.current_ratio, lv.eps,
            lv.peg_ratio, lv.price_cash_flow_ratio,
            lv.fcf_yield, lv.gross_profit_margin,
            lv.operating_profit_margin, lv.net_profit_margin,
            lv.net_income, lv.operating_cash_flow,
            lv.eps_growth, lv.revenue_growth,
            lv.forward_pe, lv.price_to_cash
        FROM fmp_companies c
        LEFT JOIN latest_valuations lv ON lv.symbol = c.symbol
        WHERE {' AND '.join(where)}
        ORDER BY {order_col} {order_dir}
        LIMIT 200
    """
    rows = query_db(sql, params)
    return jsonify(rows)


@app.route("/api/company/<symbol>")
def api_company_detail(symbol):
    """Detailed view of a single company with valuation history & filings."""
    company = query_db(
        "SELECT * FROM fmp_companies WHERE symbol = %s",
        (symbol.upper(),), fetch_all=False
    )
    if not company:
        return jsonify({"error": "Company not found"}), 404

    valuations = query_db("""
        SELECT * FROM valuation_metrics
        WHERE symbol = %s
        ORDER BY date DESC LIMIT 20
    """, (symbol.upper(),))

    filings = query_db("""
        SELECT * FROM sec_filings
        WHERE symbol = %s
        ORDER BY filing_date DESC LIMIT 50
    """, (symbol.upper(),))

    transcripts = query_db("""
        SELECT * FROM transcripts
        WHERE symbol = %s
        ORDER BY year_qtr DESC
    """, (symbol.upper(),))

    return jsonify({
        "company": company,
        "valuations": valuations,
        "filings": filings,
        "transcripts": transcripts,
    })


@app.route("/api/company/<symbol>/transcripts")
def api_company_transcripts(symbol):
    """Get all transcripts for a company."""
    rows = query_db("""
        SELECT * FROM transcripts
        WHERE symbol = %s
        ORDER BY year_qtr DESC
    """, (symbol.upper(),))
    return jsonify(rows)


@app.route("/api/sectors")
def api_sectors():
    """List distinct sectors with company counts."""
    rows = query_db("""
        SELECT sector, COUNT(*) AS cnt
        FROM fmp_companies
        WHERE is_active = TRUE AND sector IS NOT NULL
        GROUP BY sector
        ORDER BY cnt DESC
    """)
    return jsonify(rows)


@app.route("/api/industries")
def api_industries():
    """List distinct industries with company counts."""
    rows = query_db("""
        SELECT industry, COUNT(*) AS cnt
        FROM fmp_companies
        WHERE is_active = TRUE AND industry IS NOT NULL
        GROUP BY industry
        ORDER BY cnt DESC
    """)
    return jsonify(rows)


@app.route("/api/top_pe")
def api_top_pe():
    """Top 20 companies by P/E ratio (lowest, with positive PE)."""
    rows = query_db("""
        SELECT c.symbol, c.company_name, c.sector, c.market_cap,
               lv.pe_ratio, lv.ps_ratio, lv.ev_to_ebitda
        FROM latest_valuations lv
        JOIN fmp_companies c ON c.symbol = lv.symbol
        WHERE lv.pe_ratio > 0 AND lv.pe_ratio IS NOT NULL
        ORDER BY lv.pe_ratio ASC
        LIMIT 20
    """)
    return jsonify(rows)


@app.route("/api/filings_recent")
def api_filings_recent():
    """Most recent 50 SEC filings across all companies."""
    rows = query_db("""
        SELECT f.*, c.company_name
        FROM sec_filings f
        JOIN fmp_companies c ON c.symbol = f.symbol
        ORDER BY f.filing_date DESC
        LIMIT 50
    """)
    return jsonify(rows)


@app.route("/api/distribution/market_cap")
def api_mcap_distribution():
    """Market cap distribution buckets."""
    rows = query_db("""
        SELECT
            CASE
                WHEN market_cap < 100e6     THEN '< $100M'
                WHEN market_cap < 500e6     THEN '$100M–$500M'
                WHEN market_cap < 1e9       THEN '$500M–$1B'
                WHEN market_cap < 5e9       THEN '$1B–$5B'
                WHEN market_cap < 10e9      THEN '$5B–$10B'
                ELSE                             '>$10B'
            END AS bucket,
            COUNT(*) AS cnt
        FROM fmp_companies
        WHERE is_active = TRUE AND market_cap > 0
        GROUP BY bucket
        ORDER BY MIN(market_cap)
    """)
    return jsonify(rows)


@app.route("/api/dashboard")
def api_dashboard():
    """All dashboard widgets in a single call."""
    summary = query_db("""
        SELECT
            COUNT(*)                                           AS total_companies,
            COUNT(*) FILTER (WHERE market_cap >= 1e9)          AS over_1b,
            ROUND(AVG(market_cap) FILTER (WHERE market_cap > 0) / 1e6)::BIGINT AS avg_market_cap_m,
            COUNT(DISTINCT industry)                           AS distinct_industries,
            COUNT(DISTINCT sector)                             AS distinct_sectors
        FROM fmp_companies WHERE is_active = TRUE
    """, fetch_all=False)

    sectors = query_db("""
        SELECT sector, COUNT(*) AS cnt
        FROM fmp_companies
        WHERE is_active = TRUE AND sector IS NOT NULL
        GROUP BY sector ORDER BY cnt DESC
    """)

    mcap_dist = query_db("""
        SELECT
            CASE
                WHEN market_cap < 100e6     THEN '< $100M'
                WHEN market_cap < 500e6     THEN '$100M–$500M'
                WHEN market_cap < 1e9       THEN '$500M–$1B'
                WHEN market_cap < 5e9       THEN '$1B–$5B'
                WHEN market_cap < 10e9      THEN '$5B–$10B'
                ELSE                             '>$10B'
            END AS bucket,
            COUNT(*) AS cnt
        FROM fmp_companies
        WHERE is_active = TRUE AND market_cap > 0
        GROUP BY bucket ORDER BY MIN(market_cap)
    """)

    top_pe = query_db("""
        SELECT c.symbol, c.company_name, c.sector, c.market_cap,
               lv.pe_ratio, lv.ev_to_ebitda
        FROM latest_valuations lv
        JOIN fmp_companies c ON c.symbol = lv.symbol
        WHERE lv.pe_ratio > 0 AND lv.pe_ratio IS NOT NULL
        ORDER BY lv.pe_ratio ASC LIMIT 10
    """)

    recent_filings = query_db("""
        SELECT f.*, c.company_name
        FROM sec_filings f
        JOIN fmp_companies c ON c.symbol = f.symbol
        ORDER BY f.filing_date DESC LIMIT 15
    """)

    return jsonify({
        "summary": summary,
        "sectors": sectors,
        "mcap_distribution": mcap_dist,
        "top_pe": top_pe,
        "recent_filings": recent_filings,
    })


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port, debug=True)