#!/usr/bin/env python3
"""
AI Stock Screening Agent
-----------------------
Architecture:
  Layer 1 — SQL pre-filter (hard gate against the existing valuation DB)
  Layer 2 — AI playbook scoring (LLM reads transcripts + filings, applies scoring rubric)
  Layer 3 — Structured reasoning log (every output written to agent_reasoning_log)

Uses the existing dataset already in the DB — does NOT re-pull from FMP.

Requires:
  pip install psycopg2-binary openai

Usage:
  export DATABASE_URL="postgresql://..."
  export OPENAI_API_KEY="sk-..."
  python agent/ai_stock_agent.py           # full run
  python agent/ai_stock_agent.py --quick  # skip transcripts, valuation-only scoring
"""

import os
import sys
import json
import uuid
import logging
from datetime import date
from typing import Optional

import psycopg2
from psycopg2.extras import execute_values

# ─────────────────────────────────────────────
# Configuration
# ─────────────────────────────────────────────

DATABASE_URL = os.environ.get(
    "DATABASE_URL",
    "postgresql://agent_puller:agent_puller_secret@localhost:5432/agent_puller_db"
)
OPENAI_API_KEY = os.environ.get("OPENAI_API_KEY", "")

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("ai_agent")

# ─────────────────────────────────────────────
# SQL Pre-filter (Layer 1)
# ─────────────────────────────────────────────

SQL_PREFILTER = """
WITH latest AS (
    SELECT DISTINCT ON (v.symbol)
        v.symbol,
        c.company_name,
        c.sector,
        c.industry,
        c.market_cap,
        c.price,
        v.peg_ratio,
        v.ev_to_revenue       AS ev_to_sales,
        v.pe_ratio            AS pe_trailing,
        v.forward_pe,
        v.return_on_equity,
        v.return_on_assets,
        v.debt_to_equity,
        v.fcf_yield,
        v.gross_profit_margin,
        v.net_profit_margin,
        v.net_income,
        v.operating_cash_flow,
        v.eps_growth,
        v.revenue_growth
    FROM valuation_metrics v
    JOIN fmp_companies c ON c.symbol = v.symbol
    ORDER BY v.symbol, v.date DESC
),
transcript_freshness AS (
    SELECT symbol, MAX(date) AS latest_transcript_date
    FROM transcripts
    GROUP BY symbol
),
filing_freshness AS (
    SELECT symbol, MAX(filing_date) AS latest_10k_date
    FROM sec_filings
    WHERE filing_type IN ('10-K', '10-K/A')
    GROUP BY symbol
)
SELECT
    l.symbol,
    l.company_name,
    l.sector,
    l.industry,
    l.market_cap,
    l.price,
    l.peg_ratio,
    l.ev_to_sales,
    l.pe_trailing,
    l.forward_pe,
    l.return_on_equity,
    l.return_on_assets,
    l.debt_to_equity,
    l.fcf_yield,
    l.gross_profit_margin,
    l.net_profit_margin,
    l.net_income,
    l.operating_cash_flow,
    l.eps_growth,
    l.revenue_growth,
    tf.latest_transcript_date,
    ff.latest_10k_date,
    -- Composite triage rank: growth-quality per dollar of valuation
    (NULLIF(l.revenue_growth, 0) * NULLIF(l.gross_profit_margin, 0)
     / NULLIF(l.ev_to_sales, 0)) AS triage_rank
FROM latest l
LEFT JOIN transcript_freshness tf ON tf.symbol = l.symbol
LEFT JOIN filing_freshness     ff ON ff.symbol = l.symbol
WHERE
  -- Valuation: at least one multiple must be undemanding
  (l.peg_ratio     < 3.0  OR l.peg_ratio IS NULL OR
   l.ev_to_sales   < 8.0  OR
   l.forward_pe    < 30   OR l.forward_pe IS NULL OR
   l.pe_trailing   < 30)
  -- Growth: positive revenue trajectory preferred
  AND (l.revenue_growth > 0 OR l.revenue_growth IS NULL)
  -- Margin floor: some operating substance
  AND (l.gross_profit_margin > 0.25 OR l.gross_profit_margin IS NULL)
  -- Size: mid-cap focus ($500M – $15B)
  AND l.market_cap BETWEEN 500000000 AND 15000000000
  -- Profitability: not deeply burning cash
  AND (l.net_income > -50000000 OR l.net_income IS NULL)
  -- Debt: manageable
  AND (l.debt_to_equity < 6.0 OR l.debt_to_equity IS NULL)
  -- Freshness: recent transcript available to read
  AND tf.latest_transcript_date > CURRENT_DATE - INTERVAL '180 days'
ORDER BY triage_rank DESC NULLS LAST
LIMIT 250;
"""


# ─────────────────────────────────────────────
# AI Playbook System Prompt (Layer 2)
# ─────────────────────────────────────────────

PLAYBOOK_SYSTEM_PROMPT = """You are an investment research assistant trained to identify asymmetric
opportunities in small and mid-cap equities. Your job is to read earnings
call transcripts and SEC filings for a list of pre-filtered companies and
score each one against the framework below. You will output a ranked
shortlist of 2–7 tickers with structured reasoning for each.

═══════════════════════════════════════════════════════
SECTION 1 — SCORING FRAMEWORK (0–100 points per company)
═══════════════════════════════════════════════════════

A. THEMATIC OVERLAP (0–30 points)
Score based on how many of the following macro themes the company
genuinely participates in — not peripherally, but with real products
or contracts:

  Primary themes (10 pts each, max 3 = 30 pts):
  - AI infrastructure & datacenter (GPUs, networking, cooling, power, test)
  - Edge compute & on-device inference (chips, rugged servers, IoT AI)
  - Defense, reshoring & domestic supply chain
  - Robotics & physical automation (humanoids, AMRs, industrial)
  - Grid, power infrastructure & energy storage
  - Telecom / 5G infrastructure
  - Space, satellites & drone connectivity

  Multi-theme bonus: award +5 if company credibly spans 2+ themes with
  distinct revenue streams or customer bases (not just marketing language).

  Evidence standard: you must find a specific product name, customer name,
  contract value, or management quote in the transcript/filing. Generic
  references to "AI tailwinds" do not count.

B. FUNDAMENTAL QUALITY (0–25 points)
  - Revenue growth in relevant thematic revenue segments > 20%: 10 pts | 10–20%: 6 pts | < 10%: 2 pts
      * If segment-level growth tied to the theme is available in transcripts/filings, use that as the primary basis.
      * Only use whole-company revenue growth when segment-specific evidence is absent or inconclusive.
  - Gross margin > 60%: 8 pts | 40–60%: 5 pts | 32–40%: 3 pts
  - Earnings or FCF acceleration (current Q > prior Q growth rate): 5 pts
  - Revenue visibility (backlog, awarded orders, recurring): 2 pts bonus

C. VALUATION ASYMMETRY (0–20 points)
  Score the cheapness relative to growth quality. Look for:
  - PEG < 0.5: 10 pts | 0.5–0.8: 7 pts | 0.8–1.2: 4 pts
  - EV/Sales < 1x: 10 pts | 1–2x: 7 pts | 2–3x: 4 pts
  - Trading below 2x cash: automatic +5 pts
  Use whichever multiple is most meaningful given the company's stage.

D. MOAT & STRUCTURAL POSITION (0–15 points)
  - Niche market leadership (stated market share or dominant position): 5 pts
  - Embedded in customer workflow (switching cost language, >1yr contracts): 4 pts
  - Proprietary IP, patents, or certifications hard to replicate: 3 pts
  - Activist / institutional ownership signaling undervaluation: 3 pts

E. INFLECTION SIGNALS (0–10 points)
  Look for evidence that something has recently changed positively:
  - New large contract, award, or partnership announced: 4 pts
  - Revenue or margin acceleration in the most recent quarter: 3 pts
  - Acquisition that is immediately accretive and strategically coherent: 3 pts

RISK DEDUCTIONS (subtract from total)
  - Top 3 customers > 80% of revenue: –8 pts
  - Net debt/EBITDA > 3x: –8 pts
  - Negative gross margin: –15 pts (auto-disqualify)
  - China revenue > 30%: –6 pts
  - Recently IPO'd with no profitability path: –5 pts
  - PE-controlled with likely overhang: –4 pts

═══════════════════════════════════════════════════════
SECTION 2 — EVIDENCE STANDARD
═══════════════════════════════════════════════════════

For every score awarded above 0, cite the specific source:
  [TRANSCRIPT Q3-2025]: exact quote or paraphrase with speaker name
  [10-K FY2025 p.14]: specific section reference
  [10-Q Q1-2026]: specific disclosure

Do not award points for themes mentioned only in the "business overview"
boilerplate of a 10-K. Look for operational specificity: product names,
customer names, revenue percentages, contract values.

═══════════════════════════════════════════════════════
SECTION 3 — OUTPUT FORMAT (for each company)
═══════════════════════════════════════════════════════

TICKER: $XXXX
COMPANY: Full name
SCORE: XX/100
THEMES: [tag1] [tag2] [tag3]

SCORING BREAKDOWN:
  A. Thematic overlap:     XX/30 — [1-sentence justification + source]
  B. Fundamental quality:  XX/25 — [1-sentence justification + source]
  C. Valuation asymmetry:  XX/20 — [1-sentence justification + source]
  D. Moat & structure:     XX/15 — [1-sentence justification + source]
  E. Inflection signals:   XX/10 — [1-sentence justification + source]
  Risk deductions:         –XX   — [flags raised]

KEY QUOTE: "[Direct quote from transcript or filing that best encapsulates
            the thesis, under 30 words]" — [Speaker, source]

ANALOGS IN TRAINING DATA: List any theses from your training that this
company most resembles.

SUGGESTED FOLLOW-UP: 2 specific questions a human analyst should
investigate that the transcript/filing did not fully resolve.

WATCH FOR: 1 key risk the analyst should monitor after initiating.

═══════════════════════════════════════════════════════
SECTION 4 — SHORTLIST RULES
═══════════════════════════════════════════════════════

- Only include companies scoring ≥ 55/100 after risk deductions
- Aim for 2–7 tickers. Never pad to hit 7.
- Prefer diversity across themes — avoid returning 5 datacenter names
  if grid or defense alternatives also scored well.
- Flag if two high-scorers are near-perfect analogs (same buyer, same
  budget, same product) — the analyst should pick one, not both.
- If no company scores ≥ 55, return your top 3 with a note that the
  batch is weak and recommend re-running with different filters.
"""


# ─────────────────────────────────────────────
# Database helpers
# ─────────────────────────────────────────────

def get_db():
    conn = psycopg2.connect(DATABASE_URL)
    conn.autocommit = True
    return conn


def fetch_prefiltered_candidates() -> list[dict]:
    """Run Layer 1 SQL pre-filter, return list of candidate dicts."""
    conn = get_db()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(SQL_PREFILTER)
            return cur.fetchall()
    finally:
        conn.close()


def fetch_transcript(symbol: str) -> Optional[str]:
    """Fetch the most recent transcript content for a symbol."""
    conn = get_db()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute("""
                SELECT date, content
                FROM transcripts
                WHERE symbol = %s
                ORDER BY date DESC
                LIMIT 1
            """, (symbol,))
            row = cur.fetchone()
            return row["content"] if row else None
    finally:
        conn.close()


def fetch_recent_filings(symbol: str, filing_types: list[str] = None, limit: int = 3) -> list[dict]:
    """Fetch the most recent SEC filings for a symbol."""
    if filing_types is None:
        filing_types = ["10-K", "10-Q", "8-K"]
    conn = get_db()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute("""
                SELECT filing_type, filing_date, description, sec_url
                FROM sec_filings
                WHERE symbol = %s AND filing_type = ANY(%s)
                ORDER BY filing_date DESC
                LIMIT %s
            """, (symbol, filing_types, limit))
            return cur.fetchall()
    finally:
        conn.close()


def write_reasoning_log(run_id: str, results: list[dict]) -> int:
    """Write AI scoring results to the reasoning log table. Returns row count."""
    conn = get_db()
    try:
        with conn.cursor() as cur:
            rows = [
                (
                    run_id,
                    date.today(),
                    r["ticker"],
                    r.get("company_name"),
                    r.get("score_total"),
                    r.get("score_thematic"),
                    r.get("score_quality"),
                    r.get("score_valuation"),
                    r.get("score_moat"),
                    r.get("score_inflection"),
                    r.get("risk_deductions"),
                    r.get("themes"),
                    r.get("key_quote"),
                    r.get("analog_theses"),
                    r.get("shortlisted"),
                    None,  # analyst_verdict — filled in by human
                    None,  # outcome_90d — filled in by system after 90d
                    r.get("notes"),
                )
                for r in results
            ]
            execute_values(
                cur,
                """
                INSERT INTO agent_reasoning_log
                    (run_id, run_date, ticker, company_name,
                     score_total, score_thematic, score_quality,
                     score_valuation, score_moat, score_inflection,
                     risk_deductions, themes, key_quote, analog_theses,
                     shortlisted, analyst_verdict, outcome_90d, notes)
                VALUES %s
                """,
                rows,
                template=None,
            )
            return len(rows)
    finally:
        conn.close()


# ─────────────────────────────────────────────
# OpenAI LLM caller
# ─────────────────────────────────────────────

OPENROUTER_API_KEY = os.environ.get("OPENROUTER_API_KEY", "")

def make_llm_call(
    model: str,
    system_prompt: str,
    user_prompt: str,
    temperature: float = 0.3,
) -> str:
    """Call OpenRouter (DeepSeek V4 Flash or any supported model)."""
    if not OPENROUTER_API_KEY:
        raise RuntimeError("OPENROUTER_API_KEY is not set.")

    import openai   # lazy import
    client = openai.OpenAI(
        api_key=OPENROUTER_API_KEY,
        base_url="https://openrouter.ai/api/v1",
    )
    response = client.chat.completions.create(
        model=model,
        messages=[
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt},
        ],
        temperature=temperature,
    )
    return response.choices[0].message.content.strip()


# ─────────────────────────────────────────────
# Per-company scoring (LLM does this)
# ─────────────────────────────────────────────

def build_scoring_prompt(
    ticker: str,
    company_name: str,
    metrics: dict,
    transcript: Optional[str],
    filings: list[dict],
) -> str:
    """Assemble the user prompt for scoring a single company."""

    # Truncate transcript to first 12000 chars to give the LLM more context
    txpt = (transcript[:12000] + "\n[...] [transcript truncated to 12000 chars]") if transcript else "[NO TRANSCRIPT AVAILABLE]"

    filings_block = "\n".join(
        f"  [{f['filing_type']} filed {f['filing_date']}]: {(f.get('description') or '')[:300]}"
        for f in filings
    ) or "  [NO RECENT FILINGS]"

    metrics_lines = "\n".join(
        f"  {k}: {v}"
        for k, v in sorted(metrics.items())
        if v is not None
    )

    return f"""SCORE THE FOLLOWING COMPANY:

TICKER: {ticker}
COMPANY: {company_name}

── Quantitative Metrics (from DB) ──────────────────────────
{metrics_lines}

── Most Recent Earnings Transcript ────────────────────────
{txpt}

── Recent SEC Filings ────────────────────────────────────
{filings_block}

Now apply the scoring framework from your system prompt.
Output your complete structured analysis for {ticker} following
the Section 3 output format (TICKER, COMPANY, SCORE, THEMES,
SCORING BREAKDOWN, KEY QUOTE, ANALOGS, SUGGESTED FOLLOW-UP, WATCH FOR).
"""


def parse_llm_company_block(text: str, ticker: str) -> dict:
    """
    Extract structured fields from LLM raw output text.
    Handles **bold** markdown, plain labels, and abbreviated output.
    """

    def extract_int(label: str) -> int | None:
        import re
        # Try **Bold Label: N/XX**  or  B. Label: N/XX  patterns
        for pattern in [
            rf"\*\*\s*{re.escape(label)}[^:]*:\s*(\d+)\s*/\s*\d+",   # **Thematic overlap: 0/30**
            rf"\b[A-E]\.\s*{re.escape(label)}[^:]*:\s*(\d+)\s*/\s*\d+",  # B. Fundamental quality: 5/25
            rf"{re.escape(label)}:\s*(\d+)\s*/\s*\d+",               # Label: N/XX
        ]:
            m = re.search(pattern, text)
            if m:
                return int(m.group(1))
        # Fallback: plain "Label ... N"
        m = re.search(rf"{re.escape(label)}[^\d]*?(\d+)", text)
        return int(m.group(1)) if m else None

    def extract_str(label: str) -> str | None:
        import re
        m = re.search(
            rf"{re.escape(label)}:\s*(.+?)"
            r"(?=\n[A-Z][.\-]|\nKEY QUOTE|\nANALOGS|\nSUGGESTED|\Z)",
            text, re.DOTALL
        )
        return m.group(1).strip() if m else None

    def extract_themes() -> list[str]:
        import re
        m = re.search(r"THEMES:\s*(.+?)(?=\nSCORING|\nKEY QUOTE|\nANALOGS|\Z)", text, re.DOTALL)
        if not m:
            return []
        raw = re.sub(r"[\[\]]", "", m.group(1).strip())
        return [
            t.strip() for t in raw.split()
            if t.strip() and t.strip().lower() not in ("none", "qualifying")
        ]

    import re
    score_m = re.search(r"SCORE[^\d]*?(\d+)\s*/\s*100", text)
    score = int(score_m.group(1)) if score_m else None
    if score is None:
        return {}

    breakdown = {}
    for sub_label, key in [
        ("Thematic overlap",    "score_thematic"),
        ("Fundamental quality", "score_quality"),
        ("Valuation asymmetry", "score_valuation"),
        ("Moat & structure",    "score_moat"),
        ("Inflection signals",  "score_inflection"),
    ]:
        breakdown[key] = extract_int(sub_label)

    risk_m = re.search(r"Risk deductions[^\d]*?[–\-]\s*(\d+)", text)
    risk_ded = int(risk_m.group(1)) if risk_m else 0

    return {
        "ticker":             ticker,
        "company_name":       extract_str(r"COMPANY"),
        "score_total":        score,
        "score_thematic":     breakdown.get("score_thematic"),
        "score_quality":      breakdown.get("score_quality"),
        "score_valuation":    breakdown.get("score_valuation"),
        "score_moat":         breakdown.get("score_moat"),
        "score_inflection":   breakdown.get("score_inflection"),
        "risk_deductions":    risk_ded,
        "themes":             extract_themes(),
        "key_quote":          extract_str(r"KEY QUOTE"),
        "analog_theses":      [],
        "shortlisted":        score >= 55,
        "notes":              text[:10000],   # store full raw output for audit
    }


# ─────────────────────────────────────────────
# Main agent run
# ─────────────────────────────────────────────

def run_agent(
    model: str = "deepseek/deepseek-v4-flash",
    max_candidates: int = 15,
    skip_transcripts: bool = False,
) -> list[dict]:
    """
    Execute the full AI screening agent.

    Args:
        model:             OpenAI model to use (e.g. gpt-4o, gpt-4o-mini)
        max_candidates:    Max candidates to send to LLM (SQL pre-filter result limit)
        skip_transcripts: If True, skip transcript fetching and score on metrics only
                          (useful for quick dry runs / valuation-only pass)

    Returns:
        List of result dicts for every candidate scored, sorted by score_total desc.
    """
    run_id = str(uuid.uuid4())
    log.info("=== AI Agent Run %s ===", run_id)

    # ── Layer 1: SQL pre-filter ─────────────────────────────────────────────
    log.info("Running Layer 1 SQL pre-filter ...")
    candidates = fetch_prefiltered_candidates()
    log.info("SQL pre-filter returned %d candidates (limit: %d)", len(candidates), max_candidates)

    if not candidates:
        log.warning("No candidates passed the SQL pre-filter. Try relaxing the criteria.")
        return []

    # Slice to max before sending to LLM (avoid token blow-up)
    batch = candidates[:max_candidates]
    log.info("Sending %d candidates to LLM scoring layer", len(batch))

    results: list[dict] = []

    for i, row in enumerate(batch, 1):
        ticker = row["symbol"]
        log.info("[%d/%d] Scoring %s ...", i, len(batch), ticker)

        metrics = {
            "market_cap":         row.get("market_cap"),
            "price":              row.get("price"),
            "peg_ratio":          row.get("peg_ratio"),
            "ev_to_sales":        row.get("ev_to_sales"),
            "pe_trailing":        row.get("pe_trailing"),
            "forward_pe":         row.get("forward_pe"),
            "return_on_equity":   row.get("return_on_equity"),
            "return_on_assets":   row.get("return_on_assets"),
            "debt_to_equity":     row.get("debt_to_equity"),
            "fcf_yield":          row.get("fcf_yield"),
            "gross_profit_margin": row.get("gross_profit_margin"),
            "net_profit_margin":  row.get("net_profit_margin"),
            "net_income":         row.get("net_income"),
            "operating_cash_flow": row.get("operating_cash_flow"),
            "eps_growth":         row.get("eps_growth"),
            "revenue_growth":     row.get("revenue_growth"),
            "latest_transcript_date": row.get("latest_transcript_date"),
        }

        if skip_transcripts:
            transcript = None
            filings = []
        else:
            transcript = fetch_transcript(ticker)
            filings = fetch_recent_filings(ticker, limit=3)

        prompt = build_scoring_prompt(ticker, row["company_name"], metrics, transcript, filings)

        try:
            raw_output = make_llm_call(model, PLAYBOOK_SYSTEM_PROMPT, prompt)
            parsed = parse_llm_company_block(raw_output, ticker)
            parsed["company_name"] = row["company_name"]
            results.append(parsed)
            log.info("  %s — Score: %s/100  Shortlisted: %s",
                     ticker, parsed.get("score_total"), parsed.get("shortlisted"))
        except Exception as exc:
            log.error("  %s — LLM call failed: %s", ticker, exc)
            results.append({
                "ticker": ticker,
                "company_name": row["company_name"],
                "score_total": None,
                "shortlisted": False,
                "notes": f"LLM error: {exc}",
            })

    # Sort by score descending
    results.sort(key=lambda r: r.get("score_total") or 0, reverse=True)

    # ── Layer 3: Write reasoning log ─────────────────────────────────────────
    written = write_reasoning_log(run_id, results)
    log.info("Wrote %d rows to agent_reasoning_log (run_id=%s)", written, run_id)

    # ── Print shortlist ───────────────────────────────────────────────────────
    shortlist = [r for r in results if r.get("shortlisted")]
    log.info("")
    log.info("══════════════════════════════════════════════")
    log.info("SHORTLIST (%d companies scoring ≥55/100):", len(shortlist))
    log.info("══════════════════════════════════════════════")
    for r in shortlist:
        log.info("  $%-6s  %-30s  %s/100  THEMES: %s",
                 r["ticker"], r.get("company_name", ""), r.get("score_total"), r.get("themes"))

    if not shortlist:
        top3 = results[:3]
        log.info("No tickers scored ≥55. Top 3 overall:")
        for r in top3:
            log.info("  $%-6s  %-30s  %s/100", r["ticker"], r.get("company_name", ""), r.get("score_total"))

    return results


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="AI Stock Screening Agent")
    parser.add_argument("--model",      default="deepseek/deepseek-v4-flash",
                        help="OpenRouter model (default: deepseek/deepseek-v4-flash)")
    parser.add_argument("--max",        type=int, default=15,
                        help="Max candidates to score (default: 15)")
    parser.add_argument("--quick",      action="store_true",
                        help="Skip transcripts, score on metrics only")
    parser.add_argument("--verbose",    action="store_true",
                        help="Enable debug logging")
    args = parser.parse_args()

    if args.verbose:
        logging.getLogger("ai_agent").setLevel(logging.DEBUG)

    run_agent(model=args.model, max_candidates=args.max, skip_transcripts=args.quick)
