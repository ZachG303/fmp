#!/usr/bin/env python3
"""
AI Agent Dashboard — Render HTML results from the latest agent run.
Reads from agent_reasoning_log and renders a styled HTML page.

Usage:
    python agent/agent_dashboard.py              # serve on :5001
    python agent/agent_dashboard.py --export    # write to agent_results.html
    python agent/agent_dashboard.py --open       # serve + open browser
"""

import os
import sys
import json
import argparse
from datetime import date
from pathlib import Path

import psycopg2
import psycopg2.extras
from jinja2 import Template

# ─────────────────────────────────────────────
# Configuration
# ─────────────────────────────────────────────

DATABASE_URL = os.environ.get(
    "DATABASE_URL",
    "postgresql://agent_puller:agent_puller_secret@localhost:5432/agent_puller_db"
)

HERE = Path(__file__).parent
TEMPLATE_PATH = HERE / "templates" / "agent_dashboard.html"
EXPORT_PATH   = HERE.parent / "agent_results.html"

# ─────────────────────────────────────────────
# SQL snippets for header stats
# ─────────────────────────────────────────────

Q_TOTAL_ROWS = "SELECT COUNT(*) FROM valuation_metrics"
Q_LATEST_RUN = """
    SELECT run_id, run_date,
           COUNT(*)                                  AS candidates,
           COUNT(*) FILTER (WHERE shortlisted)       AS shortlisted,
           MAX(score_total)                         AS top_score,
           (ARRAY_AGG(ticker ORDER BY score_total DESC))[1] AS top_ticker
    FROM agent_reasoning_log
    WHERE run_id = (SELECT run_id FROM agent_reasoning_log ORDER BY id DESC LIMIT 1)
    GROUP BY run_id, run_date
"""
Q_RESULTS = """
    SELECT
        ticker, company_name,
        score_total, score_thematic, score_quality,
        score_valuation, score_moat, score_inflection,
        risk_deductions, themes, key_quote, shortlisted, notes
    FROM agent_reasoning_log
    WHERE run_id = (SELECT run_id FROM agent_reasoning_log ORDER BY id DESC LIMIT 1)
    ORDER BY score_total DESC NULLS LAST
"""
Q_SQL_FILTER = "SELECT symbol FROM valuation_metrics GROUP BY symbol"


# ─────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────

def get_db():
    conn = psycopg2.connect(DATABASE_URL)
    conn.autocommit = True
    return conn


def q_one(sql):
    conn = get_db()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql)
            return cur.fetchone()
    finally:
        conn.close()


def q_all(sql):
    conn = get_db()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql)
            return cur.fetchall()
    finally:
        conn.close()


def fmt_pct(v):
    if v is None:
        return "—"
    return f"{v:+.1%}"


def score_color(score, max_score=100):
    if score is None:
        return "var(--muted)"
    pct = score / max_score
    if pct >= 0.65:
        return "var(--green)"
    elif pct >= 0.45:
        return "var(--yellow)"
    else:
        return "var(--red)"


# ─────────────────────────────────────────────
# Score-bar HTML builder
# ─────────────────────────────────────────────

def score_bar(score, max_score=100):
    if score is None:
        fill_style = "width:0%"
        color_cls = "score-fill-red"
        return f"""
        <div class="score-bar-wrap">
          <div class="score-bar"><div class="score-bar-fill {color_cls}" style="width:0%"></div></div>
        </div>"""
    pct = min(100, max(0, score / max_score * 100))
    color_cls = "score-fill-green" if pct >= 65 else "score-fill-yellow" if pct >= 45 else "score-fill-red"
    return f"""
    <div class="score-bar-wrap">
      <div class="score-bar-label"><span>Score</span><span>{score}/{max_score}</span></div>
      <div class="score-bar"><div class="score-bar-fill {color_cls}" style="width:{pct:.1f}%"></div></div>
    </div>"""


# ─────────────────────────────────────────────
# Individual company result card
# ─────────────────────────────────────────────

def breakdown_row(letter, label, score, max_score, reason, pip_cls):
    if score is None:
        score_str = "—"
        score_cls = "var(--muted)"
    else:
        score_str = f"{score}/{max_score}"
        score_cls = "var(--green)" if score / max_score >= 0.65 else "var(--yellow)" if score >= max_score * 0.45 else "var(--red)"

    reason_str = f"— {reason}" if reason else ""
    return f"""
    <div class="breakdown-row">
      <div class="bdim"><span class="pip {pip_cls}"></span><span class="bd-label">{label}</span></div>
      <div class="bdim" style="justify-content:flex-end"><span class="bd-score {pip_cls}" style="color:{score_cls}">{score_str}</span></div>
      <div></div>
      <div class="bd-reason">{reason_str}</div>
    </div>"""


def company_card(row, index):
    ticker      = row.get("ticker") or "—"
    company     = row.get("company_name") or "—"
    total       = row.get("score_total")
    shortlisted = row.get("shortlisted")
    notes_raw   = (row.get("notes") or "").strip()

    badge_class = "badge-shortlist" if shortlisted else "badge-rejected"
    badge_label = "SHORTLIST ✓" if shortlisted else "NOT SHORTLISTED"
    total_color = "var(--green)" if (total and total >= 55) else "var(--red)"

    # Extract brief reason lines from the notes for each section
    # The LLM output is in notes_raw; we do lightweight parsing
    notes_lines = notes_raw.split("\n")
    reasons = {
        "A": "", "B": "", "C": "", "D": "", "E": "", "Risk": ""
    }
    current_key = None
    for line in notes_lines:
        line = line.strip()
        # Match section headers with or without **bold** markdown
        # e.g. "  A. Thematic overlap: 0/30" or "**A. Thematic overlap: 0/30**"
        import re
        # Strip leading ** bold markers, then identify the section
        stripped = line.lstrip("*")
        # Now stripped looks like "A. Thematic overlap: 0/30**"  or "Risk deductions: 0**"
        # Extract the letter prefix if present
        letter_m = re.match(r"^([A-E])\.\s*(.*)$", stripped)
        if letter_m:
            prefix, rest = letter_m.groups()
            rest = rest.rstrip("*").strip()
            key_map = {"A": "A", "B": "B", "C": "C", "D": "D", "E": "E"}
            current_key = key_map.get(prefix)
            if current_key and rest:
                reasons[current_key] = rest
        elif stripped.startswith("Risk"):
            rest = stripped[len("Risk"):].lstrip(": ").rstrip("*").strip()
            reasons["Risk"] = rest
        elif current_key and line and not line.startswith("**") and not line.startswith("TICKER") and not line.startswith("COMPANY") and not line.startswith("SCORE") and not line.startswith("THEMES") and not line.startswith("KEY QUOTE") and not line.startswith("ANALOGS") and not line.startswith("SUGGESTED") and not line.startswith("WATCH") and not line.startswith("Note:") and not line.startswith("---"):
            reasons[current_key] += " " + line

    # Truncate long reason strings
    def clip(s, n=120):
        s = s.strip()
        return s[:n] + "..." if len(s) > n else s

    # Extract key quote if present
    key_quote = row.get("key_quote") or ""
    if key_quote and len(key_quote) > 200:
        key_quote = key_quote[:200] + "..."

    breakdown_html = "\n".join([
        breakdown_row("A", "A. Thematic Overlap",    row.get("score_thematic"),   30, clip(reasons["A"]),  "pip-a"),
        breakdown_row("B", "B. Fundamental Quality",  row.get("score_quality"),    25, clip(reasons["B"]),  "pip-b"),
        breakdown_row("C", "C. Valuation Asymmetry",   row.get("score_valuation"),  20, clip(reasons["C"]),  "pip-c"),
        breakdown_row("D", "D. Moat &amp; Structure",  row.get("score_moat"),        15, clip(reasons["D"]),  "pip-d"),
        breakdown_row("E", "E. Inflection Signals",   row.get("score_inflection"), 10, clip(reasons["E"]),  "pip-e"),
        breakdown_row("⚠", "Risk Deductions",        abs(row.get("risk_deductions") or 0), 15, clip(reasons["Risk"]), "pip-r"),
    ])

    themes_list = row.get("themes") or []
    themes_html = " · ".join(f"<span style='color:var(--accent)'>{t}</span>" for t in themes_list) if themes_list else "<span style='color:var(--muted)'>None</span>"

    shortlist_note = "Passed all gates" if shortlisted else "Below 55/100 threshold"

    return f"""
    <div class="company-card">
      <div class="company-card-header">
        <div class="ticker-badge">{ticker}</div>
        <div>
          <div class="company-name">{company}</div>
          <div style="font-size:12px;color:var(--muted);margin-top:2px">
            Themes: {themes_html}
          </div>
        </div>
        <div style="margin-left:auto;text-align:right">
          <div class="score-big" style="color:{total_color}">{total or "—"}<span class="denom">/100</span></div>
          <span class="badge {badge_class}" style="margin-top:4px">{badge_label}</span>
        </div>
      </div>

      <div class="breakdown">
        {score_bar(total)}
        <div style="font-size:12px;color:var(--muted);margin-bottom:8px;margin-top:4px">{shortlist_note}</div>
        <div class="breakdown-row" style="border:none;padding-bottom:0">
          <div class="bdim" style="grid-column:1/-1">
            <span class="pip" style="background:var(--accent)"></span>
            <span style="font-size:11px;text-transform:uppercase;letter-spacing:.06em;color:var(--muted)">Score Breakdown</span>
          </div>
        </div>
        <div class="breakdown-row" style="border:none;grid-template-columns:200px 60px 60px 320px">
          <div class="bdim"><span class="bd-label" style="font-weight:600">Dimension</span></div>
          <div class="bdim" style="justify-content:flex-end"><span class="bd-label" style="font-weight:600;text-align:right">Score</span></div>
          <div></div>
          <div class="bdim"><span class="bd-label" style="font-weight:600">Evidence &amp; Reasoning</span></div>
        </div>
        {breakdown_html}
      </div>

      {"<br>".join([
          f'<div style="padding:10px 20px 4px;border-top:1px solid var(--border)"><span style="font-size:11px;text-transform:uppercase;letter-spacing:.06em;color:var(--muted)">📌 Key Quote</span></div>',
          f'<div style="padding:0 20px 14px;font-size:13px;font-style:italic;color:#c9d1d9;border-left:3px solid var(--accent);margin:8px 20px">"{key_quote}"</div>'
      ]) if key_quote else ""}

      <div class="reasoning-section">
        <button class="reasoning-toggle" onclick="toggle('reason-{index}')">▶ Show full AI reasoning</button>
        <div class="reasoning-content" id="reason-{index}">{notes_raw}</div>
      </div>
    </div>"""


# ─────────────────────────────────────────────
# SQL syntax highlighter (lightweight)
# ─────────────────────────────────────────────

def highlight_sql(sql: str) -> str:
    # Simple token-level highlighting
    import re
    # Escape HTML
    sql = (sql
           .replace("&", "&amp;")
           .replace("<", "&lt;")
           .replace(">", "&gt;"))
    # Comments
    sql = re.sub(r"(--.*)$", r'<span class="cm">\1</span>', sql, flags=re.MULTILINE)
    # Strings
    sql = re.sub(r"('[^']*')", r'<span class="str">\1</span>', sql)
    # Numbers
    sql = re.sub(r"\b(\d+(?:\.\d+)?)\b", r'<span class="num">\1</span>', sql)
    # Keywords
    for kw in ["WITH", "SELECT", "FROM", "WHERE", "AND", "OR", "NOT", "AS", "ON",
               "JOIN", "LEFT", "RIGHT", "INNER", "OUTER", "ORDER", "BY", "DESC",
               "ASC", "LIMIT", "GROUP", "HAVING", "UNION", "ALL", "DISTINCT",
               "IN", "BETWEEN", "NULL", "TRUE", "FALSE", "CASE", "WHEN", "THEN",
               "ELSE", "END", "INTERVAL", "CURRENT_DATE"]:
        sql = re.sub(rf"\b({kw})\b", r'<span class="kw">\1</span>', sql, flags=re.IGNORECASE)
    # Functions
    for fn in ["COUNT", "MAX", "MIN", "SUM", "AVG", "ROUND", "NULLIF", "COALESCE",
               "ABS", "ARRAY_AGG", "NOW", "DATE", "COUNT"]:
        sql = re.sub(rf"\b({fn})\b", r'<span class="fn">\1</span>', sql, flags=re.IGNORECASE)
    return sql


# ─────────────────────────────────────────────
# Main render function
# ─────────────────────────────────────────────

def render_dashboard(export_path: str = None) -> str:
    template = Template(TEMPLATE_PATH.read_text(encoding="utf-8"))

    # Fetch data
    run_info  = q_one(Q_LATEST_RUN)
    results   = q_all(Q_RESULTS)
    db_total  = q_one(Q_TOTAL_ROWS)

    run_id        = run_info["run_id"]       if run_info else "—"
    run_date      = str(run_info["run_date"]) if run_info else str(date.today())
    candidate_ct  = run_info["candidates"]   if run_info else 0
    shortlist_ct  = run_info["shortlisted"]   if run_info else 0
    top_score     = run_info["top_score"]    if run_info else 0
    top_ticker    = run_info["top_ticker"]   if run_info else "—"

    db_rows = int(db_total["count"]) if db_total else 0

    # Build results cards
    cards_html = "\n".join(
        company_card(row, i) for i, row in enumerate(results)
    )

    # Badge
    if shortlist_ct > 0:
        badge_class = "shortlist"
        badge_label = f"{shortlist_ct} Shortlisted"
    elif candidate_ct > 0:
        badge_class = "weak"
        badge_label = f"No Shortlist — Batch Weak"
    else:
        badge_class = "rejected"
        badge_label = "No Candidates"

    # Load SQL and playbook (from the agent module source)
    agent_src = (HERE / "ai_stock_agent.py").read_text(encoding="utf-8")

    import re
    sql_match = re.search(r'SQL_PREFILTER\s*=\s*r?"""(.*?)"""', agent_src, re.DOTALL)
    playbook_match = re.search(r'PLAYBOOK_SYSTEM_PROMPT\s*=\s*"""(.*?)"""', agent_src, re.DOTALL)

    sql_raw     = sql_match.group(1).strip()     if sql_match else "(not found)"
    playbook_raw = playbook_match.group(1).strip() if playbook_match else "(not found)"

    # Collapse long playbook to first 3000 chars for display
    playbook_display = playbook_raw[:3000] + "\n\n... (truncated)" if len(playbook_raw) > 3000 else playbook_raw

    sql_html     = highlight_sql(sql_raw)
    playbook_html = highlight_sql(playbook_display)

    html = template.render(
        RUN_ID=run_id,
        RUN_DATE=run_date,
        CANDIDATE_COUNT=candidate_ct,
        SHORTLIST_COUNT=shortlist_ct,
        SHORTLIST_BADGE=badge_class,
        SHORTLIST_LABEL=badge_label,
        DB_TOTAL=db_rows,
        TOP_SCORE=top_score if top_score is not None else "—",
        TOP_TICKER=top_ticker or "—",
        SQL_PREVIEW=sql_html,
        PLAYBOOK_PREVIEW=playbook_html,
        RESULTS_CARDS=cards_html,
    )

    if export_path:
        Path(export_path).write_text(html, encoding="utf-8")
        print(f"Exported to {export_path}")

    return html


# ─────────────────────────────────────────────
# CLI
# ─────────────────────────────────────────────

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="AI Agent Results Dashboard")
    parser.add_argument("--port",   type=int,  default=5001, help="Port to serve on (default: 5001)")
    parser.add_argument("--export", action="store_true", help="Write HTML to file instead of serving")
    parser.add_argument("--open",   action="store_true", help="Open in browser after serving")
    args = parser.parse_args()

    if args.export:
        render_dashboard(str(EXPORT_PATH))
    else:
        html = render_dashboard()
        from http.server import HTTPServer, BaseHTTPRequestHandler

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.end_headers()
                self.wfile.write(html.encode("utf-8"))

            def log_message(self, fmt, *args):
                pass

        srv = HTTPServer(("0.0.0.0", args.port), Handler)
        url = f"http://localhost:{args.port}"
        print(f"Serving on {url}")
        if args.open:
            import webbrowser
            webbrowser.open(url)
        srv.serve_forever()
