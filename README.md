# Financial Data Dashboard

A complete solution that **pulls financial data** from the [Financial Modeling Prep (FMP) API](https://financialmodelingprep.com/developer/docs), stores it in **PostgreSQL**, and displays it through a **modern interactive dashboard**.

## Architecture

```
┌──────────────┐     ┌──────────────┐     ┌──────────────┐
│  FMP API     │────▶│  Pipeline     │────▶│  PostgreSQL  │
│  (external)  │     │  (Python)     │     │  (Database)  │
└──────────────┘     └──────────────┘     └──────┬───────┘
                                                  │
                                           ┌──────▼───────┐
                                           │  Flask        │
                                           │  Dashboard    │
                                           │  (Web UI)     │
                                           └──────────────┘
```

## Quick Start

### Prerequisites
- **Docker** & **Docker Compose** (v2.23+)
- A free [FMP API key](https://financialmodelingprep.com/developer/docs)

### 1. Set your API key

```bash
cp .env.example .env
# Edit .env and set your FMP_API_KEY
```

### 2. Start the database & dashboard

```bash
docker compose up -d
```

This starts:
- **PostgreSQL** on port `5432` (schema auto-initialized)
- **Flask Dashboard** on [http://localhost:5000](http://localhost:5000)

### 3. Run the data pipeline

```bash
docker compose --profile pipeline run --rm pipeline
```

The pipeline:
- Checks ~90+ candidate tickers against industry/market-cap filters
- Fetches **company profiles**, **valuation metrics**, and **SEC filings**
- Stores everything in PostgreSQL with upsert logic

### 4. Open the dashboard

Navigate to [http://localhost:5000](http://localhost:5000) to see:
- Summary statistics (total companies, market cap distribution)
- Pie chart of market cap buckets
- Bar chart of companies by sector
- Top 10 lowest P/E companies
- Recent SEC filings feed
- Full searchable/sortable company browser
- Click any company for a detail modal with valuation history & filings

## Project Structure

```
├── docker-compose.yml           # Orchestrates all services
├── Dockerfile.pipeline          # Pipeline image
├── Dockerfile.dashboard         # Dashboard image
├── requirements.txt             # Python dependencies
├── .env.example                 # API key template
│
├── db/
│   └── init.sql                 # PostgreSQL schema + indexes + views
│
├── pipeline/
│   └── fmp_data_pipeline.py     # FMP API data extraction pipeline
│
└── dashboard/
    ├── app.py                   # Flask REST API backend
    └── templates/
        └── dashboard.html       # Modern dark-theme dashboard UI
```

## Running Locally (without Docker)

```bash
# 1. Install dependencies
pip install -r requirements.txt

# 2. Start PostgreSQL and run init.sql to create the schema
createdb agent_puller_db
psql -d agent_puller_db -f db/init.sql

# 3. Run the pipeline
export FMP_API_KEY="your_key_here"
export DATABASE_URL="postgresql://user:pass@localhost:5432/agent_puller_db"
python pipeline/fmp_data_pipeline.py

# 4. Start the dashboard
python dashboard/app.py
# Open http://localhost:5000
```

## API Endpoints

| Endpoint | Description |
|---|---|
| `GET /api/dashboard` | All dashboard widgets in one call |
| `GET /api/summary` | Aggregate statistics |
| `GET /api/companies?search=&sector=&sort_by=&sort_dir=` | Filterable company list |
| `GET /api/company/{symbol}` | Detailed company data |
| `GET /api/sectors` | Sector breakdown |
| `GET /api/top_pe` | Lowest P/E companies |
| `GET /api/filings_recent` | Recent SEC filings |
| `GET /api/distribution/market_cap` | Market cap distribution |

## Database Schema

- **`fmp_companies`** — Company reference data (symbol, name, sector, industry, market cap)
- **`valuation_metrics`** — Historical financial ratios (P/E, P/B, EV/EBITDA, ROE, etc.)
- **`sec_filings`** — SEC filing records (10-K, 10-Q, 8-K, etc.)
- **`latest_valuations`** — View: latest metrics per company

## Customization

Edit these in `pipeline/fmp_data_pipeline.py`:

```python
TICKERS = [...]              # Add/remove tickers
INDUSTRY_KW = [...]          # Industry match keywords
SECTOR_KW = [...]            # Sector match keywords
# Market cap filter $0-$10B (line ~160):  if mc > 10_000_000_000
```

## License

MIT