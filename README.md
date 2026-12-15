# Automated Weather & Air Quality ETL & Medallion Lakehouse Pipeline

An end-to-end data engineering pipeline that ingests hourly weather and air quality telemetry across six Indian metro cities (**Chennai, Bengaluru, Mumbai, Delhi, Hyderabad, Kolkata**) from the Open-Meteo APIs, enforces schema and domain data contracts, and delivers analytics-ready datasets across both **Supabase (PostgreSQL)** and **Databricks (Delta Lake Medallion Architecture)**.

## Architecture Overview

```text
Open-Meteo APIs (Air Quality + Weather)
        │
        ├──► Python ETL (extract.py -> transform.py -> load.py)
        │         ├── Data Quality Contracts & Quarantine Routing
        │         ├── Idempotent Upserts (ON CONFLICT DO UPDATE)
        │         └── Supabase PostgreSQL Warehouse + GitHub Actions CI/CD
        │
        └──► Databricks PySpark Lakehouse (databricks/weather_aqi_medallion.py)
                  ├── Bronze: workspace.weather_aqi.bronze_raw_readings (Append-only raw + run_id)
                  ├── Silver: workspace.weather_aqi.silver_hourly_cleaned (IST normalization, MERGE INTO, quarantine)
                  └── Gold:   workspace.weather_aqi.gold_city_daily_kpis (Daily city KPIs & WHO PM2.5 compliance)
```

## Tech Stack
* **Languages & Processing:** Python 3.11+, PySpark, SQL
* **Storage & Warehousing:** Delta Lake (Databricks Unity Catalog), PostgreSQL (Supabase)
* **CI/CD & Orchestration:** GitHub Actions (automated `pytest` contract validation on push + scheduled ETL runs)
* **Testing:** `pytest` unit tests covering schema contracts, null/range validation, and quarantine splitting

## Project Structure

```text
weather_air_quality_pipeline/
├── .github/workflows/
│   ├── ci.yml                     # Runs pytest data contract checks on every push
│   └── scheduled_etl.yml          # Scheduled cloud ETL execution into Supabase
├── databricks/
│   └── weather_aqi_medallion.py   # Bronze -> Silver -> Gold Delta Lake pipeline
├── data/
│   └── cities_metadata.csv        # City coordinates, regions, and WHO PM2.5 thresholds
├── sql/
│   └── init_schema.sql            # PostgreSQL star-schema & quarantine DDL
├── src/
│   ├── extract.py                 # API ingestion with retries and raw JSON staging
│   ├── inspect_api.py             # API payload schema inspection utility
│   ├── transform.py               # Cleansing, EPA AQI categorization, and quarantine rules
│   ├── load.py                    # Idempotent PostgreSQL batch upsert
│   └── load_metadata.py           # Dimension table loader
├── tests/
│   └── test_pipeline.py           # Automated unit & data quality contract tests
├── .env.example                   # Environment variable template
├── pyproject.toml                 # Project & pytest configuration
├── requirements.txt               # Python dependencies
└── README.md                      # Project documentation
```

## Data Engineering Highlights
* **Data Quality Contracts & Quarantine Routing:** Validates required fields (`pm2_5`, `pm10`, `us_aqi`, `temperature_c`) and physical bounds (`0 <= humidity_pct <= 100`, non-negative particulate matter), routing invalid records into dedicated quarantine tables rather than failing silently or polluting analytics.
* **Idempotent Ingestion:** Uses PostgreSQL `INSERT ... ON CONFLICT DO UPDATE` and Delta Lake `MERGE INTO` keyed on `(city_id, timestamp_utc)` so re-runs and overlapping forecast windows never create duplicate rows.
* **Timezone Standardization & Domain Enrichment:** Normalizes UTC API timestamps to `Asia/Kolkata` (IST), classifies `us_aqi` into official EPA health categories, and flags hourly breaches against the WHO 24-hour $\text{PM}_{2.5}$ guideline ($15\ \mu\text{g/m}^3$).
* **Automated CI/CD:** GitHub Actions runs `pytest` on every push to `main` and executes scheduled cloud ingestion directly into Supabase using encrypted repository secrets.

## Local Setup & Execution
1. **Clone the repository and create a virtual environment:**
   ```bash
   git clone [https://github.com/jersil-gm/weather-air-quality-pipeline.git](https://github.com/jersil-gm/weather-air-quality-pipeline.git)
   cd weather-air-quality-pipeline
   python -m venv venv
   venv\Scripts\activate          # macOS/Linux: source venv/bin/activate
   pip install -r requirements.txt
   ```
2. **Configure environment variables:**
   Copy `.env.example` to `.env` and set `SUPABASE_DB_URL` to your PostgreSQL connection string.
3. **Run tests and execute the ETL pipeline:**
   ```bash
   pytest -v
   python -m src.load_metadata
   python -m src.load
   ```
4. **Run the Databricks Medallion Pipeline:**
   Import `databricks/weather_aqi_medallion.py` into your Databricks workspace, attach Serverless or cluster compute, and run all cells to populate `workspace.weather_aqi` (`bronze_raw_readings`, `silver_hourly_cleaned`, and `gold_city_daily_kpis`).