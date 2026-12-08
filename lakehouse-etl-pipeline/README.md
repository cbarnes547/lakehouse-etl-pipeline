# Mini Lakehouse ETL Pipeline (Bronze → Silver → Gold)

Built for: **iCapital, Data Governance, Engineering and Analytics Intern (Summer 2027)**

iCapital's Data Platform team is building a central **Data Lakehouse**. It pulls structured and semi-structured data from internal databases, vendor feeds and REST APIs, and builds data models for Data Science, BI and product teams. This project is a small, working version of that same idea, running on your laptop.

## What it does
| Layer | What happens | Output |
|---|---|---|
| **Sources** | Three sample sources: a CSV database export (`funds.csv`), a nested JSON vendor feed (`vendor_navs.json`) and a paginated REST API dump (`api_transactions/page_*.json`). | `data/raw/` |
| **Bronze** | Lands raw data as-is, adds `_loaded_at` and `_source` lineage columns, flattens the nested JSON and follows API pagination. | `data/lake/bronze/*.parquet` |
| **Silver** | Casts types, removes duplicates, validates values, and sends bad rows to **quarantine** tables with a reason. | `data/lake/silver/*.parquet` |
| **Gold** | Business-ready models: fund performance (YTD return, annualized volatility) and monthly advisor flows. | `data/lake/gold/*.parquet` |
| **Quality checks** | Five automatic checks after every load: unique keys, no nulls, referential integrity, valid NAVs and quarantine rate. | printed report |

Some of the sample data is dirty on purpose (a duplicate fund, an invalid row, a missing amount), so you can watch the pipeline catch it.

## Tech stack
Python 3.10+, **DuckDB** (an in-process SQL warehouse engine), **Parquet** (columnar lake storage), pandas, pytest.

## Project structure
```
1-lakehouse-etl-pipeline/
├── lakehouse/
│   ├── generate_data.py   # creates the three sample sources
│   ├── pipeline.py        # bronze / silver / gold layers
│   ├── quality.py         # data quality checks
│   └── query.py           # example analytics queries on the gold layer
├── tests/test_pipeline.py
├── requirements.txt
└── pytest.ini
```

## Setup (one time)
1. Install **Python 3.10 or newer** from https://www.python.org/downloads/. On Windows, tick **"Add python.exe to PATH"** in the installer.
2. Open a terminal in this folder. On Windows: open the folder in File Explorer, click the address bar, type `powershell` and press Enter.
3. Create and activate a virtual environment, which keeps this project's libraries separate:
   - **Windows (PowerShell):**
     ```powershell
     python -m venv .venv
     .venv\Scripts\Activate.ps1
     ```
     If you get a "running scripts is disabled" error, run `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` once, then try again.
   - **macOS / Linux:**
     ```bash
     python3 -m venv .venv
     source .venv/bin/activate
     ```
4. Install the libraries:
   ```bash
   pip install -r requirements.txt
   ```

## Run it
```bash
python -m lakehouse.generate_data   # 1. create sample source data in data/raw
python -m lakehouse.pipeline        # 2. build bronze/silver/gold and run quality checks
python -m lakehouse.query           # 3. query the gold layer
```
Expected output from step 2 (your numbers will match because the data is seeded):
```
Row counts:
  bronze_funds                   42
  silver_funds                   40
  quarantine_funds                2
  bronze_transactions          3000
  silver_transactions          2999
  quarantine_transactions         1
Data quality checks:
  [PASS] silver_funds.fund_id is unique: value=0
  ...
```
To explore the data yourself, run `python`, then:
```python
import duckdb
duckdb.sql("SELECT * FROM 'data/lake/gold/fund_performance.parquet'").show()
```

## Run the tests
```bash
python -m pytest -q
```

## Ideas to extend it
- Add **incremental loads**: only process API pages newer than the last `_loaded_at`.
- Swap DuckDB for **Spark** or **Databricks/Snowflake** free tiers to show cloud experience.
- Schedule it with **GitHub Actions** (a daily cron) or **Airflow**.
- Add a **schema registry** so the pipeline fails loudly when a vendor changes its JSON format.

## Resume bullet
*Built a medallion-architecture lakehouse (DuckDB + Parquet) that ingests CSV, nested-JSON vendor feeds and paginated REST APIs, quarantines invalid records and runs automated data-quality checks, producing gold-layer fund-performance and advisor-flow models.*
