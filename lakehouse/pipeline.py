"""Bronze -> Silver -> Gold pipeline.

bronze: raw data landed as-is (plus load metadata) in Parquet
silver: typed, deduplicated, validated; rejected rows go to a quarantine table
gold:   business-ready models (fund performance, advisor flows) for analytics/ML teams
Run: python -m lakehouse.pipeline
"""
import datetime as dt
import json
from pathlib import Path

import duckdb
import pandas as pd

from .quality import run_checks

RAW, LAKE = Path("data/raw"), Path("data/lake")

def _write(con, df_name: str, layer: str, table: str) -> Path:
    out = LAKE / layer / f"{table}.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    con.execute(f"COPY {df_name} TO '{out.as_posix()}' (FORMAT PARQUET)")
    return out

def bronze(con) -> None:
    loaded_at = dt.datetime.now(dt.timezone.utc).isoformat()
    con.execute(f"CREATE OR REPLACE TABLE bronze_funds AS SELECT *, '{loaded_at}' AS _loaded_at, 'funds.csv' AS _source FROM read_csv('{(RAW/'funds.csv').as_posix()}', all_varchar=true)")
    # flatten nested vendor JSON
    navs = json.loads((RAW / "vendor_navs.json").read_text())
    flat = pd.DataFrame([{"fund_id": r["fund"]["id"], "currency": r["currency"], **p} for r in navs for p in r["series"]])
    flat["_loaded_at"], flat["_source"] = loaded_at, "vendor_navs.json"
    con.register("flat_navs", flat)
    con.execute("CREATE OR REPLACE TABLE bronze_navs AS SELECT * FROM flat_navs")
    # follow API pagination
    pages, rows = sorted((RAW / "api_transactions").glob("page_*.json")), []
    for p in pages:
        body = json.loads(p.read_text())
        rows.extend(body["data"])
        if not body["next"]:
            break
    tx = pd.DataFrame(rows); tx["_loaded_at"], tx["_source"] = loaded_at, "api"
    con.register("tx_df", tx)
    con.execute("CREATE OR REPLACE TABLE bronze_transactions AS SELECT * FROM tx_df")
    for t in ("funds", "navs", "transactions"):
        _write(con, f"bronze_{t}", "bronze", t)

def silver(con) -> None:
    con.execute("""
    CREATE OR REPLACE TABLE silver_funds_all AS
    SELECT fund_id, NULLIF(trim(fund_name), '') AS fund_name, strategy,
           TRY_CAST(vintage_year AS INTEGER) AS vintage_year,
           TRY_CAST(min_investment_usd AS DOUBLE) AS min_investment_usd,
           row_number() OVER (PARTITION BY fund_id ORDER BY fund_name) AS _rn
    FROM bronze_funds""")
    valid = "fund_name IS NOT NULL AND vintage_year BETWEEN 1990 AND 2030 AND min_investment_usd > 0 AND _rn = 1"
    con.execute(f"CREATE OR REPLACE TABLE silver_funds AS SELECT * EXCLUDE (_rn) FROM silver_funds_all WHERE {valid}")
    con.execute(f"CREATE OR REPLACE TABLE quarantine_funds AS SELECT * EXCLUDE (_rn), 'failed validation or duplicate' AS reason FROM silver_funds_all WHERE NOT ({valid})")
    con.execute("CREATE OR REPLACE TABLE silver_navs AS SELECT fund_id, CAST(as_of AS DATE) AS as_of, CAST(nav AS DOUBLE) AS nav FROM bronze_navs WHERE fund_id IN (SELECT fund_id FROM silver_funds)")
    con.execute("""
    CREATE OR REPLACE TABLE silver_transactions AS
    SELECT transaction_id, advisor_id, fund_id, type, CAST(amount AS DOUBLE) AS amount, CAST(trade_date AS DATE) AS trade_date
    FROM bronze_transactions WHERE amount IS NOT NULL AND fund_id IN (SELECT fund_id FROM silver_funds)""")
    con.execute("CREATE OR REPLACE TABLE quarantine_transactions AS SELECT *, 'missing amount or unknown fund' AS reason FROM bronze_transactions WHERE amount IS NULL OR fund_id NOT IN (SELECT fund_id FROM silver_funds)")
    for t in ("funds", "navs", "transactions"):
        _write(con, f"silver_{t}", "silver", t)

def gold(con) -> None:
    con.execute("""
    CREATE OR REPLACE TABLE gold_fund_performance AS
    WITH n AS (SELECT fund_id, as_of, nav, nav / lag(nav) OVER (PARTITION BY fund_id ORDER BY as_of) - 1 AS r FROM silver_navs)
    SELECT f.fund_id, f.fund_name, f.strategy,
           round(last(nav ORDER BY as_of) / first(nav ORDER BY as_of) - 1, 4) AS ytd_return,
           round(stddev(r) * sqrt(12), 4) AS annual_vol
    FROM n JOIN silver_funds f USING (fund_id) GROUP BY ALL ORDER BY ytd_return DESC""")
    con.execute("""
    CREATE OR REPLACE TABLE gold_advisor_flows AS
    SELECT advisor_id, date_trunc('month', trade_date) AS month,
           sum(CASE WHEN type='SUBSCRIPTION' THEN amount ELSE 0 END) AS subscriptions,
           sum(CASE WHEN type='REDEMPTION' THEN amount ELSE 0 END) AS redemptions,
           sum(CASE WHEN type='SUBSCRIPTION' THEN amount ELSE -amount END) AS net_flow
    FROM silver_transactions GROUP BY ALL ORDER BY month, advisor_id""")
    for t in ("fund_performance", "advisor_flows"):
        _write(con, f"gold_{t}", "gold", t)

def run(db_path: str = "data/lakehouse.duckdb") -> dict:
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(db_path)
    bronze(con); silver(con); gold(con)
    report = run_checks(con)
    counts = {t: con.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in
              ["bronze_funds", "silver_funds", "quarantine_funds", "bronze_transactions", "silver_transactions", "quarantine_transactions", "gold_fund_performance", "gold_advisor_flows"]}
    con.close()
    return {"counts": counts, "quality": report}

if __name__ == "__main__":
    result = run()
    print("Row counts:"); [print(f"  {k:<26}{v:>7}") for k, v in result["counts"].items()]
    print("Data quality checks:")
    for c in result["quality"]:
        print(f"  [{'PASS' if c['passed'] else 'FAIL'}] {c['check']}: {c['detail']}")
