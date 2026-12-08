"""Declarative data-quality checks that run after every pipeline load."""
CHECKS = [
    ("silver_funds.fund_id is unique", "SELECT count(*) - count(DISTINCT fund_id) FROM silver_funds", lambda v: v == 0),
    ("silver_transactions.amount has no nulls", "SELECT count(*) FROM silver_transactions WHERE amount IS NULL", lambda v: v == 0),
    ("every transaction references a known fund", "SELECT count(*) FROM silver_transactions t LEFT JOIN silver_funds f USING(fund_id) WHERE f.fund_id IS NULL", lambda v: v == 0),
    ("navs are positive", "SELECT count(*) FROM silver_navs WHERE nav <= 0", lambda v: v == 0),
    ("quarantine rate under 5%", "SELECT (SELECT count(*) FROM quarantine_transactions) * 100.0 / (SELECT count(*) FROM bronze_transactions)", lambda v: v < 5),
]

def run_checks(con) -> list[dict]:
    out = []
    for name, sql, ok in CHECKS:
        v = con.execute(sql).fetchone()[0]
        out.append({"check": name, "value": v, "passed": bool(ok(v)), "detail": f"value={v}"})
    return out
