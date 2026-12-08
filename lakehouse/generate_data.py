"""Create realistic sample source data: a CSV export, a semi-structured JSON vendor feed,
and a paginated "REST API" dump. Run: python -m lakehouse.generate_data"""
import csv, json, random, datetime as dt
from pathlib import Path

RAW = Path("data/raw")
STRATEGIES = ["Private Equity", "Private Credit", "Hedge Fund", "Real Estate", "Infrastructure"]

def main(seed: int = 7, n_funds: int = 40, n_tx: int = 3000) -> None:
    rnd = random.Random(seed)
    RAW.mkdir(parents=True, exist_ok=True)
    # 1) funds.csv: internal database export (has a few dirty rows on purpose)
    with open(RAW / "funds.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["fund_id", "fund_name", "strategy", "vintage_year", "min_investment_usd"])
        for i in range(1, n_funds + 1):
            strategy = rnd.choice(STRATEGIES)
            name = f"{rnd.choice(['Apex','Harbor','Summit','Granite','Atlas'])} {strategy} Fund {rnd.randint(1, 9)}"
            w.writerow([f"F{i:03d}", name, strategy, rnd.randint(2012, 2025), rnd.choice([25000, 50000, 100000, 250000])])
        w.writerow(["F001", "Duplicate Fund", "Hedge Fund", 2020, 50000])           # duplicate key
        w.writerow(["F999", "", "Unknown", "not-a-year", -5])                       # invalid row
    # 2) vendor_navs.json: nested, semi-structured vendor feed
    navs = []
    for i in range(1, n_funds + 1):
        nav = rnd.uniform(80, 120)
        points = []
        for m in range(12):
            nav *= 1 + rnd.gauss(0.006, 0.02)
            points.append({"as_of": f"2025-{m+1:02d}-28", "nav": round(nav, 4)})
        navs.append({"fund": {"id": f"F{i:03d}"}, "currency": "USD", "series": points})
    (RAW / "vendor_navs.json").write_text(json.dumps(navs, indent=1))
    # 3) api_transactions/page_*.json: what a paginated REST API would return
    api_dir = RAW / "api_transactions"; api_dir.mkdir(exist_ok=True)
    start = dt.date(2025, 1, 1)
    rows = []
    for t in range(n_tx):
        rows.append({
            "transaction_id": f"T{t:06d}",
            "advisor_id": f"A{rnd.randint(1, 150):04d}",
            "fund_id": f"F{rnd.randint(1, n_funds):03d}",
            "type": rnd.choice(["SUBSCRIPTION", "SUBSCRIPTION", "REDEMPTION"]),
            "amount": round(rnd.uniform(25_000, 2_000_000), 2),
            "trade_date": str(start + dt.timedelta(days=rnd.randint(0, 364))),
        })
    rows[5]["amount"] = None  # missing value to be caught by quality checks
    for p in range(0, n_tx, 500):
        page = {"page": p // 500 + 1, "next": p + 500 < n_tx, "data": rows[p:p + 500]}
        (api_dir / f"page_{p // 500 + 1:03d}.json").write_text(json.dumps(page))
    print(f"Wrote sample data to {RAW.resolve()}")

if __name__ == "__main__":
    main()
