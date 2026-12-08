"""Ad-hoc analytics over the gold layer straight from Parquet. Run: python -m lakehouse.query"""
import duckdb
con = duckdb.connect()
print("Top 5 funds by YTD return:")
print(con.sql("SELECT * FROM 'data/lake/gold/fund_performance.parquet' LIMIT 5").df().to_string(index=False))
print("\nTop 5 advisors by net flow:")
print(con.sql("SELECT advisor_id, round(sum(net_flow)) AS net_flow FROM 'data/lake/gold/advisor_flows.parquet' GROUP BY 1 ORDER BY 2 DESC LIMIT 5").df().to_string(index=False))
