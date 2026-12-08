import os
import pytest
from lakehouse import generate_data, pipeline

@pytest.fixture()
def run_in_tmp(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    generate_data.main(n_funds=10, n_tx=600)
    return pipeline.run(str(tmp_path / "db.duckdb"))

def test_bad_rows_are_quarantined(run_in_tmp):
    c = run_in_tmp["counts"]
    assert c["silver_funds"] == 10            # duplicate + invalid row removed
    assert c["quarantine_funds"] == 2
    assert c["quarantine_transactions"] >= 1  # the null amount

def test_all_quality_checks_pass(run_in_tmp):
    assert all(chk["passed"] for chk in run_in_tmp["quality"])

def test_layers_written_as_parquet(run_in_tmp):
    for layer, table in [("bronze", "funds"), ("silver", "transactions"), ("gold", "fund_performance")]:
        assert os.path.exists(f"data/lake/{layer}/{table}.parquet")
