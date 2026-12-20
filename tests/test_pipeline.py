import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from src.generate_data import generate
from src.pipeline import Lakehouse

CFG={"quality":{"max_null_customer_pct":5.0,"min_positive_amount_pct":95.0}}

def make(tmp_path):
    csv=tmp_path/"sales.csv"; generate(csv,n=200)
    lake=Lakehouse(tmp_path/"test.duckdb")
    return lake,csv

def test_end_to_end(tmp_path):
    lake,csv=make(tmp_path); r=lake.run(csv,CFG)
    assert r["bronze_loaded"]==204          # 200 + 4 dirty rows
    assert r["silver_rows"]==200            # dup, null-customer, negative, bad-date removed
    assert r["quality"]["passed"] is True
    assert r["quality"]["silver_duplicate_orders"]==0

def test_gold_aggregates(tmp_path):
    lake,csv=make(tmp_path); lake.run(csv,CFG); rep=lake.report()
    assert rep["total_revenue"]>0
    assert len(rep["top_products"])==5
    assert sum(s[1] for s in rep["customer_segments"])>0
    # fact table reconciles with silver
    assert lake.con.execute("SELECT count(*) FROM gold.fact_sales").fetchone()[0]==200

def test_incremental_load(tmp_path):
    lake,csv=make(tmp_path); lake.run(csv,CFG)
    r2=lake.run(csv,CFG,incremental=True)
    assert r2["bronze_loaded"]==0           # nothing new on re-run
    assert r2["silver_rows"]==200
