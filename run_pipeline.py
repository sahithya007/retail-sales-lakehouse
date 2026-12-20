"""Run the full medallion pipeline: python run_pipeline.py [--incremental]"""
import argparse, logging
from src.generate_data import generate
from src.pipeline import Lakehouse, load_config
from pathlib import Path

def main():
    ap=argparse.ArgumentParser(); ap.add_argument("--incremental",action="store_true")
    ap.add_argument("--config",default="config.yaml"); args=ap.parse_args()
    cfg=load_config(args.config)
    logging.basicConfig(level=cfg.get("log_level","INFO"),format="%(asctime)s %(levelname)s %(message)s")
    if not Path(cfg["source_csv"]).exists():
        generate(cfg["source_csv"])
    lake=Lakehouse(cfg["database_path"])
    result=lake.run(cfg["source_csv"],cfg,incremental=args.incremental)
    print("\nPipeline result:",result)
    rep=lake.report()
    print("\nTotal revenue:",rep["total_revenue"])
    print("\nTop 5 revenue days:"); [print(" ",r) for r in rep["daily_revenue_top5"]]
    print("\nTop 5 products:"); [print(" ",r) for r in rep["top_products"]]
    print("\nCustomer segments:"); [print(" ",r) for r in rep["customer_segments"]]

if __name__=="__main__": main()
