"""Medallion lakehouse ETL: bronze (raw) -> silver (clean) -> gold (star schema aggregates)."""
import logging
from pathlib import Path
import duckdb, yaml

log=logging.getLogger(__name__)

def load_config(path="config.yaml"):
    with open(path) as f: return yaml.safe_load(f)

class Lakehouse:
    def __init__(self, db_path):
        Path(db_path).parent.mkdir(parents=True,exist_ok=True)
        self.con=duckdb.connect(str(db_path))
        for s in ("bronze","silver","gold"):
            self.con.execute(f"CREATE SCHEMA IF NOT EXISTS {s}")

    def bronze_load(self, csv_path, incremental=False):
        """Raw ingest exactly as-is, with load timestamp. Incremental skips known order_ids."""
        self.con.execute("""CREATE TABLE IF NOT EXISTS bronze.raw_sales AS
            SELECT * FROM read_csv_auto(?, header=true) WHERE 1=0""",[str(csv_path)])
        # ensure audit column exists
        cols=[r[0] for r in self.con.execute("DESCRIBE bronze.raw_sales").fetchall()]
        if "_loaded_at" not in cols:
            self.con.execute("ALTER TABLE bronze.raw_sales ADD COLUMN _loaded_at TIMESTAMP")
        before=self.con.execute("SELECT count(*) FROM bronze.raw_sales").fetchone()[0]
        if incremental and before:
            self.con.execute("""INSERT INTO bronze.raw_sales
                SELECT *, now() FROM read_csv_auto(?, header=true)
                WHERE order_id NOT IN (SELECT order_id FROM bronze.raw_sales)""",[str(csv_path)])
        else:
            self.con.execute("INSERT INTO bronze.raw_sales SELECT *, now() FROM read_csv_auto(?, header=true)",[str(csv_path)])
        after=self.con.execute("SELECT count(*) FROM bronze.raw_sales").fetchone()[0]
        log.info("bronze: %s new rows (total %s)",after-before,after)
        return after-before

    def silver_transform(self):
        """Clean: dedup by order_id, drop null customer / negative amount / bad dates, cast types."""
        self.con.execute("""CREATE OR REPLACE TABLE silver.sales AS
            SELECT order_id,
                   CAST(order_date AS DATE) AS order_date,
                   customer_id, product_id, product_name, category,
                   CAST(quantity AS INTEGER) AS quantity,
                   CAST(unit_price AS DECIMAL(10,2)) AS unit_price,
                   CAST(discount_pct AS DECIMAL(5,2)) AS discount_pct,
                   CAST(amount AS DECIMAL(12,2)) AS amount,
                   city
            FROM (SELECT *, row_number() OVER (PARTITION BY order_id ORDER BY _loaded_at) rn
                  FROM bronze.raw_sales)
            WHERE rn=1
              AND customer_id IS NOT NULL AND trim(CAST(customer_id AS VARCHAR))<>''
              AND CAST(amount AS DECIMAL(12,2))>0
              AND TRY_CAST(order_date AS DATE) IS NOT NULL""")
        n=self.con.execute("SELECT count(*) FROM silver.sales").fetchone()[0]
        log.info("silver: %s clean rows",n); return n

    def quality_checks(self, cfg):
        q=cfg.get("quality",{})
        total=self.con.execute("SELECT count(*) FROM bronze.raw_sales").fetchone()[0] or 1
        null_cust=self.con.execute("""SELECT count(*) FROM bronze.raw_sales
            WHERE customer_id IS NULL OR trim(CAST(customer_id AS VARCHAR))=''""").fetchone()[0]
        pos=self.con.execute("SELECT count(*) FROM bronze.raw_sales WHERE CAST(amount AS DECIMAL(12,2))>0").fetchone()[0]
        checks={
          "null_customer_pct": round(100*null_cust/total,2),
          "positive_amount_pct": round(100*pos/total,2),
          "silver_duplicate_orders": self.con.execute(
            "SELECT count(*) FROM (SELECT order_id FROM silver.sales GROUP BY 1 HAVING count(*)>1)").fetchone()[0],
        }
        checks["passed"]=(checks["null_customer_pct"]<=q.get("max_null_customer_pct",5.0)
                          and checks["positive_amount_pct"]>=q.get("min_positive_amount_pct",95.0)
                          and checks["silver_duplicate_orders"]==0)
        log.info("quality: %s",checks); return checks

    def gold_build(self):
        self.con.execute("""CREATE OR REPLACE TABLE gold.dim_product AS
            SELECT DISTINCT product_id, product_name, category, unit_price FROM silver.sales""")
        self.con.execute("""CREATE OR REPLACE TABLE gold.dim_customer AS
            SELECT customer_id, count(*) orders, sum(amount) lifetime_value,
                   CASE WHEN sum(amount)>=20000 THEN 'Gold'
                        WHEN sum(amount)>=8000 THEN 'Silver' ELSE 'Bronze' END segment
            FROM silver.sales GROUP BY 1""")
        self.con.execute("""CREATE OR REPLACE TABLE gold.fact_sales AS
            SELECT order_id, order_date, customer_id, product_id, quantity, amount, city FROM silver.sales""")
        self.con.execute("""CREATE OR REPLACE TABLE gold.daily_revenue AS
            SELECT order_date, count(*) orders, sum(amount) revenue
            FROM silver.sales GROUP BY 1 ORDER BY 1""")
        self.con.execute("""CREATE OR REPLACE TABLE gold.top_products AS
            SELECT product_id, product_name, category, sum(quantity) units, sum(amount) revenue
            FROM silver.sales GROUP BY 1,2,3 ORDER BY revenue DESC""")
        self.con.execute("""CREATE OR REPLACE TABLE gold.customer_segments AS
            SELECT segment, count(*) customers, sum(lifetime_value) revenue
            FROM gold.dim_customer GROUP BY 1 ORDER BY revenue DESC""")
        log.info("gold: star schema + aggregates built")

    def run(self, csv_path, cfg, incremental=False):
        loaded=self.bronze_load(csv_path,incremental=incremental)
        clean=self.silver_transform()
        checks=self.quality_checks(cfg)
        self.gold_build()
        return {"bronze_loaded":loaded,"silver_rows":clean,"quality":checks}

    def report(self):
        out={}
        out["daily_revenue_top5"]=self.con.execute(
            "SELECT * FROM gold.daily_revenue ORDER BY revenue DESC LIMIT 5").fetchall()
        out["top_products"]=self.con.execute("SELECT * FROM gold.top_products LIMIT 5").fetchall()
        out["customer_segments"]=self.con.execute("SELECT * FROM gold.customer_segments").fetchall()
        out["total_revenue"]=self.con.execute("SELECT sum(amount) FROM silver.sales").fetchone()[0]
        return out
