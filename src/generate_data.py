"""Generate deterministic sample retail sales data (with intentional dirty rows)."""
import csv, random
from datetime import date, timedelta
from pathlib import Path

PRODUCTS=[("P001","Wireless Mouse","Electronics",799),("P002","Mechanical Keyboard","Electronics",3499),
("P003","Cotton T-Shirt","Apparel",599),("P004","Running Shoes","Footwear",2799),
("P005","Steel Water Bottle","Home",449),("P006","Notebook Pack","Stationery",299),
("P007","Bluetooth Speaker","Electronics",1999),("P008","Denim Jacket","Apparel",1899)]
CITIES=["Hyderabad","Bengaluru","Chennai","Pune","Mumbai","Delhi"]

def generate(path, n=500, seed=42):
    rng=random.Random(seed); path=Path(path); path.parent.mkdir(parents=True,exist_ok=True)
    rows=[]
    for i in range(1,n+1):
        pid,pname,cat,price=rng.choice(PRODUCTS)
        qty=rng.randint(1,5); discount=rng.choice([0,0,5,10,15])
        amount=round(price*qty*(1-discount/100),2)
        rows.append([f"ORD{i:05d}",(date(2026,11,1)+timedelta(days=rng.randint(0,49))).isoformat(),
                     f"C{rng.randint(1,120):04d}",pid,pname,cat,qty,price,discount,amount,rng.choice(CITIES)])
    # intentional dirty rows: duplicate, null customer, negative amount, bad date
    rows.append(rows[0][:]); rows.append(["ORD90001","2026-12-01","",*rows[1][3:]])
    bad=rows[2][:]; bad[0]="ORD90002"; bad[9]=-100; rows.append(bad)
    bad2=rows[3][:]; bad2[0]="ORD90003"; bad2[1]="not-a-date"; rows.append(bad2)
    with path.open("w",newline="") as f:
        w=csv.writer(f)
        w.writerow(["order_id","order_date","customer_id","product_id","product_name","category","quantity","unit_price","discount_pct","amount","city"])
        w.writerows(rows)
    return len(rows)

if __name__=="__main__":
    print(generate("data/sample/retail_sales.csv"),"rows written")
