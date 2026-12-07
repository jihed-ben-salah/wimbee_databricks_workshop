# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 - Generate the sample data (facilitator)
# MAGIC
# MAGIC Generates the fictional retail data used in every lab and writes it as CSV files to the shared `raw` volume.
# MAGIC
# MAGIC * Period: January to December 2025, fixed random seed (every run produces exactly the same data).
# MAGIC * Built-in data-quality issues for the cleaning lab: duplicates, mixed date formats, missing values, negative quantities, unknown products.
# MAGIC * Built-in business story: in November 2025 the supplier **Alpine Gear Co.** has a stock-out, which cuts Outdoor sales sharply.
# MAGIC
# MAGIC Run `00_setup_environment` first.

# COMMAND ----------

import os
import numpy as np
import pandas as pd

SEED = 42
YEAR = 2025

if "WORKSHOP_OUT_DIR" in os.environ:          # local run (tests): write to a local folder
    OUT_DIR = os.environ["WORKSHOP_OUT_DIR"]
else:                                         # on Databricks: the raw volume named in workshop.toml
    import sys
    ROOT = "/Workspace" + dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get().rsplit("/", 2)[0]  # noqa: F821
    sys.path.insert(0, f"{ROOT}/src")
    from workshop.settings import load_settings
    OUT_DIR = load_settings(schema="solution").raw_dir
print("Writing files to", OUT_DIR)

# COMMAND ----------

# MAGIC %md ## Reference data: regions, products and suppliers

# COMMAND ----------

rng = np.random.default_rng(SEED)

REGIONS = ["North", "South", "East", "West", "Central"]
SEGMENTS = ["Consumer", "Small Business", "Corporate"]

CATALOG_ITEMS = {
    # category: (supplier list, product names, price range)
    "Outdoor": (["Alpine Gear Co.", "Alpine Gear Co.", "Alpine Gear Co.", "TrailWorks"],
                ["Trail Backpack 30L", "Summit Tent 2P", "Down Jacket", "Hiking Boots", "Trekking Poles",
                 "Sleeping Bag -5C", "Camping Stove", "Rain Shell Jacket", "Headlamp 400lm", "Insulated Bottle",
                 "Climbing Harness", "Camp Chair", "Fleece Pullover", "Gaiters", "Water Filter"], (35, 320)),
    "Electronics": (["NovaTech", "Brightline"],
                    ["Wireless Earbuds", "Bluetooth Speaker", "Smartwatch", "Tablet 10in", "Power Bank 20k",
                     "USB-C Hub", "Webcam HD", "Gaming Mouse", "Mechanical Keyboard", "Monitor 27in",
                     "Noise-Cancelling Headphones", "Action Camera", "E-Reader", "Smart Plug", "Router Wi-Fi 6",
                     "Portable SSD 1TB", "Phone Stand", "Laptop Sleeve", "HDMI Cable 2m", "Fitness Band"], (12, 380)),
    "Home & Kitchen": (["CasaNova", "Kitchenly"],
                       ["Coffee Maker", "Blender", "Air Fryer", "Chef Knife", "Cookware Set", "Kettle",
                        "Toaster", "Food Storage Set", "Cutting Board", "Electric Grill", "Vacuum Cleaner",
                        "Desk Lamp", "Bed Sheets", "Bath Towels", "Throw Blanket", "Scented Candle",
                        "Wall Clock", "Plant Pot", "Storage Baskets", "Ironing Board"], (10, 260)),
    "Sports": (["ProMotion", "FitCore"],
               ["Yoga Mat", "Dumbbell Set", "Running Shoes", "Football", "Tennis Racket", "Jump Rope",
                "Resistance Bands", "Cycling Helmet", "Swim Goggles", "Basketball", "Foam Roller",
                "Sports Bag", "Kettlebell 12kg", "Training Gloves", "Pull-up Bar"], (8, 180)),
    "Fashion": (["UrbanThread", "Moda Lane"],
                ["Denim Jacket", "Cotton T-Shirt", "Chino Trousers", "Wool Scarf", "Leather Belt",
                 "Sneakers", "Sunglasses", "Baseball Cap", "Hoodie", "Summer Dress", "Rain Boots",
                 "Wallet", "Backpack Urban", "Knit Sweater", "Socks 5-Pack"], (9, 140)),
    "Beauty": (["GlowLab", "PureSkin"],
               ["Face Cream", "Shampoo", "Conditioner", "Body Lotion", "Sunscreen SPF50", "Lip Balm",
                "Perfume 50ml", "Hair Dryer", "Electric Toothbrush", "Face Serum", "Hand Cream",
                "Shower Gel", "Beard Trimmer", "Makeup Brush Set", "Nail Care Kit"], (5, 120)),
}
# Relative popularity of each category (share of order lines)
CATEGORY_WEIGHT = {"Outdoor": 0.16, "Electronics": 0.22, "Home & Kitchen": 0.20,
                   "Sports": 0.15, "Fashion": 0.15, "Beauty": 0.12}

rows, pid = [], 1
for cat, (suppliers, names, (lo, hi)) in CATALOG_ITEMS.items():
    for i, name in enumerate(names):
        rows.append({
            "product_id": f"P{pid:03d}",
            "name": name,
            "category": cat,
            "supplier": suppliers[i % len(suppliers)],
            "unit_price": round(float(np.exp(rng.uniform(np.log(lo), np.log(hi)))), 2),
        })
        pid += 1
products = pd.DataFrame(rows)
products["weight"] = products["category"].map(CATEGORY_WEIGHT) / products.groupby("category")["category"].transform("count")
products["weight"] /= products["weight"].sum()
print(products.groupby(["category", "supplier"]).size())

# COMMAND ----------

# MAGIC %md ## Customers

# COMMAND ----------

N_CUSTOMERS = 2000
customers = pd.DataFrame({
    "customer_id": [f"C{i:05d}" for i in range(1, N_CUSTOMERS + 1)],
    "name": [f"Customer {i:05d}" for i in range(1, N_CUSTOMERS + 1)],
    "segment": rng.choice(SEGMENTS, N_CUSTOMERS, p=[0.7, 0.2, 0.1]),
    "region": rng.choice(REGIONS, N_CUSTOMERS, p=[0.24, 0.18, 0.2, 0.22, 0.16]),
    "signup_date": pd.to_datetime("2022-01-01") + pd.to_timedelta(rng.integers(0, 1400, N_CUSTOMERS), unit="D"),
})
customers["signup_date"] = customers["signup_date"].dt.strftime("%Y-%m-%d")
customer_weight = rng.gamma(1.5, 1.0, N_CUSTOMERS)
customer_weight /= customer_weight.sum()

# COMMAND ----------

# MAGIC %md ## Orders and order items
# MAGIC
# MAGIC About 100,000 orders. Volume follows a seasonal curve. In November, 85% of order lines for **Alpine Gear Co.** products cannot be fulfilled (stock-out from 3 to 28 November).

# COMMAND ----------

days = pd.date_range(f"{YEAR}-01-01", f"{YEAR}-12-31", freq="D")
season = {1: 0.85, 2: 0.80, 3: 0.90, 4: 1.00, 5: 1.00, 6: 1.05, 7: 1.10, 8: 1.00, 9: 0.95, 10: 1.05, 11: 1.05, 12: 1.30}
weekday = {0: 0.95, 1: 0.95, 2: 1.0, 3: 1.0, 4: 1.1, 5: 1.15, 6: 0.85}
base_per_day = 262

alpine_ids = set(products.loc[products["supplier"] == "Alpine Gear Co.", "product_id"])
order_rows, item_rows, oid = [], [], 1
prod_ids = products["product_id"].to_numpy()
prod_price = dict(zip(products["product_id"], products["unit_price"]))
prod_w = products["weight"].to_numpy()
cust_ids = customers["customer_id"].to_numpy()
cust_regions = customers["region"].to_numpy()

for d in days:
    n = rng.poisson(base_per_day * season[d.month] * weekday[d.dayofweek])
    stockout = d.month == 11 and 3 <= d.day <= 28
    cust_idx = rng.choice(N_CUSTOMERS, n, p=customer_weight)
    for k in range(n):
        n_items = int(rng.choice([1, 2, 3, 4], p=[0.35, 0.35, 0.2, 0.1]))
        picks = rng.choice(prod_ids, n_items, replace=False, p=prod_w)
        lines = []
        for p in picks:
            if stockout and p in alpine_ids and rng.random() < 0.85:
                continue  # item out of stock: never sold
            lines.append(p)
        if not lines:
            continue
        order_id = f"O{oid:07d}"
        oid += 1
        ci = cust_idx[k]
        order_rows.append({
            "order_id": order_id,
            "customer_id": cust_ids[ci],
            "order_date": d,
            "status": rng.choice(["completed", "returned", "cancelled"], p=[0.92, 0.04, 0.04]),
            "region": cust_regions[ci],
        })
        for line_no, p in enumerate(lines, start=1):
            item_rows.append({
                "order_id": order_id,
                "line_no": line_no,
                "product_id": p,
                "quantity": int(rng.choice([1, 2, 3], p=[0.75, 0.2, 0.05])),
                "unit_price": round(prod_price[p] * float(rng.uniform(0.97, 1.03)), 2),
                "discount": float(rng.choice([0.0, 0.05, 0.10, 0.20], p=[0.7, 0.15, 0.1, 0.05])),
            })

orders = pd.DataFrame(order_rows)
items = pd.DataFrame(item_rows)
print(f"{len(orders):,} orders, {len(items):,} order items")

# COMMAND ----------

# MAGIC %md ## Late updates (for the MERGE exercise)
# MAGIC
# MAGIC 450 corrections of existing orders (status changes) and 50 new orders that arrived late.

# COMMAND ----------

upd_idx = rng.choice(len(orders), 450, replace=False)
late = orders.iloc[upd_idx].copy()
late["status"] = np.where(late["status"] == "completed", "returned", "completed")
new_rows = []
for i in range(50):
    c = customers.iloc[int(rng.integers(0, N_CUSTOMERS))]
    new_rows.append({"order_id": f"O{oid + i:07d}", "customer_id": c["customer_id"],
                     "order_date": pd.Timestamp(f"{YEAR}-12-31"), "status": "pending", "region": c["region"]})
late = pd.concat([late, pd.DataFrame(new_rows)], ignore_index=True)
late["order_date"] = late["order_date"].dt.strftime("%Y-%m-%d")
late["updated_at"] = f"{YEAR + 1}-01-02 08:00:00"

# COMMAND ----------

# MAGIC %md ## Inject data-quality issues into the raw files

# COMMAND ----------

def fmt_dates(s):
    """90% ISO dates, 10% European dd/MM/yyyy dates, 0.3% missing."""
    iso = s.dt.strftime("%Y-%m-%d")
    eu = s.dt.strftime("%d/%m/%Y")
    pick = rng.random(len(s))
    out = np.where(pick < 0.10, eu, iso).astype(object)
    out[rng.random(len(s)) < 0.003] = None
    return out

raw_orders = orders.copy()
raw_orders["_month"] = raw_orders["order_date"].dt.month          # used to split the file by month
raw_orders["order_date"] = fmt_dates(raw_orders["order_date"])
dups = raw_orders.sample(frac=0.01, random_state=SEED)                       # 1% duplicated orders
raw_orders = pd.concat([raw_orders, dups]).sample(frac=1.0, random_state=SEED).reset_index(drop=True)

raw_customers = customers.copy()
mask = rng.random(len(raw_customers)) < 0.02                                # 2% missing segment
raw_customers.loc[mask, "segment"] = None
mask = rng.random(len(raw_customers)) < 0.05                                # messy region spelling
raw_customers.loc[mask, "region"] = " " + raw_customers.loc[mask, "region"].str.lower() + " "

raw_items = items.copy()
neg = rng.random(len(raw_items)) < 0.005                                    # negative quantities
raw_items.loc[neg, "quantity"] = -raw_items.loc[neg, "quantity"]
unk = rng.random(len(raw_items)) < 0.003                                    # unknown product codes
raw_items.loc[unk, "product_id"] = "P999"
raw_items = pd.concat([raw_items, raw_items.sample(frac=0.005, random_state=SEED)]).reset_index(drop=True)

raw_products = products.drop(columns=["weight"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write the CSV files
# MAGIC One folder per dataset. Orders are split into **one file per month**, so Auto Loader can show incremental ingestion in Lab 2.

# COMMAND ----------

def write(df, folder, filename):
    os.makedirs(f"{OUT_DIR}/{folder}", exist_ok=True)
    path = f"{OUT_DIR}/{folder}/{filename}"
    df.to_csv(path, index=False)
    print(f"{folder:13s} {len(df):>9,} rows -> {path}")

write(raw_customers, "customers", "customers.csv")
write(raw_products, "products", "products.csv")
write(raw_items, "order_items", "order_items.csv")
write(late, "late_updates", "late_updates.csv")
for m in range(1, 13):
    write(raw_orders[raw_orders["_month"] == m].drop(columns=["_month"]), "orders", f"orders_{YEAR}_{m:02d}.csv")