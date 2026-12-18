"""Activity 1 - Apache Hive: supermarket sales analysis

Generates 60,000 sales transactions, loads them through an external staging table into a managed,
partitioned Parquet Hive table, runs the HiveQL analyses and builds inventory recommendations.
Run:  python activity1_hive.py
"""
from common import *

# ===== 1.1 GENERATE THE SALES DATASET (raw CSV files = point-of-sale exports) ==================
rng = np.random.default_rng(SEED)
products = pd.DataFrame([
    # id,   product,             category,        price (Rs), popularity, mean extra units per bill
    ("P01", "Basmati Rice 5 kg", "Staples",        489,  8, 0.2),
    ("P02", "Sunflower Oil 1 L", "Staples",        158,  8, 0.4),
    ("P03", "Toor Dal 1 kg",     "Staples",        172,  6, 0.3),
    ("P04", "Wheat Atta 10 kg",  "Staples",        455,  5, 0.1),
    ("P05", "Milk 1 L",          "Dairy",           56, 15, 1.0),
    ("P06", "Curd 500 g",        "Dairy",           35,  9, 0.5),
    ("P07", "Paneer 200 g",      "Dairy",           95,  5, 0.3),
    ("P08", "Bread 400 g",       "Bakery",          45, 10, 0.3),
    ("P09", "Biscuits Pack",     "Snacks",          30,  8, 1.2),
    ("P10", "Potato Chips",      "Snacks",          20,  9, 1.4),
    ("P11", "Instant Noodles",   "Snacks",          14,  7, 1.6),
    ("P12", "Bath Soap",         "Personal Care",   42,  4, 1.0),
    ("P13", "Shampoo 340 ml",    "Personal Care",  235,  2, 0.0),
    ("P14", "Detergent 1 kg",    "Household",      128,  4, 0.2),
    ("P15", "Dishwash Liquid",   "Household",      110,  3, 0.1),
], columns=["product_id", "product", "category", "unit_price", "popularity", "extra_qty"])
branches = pd.Series({"Jayanagar": .26, "Malleshwaram": .22, "Whitefield": .20, "HSR Layout": .18, "Yelahanka": .14})

N_TXN = 60_000
days = pd.date_range("2025-11-01", "2026-10-31", freq="D")                       # 12 months
month_factor = {1: .95, 2: .85, 3: .95, 4: 1.0, 5: 1.0, 6: .95, 7: .95, 8: 1.05, 9: 1.05, 10: 1.30, 11: 1.20, 12: 1.10}
day_w = np.array([month_factor[d.month] * (1.30 if d.dayofweek >= 5 else 1.0) for d in days])  # festive months + weekends busier
day = days[rng.choice(len(days), N_TXN, p=day_w / day_w.sum())]
weekend = np.asarray(day.dayofweek >= 5)
#              0  1  2  3  4  5  6  7  8  9 10 11 12 13 14 15 16 17 18 19 20 21 22 23
wd = np.array([0, 0, 0, 0, 0, 0, 1, 4, 6, 5, 4, 4, 5, 5, 4, 4, 5, 7, 9, 10, 8, 5, 2, 0], float)  # weekdays: morning + evening peaks
we = np.array([0, 0, 0, 0, 0, 0, 0, 2, 3, 5, 6, 8, 8, 7, 6, 6, 7, 8, 9, 9, 8, 6, 2, 0], float)   # weekends: busy all day
hour = np.where(weekend, rng.choice(24, N_TXN, p=we / we.sum()), rng.choice(24, N_TXN, p=wd / wd.sum()))
p_idx = rng.choice(len(products), N_TXN, p=products.popularity / products.popularity.sum())

sales_raw = pd.DataFrame({
    "txn_ts": day + pd.to_timedelta(hour, unit="h") + pd.to_timedelta(rng.integers(0, 3600, N_TXN), unit="s"),
    "branch": rng.choice(branches.index, N_TXN, p=branches.values),
    "product_id": products.product_id.values[p_idx],
    "product": products["product"].values[p_idx],
    "category": products.category.values[p_idx],
    "qty": 1 + rng.poisson(products.extra_qty.values[p_idx]),
    "unit_price": products.unit_price.values[p_idx].astype(float),
    "payment_mode": rng.choice(["UPI", "Card", "Cash"], N_TXN, p=[.58, .24, .18]),
}).sort_values("txn_ts", ignore_index=True)
sales_raw.insert(0, "txn_id", np.arange(1, N_TXN + 1))                          # ids in time order, like a POS system

# one headerless CSV per month in the landing zone (what the POS system exports every month)
LANDING = f"{WORK}/landing/sales"
shutil.rmtree(LANDING, ignore_errors=True); os.makedirs(LANDING)
for month, part in sales_raw.groupby(sales_raw.txn_ts.dt.strftime("%Y_%m")):
    part.assign(txn_ts=part.txn_ts.dt.strftime("%Y-%m-%d %H:%M:%S")).to_csv(
        f"{LANDING}/pos_export_{month}.csv", header=False, index=False)
csv_mb = sum(os.path.getsize(f) for f in glob.glob(f"{LANDING}/*.csv")) / 1e6
print(f"{len(sales_raw):,} transactions | {sales_raw.txn_ts.min():%d %b %Y} to {sales_raw.txn_ts.max():%d %b %Y} | "
      f"{len(branches)} branches | {len(products)} products | {len(os.listdir(LANDING))} monthly CSV files, {csv_mb:.1f} MB")
display(sales_raw.head())

# ===== 1.2 TASK 2: CREATE HIVE TABLES AND LOAD THE DATA =======================================
spark = get_spark()
HIVE_DDL = {
    "create database": "CREATE DATABASE IF NOT EXISTS supermarket COMMENT 'Sales data warehouse'",
    "use database": "USE supermarket",
    "drop old staging table": "DROP TABLE IF EXISTS sales_staging",
    "external staging table (TEXTFILE)": f"""
        CREATE EXTERNAL TABLE sales_staging (
            txn_id BIGINT, txn_ts TIMESTAMP, branch STRING, product_id STRING, product STRING,
            category STRING, qty INT, unit_price DOUBLE, payment_mode STRING)
        ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
        STORED AS TEXTFILE
        LOCATION '{LANDING}'""",
    "drop old fact table": "DROP TABLE IF EXISTS sales",
    "managed fact table (Parquet, partitioned)": """
        CREATE TABLE sales (
            txn_id BIGINT, txn_ts TIMESTAMP, product_id STRING, product STRING, category STRING,
            qty INT, unit_price DOUBLE, amount DOUBLE, payment_mode STRING)
        PARTITIONED BY (branch STRING)
        STORED AS PARQUET""",
    "enable dynamic partitioning": "SET hive.exec.dynamic.partition=true",
    "non-strict partition mode": "SET hive.exec.dynamic.partition.mode=nonstrict",
    "ETL: staging -> partitioned fact": """
        INSERT OVERWRITE TABLE sales PARTITION (branch)
        SELECT txn_id, txn_ts, product_id, product, category, qty, unit_price,
               ROUND(qty * unit_price, 2) AS amount, payment_mode, branch
        FROM sales_staging
        DISTRIBUTE BY branch""",          # one writer per branch -> one file per partition (avoids the small-files problem)
}
for step, stmt in HIVE_DDL.items():
    t = time.time(); spark.sql(stmt); print(f"{step:<45} OK  ({time.time() - t:.2f} s)")

n_stage = spark.sql("SELECT COUNT(*) FROM sales_staging").first()[0]
n_fact = spark.sql("SELECT COUNT(*) FROM sales").first()[0]
print(f"\nRows read through the staging table: {n_stage:,} | rows in the partitioned fact table: {n_fact:,} | match: {n_stage == n_fact}")
display(spark.sql("SHOW PARTITIONS sales").toPandas())

desc = spark.sql("DESCRIBE FORMATTED sales").toPandas()
desc["col_name"] = desc.col_name.str.strip()
display(desc[desc.col_name.isin(["Database", "Table", "Type", "Provider", "Serde Library", "InputFormat",
                                 "Partition Provider", "Location"])][["col_name", "data_type"]]
        .rename(columns={"col_name": "table property", "data_type": "value"}).reset_index(drop=True))

# physical layout on disk: one folder per partition value
TABLE_DIR = f"{WORK}/hive_warehouse/supermarket.db/sales"
def data_files(folder):
    return [f for f in glob.glob(f"{folder}/*") if not os.path.basename(f).startswith(("_", "."))]
layout = pd.DataFrame([(os.path.basename(d), len(data_files(d)), sum(map(os.path.getsize, data_files(d))) / 1e6)
                       for d in sorted(glob.glob(f"{TABLE_DIR}/branch=*"))],
                      columns=["partition folder", "data files", "size (MB)"]).round(3)
display(layout)
pq_mb = layout["size (MB)"].sum()
print(f"Raw CSV {csv_mb:.2f} MB  ->  partitioned Parquet {pq_mb:.2f} MB  ({100 * (1 - pq_mb / csv_mb):.0f}% smaller, columnar + compressed)")
record("Hive", "transactions loaded", n_fact)
record("Hive", "raw CSV MB", round(csv_mb, 2)); record("Hive", "Parquet MB", round(pq_mb, 2))
_ = save_table(layout, "hive_partition_layout")

# ===== 1.3 TASK 3: HIVEQL ANALYSIS QUERIES ===================================================
HQL = {
"total_revenue": """
    SELECT COUNT(*)                        AS transactions,
           SUM(qty)                        AS units_sold,
           ROUND(SUM(amount), 0)           AS total_revenue_rs,
           ROUND(AVG(amount), 1)           AS avg_transaction_rs,
           COUNT(DISTINCT TO_DATE(txn_ts)) AS trading_days
    FROM sales""",
"top_products": """
    SELECT product, category, SUM(qty) AS units, ROUND(SUM(amount), 0) AS revenue_rs,
           RANK() OVER (ORDER BY SUM(qty) DESC)    AS rank_by_units,
           RANK() OVER (ORDER BY SUM(amount) DESC) AS rank_by_revenue
    FROM sales GROUP BY product, category ORDER BY units DESC""",
"branch_revenue": """
    SELECT branch, COUNT(*) AS transactions, SUM(qty) AS units, ROUND(SUM(amount), 0) AS revenue_rs,
           ROUND(100 * SUM(amount) / SUM(SUM(amount)) OVER (), 1) AS revenue_share_pct,
           ROUND(AVG(amount), 1) AS avg_transaction_rs
    FROM sales GROUP BY branch ORDER BY revenue_rs DESC""",
"peak_hours": """
    SELECT HOUR(txn_ts) AS hour_of_day, COUNT(*) AS transactions,
           SUM(CASE WHEN DAYOFWEEK(txn_ts) IN (1, 7) THEN 1 ELSE 0 END)     AS weekend_txns,
           SUM(CASE WHEN DAYOFWEEK(txn_ts) NOT IN (1, 7) THEN 1 ELSE 0 END) AS weekday_txns,
           ROUND(SUM(amount), 0) AS revenue_rs
    FROM sales GROUP BY HOUR(txn_ts) ORDER BY hour_of_day""",
"monthly_trend": """
    WITH m AS (SELECT DATE_FORMAT(txn_ts, 'yyyy-MM') AS month, COUNT(*) AS transactions, SUM(amount) AS revenue
               FROM sales GROUP BY DATE_FORMAT(txn_ts, 'yyyy-MM'))
    SELECT month, transactions, ROUND(revenue, 0) AS revenue_rs,
           ROUND(100 * (revenue - LAG(revenue) OVER (ORDER BY month)) / LAG(revenue) OVER (ORDER BY month), 1) AS mom_growth_pct
    FROM m ORDER BY month""",
"category_by_branch": """
    SELECT branch, category, ROUND(SUM(amount), 0) AS revenue_rs,
           ROUND(100 * SUM(amount) / SUM(SUM(amount)) OVER (PARTITION BY branch), 1) AS share_of_branch_pct
    FROM sales GROUP BY branch, category ORDER BY branch, revenue_rs DESC""",
}
hive = {}
for name, q in HQL.items():
    print(f"\n=== {name.replace('_', ' ').upper()} ===")
    hive[name] = sql(q, n=24)
    save_table(hive[name], f"hive_{name}")

# ---- Partition pruning: does a branch filter really read less data? ----
plan = spark.sql("EXPLAIN FORMATTED SELECT SUM(amount) FROM sales WHERE branch = 'Whitefield'").first()[0]
print("\n=== PARTITION PRUNING (physical plan of a query filtered on branch) ===")
print("\n".join(l.strip() for l in plan.splitlines() if "PartitionFilters" in l or "Location" in l))
from pyspark.sql import functions as F
files_read = lambda df: df.select(F.input_file_name().alias("file")).distinct().count()   # files actually opened by the scan
files_all = files_read(spark.table("sales"))
files_one = files_read(spark.table("sales").where("branch = 'Whitefield'"))
mb_one = layout.loc[layout["partition folder"] == "branch=Whitefield", "size (MB)"].sum()
print(f"Full-table query reads {files_all} files ({pq_mb:.2f} MB); with WHERE branch = 'Whitefield' it reads {files_one} "
      f"file(s) ({mb_one:.2f} MB) = {100 * mb_one / pq_mb:.0f}% of the table.")
record("Hive", "pruned query reads % of data", round(100 * mb_one / pq_mb, 1))

# ===== 1.4 TASK 4: INVENTORY INSIGHTS AND RECOMMENDATIONS ====================================
print("=== ABC ANALYSIS (A = items that bring the first ~70% of revenue, B = next 20%, C = last 10%) ===")
abc = sql("""
    WITH p AS (SELECT product, category, SUM(qty) AS units, SUM(amount) AS revenue FROM sales GROUP BY product, category),
         c AS (SELECT *, revenue / SUM(revenue) OVER () AS share,
                      SUM(revenue) OVER (ORDER BY revenue DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
                        / SUM(revenue) OVER () AS cum_share
               FROM p)
    SELECT product, category, units, ROUND(revenue, 0) AS revenue_rs, ROUND(100 * share, 1) AS revenue_share_pct,
           ROUND(100 * cum_share, 1) AS cumulative_pct,
           CASE WHEN cum_share - share < 0.70 THEN 'A' WHEN cum_share - share < 0.90 THEN 'B' ELSE 'C' END AS abc_class
    FROM c ORDER BY revenue DESC""", n=15)

LEAD_DAYS, Z = 7, 1.65          # weekly replenishment cycle, ~95% service level
replen = sql(f"""
    WITH cal    AS (SELECT EXPLODE(SEQUENCE(TO_DATE('2025-11-01'), TO_DATE('2026-10-31'), INTERVAL 1 DAY)) AS d),
         grid   AS (SELECT b.branch, p.product, cal.d
                    FROM (SELECT DISTINCT branch FROM sales) b CROSS JOIN (SELECT DISTINCT product FROM sales) p CROSS JOIN cal),
         daily  AS (SELECT branch, product, TO_DATE(txn_ts) AS d, SUM(qty) AS units FROM sales GROUP BY branch, product, TO_DATE(txn_ts)),
         filled AS (SELECT g.branch, g.product, COALESCE(daily.units, 0) AS units FROM grid g
                    LEFT JOIN daily ON g.branch = daily.branch AND g.product = daily.product AND g.d = daily.d),
         stats  AS (SELECT branch, product, AVG(units) AS avg_daily, STDDEV(units) AS sd_daily FROM filled GROUP BY branch, product)
    SELECT branch, product, ROUND(avg_daily, 2) AS avg_daily_units, ROUND(sd_daily, 2) AS sd_daily_units,
           CAST(CEIL(avg_daily * {LEAD_DAYS} + {Z} * sd_daily * SQRT({LEAD_DAYS})) AS INT) AS weekly_stock_level_units,
           CASE WHEN PERCENT_RANK() OVER (PARTITION BY branch ORDER BY avg_daily) >= 0.8 THEN 'FAST mover: replenish twice a week'
                WHEN PERCENT_RANK() OVER (PARTITION BY branch ORDER BY avg_daily) <= 0.2 THEN 'SLOW mover: cut shelf stock / bundle'
                ELSE 'REGULAR: weekly replenishment' END AS recommendation
    FROM stats ORDER BY branch, avg_daily DESC""", show=False)
top_branch = hive["branch_revenue"].branch.iloc[0]
print(f"\n=== WEEKLY REPLENISHMENT PLAN FOR {top_branch.upper()} (order-up-to level = 7-day demand + safety stock) ===")
display(replen[replen.branch == top_branch].drop(columns="branch").reset_index(drop=True))
save_table(abc, "hive_abc_analysis"); save_table(replen, "hive_replenishment_plan")

# ---- business numbers used in the recommendations ----
n_we = int((days.dayofweek >= 5).sum()); n_wd = len(days) - n_we
h = hive["peak_hours"].assign(weekday_avg=lambda d: d.weekday_txns / n_wd, weekend_avg=lambda d: d.weekend_txns / n_we)
m = hive["monthly_trend"]
festive = m[m.month.isin(["2025-11", "2026-10"])].revenue_rs.mean() / m.revenue_rs.mean() - 1
tot = hive["total_revenue"].iloc[0]; b = hive["branch_revenue"]; tp = hive["top_products"]
a_items = abc[abc.abc_class == "A"]

fig, ax = plt.subplots(2, 2, figsize=(13, 8))
t = tp.sort_values("units")
ax[0, 0].barh(t["product"], t["units"], color="#4C78A8"); ax[0, 0].set_title("Units sold per product (12 months)")
ax[0, 1].plot(h.hour_of_day, h.weekday_avg, marker="o", label="weekday"); ax[0, 1].plot(h.hour_of_day, h.weekend_avg, marker="s", label="weekend")
ax[0, 1].set_title("Average transactions per hour of day"); ax[0, 1].set_xlabel("hour (IST)"); ax[0, 1].legend()
ax[1, 0].bar(m.month, m.revenue_rs / 1e5, color="#F58518"); ax[1, 0].set_title("Monthly revenue (Rs lakh)")
ax[1, 0].tick_params(axis="x", rotation=60)
ax[1, 1].bar(b.branch, b.revenue_rs / 1e5, color="#54A24B"); ax[1, 1].set_title("Branch-wise revenue (Rs lakh)")
fig.suptitle("Activity 1: supermarket sales analysis (HiveQL results)", fontweight="bold"); fig.tight_layout()
save_fig(fig, "hive_sales_dashboard"); plt.close(fig)

wd_peak = int(h.loc[h.weekday_avg.idxmax(), "hour_of_day"]); we_peak = int(h.loc[h.weekend_avg.idxmax(), "hour_of_day"])
report = f"""SALES ANALYSIS REPORT ({int(tot.trading_days)} trading days, {int(tot.transactions):,} transactions)
- Total revenue          : Rs {tot.total_revenue_rs:,.0f} (average bill Rs {tot.avg_transaction_rs:.1f})
- Best seller (units)    : {tp.iloc[0]['product']} ({int(tp.iloc[0]['units']):,} units); top earner: {tp.sort_values('revenue_rs').iloc[-1]['product']}
- A-class items          : {len(a_items)} of {len(abc)} products bring {a_items.revenue_share_pct.sum():.0f}% of revenue -> never let them go out of stock
- Highest-revenue branch : {b.iloc[0]['branch']} ({b.iloc[0]['revenue_share_pct']}% of revenue); lowest: {b.iloc[-1]['branch']} ({b.iloc[-1]['revenue_share_pct']}%)
- Peak hours             : weekdays {wd_peak}:00-{wd_peak + 1}:00, weekends {we_peak}:00-{we_peak + 1}:00 -> schedule extra billing counters then
- Festive months         : Nov 2025 and Oct 2026 revenue {100 * festive:+.0f}% above the monthly average -> pre-stock staples 3-4 weeks earlier
- Replenishment          : fast movers twice a week at the stock levels above; slow movers (C-class) on reduced shelf space or bundled offers"""
print(report)
record("Hive", "total revenue (Rs)", float(tot.total_revenue_rs)); record("Hive", "best seller", tp.iloc[0]["product"])
record("Hive", "top branch", b.iloc[0]["branch"]); record("Hive", "weekday peak hour", wd_peak); record("Hive", "weekend peak hour", we_peak)
record("Hive", "festive uplift %", round(100 * festive, 1)); record("Hive", "A-class items", len(a_items))

saved('hive_')
get_spark().stop()
