"""Activity 5 - Cloud-based log analytics (local simulation of an AWS S3 + Glue + Athena data lake)

Writes 7 days of web-server logs to a raw zone, runs the Spark ETL into partitioned Parquet with a catalog
table, then analyses errors, traffic, failed-request spikes and estimates the AWS cost.
Run:  python activity5_cloud_logs.py
"""
from common import *

# ===== 5.1 TASK 3: SAMPLE WEB-SERVER LOGS -> RAW ZONE (stand-in for an S3 bucket) =============
lr = np.random.default_rng(SEED + 5)
LAKE = f"{WORK}/lake"; RAW = f"{LAKE}/raw/weblogs"; CURATED = f"{LAKE}/curated/weblogs"
shutil.rmtree(LAKE, ignore_errors=True)
DAYS = pd.date_range("2026-11-09", "2026-11-15", freq="D")              # Mon 9 Nov to Sun 15 Nov 2026 (IST)
EP = pd.DataFrame([
    # method, path,               share, base error rate, median latency (ms), response bytes
    ("GET",  "/",                  .14, .004,  35,  18000),
    ("GET",  "/api/search",        .20, .015,  95,   6000),
    ("GET",  "/api/product/{id}",  .24, .010,  60,   9000),
    ("POST", "/api/cart",          .10, .010,  70,   1200),
    ("POST", "/api/login",         .07, .030,  80,    800),
    ("POST", "/api/checkout",      .05, .025, 160,   2500),
    ("POST", "/api/payment",       .04, .030, 240,   1500),
    ("GET",  "/static/app.js",     .16, .002,  12, 250000),
], columns=["method", "path", "share", "err", "lat", "bytes"])
HOURLY = np.array([2, 1, 1, 1, 1, 2, 4, 6, 7, 7, 7, 7, 8, 8, 7, 7, 8, 9, 11, 13, 13, 11, 7, 4], float)   # IST daily shape
UAS = ["Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/131.0", "Mozilla/5.0 (iPhone; CPU iPhone OS 18_1) Safari/604.1",
       "Mozilla/5.0 (Linux; Android 15) Chrome/131.0 Mobile", "ShopApp/5.2 (Android 14)", "ShopApp/5.2 (iOS 18)"]

parts = []
for d in DAYS:
    n = int(26000 * (1.25 if d.dayofweek >= 5 else 1.0))                # weekend traffic is 25% higher
    ts = d + pd.to_timedelta(lr.choice(24, n, p=HOURLY / HOURLY.sum()), unit="h") + pd.to_timedelta(lr.integers(0, 3600, n), unit="s")
    parts.append(pd.DataFrame({"ts": ts, "ep": lr.choice(len(EP), n, p=EP.share.values)}))
logs = pd.concat(parts, ignore_index=True)
N = len(logs)
logs["ip"] = ["49.207.%d.%d" % divmod(int(i), 250) for i in (lr.zipf(1.25, N) % 3000)]
logs["ua"] = lr.choice(UAS, N, p=[.30, .15, .20, .25, .10])
err_p = EP.err.values[logs.ep]
logs["latency_ms"] = lr.lognormal(np.log(EP.lat.values[logs.ep]), 0.45)

# --- incident 1 (synthetic): payment-gateway outage, Fri 13 Nov 20:10-20:55 IST ---
win1 = (logs.ts >= "2026-11-13 20:10") & (logs.ts < "2026-11-13 20:55")
pay, chk = EP.index[EP.path == "/api/payment"][0], EP.index[EP.path == "/api/checkout"][0]
err_p = np.where(win1 & (logs.ep == pay), 0.65, np.where(win1 & (logs.ep == chk), 0.30, err_p))
logs.loc[win1 & logs.ep.isin([pay, chk]), "latency_ms"] *= 4
is_err = lr.random(N) < err_p
login = EP.index[EP.path == "/api/login"][0]
status = np.where(~is_err, 200,
          np.where(logs.ep == login, lr.choice([401, 429, 500], N, p=[.85, .10, .05]),
          np.where(logs.ep.isin([pay, chk]), lr.choice([500, 502, 503, 504], N, p=[.25, .25, .30, .20]),
                   lr.choice([404, 500, 503], N, p=[.50, .35, .15]))))
logs["status"] = status

# --- incident 2 (synthetic): credential-stuffing bot, Wed 11 Nov 02:40-03:00 IST ---
nb = 2500
bot = pd.DataFrame({"ts": pd.Timestamp("2026-11-11 02:40") + pd.to_timedelta(lr.integers(0, 20 * 60, nb), unit="s"),
                    "ep": login, "ip": lr.choice([f"185.220.101.{i}" for i in (17, 33, 61, 88, 142)], nb),
                    "ua": "python-requests/2.32", "latency_ms": lr.lognormal(np.log(60), .3, nb),
                    "status": lr.choice([401, 200], nb, p=[.97, .03])})
# clients retry failed payments during the outage -> extra failing requests (a "retry storm")
nr = 400
retry = pd.DataFrame({"ts": pd.Timestamp("2026-11-13 20:10") + pd.to_timedelta(lr.integers(0, 45 * 60, nr), unit="s"),
                      "ep": pay, "ip": lr.choice(logs.ip.values, nr), "ua": lr.choice(UAS, nr),
                      "latency_ms": lr.lognormal(np.log(4 * EP.lat[pay]), .4, nr),
                      "status": lr.choice([503, 504, 200], nr, p=[.55, .30, .15])})
logs = pd.concat([logs, bot, retry], ignore_index=True).sort_values("ts", ignore_index=True)

# --- render Combined Log Format lines (+ request time), write one raw file per day (dt=YYYY-MM-DD/) ---
url = np.where(logs.ep == EP.index[EP.path == "/api/search"][0], "/api/search?q=" + pd.Series(lr.choice(["phone", "shoes", "laptop", "kettle", "earbuds"], len(logs))),
      np.where(logs.ep == EP.index[EP.path == "/api/product/{id}"][0], "/api/product/" + pd.Series(lr.integers(1000, 9999, len(logs))).astype(str),
               EP.path.values[logs.ep]))
size = np.where(logs.status >= 400, lr.integers(250, 600, len(logs)), (EP.bytes.values[logs.ep] * lr.lognormal(0, .3, len(logs))).astype(int))
stamp = logs.ts.dt.strftime("%d/%b/%Y:%H:%M:%S +0530")
lines = [f'{ip} - - [{s}] "{m} {u} HTTP/1.1" {st} {sz} "-" "{ua}" {lt / 1000:.3f}'
         for ip, s, m, u, st, sz, ua, lt in zip(logs.ip, stamp, EP.method.values[logs.ep], url, logs.status, size, logs.ua, logs.latency_ms)]
bad = lr.random(len(lines)) < 0.0005                                    # a few truncated lines, as in real log files
lines = [l[: len(l) // 2] if b else l for l, b in zip(lines, bad)]
logs["dt"] = logs.ts.dt.strftime("%Y-%m-%d")
for dt, idx in logs.groupby("dt").groups.items():
    os.makedirs(f"{RAW}/dt={dt}", exist_ok=True)
    with open(f"{RAW}/dt={dt}/access.log", "w") as f: f.write("\n".join(lines[i] for i in idx) + "\n")
raw_mb = sum(os.path.getsize(p) for p in glob.glob(f"{RAW}/dt=*/access.log")) / 1e6
print(f"{len(lines):,} log lines | {len(DAYS)} daily files | raw size {raw_mb:.1f} MB | {int(bad.sum())} malformed lines")
print("\n".join(lines[i] for i in (0, 1, 2)))
record("Cloud", "log lines", len(lines)); record("Cloud", "raw MB", round(raw_mb, 1))

# ===== 5.2 TASK 2: ETL WITH SPARK (Glue job equivalent): parse -> clean -> partitioned Parquet + catalog =====
from pyspark.sql import functions as F
spark = get_spark()
LOG_RE = r'^(\S+) \S+ \S+ \[([^\]]+)\] "(\S+) (\S+) [^"]*" (\d{3}) (\d+) "[^"]*" "([^"]*)" ([\d.]+)$'
t = time.time()
raw_df = spark.read.option("basePath", RAW).text(f"{RAW}/dt=*")          # dt column comes from the folder names
parsed = (raw_df.select(
              F.regexp_extract("value", LOG_RE, 1).alias("ip"),
              F.to_timestamp(F.regexp_extract("value", LOG_RE, 2), "dd/MMM/yyyy:HH:mm:ss Z").alias("ts"),
              F.regexp_extract("value", LOG_RE, 3).alias("method"),
              F.regexp_extract("value", LOG_RE, 4).alias("url"),
              F.regexp_extract("value", LOG_RE, 5).cast("int").alias("status"),
              F.regexp_extract("value", LOG_RE, 6).cast("long").alias("bytes"),
              F.regexp_extract("value", LOG_RE, 7).alias("user_agent"),
              (F.regexp_extract("value", LOG_RE, 8).cast("double") * 1000).cast("int").alias("latency_ms"),
              F.col("dt").cast("string").alias("dt"))
          .withColumn("endpoint", F.regexp_replace(F.regexp_replace("url", r"\?.*$", ""), r"/\d+$", "/{id}")))
valid = parsed.where("ts IS NOT NULL AND status IS NOT NULL AND latency_ms IS NOT NULL")
(valid.drop("url").repartition("dt").write.mode("overwrite").partitionBy("dt").option("compression", "snappy").parquet(CURATED))
n_raw, n_valid = raw_df.count(), spark.read.parquet(CURATED).count()
etl_s = time.time() - t

spark.sql("CREATE DATABASE IF NOT EXISTS ops")
spark.sql("DROP TABLE IF EXISTS ops.weblogs")
spark.sql(f"""CREATE EXTERNAL TABLE ops.weblogs (ip STRING, ts TIMESTAMP, method STRING, status INT, bytes BIGINT,
                                                   user_agent STRING, latency_ms INT, endpoint STRING)
              PARTITIONED BY (dt STRING) STORED AS PARQUET LOCATION '{CURATED}'""")
spark.sql("MSCK REPAIR TABLE ops.weblogs")                                 # discover partitions, like a Glue crawler
cur_mb = sum(os.path.getsize(p) for p in glob.glob(f"{CURATED}/dt=*/*.parquet")) / 1e6
day_mb = {os.path.basename(d): sum(map(os.path.getsize, glob.glob(f"{d}/*.parquet"))) / 1e6 for d in sorted(glob.glob(f"{CURATED}/dt=*"))}
print(f"ETL: {n_raw:,} raw lines -> {n_valid:,} valid rows ({n_raw - n_valid} malformed lines quarantined) in {etl_s:.1f} s")
print(f"Raw zone {raw_mb:.1f} MB -> curated Parquet {cur_mb:.2f} MB ({raw_mb / cur_mb:.1f}x smaller) | partitions: {len(day_mb)}")
display(spark.sql("SHOW PARTITIONS ops.weblogs").toPandas().T)
display(spark.sql("SELECT * FROM ops.weblogs LIMIT 3").toPandas())
record("Cloud", "valid rows", n_valid); record("Cloud", "malformed lines", n_raw - n_valid)
record("Cloud", "curated MB", round(cur_mb, 2)); record("Cloud", "compression x", round(raw_mb / cur_mb, 1))

# ===== 5.3 TASK 3: ANALYSIS (Athena-style SQL on the external table) ===========================
L = "ops.weblogs"
print("=== ERROR FREQUENCY BY STATUS CODE ===")
status_freq = sql(f"""
    SELECT status, CASE WHEN status >= 500 THEN '5xx server error' WHEN status >= 400 THEN '4xx client error' ELSE '2xx success' END AS class,
           COUNT(*) AS requests, ROUND(100 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct
    FROM {L} GROUP BY status ORDER BY requests DESC""")
print("=== MOST FREQUENT ERRORS (endpoint, status) ===")
top_errors = sql(f"SELECT endpoint, status, COUNT(*) AS errors FROM {L} WHERE status >= 400 GROUP BY endpoint, status ORDER BY errors DESC LIMIT 8")
print("=== ERROR RATE AND LATENCY PER ENDPOINT ===")
ep_stats = sql(f"""
    SELECT endpoint, COUNT(*) AS requests,
           ROUND(100 * AVG(CASE WHEN status >= 500 THEN 1 ELSE 0 END), 2) AS server_error_pct,
           ROUND(100 * AVG(CASE WHEN status BETWEEN 400 AND 499 THEN 1 ELSE 0 END), 2) AS client_error_pct,
           PERCENTILE_APPROX(latency_ms, 0.50) AS p50_ms, PERCENTILE_APPROX(latency_ms, 0.95) AS p95_ms,
           PERCENTILE_APPROX(latency_ms, 0.99) AS p99_ms
    FROM {L} GROUP BY endpoint ORDER BY server_error_pct DESC""")
print("=== REQUEST VOLUME PER DAY ===")
daily = sql(f"""SELECT dt, DATE_FORMAT(MIN(ts), 'EEE') AS day, COUNT(*) AS requests,
                       ROUND(100 * AVG(CASE WHEN status >= 500 THEN 1 ELSE 0 END), 2) AS server_error_pct
                FROM {L} GROUP BY dt ORDER BY dt""")
print("=== SUSPICIOUS CLIENTS (many requests, mostly HTTP 401) ===")
bots = sql(f"""SELECT ip, COUNT(*) AS requests, ROUND(100 * AVG(CASE WHEN status = 401 THEN 1 ELSE 0 END), 1) AS pct_401,
                      FIRST(user_agent) AS user_agent
               FROM {L} GROUP BY ip HAVING COUNT(*) >= 100 AND AVG(CASE WHEN status = 401 THEN 1 ELSE 0 END) >= 0.5
               ORDER BY requests DESC""")
not_bots = f"WHERE ip NOT IN ({', '.join(repr(i) for i in bots.ip)})" if len(bots) else ""
hourly = sql(f"""SELECT HOUR(ts) AS hour,          -- genuine traffic only (suspected bots excluded)
                        ROUND(SUM(CASE WHEN DAYOFWEEK(ts) IN (1, 7) THEN 1 ELSE 0 END) / 2.0, 0)     AS weekend_avg,
                        ROUND(SUM(CASE WHEN DAYOFWEEK(ts) NOT IN (1, 7) THEN 1 ELSE 0 END) / 5.0, 0) AS weekday_avg
                 FROM {L} {not_bots} GROUP BY HOUR(ts) ORDER BY hour""", show=False)

# ---- spike detection: each 5-minute bucket vs. a baseline = the 2 hours that ended 1 hour earlier (rolling z-score) ----
# (the 1-hour gap keeps an ongoing incident out of its own baseline, so incidents of up to an hour stay visible)
buckets = sql(f"""
    WITH b AS (SELECT TIMESTAMP_SECONDS(FLOOR(UNIX_SECONDS(ts) / 300) * 300) AS bucket, COUNT(*) AS requests,
                      SUM(CASE WHEN status >= 500 THEN 1 ELSE 0 END) AS server_errors,
                      SUM(CASE WHEN status IN (401, 403) THEN 1 ELSE 0 END) AS auth_failures
               FROM {L} GROUP BY 1),
         s AS (SELECT *, AVG(server_errors) OVER w AS se_mean, STDDEV(server_errors) OVER w AS se_sd,
                         AVG(auth_failures) OVER w AS af_mean, STDDEV(auth_failures) OVER w AS af_sd
               FROM b WINDOW w AS (ORDER BY bucket ROWS BETWEEN 36 PRECEDING AND 12 PRECEDING))
    SELECT DATE_FORMAT(bucket, 'yyyy-MM-dd HH:mm') AS bucket, requests, server_errors, auth_failures,
           ROUND((server_errors - se_mean) / GREATEST(se_sd, 1.0), 1) AS server_error_z,
           ROUND((auth_failures - af_mean) / GREATEST(af_sd, 1.0), 1) AS auth_failure_z
    FROM s ORDER BY bucket""", show=False)
buckets["bucket"] = pd.to_datetime(buckets.bucket)
buckets["spike"] = np.where((buckets.server_error_z >= 4) & (buckets.server_errors >= 10), "server-error spike",
                    np.where((buckets.auth_failure_z >= 4) & (buckets.auth_failures >= 20), "auth-failure spike", ""))
flag = buckets[buckets.spike != ""].copy()
flag["incident"] = ((flag.bucket.diff() > pd.Timedelta(minutes=10)) | (flag.spike != flag.spike.shift())).cumsum()
incidents = []
for _, g in flag.groupby("incident"):
    start, end = g.bucket.min(), g.bucket.max() + pd.Timedelta(minutes=5)
    col = "server_errors" if g.spike.iloc[0].startswith("server") else "auth_failures"
    zcol = "server_error_z" if col == "server_errors" else "auth_failure_z"
    cond = "status >= 500" if col == "server_errors" else "status IN (401, 403)"
    top = spark.sql(f"""SELECT endpoint, CAST(status AS STRING) AS status, COUNT(*) AS n FROM {L}
                        WHERE ts >= '{start}' AND ts < '{end}' AND {cond}
                        GROUP BY endpoint, status ORDER BY n DESC LIMIT 2""").toPandas()
    incidents.append({"type": g.spike.iloc[0], "start (IST)": f"{start:%a %d %b %H:%M}", "end": f"{end:%H:%M}",
                      "failed requests": int(g[col].sum()), "peak per 5 min": int(g[col].max()), "max z-score": float(g[zcol].max()),
                      "main cause": "; ".join(f"{r.endpoint} {r.status} x{r.n}" for r in top.itertuples())})
incidents = pd.DataFrame(incidents)
print("=== DETECTED SPIKES IN FAILED REQUESTS (z-score >= 4 against the lagged 2-hour baseline) ===")
display(incidents)
raw_peak = spark.sql(f"""SELECT DATE_FORMAT(DATE_TRUNC('MINUTE', ts), 'EEE dd MMM HH:mm') AS m, COUNT(*) AS n FROM {L}
                         GROUP BY DATE_TRUNC('MINUTE', ts) ORDER BY n DESC LIMIT 1""").first()
print(f"=== BUSIEST MINUTES OF GENUINE TRAFFIC (suspected bots excluded; the raw busiest minute, {raw_peak.m} "
      f"with {raw_peak.n} requests, was inside the bot attack) ===")
peak_min = sql(f"""SELECT DATE_FORMAT(DATE_TRUNC('MINUTE', ts), 'EEE dd MMM HH:mm') AS minute, COUNT(*) AS requests
                   FROM {L} {not_bots} GROUP BY DATE_TRUNC('MINUTE', ts) ORDER BY requests DESC LIMIT 5""")
for name, df_ in (("cloud_status_freq", status_freq), ("cloud_top_errors", top_errors), ("cloud_endpoint_stats", ep_stats),
                  ("cloud_daily", daily), ("cloud_hourly", hourly), ("cloud_incidents", incidents), ("cloud_suspicious_ips", bots), ("cloud_peak_minutes", peak_min)):
    save_table(df_, name)
wk_peak = int(hourly.loc[hourly.weekday_avg.idxmax(), "hour"]); we_peak = int(hourly.loc[hourly.weekend_avg.idxmax(), "hour"])
record("Cloud", "server error % overall", round(float(status_freq[status_freq.status >= 500].pct.sum()), 2))
record("Cloud", "worst endpoint", ep_stats.iloc[0].endpoint); record("Cloud", "incidents detected", len(incidents))
record("Cloud", "weekday peak hour", wk_peak); record("Cloud", "weekend peak hour", we_peak)
record("Cloud", "busiest day", f"{daily.loc[daily.requests.idxmax(), 'day']} {daily.loc[daily.requests.idxmax(), 'dt']}")
record("Cloud", "genuine peak minute", f"{peak_min.iloc[0].minute} ({peak_min.iloc[0].requests} req/min)")

# ===== 5.4 VISUALISATION (the dashboard QuickSight would show) ================================
fig, ax = plt.subplots(2, 2, figsize=(14, 8.5))
ax[0, 0].plot(hourly.hour, hourly.weekday_avg, marker="o", label="weekday"); ax[0, 0].plot(hourly.hour, hourly.weekend_avg, marker="s", label="weekend")
ax[0, 0].set_title("Requests per hour of day (average, IST, bots excluded)"); ax[0, 0].set_xlabel("hour"); ax[0, 0].legend()
e = ep_stats.sort_values("server_error_pct")
ax[0, 1].barh(e.endpoint, e.server_error_pct, color="#E45756", label="5xx %")
ax[0, 1].barh(e.endpoint, e.client_error_pct, left=e.server_error_pct, color="#F2CF5B", label="4xx %")
ax[0, 1].set_title("Error rate per endpoint (%)"); ax[0, 1].legend()
ax[1, 0].plot(buckets.bucket, buckets.server_errors, lw=0.7, color="#E45756", label="5xx per 5 min")
ax[1, 0].plot(buckets.bucket, buckets.auth_failures, lw=0.7, color="#F58518", label="401/403 per 5 min")
fl = buckets[buckets.spike != ""]
ax[1, 0].scatter(fl.bucket, np.maximum(fl.server_errors, fl.auth_failures), color="black", s=18, zorder=5, label="detected spike")
ax[1, 0].set_yscale("symlog", linthresh=10); ax[1, 0].set_ylabel("failed requests (log scale)")
ax[1, 0].set_title("Failed requests per 5-minute bucket (7 days)"); ax[1, 0].legend(fontsize=8, loc="upper right")
ax[1, 0].xaxis.set_major_formatter(mdates.DateFormatter("%a %d"))
p = ep_stats.sort_values("p95_ms")
ax[1, 1].barh(p.endpoint, p.p95_ms, color="#4C78A8"); ax[1, 1].set_title("p95 latency per endpoint (ms)")
fig.suptitle("Activity 5: web-server log analytics on the simulated data lake", fontweight="bold"); fig.tight_layout()
save_fig(fig, "cloud_log_dashboard"); plt.close(fig)

# ===== 5.6 TASK 4: ESTIMATED MONTHLY COST ON AWS (us-east-1 list prices, checked Nov 2026; verify in the AWS Pricing Calculator) =====
RAW_GB_PER_DAY   = 40          # scenario: "gigabytes of logs daily" -> assume 40 GB/day of raw logs
PARQUET_RATIO    = cur_mb / raw_mb   # MEASURED above (curated Parquet size / raw text size)
DAY_SHARE        = 1 / len(day_mb)   # MEASURED: a query on one day's partition scans 1/7 of this week's data
COLUMN_SHARE     = 0.35        # a typical dashboard query reads ~3 of 8 columns (Parquet column pruning)
QUERIES_PER_DAY  = 300         # dashboard refreshes + ad-hoc investigations
PRICE = {"firehose_per_gb": 0.029, "s3_gb_month": 0.023, "glue_dpu_hour": 0.44, "athena_per_tb": 5.00, "ec2_m5_xlarge_hour": 0.192}

raw_month_gb = RAW_GB_PER_DAY * 30
curated_gb_per_day = RAW_GB_PER_DAY * PARQUET_RATIO
s3_gb = RAW_GB_PER_DAY * 30 + curated_gb_per_day * 90                     # raw kept 30 days, curated 90 days
glue_dpu_h = 30 * 2 * 0.5                                                 # 1 nightly job x 2 DPU x 30 min
athena_tb = QUERIES_PER_DAY * 30 * curated_gb_per_day * COLUMN_SHARE / 1000   # each query scans ~1 day of curated data
cost = pd.DataFrame([
    ("Ingestion: Amazon Data Firehose", f"{raw_month_gb:,.0f} GB/month",        raw_month_gb * PRICE["firehose_per_gb"]),
    ("Storage: Amazon S3 Standard",     f"{s3_gb:,.0f} GB-month",               s3_gb * PRICE["s3_gb_month"]),
    ("ETL: AWS Glue (Spark job)",       f"{glue_dpu_h:.0f} DPU-hours",          glue_dpu_h * PRICE["glue_dpu_hour"]),
    ("Catalog: Glue Data Catalog",      "< 1 M objects (free tier)",            0.0),
    ("Queries: Amazon Athena",          f"{athena_tb:.2f} TB scanned",          athena_tb * PRICE["athena_per_tb"]),
], columns=["component", "monthly quantity", "est. cost (USD)"])
cost.loc[len(cost)] = ["TOTAL serverless (pay-per-use)", "", cost["est. cost (USD)"].sum()]
self_managed = 3 * 730 * PRICE["ec2_m5_xlarge_hour"]
cost.loc[len(cost)] = ["For comparison: always-on 3-node cluster (3 x m5.xlarge EC2, compute only)", "3 x 730 h", self_managed]
cost["est. cost (USD)"] = cost["est. cost (USD)"].round(2)
display(cost)
no_pruning_tb = QUERIES_PER_DAY * 30 * RAW_GB_PER_DAY * 7 / 1000              # same queries on raw text, full week, no partitions
print(f"Measured Parquet ratio {PARQUET_RATIO:.3f}: the same queries on raw text over a full week without partitions would scan "
      f"{no_pruning_tb:,.0f} TB/month (~USD {no_pruning_tb * PRICE['athena_per_tb']:,.0f}) instead of {athena_tb:.2f} TB.")
print("Cost levers: Parquet + Snappy, partition by dt (and hour), project only the needed columns, S3 lifecycle rules "
      "(raw -> Glacier after 30 days), Athena workgroup scan limits; the serverless design has no idle cluster cost.")
save_table(cost, "cloud_cost_estimate")
record("Cloud", "estimated serverless USD/month", round(float(cost.iloc[-2]["est. cost (USD)"]), 2))
record("Cloud", "always-on cluster USD/month", round(self_managed, 2))

saved('cloud_')
get_spark().stop()
