# Big Data Systems: Hive, Kafka, Flink, MongoDB and log analytics

Five Big Data tools, each used on its own realistic scenario. Built for the Big Data Systems
course (24CI51) at Ramaiah Institute of Technology, Bengaluru. Kafka, Flink and MongoDB run
for real (Kafka 3.9.1 in KRaft mode, Flink 2.3.0, MongoDB 7.0); all data is synthetic and
generated with a fixed seed, so every result can be reproduced.

| # | Tool | Scenario | Result |
|---|---|---|---|
| 1 | **Apache Hive** | Sales warehouse for a 5-branch supermarket (60,000 transactions, 12 months), partitioned Parquet | Revenue, top products, peak hours, monthly trend, ABC classification and a replenishment plan |
| 2 | **Apache Kafka** | Live traffic-sensor stream from 8 city junctions | A consumer group detects congestion and publishes de-duplicated alerts to an operators' topic |
| 3 | **Apache Flink** | Out-of-order stream of patient vital signs (synthetic, not clinical) | Event time + watermarks, threshold alerts, 1-minute tumbling windows, hopping-window escalations |
| 4 | **MongoDB** | Validated catalogue of 20,000 products | Search, atomic stock updates; a compound index examines **113× fewer documents** than a full scan |
| 5 | **Cloud log analytics** | Local simulation of an S3 + Glue + Athena data lake over ~198,000 web-server log lines | Finds a payment outage and a credential-stuffing attack with a rolling z-score; monthly cost estimate |

## Screenshots

| Hive: supermarket sales | Kafka: traffic congestion |
|---|---|
| ![Hive dashboard](outputs/hive_sales_dashboard.png) | ![Kafka dashboard](outputs/kafka_traffic.png) |

| Flink: vital-sign stream | Log analytics: outage and attack detection |
|---|---|
| ![Flink dashboard](outputs/flink_vitals.png) | ![Log analytics dashboard](outputs/cloud_log_dashboard.png) |

All result tables are in [`outputs/`](outputs/) as CSV, with a summary in `outputs/results_summary.json`.

## Run it

Needs Python 3.11+ and Java 17 or 21. Run the scripts in order; each prints its results and
saves charts and tables to `outputs/`:

```bash
pip install -r requirements.txt
python activity1_hive.py
python activity2_kafka.py
python activity3_flink.py
python activity4_mongodb.py
python activity5_cloud_logs.py
python common.py --stop    # stops the background Kafka broker and MongoDB
```

The first run downloads Kafka and MongoDB into `~/bds_work` (set `BDS_WORK` to change it).
`bigdata_cie.ipynb` is the same code as one notebook for Google Colab.

## Files

| File | What |
|---|---|
| `common.py` | Shared setup: Java, Spark session, Kafka/MongoDB start and stop, helpers |
| `activity1_hive.py` … `activity5_cloud_logs.py` | One script per activity |
| `flink_vitals_job.py` | The Flink job used by activity 3 |
| `bigdata_cie.ipynb` | Everything in one Colab notebook |
| `outputs/` | Charts (PNG) and result tables (CSV) from a full run |
