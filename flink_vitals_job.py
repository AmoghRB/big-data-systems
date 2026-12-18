# ===== Apache Flink job (PyFlink Table API / Flink SQL). Runs in its own isolated Python environment. =====
# usage: python flink_vitals_job.py <input_csv> <output_dir>
import sys, os, csv, time
from pyflink.table import EnvironmentSettings, TableEnvironment
try:
    from pyflink.version import __version__ as FLINK_VERSION
except Exception:
    FLINK_VERSION = "unknown"

SRC, OUT = sys.argv[1], sys.argv[2]
os.makedirs(OUT, exist_ok=True)
t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())     # streaming execution
conf = t_env.get_config()
conf.set("parallelism.default", "2")                                          # 2 parallel subtasks per operator
conf.set("table.local-time-zone", "UTC")
conf.set("pipeline.name", "patient-vitals-monitor")

# SOURCE: device readings with EVENT TIME and a 5-second WATERMARK for out-of-order data
t_env.execute_sql(f"""
    CREATE TABLE vitals (
        patient_id STRING, device_id STRING, event_time TIMESTAMP(3),
        heart_rate INT, spo2 INT, temp_c DOUBLE,
        WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
    ) WITH ('connector' = 'filesystem', 'path' = 'file://{SRC}', 'format' = 'csv')""")

ABNORMAL = "(spo2 < 92 OR heart_rate > 120 OR heart_rate < 50 OR temp_c >= 38.0 OR temp_c < 35.0)"
t_env.execute_sql(f"CREATE TEMPORARY VIEW flagged AS SELECT *, CASE WHEN {ABNORMAL} THEN 1 ELSE 0 END AS abnormal FROM vitals")

QUERIES = {
    # (a) per-event threshold detection -> alert records
    "alerts": (f"""
        SELECT patient_id, device_id, CAST(event_time AS STRING) AS event_time, heart_rate, spo2, temp_c,
               CASE WHEN spo2 < 92 THEN 'LOW_SPO2' WHEN heart_rate > 120 THEN 'HIGH_HEART_RATE'
                    WHEN heart_rate < 50 THEN 'LOW_HEART_RATE' WHEN temp_c >= 38.0 THEN 'FEVER'
                    ELSE 'LOW_TEMPERATURE' END AS alert_type,
               CASE WHEN spo2 < 88 OR heart_rate > 140 OR heart_rate < 45 OR temp_c >= 39.0 THEN 'HIGH' ELSE 'MEDIUM' END AS severity
        FROM vitals WHERE {ABNORMAL}""",
        ["patient_id", "device_id", "event_time", "heart_rate", "spo2", "temp_c", "alert_type", "severity"]),
    # (b) 1-minute TUMBLING event-time windows: summary per patient
    "window_1min": ("""
        SELECT patient_id, CAST(window_start AS STRING) AS window_start, CAST(window_end AS STRING) AS window_end,
               COUNT(*) AS readings, ROUND(AVG(CAST(heart_rate AS DOUBLE)), 1) AS avg_hr, MIN(heart_rate) AS min_hr,
               MAX(heart_rate) AS max_hr, MIN(spo2) AS min_spo2, ROUND(MAX(temp_c), 2) AS max_temp,
               SUM(abnormal) AS abnormal_readings
        FROM TABLE(TUMBLE(TABLE flagged, DESCRIPTOR(event_time), INTERVAL '1' MINUTE))
        GROUP BY patient_id, window_start, window_end""",
        ["patient_id", "window_start", "window_end", "readings", "avg_hr", "min_hr", "max_hr", "min_spo2", "max_temp", "abnormal_readings"]),
    # (c) 2-minute HOPPING windows sliding every 30 s: escalate SUSTAINED abnormality (>= 15 abnormal readings)
    "escalations": ("""
        SELECT patient_id, CAST(window_start AS STRING) AS window_start, CAST(window_end AS STRING) AS window_end,
               COUNT(*) AS readings, SUM(abnormal) AS abnormal_readings
        FROM TABLE(HOP(TABLE flagged, DESCRIPTOR(event_time), INTERVAL '30' SECOND, INTERVAL '2' MINUTE))
        GROUP BY patient_id, window_start, window_end
        HAVING SUM(abnormal) >= 15""",
        ["patient_id", "window_start", "window_end", "readings", "abnormal_readings"]),
}
for name, (query, cols) in QUERIES.items():
    t, n = time.time(), 0
    with open(os.path.join(OUT, f"{name}.csv"), "w", newline="") as f:
        w = csv.writer(f); w.writerow(cols)
        with t_env.execute_sql(query).collect() as rows:        # each query = one Flink streaming job
            for row in rows:
                w.writerow(list(row)); n += 1
    print(f"[flink] {name:<12} {n:>5} result rows  ({time.time() - t:.1f} s)")
print(f"[flink] Apache Flink {FLINK_VERSION} | streaming mode | parallelism 2 | event-time windows, 5 s watermark")