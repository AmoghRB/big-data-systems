"""Activity 2 - Apache Kafka: smart-city traffic congestion alerts

Starts a Kafka broker (KRaft), creates the topics, publishes 1,448 junction-sensor events, runs the
stateful congestion detector (consumer group) and reads the alerts topic.
Run:  python activity2_kafka.py
"""
from common import *

# ===== 2.1 START A REAL KAFKA BROKER (KRaft mode, no ZooKeeper) ==============================
import urllib.request, tarfile
BOOT = "localhost:9092"

def download_kafka():
    for ver in ("3.9.1", "3.9.0"):
        for base in ("https://archive.apache.org/dist/kafka", "https://dlcdn.apache.org/kafka"):
            url = f"{base}/{ver}/kafka_2.13-{ver}.tgz"
            try:
                print("downloading", url)
                urllib.request.urlretrieve(url, f"{WORK}/kafka.tgz")
                with tarfile.open(f"{WORK}/kafka.tgz") as tf: tf.extractall(WORK)
                return f"{WORK}/kafka_2.13-{ver}"
            except Exception as e:
                print("   failed:", type(e).__name__)
    return None

broker = None
BROKER_OK = port_open(9092)
if BROKER_OK:
    print("A Kafka broker is already listening on 9092 (cell re-run): reusing it.")
else:
    found = sorted(glob.glob(f"{WORK}/kafka_2.13-*/bin/kafka-server-start.sh"))
    KDIR = os.path.dirname(os.path.dirname(found[-1])) if found else download_kafka()
    if KDIR:
        base_cfg = next(p for p in (f"{KDIR}/config/kraft/server.properties", f"{KDIR}/config/server.properties") if os.path.exists(p))
        data_dir = f"{WORK}/kafka-data"; shutil.rmtree(data_dir, ignore_errors=True)
        cfg = f"{WORK}/kafka-server.properties"
        with open(cfg, "w") as f:                          # default KRaft config + a few overrides (later keys win)
            f.write(open(base_cfg).read())
            f.write(f"\n# ---- overrides for this notebook ----\nlog.dirs={data_dir}\nnum.partitions=3\n"
                    "auto.create.topics.enable=false\ngroup.initial.rebalance.delay.ms=0\n"
                    "offsets.topic.replication.factor=1\ntransaction.state.log.replication.factor=1\n")
        env = dict(os.environ, KAFKA_HEAP_OPTS="-Xms256m -Xmx768m", JAVA_HOME=JAVA_HOME)
        cluster_id = subprocess.check_output([f"{KDIR}/bin/kafka-storage.sh", "random-uuid"], env=env, text=True).strip().splitlines()[-1]
        subprocess.run([f"{KDIR}/bin/kafka-storage.sh", "format", "-t", cluster_id, "-c", cfg, "--ignore-formatted"],
                       check=True, env=env, capture_output=True)
        broker = subprocess.Popen([f"{KDIR}/bin/kafka-server-start.sh", cfg], env=env,
                                  stdout=open(f"{WORK}/kafka.log", "w"), stderr=subprocess.STDOUT)
        BROKER_OK = wait_for_port(9092, 90, broker)
        if BROKER_OK:
            print(f"Kafka {KDIR.rsplit('-', 1)[-1]} broker started in KRaft mode (cluster id {cluster_id}); log: {WORK}/kafka.log")
        else:
            print("Broker failed to start. Last log lines:\n" + "".join(open(f"{WORK}/kafka.log").readlines()[-15:]))
print("REAL Kafka broker running:", BROKER_OK)

# ===== 2.2 KAFKA CLIENT LIBRARY (or, only if no broker could start, a clearly labelled simulation) =====
if BROKER_OK:
    from kafka import KafkaProducer, KafkaConsumer, TopicPartition
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import TopicAlreadyExistsError
    KAFKA_MODE = "REAL Kafka broker (KRaft)"
else:
    print("=" * 90 + "\nWARNING: no Kafka broker in this runtime -> using an in-memory SIMULATION with the same API\n"
          "(topics, partitions, keys, offsets, consumer groups). Say so in the demo.\n" + "=" * 90)
    KAFKA_MODE = "SIMULATED Kafka (in-memory)"
    import zlib
    from collections import namedtuple
    try:
        from kafka.partitioner.default import murmur2            # Kafka's own key hash, if the library is present
        _hash = lambda kb, n: (murmur2(kb) & 0x7fffffff) % n
    except Exception:
        _hash = lambda kb, n: zlib.crc32(kb) % n
    _LOG, _OFF = {}, {}
    TopicPartition = namedtuple("TopicPartition", "topic partition")
    _Meta = namedtuple("RecordMetadata", "topic partition offset")
    _Rec = namedtuple("ConsumerRecord", "topic partition offset timestamp key value")
    class TopicAlreadyExistsError(Exception): pass
    class NewTopic:
        def __init__(self, name, num_partitions=1, replication_factor=1): self.name, self.num_partitions = name, num_partitions
    class KafkaAdminClient:
        def __init__(self, **kw): pass
        def create_topics(self, topics):
            for t in topics:
                if t.name in _LOG: raise TopicAlreadyExistsError(t.name)
                _LOG[t.name] = [[] for _ in range(t.num_partitions)]
        def delete_topics(self, names):
            for n in names: _LOG.pop(n, None)
        def list_topics(self): return list(_LOG)
        def describe_topics(self, names):
            return [{"topic": n, "partitions": [{"partition": i, "leader": 1, "replicas": [1], "isr": [1]} for i in range(len(_LOG[n]))]} for n in names]
    class _Future:
        def __init__(self, meta): self.meta = meta
        def get(self, timeout=None): return self.meta
    class KafkaProducer:
        def __init__(self, key_serializer=None, value_serializer=None, **kw): self.ks, self.vs = key_serializer, value_serializer
        def send(self, topic, value=None, key=None):
            kb = self.ks(key) if key is not None and self.ks else key
            parts = _LOG[topic]; p = _hash(kb, len(parts)) if kb is not None else random.randrange(len(parts))
            parts[p].append((time.time() * 1000, kb, self.vs(value) if self.vs else value))
            return _Future(_Meta(topic, p, len(parts[p]) - 1))
        def flush(self): pass
        def close(self): pass
    class KafkaConsumer:
        def __init__(self, *topics, group_id=None, value_deserializer=None, **kw):
            self.topics, self.gid, self.vd = topics, group_id, value_deserializer
        def poll(self, timeout_ms=0):
            out = {}
            for t in self.topics:
                for p, log in enumerate(_LOG[t]):
                    off = _OFF.get((self.gid, t, p), 0)
                    if off < len(log):
                        out[TopicPartition(t, p)] = [_Rec(t, p, o, log[o][0], log[o][1], self.vd(log[o][2]) if self.vd else log[o][2]) for o in range(off, len(log))]
                        _OFF[(self.gid, t, p)] = len(log)
            return out
        def assignment(self): return {TopicPartition(t, p) for t in self.topics for p in range(len(_LOG[t]))}
        def commit(self): pass
        def close(self): pass
print("Kafka mode:", KAFKA_MODE)

# ===== 2.3 CREATE THE TOPICS ================================================================
TOPIC_IN, TOPIC_ALERTS = "traffic-sensors", "congestion-alerts"
admin = None
for _ in range(30):                                   # the broker needs a few seconds after its port opens
    try: admin = KafkaAdminClient(bootstrap_servers=BOOT, client_id="bds-admin"); break
    except Exception: time.sleep(2)
stale = [t for t in (TOPIC_IN, TOPIC_ALERTS) if t in set(admin.list_topics())]
if stale:                                             # cell re-run: start again from empty topics
    admin.delete_topics(stale); time.sleep(3)
for name, parts in [(TOPIC_IN, 3), (TOPIC_ALERTS, 1)]:
    for attempt in range(15):
        try: admin.create_topics([NewTopic(name=name, num_partitions=parts, replication_factor=1)]); break
        except TopicAlreadyExistsError: time.sleep(2)  # deletion still in progress
time.sleep(1)
desc = admin.describe_topics([TOPIC_IN, TOPIC_ALERTS])
topics_df = pd.DataFrame([(t["topic"], p["partition"], p["leader"], p["replicas"], p["isr"]) for t in desc for p in t["partitions"]],
                         columns=["topic", "partition", "leader broker", "replicas", "in-sync replicas"]).sort_values(["topic", "partition"])
display(topics_df.reset_index(drop=True))

# ===== 2.4 TASK 2: PRODUCER (simulated junction sensors, morning peak 07:30-10:30) ============
JUNCTIONS = pd.DataFrame([
    # id,   junction,          peak demand (vehicles/min), capacity (vehicles/min), free-flow speed (km/h)
    ("J01", "Silk Board",       132, 120, 45),
    ("J02", "KR Puram",         118, 112, 50),
    ("J03", "Hebbal Flyover",   112, 112, 55),
    ("J04", "Marathahalli",      96, 105, 45),
    ("J05", "Tin Factory",       88, 100, 45),
    ("J06", "MG Road",           76, 100, 40),
    ("J07", "Electronic City",   70, 115, 60),
    ("J08", "Yeshwanthpur",      64, 105, 50),
], columns=["junction_id", "junction", "peak_demand", "capacity", "free_speed"]).set_index("junction_id")
SIM_START, SIM_MINUTES = pd.Timestamp("2026-11-23 07:30"), 180          # one reading per junction per minute
traffic_rng = random.Random(SEED)

def sensor_reading(jid, minute):
    """Demand rises to a peak around 09:00; speed falls sharply as flow approaches capacity."""
    j = JUNCTIONS.loc[jid]
    profile = 0.45 + 0.55 * np.exp(-((minute - 90) / 45) ** 2)
    flow = max(5.0, traffic_rng.gauss(j.peak_demand * profile, 5))
    ratio = flow / j.capacity
    speed = max(4.0, j.free_speed / (1 + 1.2 * ratio ** 8) + traffic_rng.gauss(0, 1.5))   # volume-delay curve
    return {"sensor_id": f"CAM-{jid}", "junction_id": jid, "junction": j.junction,
            "event_time": (SIM_START + pd.Timedelta(minutes=minute)).strftime("%Y-%m-%dT%H:%M:%S"),
            "vehicle_count": int(round(flow)), "avg_speed_kmph": round(float(speed), 1),
            "occupancy_pct": round(float(min(98.0, 75 * ratio + traffic_rng.gauss(0, 3))), 1)}

events = [sensor_reading(jid, m) for m in range(SIM_MINUTES + 1) for jid in JUNCTIONS.index]   # time-ordered stream
producer = KafkaProducer(bootstrap_servers=BOOT, client_id="junction-sensors", acks="all", linger_ms=5, retries=5,
                         key_serializer=str.encode, value_serializer=lambda v: json.dumps(v).encode())
t0 = time.time()
futures = [producer.send(TOPIC_IN, key=e["junction_id"], value=e) for e in events]
producer.flush(); pub_s = time.time() - t0
meta = [f.get(timeout=10) for f in futures]
partition_of = pd.DataFrame({"junction_id": [e["junction_id"] for e in events], "partition": [m.partition for m in meta]})
print(f"Published {len(events):,} sensor events in {pub_s:.2f} s ({len(events) / pub_s:,.0f} events/s)  [{KAFKA_MODE}]")
print(f"First record -> partition {meta[0].partition}, offset {meta[0].offset}: {events[0]}")
key_map = (partition_of.groupby("junction_id").partition.agg(lambda s: ",".join(map(str, sorted(set(s)))))
           .rename("partition (from key hash)").to_frame().join(JUNCTIONS.junction))
display(key_map[["junction", "partition (from key hash)"]])
display(partition_of.partition.value_counts().sort_index().rename("events").rename_axis("partition").to_frame())
record("Kafka", "events published", len(events)); record("Kafka", "producer events/s", round(len(events) / pub_s))

# ===== 2.5 TASKS 3-4: CONSUMER = STATEFUL CONGESTION DETECTOR + ALERT PUBLISHER ==============
SPEED_CONGESTED, COUNT_CONGESTED, SPEED_SLOW, PERSIST = 20, 80, 30, 3   # thresholds + "3 consecutive minutes" rule
display(pd.DataFrame([
    ("CONGESTED", f"avg_speed < {SPEED_CONGESTED} km/h AND vehicle_count >= {COUNT_CONGESTED} vehicles/min"),
    ("SLOW",      f"avg_speed < {SPEED_SLOW} km/h (not congested)"),
    ("FREE",      "otherwise"),
    ("ALERT",     f"CONGESTION_STARTED after {PERSIST} consecutive CONGESTED readings; CONGESTION_CLEARED after {PERSIST} consecutive non-congested readings"),
], columns=["status", "rule"]))

def classify(r):
    if r["avg_speed_kmph"] < SPEED_CONGESTED and r["vehicle_count"] >= COUNT_CONGESTED: return "CONGESTED"
    return "SLOW" if r["avg_speed_kmph"] < SPEED_SLOW else "FREE"

DETECTOR_GROUP = f"congestion-detector-{RUN_ID}"
consumer = KafkaConsumer(TOPIC_IN, bootstrap_servers=BOOT, group_id=DETECTOR_GROUP, client_id="detector-1",
                         auto_offset_reset="earliest", enable_auto_commit=True,
                         value_deserializer=lambda b: json.loads(b.decode()))
alert_producer = KafkaProducer(bootstrap_servers=BOOT, client_id="alert-service", acks="all",
                               key_serializer=str.encode, value_serializer=lambda v: json.dumps(v).encode())
state, statuses, per_partition, alerts_sent = {}, [], {}, 0
t0, deadline = time.time(), time.time() + 90
while len(statuses) < len(events) and time.time() < deadline:
    for tp, records in consumer.poll(timeout_ms=1000).items():
        for rec in records:                              # records of one partition arrive in offset order
            r = rec.value; status = classify(r)
            per_partition[rec.partition] = per_partition.get(rec.partition, 0) + 1
            statuses.append({**r, "status": status, "partition": rec.partition, "offset": rec.offset})
            s = state.setdefault(r["junction_id"], {"congested_run": 0, "clear_run": 0, "open": False})
            if status == "CONGESTED": s["congested_run"] += 1; s["clear_run"] = 0
            else:                     s["clear_run"] += 1;     s["congested_run"] = 0
            alert = None
            if not s["open"] and s["congested_run"] >= PERSIST: s["open"], alert = True, "CONGESTION_STARTED"
            elif s["open"] and s["clear_run"] >= PERSIST:       s["open"], alert = False, "CONGESTION_CLEARED"
            if alert:
                alert_producer.send(TOPIC_ALERTS, key=r["junction_id"], value={
                    "alert": alert, "junction_id": r["junction_id"], "junction": r["junction"], "event_time": r["event_time"],
                    "avg_speed_kmph": r["avg_speed_kmph"], "vehicle_count": r["vehicle_count"],
                    "rule": f"speed<{SPEED_CONGESTED} & count>={COUNT_CONGESTED} for {PERSIST} readings"})
                alerts_sent += 1
consume_s = time.time() - t0
alert_producer.flush(); consumer.commit(); consumer.close()
print(f"Detector processed {len(statuses):,} events in {consume_s:.1f} s and published {alerts_sent} alerts to '{TOPIC_ALERTS}'")
print("Events processed per partition:", dict(sorted(per_partition.items())))

st = pd.DataFrame(statuses)
summary = (st.groupby(["junction_id", "junction"])
             .agg(readings=("status", "size"),
                  congested=("status", lambda s: int((s == "CONGESTED").sum())),
                  slow=("status", lambda s: int((s == "SLOW").sum())),
                  avg_speed_kmph=("avg_speed_kmph", "mean"), min_speed_kmph=("avg_speed_kmph", "min"),
                  peak_vehicles_per_min=("vehicle_count", "max"))
             .assign(congested_pct=lambda d: 100 * d.congested / d.readings)
             .round(1).sort_values("congested_pct", ascending=False).reset_index())
print("\n=== CONGESTION-PRONE JUNCTIONS (share of readings that were congested) ===")
display(summary)
save_table(summary, "kafka_junction_summary")
record("Kafka", "events consumed", len(statuses)); record("Kafka", "alerts published", alerts_sent)
PRONE_PCT = 5                     # a junction is "congestion-prone" if >= 5% of its readings are congested
record("Kafka", f"congestion-prone junctions (>= {PRONE_PCT}% congested)", ", ".join(summary[summary.congested_pct >= PRONE_PCT].junction))

# ===== 2.6 OPERATORS' CONSOLE, OFFSETS / LAG, REPLAY =========================================
ops = KafkaConsumer(TOPIC_ALERTS, bootstrap_servers=BOOT, group_id=f"traffic-operators-{RUN_ID}",
                    auto_offset_reset="earliest", value_deserializer=lambda b: json.loads(b.decode()))
received, deadline = [], time.time() + 60
while len(received) < alerts_sent and time.time() < deadline:
    for tp, recs in ops.poll(timeout_ms=1000).items(): received += [r.value for r in recs]
ops.close()
alerts_df = pd.DataFrame(received).sort_values("event_time").reset_index(drop=True)
print(f"=== OPERATORS' CONSOLE: {len(alerts_df)} alerts received from '{TOPIC_ALERTS}' ===")
display(alerts_df[["event_time", "alert", "junction", "avg_speed_kmph", "vehicle_count"]])

# pair STARTED / CLEARED alerts into congestion episodes
episodes = []
for jn, g in alerts_df.groupby("junction"):
    start = None
    for _, a in g.iterrows():
        if a.alert == "CONGESTION_STARTED": start = a.event_time
        elif start is not None:
            episodes.append((jn, start[11:16], a.event_time[11:16],
                             int((pd.Timestamp(a.event_time) - pd.Timestamp(start)).total_seconds() // 60))); start = None
    if start is not None: episodes.append((jn, start[11:16], "still open", None))
episodes = pd.DataFrame(episodes, columns=["junction", "alert raised", "alert cleared", "minutes"])
print("=== CONGESTION EPISODES ==="); display(episodes)
save_table(alerts_df, "kafka_alerts"); save_table(episodes, "kafka_episodes")
record("Kafka", "congestion episodes", len(episodes))

if BROKER_OK:   # committed offsets of the detector group vs. the end of each partition -> lag
    probe = KafkaConsumer(bootstrap_servers=BOOT)
    tps = [TopicPartition(TOPIC_IN, p) for p in range(3)]
    end = probe.end_offsets(tps); probe.close()
    committed = admin.list_consumer_group_offsets(DETECTOR_GROUP)
    lag = pd.DataFrame([(tp.partition, committed[tp].offset, end[tp], end[tp] - committed[tp].offset) for tp in tps],
                       columns=["partition", "committed offset", "log-end offset", "consumer lag"])
    print(f"=== CONSUMER GROUP '{DETECTOR_GROUP}' OFFSETS ==="); display(lag)
    record("Kafka", "consumer lag after processing", int(lag["consumer lag"].sum()))

replay = KafkaConsumer(TOPIC_IN, bootstrap_servers=BOOT, group_id=f"audit-replay-{RUN_ID}", auto_offset_reset="earliest")
n_replayed, deadline = 0, time.time() + 60
while n_replayed < len(events) and time.time() < deadline:
    n_replayed += sum(len(v) for v in replay.poll(timeout_ms=1000).values())
replay.close()
print(f"Replay: a NEW consumer group re-read {n_replayed:,} of {len(events):,} events from offset 0 -> the log is retained and replayable.")

fig, ax = plt.subplots(1, 2, figsize=(14, 4.6), gridspec_kw={"width_ratios": [1, 1.7]})
s = summary.sort_values("congested_pct")
ax[0].barh(s.junction, s.congested_pct, color=["#E45756" if v >= PRONE_PCT else "#4C78A8" for v in s.congested_pct])
ax[0].set_title(f"% of readings congested (red = congestion-prone, >= {PRONE_PCT}%)"); ax[0].set_xlabel("% of 1-minute readings")
for jid in summary.junction_id[:3]:
    d = st[st.junction_id == jid]
    ax[1].plot(pd.to_datetime(d.event_time), d.avg_speed_kmph, label=d.junction.iloc[0], lw=1.2)
ax[1].axhline(SPEED_CONGESTED, ls="--", color="red", lw=1, label=f"speed threshold ({SPEED_CONGESTED} km/h)")
a = alerts_df[alerts_df.alert == "CONGESTION_STARTED"]
ax[1].scatter(pd.to_datetime(a.event_time), a.avg_speed_kmph, marker="v", s=60, color="black", zorder=5, label="alert raised")
ax[1].xaxis.set_major_formatter(mdates.DateFormatter("%H:%M")); ax[1].set_ylabel("average speed (km/h)")
ax[1].set_title("Speed at the three most congested junctions"); ax[1].legend(fontsize=8)
fig.suptitle("Activity 2: Kafka traffic monitoring", fontweight="bold"); fig.tight_layout()
save_fig(fig, "kafka_traffic"); plt.close(fig)

saved('kafka_')
