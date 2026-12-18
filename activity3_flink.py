"""Activity 3 - Apache Flink: patient vital-sign monitoring (synthetic data, educational only)

Simulates an out-of-order vital-sign stream and runs flink_vitals_job.py on Apache Flink: threshold alerts,
1-minute tumbling windows and 2-minute hopping-window escalations.
Run:  python activity3_flink.py
"""
from common import *

# ===== 3.1 TASK 2: SIMULATE THE PATIENT VITAL-SIGN STREAM (synthetic) ========================
vr = np.random.default_rng(SEED)
PATIENTS = [f"P{i:02d}" for i in range(1, 9)]
T0, STEP_S, N_STEPS = pd.Timestamp("2026-11-23 10:00:00"), 2, 300        # one reading per patient every 2 s for 10 min
base = pd.DataFrame({"hr": vr.uniform(66, 88, 8), "spo2": vr.uniform(96.5, 98.5, 8), "temp": vr.uniform(36.5, 37.0, 8)}, index=PATIENTS)
rows = []
for k in range(N_STEPS):
    t = T0 + pd.Timedelta(seconds=k * STEP_S)
    for p in PATIENTS:
        b = base.loc[p]
        rows.append([p, t, b.hr + vr.normal(0, 3), b.spo2 + vr.normal(0, 0.6), b.temp + vr.normal(0, 0.05)])
v = pd.DataFrame(rows, columns=["patient_id", "event_time", "heart_rate", "spo2", "temp_c"])

def episode(p, start_s, end_s, col, make):
    """Inject a synthetic clinical episode for one patient between start_s and end_s (seconds after T0)."""
    m = (v.patient_id == p) & (v.event_time >= T0 + pd.Timedelta(seconds=start_s)) & (v.event_time < T0 + pd.Timedelta(seconds=end_s))
    v.loc[m, col] = make(int(m.sum()))
episode("P07",  90, 150, "heart_rate", lambda n: vr.uniform(124, 142, n))                          # tachycardia, 1 min
episode("P03", 180, 270, "spo2",       lambda n: vr.uniform(85.5, 91.4, n))                        # desaturation, 1.5 min
episode("P05", 300, 540, "temp_c",     lambda n: np.linspace(38.1, 39.2, n) + vr.normal(0, .05, n))  # fever, 4 min
episode("P02", 420, 460, "heart_rate", lambda n: vr.uniform(42, 49, n))                            # bradycardia, 40 s
glitch = vr.random(len(v)) < 0.004                                                                 # isolated sensor artefacts
v.loc[glitch, "heart_rate"] += 45
v["heart_rate"] = v.heart_rate.round().astype(int)
v["spo2"] = v.spo2.clip(upper=100).round().astype(int)
v["temp_c"] = v.temp_c.round(2)
v["device_id"] = "MON-" + v.patient_id.str[1:]
v["arrival"] = v.event_time + pd.to_timedelta(vr.uniform(0, 3, len(v)), unit="s")               # network delay of 0-3 s
v = v.sort_values("arrival", ignore_index=True)                                                    # the order Flink receives them

FLINK_DIR = f"{WORK}/flink"; os.makedirs(FLINK_DIR, exist_ok=True)
VITALS_CSV = f"{FLINK_DIR}/vitals_stream.csv"
(v[["patient_id", "device_id", "event_time", "heart_rate", "spo2", "temp_c"]]
   .assign(event_time=v.event_time.dt.strftime("%Y-%m-%d %H:%M:%S.000"))
   .to_csv(VITALS_CSV, header=False, index=False))
late = int((v.event_time.diff().dt.total_seconds() < 0).sum())
print(f"{len(v):,} readings from {len(PATIENTS)} patients ({T0:%H:%M:%S} to {v.event_time.max():%H:%M:%S}); "
      f"{late:,} arrive out of event-time order; {int(glitch.sum())} single-reading sensor glitches injected")
display(v.drop(columns="arrival").head(8))
record("Flink", "readings in stream", len(v)); record("Flink", "out-of-order arrivals", late)

# ===== 3.2 TASKS 3-4: RUN THE FLINK JOB (isolated Python env; pandas fallback only if Flink cannot run) =====
FLINK_REAL = False
FLINK_OUT = f"{FLINK_DIR}/out"; shutil.rmtree(FLINK_OUT, ignore_errors=True)
try:
    py = f"{WORK}/flinkenv/bin/python"
    if not os.path.exists(py):
        print("Creating an isolated Python 3.12 environment with apache-flink (first run only, about 2-4 minutes)...")
        subprocess.run([sys.executable, "-m", "uv", "venv", "-q", "--python", "3.12", f"{WORK}/flinkenv"], check=True)
        with open(f"{WORK}/build-constraints.txt", "w") as f:
            f.write("setuptools<81\n")    # a few old pure-Python dependencies (crcmod, dill) still need pkg_resources to build
        subprocess.run([sys.executable, "-m", "uv", "pip", "install", "-q", "--python", py,
                        "--build-constraints", f"{WORK}/build-constraints.txt", "apache-flink==2.3.0"], check=True)
    t = time.time()
    r = subprocess.run([py, os.path.join(CODE_DIR, "flink_vitals_job.py"), VITALS_CSV, FLINK_OUT], capture_output=True, text=True,
                       timeout=900, env=dict(os.environ, JAVA_HOME=JAVA_HOME))
    print("\n".join(l for l in r.stdout.splitlines() if l.startswith("[flink]")))
    if r.returncode != 0: raise RuntimeError(r.stderr[-2500:])
    FLINK_REAL = True
    print(f"Flink job finished in {time.time() - t:.0f} s")
except Exception as e:
    print("Real Flink could not run here ->", type(e).__name__, str(e)[:600])

if not FLINK_REAL:
    print("\n*** FALLBACK: the same three queries evaluated with pandas. This is a SIMULATION, not Flink. Say so in the demo. ***\n")
    os.makedirs(FLINK_OUT, exist_ok=True)
    ab = (v.spo2 < 92) | (v.heart_rate > 120) | (v.heart_rate < 50) | (v.temp_c >= 38.0) | (v.temp_c < 35.0)
    a = v[ab].copy()
    a["alert_type"] = np.select([a.spo2 < 92, a.heart_rate > 120, a.heart_rate < 50, a.temp_c >= 38.0],
                                ["LOW_SPO2", "HIGH_HEART_RATE", "LOW_HEART_RATE", "FEVER"], "LOW_TEMPERATURE")
    a["severity"] = np.where((a.spo2 < 88) | (a.heart_rate > 140) | (a.heart_rate < 45) | (a.temp_c >= 39.0), "HIGH", "MEDIUM")
    a.assign(event_time=a.event_time.dt.strftime("%Y-%m-%d %H:%M:%S.000"))[
        ["patient_id", "device_id", "event_time", "heart_rate", "spo2", "temp_c", "alert_type", "severity"]].to_csv(f"{FLINK_OUT}/alerts.csv", index=False)
    vv = v.assign(abnormal=ab.astype(int), window_start=v.event_time.dt.floor("1min"))
    w = (vv.groupby(["patient_id", "window_start"]).agg(readings=("spo2", "size"), avg_hr=("heart_rate", "mean"),
          min_hr=("heart_rate", "min"), max_hr=("heart_rate", "max"), min_spo2=("spo2", "min"), max_temp=("temp_c", "max"),
          abnormal_readings=("abnormal", "sum")).reset_index().round(2))
    w.insert(2, "window_end", w.window_start + pd.Timedelta(minutes=1))
    w.to_csv(f"{FLINK_OUT}/window_1min.csv", index=False)
    hop = []
    for s in pd.date_range(T0 - pd.Timedelta(seconds=90), v.event_time.max(), freq="30s"):
        g = vv[(vv.event_time >= s) & (vv.event_time < s + pd.Timedelta(minutes=2))].groupby("patient_id").agg(
            readings=("abnormal", "size"), abnormal_readings=("abnormal", "sum")).reset_index()
        hop.append(g.assign(window_start=s, window_end=s + pd.Timedelta(minutes=2)))
    hop = pd.concat(hop)
    hop[hop.abnormal_readings >= 15][["patient_id", "window_start", "window_end", "readings", "abnormal_readings"]].to_csv(f"{FLINK_OUT}/escalations.csv", index=False)
print("Ran on REAL Apache Flink:", FLINK_REAL)

# ===== 3.3 RESULTS: ALERT RECORDS, WINDOW SUMMARIES, ESCALATIONS =============================
alerts_v = pd.read_csv(f"{FLINK_OUT}/alerts.csv").sort_values(["event_time", "patient_id"], ignore_index=True)
win = pd.read_csv(f"{FLINK_OUT}/window_1min.csv").sort_values(["window_start", "patient_id"], ignore_index=True)
esc = pd.read_csv(f"{FLINK_OUT}/escalations.csv").sort_values(["patient_id", "window_start"], ignore_index=True)
for df_ in (alerts_v, win, esc):
    for c in ("event_time", "window_start", "window_end"):
        if c in df_: df_[c] = df_[c].astype(str).str[:19]

print(f"=== (a) THRESHOLD ALERTS: {len(alerts_v)} alert records (first 10) ===")
display(alerts_v.head(10))
by_type = alerts_v.pivot_table(index="patient_id", columns="alert_type", values="device_id", aggfunc="count", fill_value=0)
by_type["total"] = by_type.sum(axis=1); display(by_type)

print("=== (b) 1-MINUTE TUMBLING-WINDOW SUMMARY (windows that contain abnormal readings) ===")
display(win[win.abnormal_readings > 0].reset_index(drop=True))

# (c) merge overlapping 2-minute escalation windows into one episode per patient
episodes_v = []
for p, g in esc.groupby("patient_id"):
    g = g.sort_values("window_start"); start, end, peak, prev = None, None, 0, None
    for _, r in g.iterrows():
        ws = pd.Timestamp(r.window_start)
        if prev is not None and ws - prev > pd.Timedelta(seconds=30):
            episodes_v.append((p, start, end, peak)); start = None
        if start is None: start, peak = r.window_start, 0
        end, peak, prev = r.window_end, max(peak, r.abnormal_readings), ws
    episodes_v.append((p, start, end, peak))
episodes_v = pd.DataFrame(episodes_v, columns=["patient_id", "first window start", "last window end", "max abnormal readings in 2 min"])
types = alerts_v.groupby("patient_id").alert_type.agg(lambda s: s.value_counts().index[0])
episodes_v["main alert type"] = episodes_v.patient_id.map(types)
print("=== (c) ESCALATIONS: SUSTAINED ABNORMALITY (>= 15 abnormal readings in a 2-minute hopping window) ===")
display(episodes_v)
transient = sorted(set(alerts_v.patient_id) - set(episodes_v.patient_id))
print(f"Patients with only isolated, transient alerts (sensor glitches, not escalated): {transient}")
for name, df_ in (("flink_alerts", alerts_v), ("flink_window_1min", win), ("flink_escalation_episodes", episodes_v)):
    save_table(df_, name)

# ---- chart: the four synthetic episodes + heat-map of abnormal readings per minute ----
vt = v.sort_values("event_time")
fig = plt.figure(figsize=(15, 7.5)); gs = fig.add_gridspec(2, 4, height_ratios=[1, 1.1])
panels = [("P07", "heart_rate", "Heart rate (bpm)", [120], "P07 tachycardia"), ("P03", "spo2", "SpO2 (%)", [92], "P03 desaturation"),
          ("P05", "temp_c", "Temperature (°C)", [38.0], "P05 fever"), ("P02", "heart_rate", "Heart rate (bpm)", [50], "P02 bradycardia")]
for i, (p, col, label, lines, title) in enumerate(panels):
    ax = fig.add_subplot(gs[0, i]); d = vt[vt.patient_id == p]
    ax.plot(d.event_time, d[col], lw=0.8, color="#4C78A8")
    for y in lines: ax.axhline(y, ls="--", color="red", lw=1)
    al = alerts_v[alerts_v.patient_id == p]; ap = d[d.event_time.astype(str).str[:19].isin(set(al.event_time))]
    ax.scatter(ap.event_time, ap[col], s=8, color="#E45756", zorder=3, label="flagged")
    ax.set_title(title); ax.set_ylabel(label); ax.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M")); ax.tick_params(axis="x", rotation=45)
ax = fig.add_subplot(gs[1, :])
hm = win.pivot_table(index="patient_id", columns="window_start", values="abnormal_readings", fill_value=0)
im = ax.imshow(hm.values, aspect="auto", cmap="Reds")
ax.set_yticks(range(len(hm.index))); ax.set_yticklabels(hm.index)
ax.set_xticks(range(len(hm.columns))); ax.set_xticklabels([c[11:16] for c in hm.columns])
for (i, j), val in np.ndenumerate(hm.values):
    if val: ax.text(j, i, int(val), ha="center", va="center", fontsize=8)
ax.set_title("Abnormal readings per patient per 1-minute tumbling window (Flink output)"); ax.grid(False)
fig.colorbar(im, ax=ax, fraction=0.02)
fig.suptitle("Activity 3: Flink stream processing of synthetic vital signs (educational, not clinical)", fontweight="bold")
fig.tight_layout(); save_fig(fig, "flink_vitals"); plt.close(fig)

record("Flink", "ran on real Flink", FLINK_REAL); record("Flink", "alert records", len(alerts_v))
record("Flink", "1-min windows", len(win)); record("Flink", "escalated patients", ", ".join(episodes_v.patient_id))
record("Flink", "transient-only patients", ", ".join(transient) or "none")

saved('flink_')
