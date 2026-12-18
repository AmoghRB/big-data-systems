"""Shared settings and helpers for the five Big Data Systems (24CI51) activities.

Data, Kafka, MongoDB and the Flink environment live in ~/bds_work (set BDS_WORK to change it).
Charts and result tables are written to Code/outputs/.
Stop the background Kafka broker and MongoDB server with:  python common.py --stop
"""
import os, sys
_VENV_PY = os.path.join(os.environ.get("BDS_WORK") or os.path.expanduser("~/bds_work"), "venv", "bin", "python")
if os.path.exists(_VENV_PY) and os.path.realpath(sys.prefix) != os.path.realpath(os.path.dirname(os.path.dirname(_VENV_PY))) and not os.environ.get("BDS_REEXEC"):
    os.environ["BDS_REEXEC"] = "1"          # run with the project's Python (it has pyspark, kafka, pymongo ...)
    os.execv(_VENV_PY, [_VENV_PY] + sys.argv)
import urllib.request, tarfile
# ===== 0.2 COMMON IMPORTS, PATHS AND HELPERS =================================================
import os, sys, json, time, random, socket, shutil, glob, platform, subprocess, warnings
import importlib.metadata as md
warnings.filterwarnings("ignore")
import numpy as np, pandas as pd
import matplotlib
matplotlib.use("Agg")                         # charts are saved as PNG files
import matplotlib.pyplot as plt
import matplotlib.dates as mdates

IN_COLAB = "google.colab" in sys.modules
STUDENT = {"name": "Amogh Rajeev Balla", "course": "24CI51 Big Data Systems"}
SEED = 14                                     # fixed seed -> identical data and results on every run
random.seed(SEED); np.random.seed(SEED)
RUN_ID = time.strftime("%Y%m%d-%H%M%S")       # gives each run fresh Kafka consumer-group names

WORK = os.environ.get("BDS_WORK") or ("/content/bds" if IN_COLAB else os.path.expanduser("~/bds_work"))
CODE_DIR = os.path.dirname(os.path.abspath(__file__))
ASSETS = os.path.join(CODE_DIR, "outputs")   # every chart / result table is saved here
os.makedirs(ASSETS, exist_ok=True)
os.chdir(WORK)

def find_java_home():
    """Return the home of a JDK 17 or 21 (Spark 4 and Flink 2 need Java 17+; Kafka 3.9 runs on 17/21)."""
    candidates = [os.environ["JAVA_HOME"]] if os.environ.get("JAVA_HOME") else []
    for pattern in ("/usr/lib/jvm/java-17-openjdk*", "/usr/lib/jvm/java-21-openjdk*",                 # Colab / Ubuntu
                    "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home",                  # macOS Homebrew
                    "/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home",
                    "/usr/local/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home",
                    "/Library/Java/JavaVirtualMachines/*17*/Contents/Home",
                    "/Library/Java/JavaVirtualMachines/*21*/Contents/Home"):
        candidates += sorted(glob.glob(pattern))
    for home in candidates:
        java = os.path.join(home, "bin", "java")
        if os.path.exists(java):
            out = subprocess.run([java, "-version"], capture_output=True, text=True).stderr
            major = out.split('"')[1].split(".")[0] if '"' in out else ""
            if major in ("17", "21"):
                return home
    return ""

JAVA_HOME = find_java_home()
if JAVA_HOME:
    os.environ["JAVA_HOME"] = JAVA_HOME
    os.environ["PATH"] = os.path.join(JAVA_HOME, "bin") + os.pathsep + os.environ["PATH"]

def port_open(port, host="127.0.0.1"):
    with socket.socket() as s:
        s.settimeout(1)
        return s.connect_ex((host, port)) == 0

def wait_for_port(port, timeout=90, proc=None):
    """Wait until a server listens on `port`; stop early if its process has died."""
    t0 = time.time()
    while time.time() - t0 < timeout:
        if port_open(port): return True
        if proc is not None and proc.poll() is not None: return False
        time.sleep(1)
    return port_open(port)

os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")      # no hostname warning on a laptop
LOG4J = os.path.join(WORK, "log4j2-quiet.properties")       # only errors from Spark's JVM, so results stay readable
with open(LOG4J, "w") as f:
    f.write("rootLogger.level = error\nrootLogger.appenderRef.stdout.ref = console\n"
            "appender.console.type = Console\nappender.console.name = console\n"
            "appender.console.layout.type = PatternLayout\nappender.console.layout.pattern = %m%n\n"
            "logger.hive.name = org.apache.hadoop.hive\nlogger.hive.level = fatal\n"
            "logger.dn.name = DataNucleus\nlogger.dn.level = fatal\n"
            "logger.dn2.name = org.datanucleus\nlogger.dn2.level = fatal\n")

_spark = None
def get_spark():
    """One SparkSession with Hive support, shared by Activity 1 (Hive) and Activity 5 (log analytics)."""
    global _spark
    if _spark is None:
        from pyspark.sql import SparkSession
        _spark = (SparkSession.builder.master("local[*]").appName("BDS-24CI51-activities")
                  .config("spark.sql.warehouse.dir", f"{WORK}/hive_warehouse")            # managed Hive tables live here
                  .config("spark.driver.extraJavaOptions", f"-Dderby.system.home={WORK} -Dlog4j2.configurationFile={LOG4J}")  # embedded Hive metastore (Derby)
                  .config("spark.sql.session.timeZone", "Asia/Kolkata")                    # all timestamps are IST
                  .config("spark.sql.ansi.enabled", "false")      # malformed log fields become NULL instead of failing the job
                  .config("spark.sql.shuffle.partitions", "8")
                  .config("spark.driver.memory", "3g")
                  .config("spark.ui.showConsoleProgress", "false")
                  .enableHiveSupport().getOrCreate())
        _spark.sparkContext.setLogLevel("ERROR")
    return _spark

def sql(query, show=True, n=20):
    """Run a (Hive)SQL query on Spark and return the (small, aggregated) result as pandas."""
    pdf = get_spark().sql(query).toPandas()
    if show: display(pdf.head(n))
    return pdf

def save_fig(fig, name):
    path = os.path.join(ASSETS, f"{name}.png"); fig.savefig(path, dpi=170, bbox_inches="tight"); return path

def save_table(df, name):
    path = os.path.join(ASSETS, f"{name}.csv"); df.to_csv(path, index=False); return path

RESULTS_FILE = os.path.join(ASSETS, "results_summary.json")
def record(activity, metric, value):
    """Store a key result in outputs/results_summary.json."""
    data = json.load(open(RESULTS_FILE)) if os.path.exists(RESULTS_FILE) else {}
    data.setdefault(activity, {})[metric] = value
    with open(RESULTS_FILE, "w") as f:
        json.dump(data, f, indent=2, default=str)

plt.rcParams.update({"figure.dpi": 110, "axes.spines.top": False, "axes.spines.right": False,
                     "axes.grid": True, "grid.alpha": 0.3, "font.size": 9})
pd.set_option("display.width", 180); pd.set_option("display.max_columns", 30)


def display(obj):
    """Print a table (pandas DataFrame) or any value to the terminal."""
    print(obj.to_string() if hasattr(obj, "to_string") else obj)
    print()

def saved(prefix):
    """List the output files an activity produced."""
    files = sorted(f for f in os.listdir(ASSETS) if f.startswith(prefix))
    print("Outputs saved in Code/outputs/:", ", ".join(files))

pd.set_option("display.width", 220); pd.set_option("display.max_columns", 30); pd.set_option("display.max_colwidth", 70)
if not JAVA_HOME:
    sys.exit("No JDK 17/21 found (macOS: brew install openjdk@17).")

if __name__ == "__main__" and "--stop" in sys.argv:
    kafka = sorted(glob.glob(f"{WORK}/kafka_2.13-*/bin/kafka-server-stop.sh"))
    if kafka and port_open(9092):
        subprocess.run([kafka[-1]], capture_output=True); print("Kafka broker stopped")
    if port_open(27017):
        from pymongo import MongoClient
        try: MongoClient("mongodb://127.0.0.1:27017", serverSelectionTimeoutMS=3000).admin.command("shutdown")
        except Exception: pass
        print("MongoDB stopped")
