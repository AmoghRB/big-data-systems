"""Activity 4 - MongoDB: e-commerce product catalogue

Starts MongoDB, stores 20,000 validated product documents, runs CRUD/search/aggregation, measures the
effect of a compound index (explain) and compares the document model with a relational design.
Run:  python activity4_mongodb.py
"""
from common import *

# ===== 4.1 START MONGODB (real mongod if it can be downloaded, else mongomock) ===============
MONGO_VERSION = "7.0.14"
def mongo_download_url():
    sysname, arch = platform.system(), platform.machine().lower()
    if sysname == "Linux" and arch in ("x86_64", "amd64"):           # Google Colab = Ubuntu 22.04 x86_64
        return f"https://fastdl.mongodb.org/linux/mongodb-linux-x86_64-ubuntu2204-{MONGO_VERSION}.tgz"
    if sysname == "Darwin":
        return f"https://fastdl.mongodb.org/osx/mongodb-macos-{'arm64' if arch == 'arm64' else 'x86_64'}-{MONGO_VERSION}.tgz"
    return None

USING_REAL = False
try:
    from pymongo import MongoClient
    if not port_open(27017):
        found = glob.glob(f"{WORK}/mongodb-*/bin/mongod")
        if not found:
            url = mongo_download_url(); assert url, "no MongoDB build for this platform"
            print("downloading", url); urllib.request.urlretrieve(url, f"{WORK}/mongo.tgz")
            with tarfile.open(f"{WORK}/mongo.tgz") as tf: tf.extractall(WORK)
            found = glob.glob(f"{WORK}/mongodb-*/bin/mongod")
        dbpath = f"{WORK}/mongo-data"; shutil.rmtree(dbpath, ignore_errors=True); os.makedirs(dbpath)
        subprocess.run([found[0], "--dbpath", dbpath, "--bind_ip", "127.0.0.1", "--port", "27017",
                        "--wiredTigerCacheSizeGB", "0.5", "--fork", "--logpath", f"{WORK}/mongod.log"],
                       check=True, capture_output=True, timeout=90)
        wait_for_port(27017, 30)
    client = MongoClient("mongodb://127.0.0.1:27017", serverSelectionTimeoutMS=5000)
    client.admin.command("ping"); USING_REAL = True
    print(f"REAL MongoDB server {client.server_info()['version']} running on 127.0.0.1:27017")
except Exception as e:
    import mongomock
    client = mongomock.MongoClient()
    print(f"Real mongod unavailable ({type(e).__name__}: {str(e)[:120]}) -> using mongomock "
          "(same pymongo API, in-memory, no query planner). Say so in the demo.")
db = client["ecommerce"]

# ===== 4.2 TASK 2: DESIGN THE PRODUCT CATALOGUE (flexible, embedded documents) ===============
from datetime import datetime, timedelta
from pymongo.errors import WriteError
pr = random.Random(SEED)
CATS = {
    "Mobiles":  {"brands": ["Samsung", "Apple", "OnePlus", "Xiaomi", "Realme"], "price": (7000, 140000), "noun": "Phone",
                 "specs": lambda: {"ram_gb": pr.choice([4, 6, 8, 12, 16]), "storage_gb": pr.choice([64, 128, 256, 512]),
                                   "battery_mah": pr.choice([4000, 4500, 5000, 6000]), "display_in": round(pr.uniform(6.1, 6.9), 1),
                                   "network": pr.choice(["4G", "5G", "5G"])}},
    "Laptops":  {"brands": ["HP", "Dell", "Lenovo", "Apple", "Asus"], "price": (28000, 220000), "noun": "Laptop",
                 "specs": lambda: {"cpu": pr.choice(["Intel i5", "Intel i7", "Ryzen 5", "Ryzen 7", "Apple M3"]),
                                   "ram_gb": pr.choice([8, 16, 32]), "ssd_gb": pr.choice([256, 512, 1024]),
                                   "display_in": pr.choice([13.3, 14.0, 15.6, 16.0]), "weight_kg": round(pr.uniform(1.1, 2.4), 2)}},
    "Audio":    {"brands": ["boAt", "Sony", "JBL", "Philips"], "price": (700, 30000), "noun": "Audio",
                 "specs": lambda: {"type": pr.choice(["earbuds", "headphones", "speaker", "soundbar"]),
                                   "battery_hrs": pr.choice([8, 20, 30, 40, 60]), "bluetooth": pr.choice(["5.0", "5.3"]),
                                   "anc": pr.random() < 0.4}},
    "Footwear": {"brands": ["Nike", "Puma", "Adidas", "Bata"], "price": (800, 15000), "noun": "Shoes",
                 "specs": lambda: {"sizes_uk": sorted(pr.sample(range(5, 12), 4)), "material": pr.choice(["mesh", "leather", "canvas", "synthetic"]),
                                   "gender": pr.choice(["men", "women", "unisex"])}},
    "Kitchen":  {"brands": ["Prestige", "Philips", "Pigeon", "Bajaj"], "price": (500, 25000), "noun": "Appliance",
                 "specs": lambda: {"appliance": pr.choice(["mixer grinder", "induction cooktop", "air fryer", "kettle", "pressure cooker"]),
                                   "capacity_l": round(pr.uniform(0.5, 6), 1), "wattage": pr.choice([750, 1000, 1200, 1500, 2000]),
                                   "warranty_yrs": pr.choice([1, 2, 5])}},
    "Books":    {"brands": ["Penguin", "HarperCollins", "Wiley", "O'Reilly"], "price": (199, 3500), "noun": "Book",
                 "specs": lambda: {"author": pr.choice(["R. K. Narayan", "Sudha Murty", "Tom White", "Martin Kleppmann", "Seema Acharya"]),
                                   "pages": pr.randint(120, 900), "language": pr.choice(["English", "Kannada", "Hindi"]),
                                   "format": pr.choice(["paperback", "hardcover"])}},
}
N_PRODUCTS = 20_000
def make_product(i):
    cat = pr.choice(list(CATS)); c = CATS[cat]; brand = pr.choice(c["brands"])
    price = int(round(pr.uniform(*c["price"]) / 10) * 10 - 1)                          # Rs ...9 style price
    return {"sku": f"{cat[:3].upper()}-{i:06d}",
            "name": f"{brand} {c['noun']} {pr.choice(['Lite', 'Pro', 'Max', 'Neo', 'Plus', 'Air'])} {i % 97}",
            "brand": brand, "category": cat, "price": price, "mrp": int(price * pr.uniform(1.05, 1.4)),
            "specs": c["specs"](),                                                     # category-specific attributes
            "rating": {"avg": round(pr.uniform(2.8, 4.9), 1), "count": pr.randint(0, 5000)},
            "reviews": [{"user": f"u{pr.randint(1, 99999)}", "stars": pr.randint(1, 5)} for _ in range(pr.randint(0, 3))],
            "stock": {"qty": pr.choice([0] * 3 + list(range(1, 200))), "warehouse": pr.choice(["BLR-1", "BLR-2", "MUM-1", "DEL-1"])},
            "is_active": pr.random() > 0.02,                                           # about 2% discontinued
            "added_on": datetime(2025, 1, 1) + timedelta(days=pr.randint(0, 690))}
docs = [make_product(i) for i in range(1, N_PRODUCTS + 1)]

db.drop_collection("products")
validator = {"$jsonSchema": {"bsonType": "object", "required": ["sku", "name", "category", "price", "stock"],
             "properties": {"sku": {"bsonType": "string"}, "category": {"bsonType": "string"},
                            "price": {"bsonType": ["int", "long", "double"], "minimum": 0},
                            "stock": {"bsonType": "object", "required": ["qty"],
                                      "properties": {"qty": {"bsonType": ["int", "long"], "minimum": 0}}}}}}
if USING_REAL:
    db.create_collection("products", validator=validator, validationLevel="strict")
products = db["products"]
products.create_index("sku", unique=True)
t = time.time(); products.insert_many(docs, ordered=False); insert_s = time.time() - t
print(f"Inserted {products.count_documents({}):,} product documents in {insert_s:.2f} s ({N_PRODUCTS / insert_s:,.0f} docs/s)")

print("\nTwo documents from the SAME collection with DIFFERENT structures (schema flexibility):")
for cat in ("Mobiles", "Books"):
    print(json.dumps(products.find_one({"category": cat}, {"_id": 0}), default=str, indent=1))
spec_fields = pd.DataFrame([(c, ", ".join(CATS[c]["specs"]().keys())) for c in CATS], columns=["category", "fields inside 'specs'"])
display(spec_fields)

if USING_REAL:
    try:
        products.insert_one({"sku": "BAD-000001", "name": "Broken row", "category": "Toys", "price": -5, "stock": {"qty": 1}})
    except WriteError as e:
        print("Invalid document (price = -5) REJECTED by the $jsonSchema validator ->", e.details.get("errmsg"))
record("MongoDB", "real server", USING_REAL); record("MongoDB", "documents inserted", N_PRODUCTS)
record("MongoDB", "insert docs/s", round(N_PRODUCTS / insert_s))

# ===== 4.3 TASK 3: CRUD, SEARCHES, STOCK UPDATES, DELETES, AGGREGATION =======================
flat = lambda cursor: pd.json_normalize(list(cursor))

q_mob = {"category": "Mobiles", "price": {"$gte": 15000, "$lte": 25000}, "specs.ram_gb": {"$gte": 8},
         "specs.network": "5G", "stock.qty": {"$gt": 0}}
n_mob = products.count_documents(q_mob)
print(f"[READ] Mobiles Rs 15,000-25,000, >= 8 GB RAM, 5G, in stock: {n_mob} matches (top 5 by rating)")
display(flat(products.find(q_mob, {"_id": 0, "sku": 1, "name": 1, "price": 1, "specs.ram_gb": 1, "rating.avg": 1})
             .sort([("rating.avg", -1), ("price", 1)]).limit(5)))
q_lap = {"category": "Laptops", "specs.ssd_gb": {"$gte": 512}, "price": {"$lte": 60000}}
q_shoe = {"category": "Footwear", "specs.sizes_uk": 9, "specs.gender": {"$in": ["men", "unisex"]}}   # array membership
print(f"[READ] Laptops <= Rs 60,000 with >= 512 GB SSD: {products.count_documents(q_lap)} | "
      f"Footwear in UK size 9 for men/unisex: {products.count_documents(q_shoe)}")

# UPDATE 1: a sale of 2 units, atomic and safe against overselling (the filter checks the stock first)
sku = products.find_one({"stock.qty": {"$gte": 5}, "category": "Audio"})["sku"]
before = products.find_one({"sku": sku})["stock"]["qty"]
u1 = products.update_one({"sku": sku, "stock.qty": {"$gte": 2}}, {"$inc": {"stock.qty": -2}, "$set": {"last_sold_at": datetime(2026, 11, 22, 10, 30)}})
u2 = products.update_one({"sku": sku, "stock.qty": {"$gte": 10_000}}, {"$inc": {"stock.qty": -10_000}})
print(f"\n[UPDATE] sale of 2 x {sku}: stock {before} -> {products.find_one({'sku': sku})['stock']['qty']} (modified {u1.modified_count}); "
      f"attempt to sell 10,000 units modified {u2.modified_count} documents (no overselling)")
# UPDATE 2: new review -> keep only the 3 latest embedded reviews and bump the review count
products.update_one({"sku": sku}, {"$push": {"reviews": {"$each": [{"user": "u_demo", "stars": 5}], "$slice": -3}},
                                   "$inc": {"rating.count": 1}})
print(f"[UPDATE] latest reviews of {sku}:", products.find_one({"sku": sku}, {"_id": 0, "reviews": 1})["reviews"])
# UPDATE 3: restock low-stock active items; UPDATE 4: 10% price drop on one brand
low = products.update_many({"stock.qty": {"$lt": 5}, "is_active": True}, {"$inc": {"stock.qty": 50}, "$set": {"restocked": True}})
sale = products.update_many({"category": "Audio", "brand": "boAt"}, {"$mul": {"price": 0.9}, "$set": {"on_sale": True}})
print(f"[UPDATE] restocked {low.modified_count} low-stock products (+50 units each); 10% price drop on {sale.modified_count} boAt audio products")
# DELETE: remove discontinued products
n_before = products.count_documents({})
deleted = products.delete_many({"is_active": False}).deleted_count
print(f"[DELETE] {deleted} discontinued products removed | {n_before:,} -> {products.count_documents({}):,} documents")

# AGGREGATION PIPELINE: catalogue overview per category
cat_summary = pd.DataFrame(list(products.aggregate([
    {"$group": {"_id": "$category", "products": {"$sum": 1}, "avg_price_rs": {"$avg": "$price"},
                "avg_rating": {"$avg": "$rating.avg"}, "units_in_stock": {"$sum": "$stock.qty"},
                "stock_value_rs": {"$sum": {"$multiply": ["$price", "$stock.qty"]}}}},
    {"$sort": {"stock_value_rs": -1}}]))).rename(columns={"_id": "category"})
cat_summary["stock_value_rs_crore"] = (cat_summary.pop("stock_value_rs") / 1e7).round(2)    # 1 crore = 10 million
cat_summary = cat_summary.round(1)
print("\n[AGGREGATE] catalogue summary per category"); display(cat_summary)
try:
    bands = pd.DataFrame(list(products.aggregate([
        {"$match": {"category": "Mobiles"}},
        {"$bucket": {"groupBy": "$price", "boundaries": [0, 10000, 20000, 40000, 80000, 200000], "default": "other",
                     "output": {"products": {"$sum": 1}, "avg_rating": {"$avg": "$rating.avg"}}}}]))).rename(columns={"_id": "price band from (Rs)"}).round(2)
    print("[AGGREGATE] mobile phones per price band ($bucket)"); display(bands)
except Exception as e:
    print("$bucket not supported by this backend:", type(e).__name__)
save_table(cat_summary, "mongo_category_summary")
record("MongoDB", "discontinued deleted", deleted); record("MongoDB", "budget 5G mobiles found", n_mob)

# ===== 4.4 INDEXING AND MEASURED QUERY PERFORMANCE ==========================================
FILTER, SORT = {"category": "Laptops", "brand": "Lenovo", "price": {"$gte": 40000, "$lte": 90000}}, [("price", 1)]

def median_ms(fn, reps=40):
    fn(); times = []
    for _ in range(reps):
        t = time.perf_counter(); fn(); times.append((time.perf_counter() - t) * 1000)
    return round(float(np.median(times)), 3)

def plan_stats():
    if not USING_REAL: return {}
    ex = db.command("explain", {"find": "products", "filter": FILTER, "sort": dict(SORT)}, verbosity="executionStats")
    node, stages = ex["queryPlanner"]["winningPlan"], []
    node = node.get("queryPlan", node)
    while node:
        stages.append(node.get("stage")); node = node.get("inputStage") or (node.get("inputStages") or [None])[0]
    es = ex["executionStats"]
    return {"winning plan": " <- ".join(stages), "keys examined": es["totalKeysExamined"],
            "documents examined": es["totalDocsExamined"], "documents returned": es["nReturned"], "server time (ms)": es["executionTimeMillis"]}

for name in list(products.index_information()):
    if name not in ("_id_", "sku_1"): products.drop_index(name)
run_query = lambda: list(products.find(FILTER).sort(SORT))
before = {"indexes": "_id, sku only", "client median (ms)": median_ms(run_query), **plan_stats()}
products.create_index([("category", 1), ("brand", 1), ("price", 1)], name="category_brand_price")   # ESR order
after = {"indexes": "+ category_brand_price", "client median (ms)": median_ms(run_query), **plan_stats()}
perf = pd.DataFrame([before, after])
print(f"Query: {FILTER} sorted by price  [{'real mongod' if USING_REAL else 'mongomock: no planner, timings only'}]")
display(perf)
save_table(perf, "mongo_index_performance")
record("MongoDB", "query ms without index", before["client median (ms)"]); record("MongoDB", "query ms with index", after["client median (ms)"])
if USING_REAL:
    record("MongoDB", "docs examined without index", before["documents examined"]); record("MongoDB", "docs examined with index", after["documents examined"])

# ===== 4.5 TASK 4: DOCUMENT MODEL vs RELATIONAL MODEL ========================================
import sqlite3
con = sqlite3.connect(":memory:"); cur = con.cursor()
cur.executescript("""
    CREATE TABLE products (sku TEXT PRIMARY KEY, name TEXT, brand TEXT, category TEXT, price REAL, mrp REAL,
                           stock_qty INT, warehouse TEXT, rating_avg REAL, rating_count INT);
    CREATE TABLE product_specs (sku TEXT REFERENCES products(sku), attribute TEXT, value TEXT);  -- EAV: attributes vary by category
    CREATE TABLE reviews (sku TEXT REFERENCES products(sku), user TEXT, stars INT);
    CREATE INDEX ix_specs_sku ON product_specs(sku);
    CREATE INDEX ix_reviews_sku ON reviews(sku);""")
for d in products.find({}, {"_id": 0}):
    cur.execute("INSERT INTO products VALUES (?,?,?,?,?,?,?,?,?,?)", (d["sku"], d["name"], d["brand"], d["category"], d["price"], d["mrp"],
                d["stock"]["qty"], d["stock"]["warehouse"], d["rating"]["avg"], d["rating"]["count"]))
    cur.executemany("INSERT INTO product_specs VALUES (?,?,?)", [(d["sku"], k, json.dumps(v) if isinstance(v, list) else str(v)) for k, v in d["specs"].items()])
    cur.executemany("INSERT INTO reviews VALUES (?,?,?)", [(d["sku"], r["user"], r["stars"]) for r in d["reviews"]])
con.commit()

sample = [d["sku"] for d in products.find({"reviews.1": {"$exists": True}}, {"sku": 1}).limit(300)]   # products with >= 2 reviews
mongo_page = lambda s: products.find_one({"sku": s})
def sql_page(s):
    cur.execute("""SELECT p.*, s.attribute, s.value, r.user, r.stars FROM products p
                   LEFT JOIN product_specs s ON s.sku = p.sku LEFT JOIN reviews r ON r.sku = p.sku WHERE p.sku = ?""", (s,))
    return cur.fetchall()
rows_per_page = np.mean([len(sql_page(s)) for s in sample])
t_mongo = median_ms(lambda: [mongo_page(s) for s in sample], reps=5) / len(sample)
t_sql = median_ms(lambda: [sql_page(s) for s in sample], reps=5) / len(sample)

# schema evolution: a brand-new category with brand-new attributes
watch = {"sku": "WAT-900001", "name": "Noise Smartwatch Pro 2", "brand": "Noise", "category": "Smartwatches", "price": 3499, "mrp": 4999,
         "specs": {"strap": "silicone", "water_resistance_atm": 5, "gps": True}, "rating": {"avg": 4.1, "count": 0},
         "reviews": [], "stock": {"qty": 40, "warehouse": "BLR-1"}, "is_active": True}
products.insert_one(dict(watch))
compare = pd.DataFrame([
    ("Read one full product page", "1 indexed find_one, 1 document returned", f"3-table JOIN returning {rows_per_page:.1f} rows on average (specs x reviews)"),
    ("Measured time per product page", f"{t_mongo:.3f} ms (client-server over TCP)", f"{t_sql:.3f} ms (in-process SQLite, no network)"),
    ("Category-specific attributes", "nested 'specs' object, typed values (int, bool, array)", "EAV rows: every value stored as TEXT, needs pivoting"),
    ("Add a new category (smartwatch)", "0 schema changes: the document was inserted directly", "new attributes need ALTER TABLE ... ADD COLUMN, or untyped EAV rows"),
    ("Integrity rules", "$jsonSchema validator (optional, per collection)", "foreign keys, types and constraints always enforced"),
    ("Scaling out", "sharding on sku/category plus replica sets, built in", "mainly vertical; sharding needs extra design"),
], columns=["aspect", "MongoDB (document model)", "Relational (SQLite, normalised)"])
display(compare)
save_table(compare, "mongo_vs_relational")
record("MongoDB", "SQL rows per product page", round(float(rows_per_page), 1))
record("MongoDB", "ms per page (Mongo / SQLite)", f"{t_mongo:.3f} / {t_sql:.3f}")

saved('mongo_')
