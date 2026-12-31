# Databricks notebook source
# 00 · Setup and data generator
# MegaMart: a fictional US retailer (19 stores + an online shop) whose refunds are eating its margin.
# This notebook plays the source systems (POS, webshop, CRM, returns desk) and drops raw files into a Unity Catalog volume.
# Run once in order: initial (2025), incremental_1 (January 2026), incremental_2 (February 2026).
# The data is deliberately messy: duplicates, broken emails, mixed date formats, a POS bug and more.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

# Widget = notebook parameter; the job passes mode in later
dbutils.widgets.dropdown("mode", "initial", ["initial", "incremental_1", "incremental_2", "reset"], "Mode")
MODE = dbutils.widgets.get("mode")
print("Mode:", MODE)

# COMMAND ----------

# 1 · Create the schemas and volumes
# WARNING: reset drops all five configured schemas and their contents, including unrelated objects.
# Check the catalog and schema names before using reset in a disposable training workspace.
if MODE == "reset":
    for s in [PIPELINE, GOLD, SILVER, BRONZE, RAW_SCHEMA]:
        spark.sql(f"DROP SCHEMA IF EXISTS {CATALOG}.{s} CASCADE")
    print("Everything dropped. Re-run with mode = initial.")
    dbutils.notebook.exit("reset done")

for s, comment in [(RAW_SCHEMA, "Landing zone: raw files from source systems"),
                   (BRONZE, "Bronze: raw data as Delta, append-only"),
                   (SILVER, "Silver: cleaned, conformed, deduplicated"),
                   (GOLD,   "Gold: star schema and business aggregates")]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{s} COMMENT '{comment}'")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{RAW_SCHEMA}.landing COMMENT 'Files dropped by source systems'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{RAW_SCHEMA}.checkpoints COMMENT 'Streaming checkpoints and inferred schemas'")
display(spark.sql(f"SHOW SCHEMAS IN {CATALOG} LIKE 'retail*'"))

# COMMAND ----------

# 2 · Generate synthetic retail data with fixed seeds
# --- GENERATOR START ---
import random, json, csv, os
from datetime import datetime, date, timedelta

SEED = 2025
HERO_ID = "P0001"
DEFECT_START, DEFECT_END = datetime(2025, 6, 1), datetime(2025, 9, 15)
POS_BUG_STORE, POS_BUG_START, POS_BUG_END = "S007", datetime(2025, 3, 10), datetime(2025, 3, 24)
FRAUD_STORE, FRAUD_EMP, FRAUD_START = "S013", "EMP-1313", datetime(2025, 4, 1)

STORES = [
    ("S001", "New York Midtown Flagship",      "New York",      "East",   "Flagship", "2019-03-01"),
    ("S002", "Brooklyn Mall",                  "New York",      "East",   "Mall",     "2020-05-15"),
    ("S003", "Chicago Downtown Flagship",      "Chicago",       "North",  "Flagship", "2019-06-01"),
    ("S004", "Dallas Uptown Flagship",         "Dallas",        "South",  "Flagship", "2019-09-01"),
    ("S005", "Los Angeles Westside Mall",      "Los Angeles",   "West",   "Mall",     "2020-02-01"),
    ("S006", "San Francisco Bayview Mall",     "San Francisco", "West",   "Mall",     "2020-04-01"),
    ("S007", "Houston Northside Mall",         "Houston",       "South",  "Mall",     "2021-03-15"),
    ("S008", "Atlanta Peachtree Mall",         "Atlanta",       "South",  "Mall",     "2021-05-01"),
    ("S009", "Seattle Downtown Flagship",      "Seattle",       "West",   "Flagship", "2021-08-01"),
    ("S010", "Boston Harbor Mall",             "Boston",        "East",   "Mall",     "2022-01-15"),
    ("S011", "Philadelphia Center City Mall",  "Philadelphia",  "East",   "Mall",     "2022-03-01"),
    ("S012", "Minneapolis Lakes Mall",         "Minneapolis",   "North",  "Mall",     "2022-06-01"),
    ("S013", "Chicago Southside Outlet",       "Chicago",       "North",  "Outlet",   "2022-09-01"),
    ("S014", "Newark Outlet",                  "Newark",        "East",   "Outlet",   "2023-02-01"),
    ("S015", "Detroit Outlet",                 "Detroit",       "North",  "Outlet",   "2023-04-01"),
    ("S016", "Orlando Outlet",                 "Orlando",       "South",  "Outlet",   "2023-05-01"),
    ("S017", "Nashville Mall",                 "Nashville",     "South",  "Mall",     "2023-09-01"),
    ("S018", "Milwaukee Mall",                 "Milwaukee",     "North",  "Mall",     "2024-02-01"),
    ("S019", "Phoenix Desert Mall",            "Phoenix",       "West",   "Mall",     "2024-05-01"),
    ("S020", "Online Store",                   "Online",        "Online", "Online",   "2019-01-01"),
]
STORE_IDS = [s[0] for s in STORES]
STORE_TYPE = {s[0]: s[4] for s in STORES}
STORE_W = [{"Flagship": 7, "Mall": 4, "Outlet": 3.5, "Online": 28}[s[4]] for s in STORES]
PHYSICAL = [s for s in STORE_IDS if s != "S020"]

PRODUCT_SPEC = [
    ("Electronics", "Headphones", 29, 349, ["Wireless Earbuds", "Over-Ear Headphones", "Sport Earbuds", "Studio Headphones"], ["SoundWave", "SonicCraft", "Pulse"]),
    ("Electronics", "Speakers", 39, 499, ["Bluetooth Speaker", "Smart Speaker", "Soundbar", "Party Speaker"], ["SoundWave", "SonicCraft", "Boomr"]),
    ("Electronics", "Smartwatches", 99, 599, ["Smartwatch", "Fitness Tracker", "GPS Watch"], ["Tempo", "Pulse"]),
    ("Electronics", "Accessories", 9, 79, ["USB-C Cable", "Power Bank", "Charging Pad", "Phone Case"], ["Voltix", "Tempo"]),
    ("Home & Kitchen", "Coffee Machines", 79, 899, ["Espresso Machine", "Filter Coffee Maker", "Milk Frother", "Bean Grinder"], ["Barista House", "BrewCult"]),
    ("Home & Kitchen", "Cookware", 19, 249, ["Frying Pan", "Saucepan Set", "Dutch Oven", "Knife Set"], ["IronHeart", "KitchenWorks"]),
    ("Home & Kitchen", "Small Appliances", 25, 199, ["Toaster", "Kettle", "Blender", "Air Fryer"], ["KitchenWorks", "Homestead"]),
    ("Sports & Outdoor", "Running Shoes", 59, 199, ["Road Runner", "Trail Runner", "Racing Flat"], ["Strider", "Summit Run"]),
    ("Sports & Outdoor", "Fitness Equipment", 15, 399, ["Yoga Mat", "Kettlebell", "Resistance Bands", "Adjustable Dumbbells"], ["FitForm", "Strider"]),
    ("Sports & Outdoor", "Camping", 19, 349, ["2-Person Tent", "Sleeping Bag", "Camping Stove", "Headlamp"], ["TrailTime", "Summit"]),
    ("Fashion", "Jackets", 49, 329, ["Rain Jacket", "Down Jacket", "Softshell Jacket"], ["NorthCape", "Urbanist"]),
    ("Fashion", "Bags", 25, 249, ["Backpack", "Weekender Bag", "Tote Bag", "Laptop Sleeve"], ["Urbanist", "TrailTime"]),
    ("Fashion", "Sunglasses", 19, 189, ["Aviator Sunglasses", "Sport Sunglasses", "Round Sunglasses"], ["SunClear", "Urbanist"]),
]
ADJ = ["Pro", "Lite", "Max", "Air", "Classic", "Edge", "Plus", "Go", "Studio", "Flex"]
SUPPLIERS = {
    "Electronics": ["Volta Audio Inc", "Brightline Electronics", "Northwind Electronics"],
    "Home & Kitchen": ["Summit Home Goods", "River Supply Co"],
    "Sports & Outdoor": ["Atlantic Trading", "Summit Home Goods"],
    "Fashion": ["Atlantic Trading", "Eastside Apparel"],
}
RETURN_RATE = {"Electronics": 0.04, "Home & Kitchen": 0.03, "Sports & Outdoor": 0.045, "Fashion": 0.09}

FIRST = ["James", "Mary", "Michael", "Patricia", "Robert", "Jennifer", "John", "Linda", "David", "Elizabeth", "William", "Barbara", "Richard", "Susan", "Joseph", "Jessica", "Thomas", "Sarah", "Chris", "Karen", "Daniel", "Lisa", "Matthew", "Nancy", "Anthony", "Emily", "Mark", "Ashley", "Carlos", "Maria", "Kevin", "Priya", "Raj", "Wei", "Mei", "Luis", "Sofia", "Ahmed", "Fatima", "Omar"]
LAST = ["Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller", "Davis", "Rodriguez", "Martinez", "Hernandez", "Lopez", "Gonzalez", "Wilson", "Anderson", "Thomas", "Taylor", "Moore", "Jackson", "Martin", "Lee", "Perez", "Thompson", "White", "Harris", "Clark", "Patel", "Nguyen", "Kim", "Walker"]
DOMAINS = ["gmail.com", "yahoo.com", "outlook.com", "icloud.com", "aol.com", "hotmail.com"]
CITIES = ["New York"] * 6 + ["Los Angeles"] * 4 + ["Chicago"] * 4 + ["Houston"] * 3 + ["Dallas"] * 3 + \
         ["Seattle", "Boston", "Atlanta", "Miami", "Denver", "Phoenix", "Detroit", "Nashville", "Orlando", "Minneapolis"] * 2
FOREIGN = {"CA": ["Toronto", "Vancouver"], "Canada": ["Toronto", "Montreal"], "MX": ["Mexico City", "Monterrey"], "Mexico": ["Mexico City", "Guadalajara"]}
COUNTRY_VARIANTS = ["US"] * 55 + ["USA"] * 20 + ["usa"] * 6 + [" United States "] * 4 + ["CA", "Canada", "MX", "Mexico"] * 2 + [None] * 3
TIERS = ["Bronze", "Silver", "Gold", "Platinum"]

GENERIC_REASONS = {
    "Electronics": ["changed my mind", "found a better price", "not compatible with my phone", "arrived damaged", "not as described"],
    "Home & Kitchen": ["changed my mind", "too big for my kitchen", "arrived damaged", "duplicate gift", "not as described"],
    "Sports & Outdoor": ["wrong size", "changed my mind", "too heavy", "arrived damaged", "not as described"],
    "Fashion": ["wrong size", "colour looks different", "doesn't fit", "changed my mind", "fabric quality poor"],
}
DEFECT_REASONS = ["left earbud stopped working", "audio cuts out on left side", "left earbud not charging",
                  "bluetooth keeps disconnecting", "defective - no sound left", "charging case broken", "crackling noise"]
FRAUD_REASONS = ["changed my mind", "unwanted gift", "no receipt - refund to card", "changed my mind"]


def _ascii(s):
    for a, b in [("ä", "ae"), ("ö", "oe"), ("ü", "ue"), ("ß", "ss"), ("Ä", "Ae"), ("Ö", "Oe"), ("Ü", "Ue")]:
        s = s.replace(a, b)
    return s.lower()

def _iso(ts):
    return ts.strftime("%Y-%m-%dT%H:%M:%S")

def _rand_ts(rng, start, end):
    return start + timedelta(seconds=int(rng.random() * (end - start).total_seconds()))

def _month_bounds(y, m):
    return datetime(y, m, 1), datetime(y + (m == 12), m % 12 + 1, 1)

def _mkdir(sub):
    p = f"{LANDING}/{sub}"
    os.makedirs(p, exist_ok=True)
    return p

def _write_jsonl(path, rows):
    with open(path, "w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")

def _write_csv(path, rows, fields):
    with open(path, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        for r in rows:
            w.writerow({k: ("" if r.get(k) is None else r.get(k)) for k in fields})


# ---------- master data ----------
def make_products():
    rng = random.Random(SEED + 1)
    products = [dict(product_id=HERO_ID, sku="SW-PROX-BLK", product_name="SoundWave Pro X Wireless Earbuds",
                     category="Electronics", subcategory="Headphones", brand="SoundWave", supplier="Volta Audio Inc",
                     unit_cost=88.0, list_price=199.0, launched_date="2024-11-15")]
    seen, n = {products[0]["product_name"]}, 2
    for cat, sub, lo, hi, nouns, brands in PRODUCT_SPEC:
        made = 0
        while made < 15:
            brand = rng.choice(brands)
            name = f"{brand} {rng.choice(nouns)} {rng.choice(ADJ)}"
            if name in seen:
                continue
            seen.add(name)
            price = round(rng.uniform(lo, hi)) - 0.01
            products.append(dict(product_id=f"P{n:04d}", sku=f"{sub[:3].upper()}-{n:05d}", product_name=name,
                                 category=cat, subcategory=sub, brand=brand, supplier=rng.choice(SUPPLIERS[cat]),
                                 unit_cost=round(price * rng.uniform(0.42, 0.62), 2), list_price=price,
                                 launched_date=(date(2021, 1, 1) + timedelta(days=rng.randint(0, 1400))).isoformat()))
            n += 1
            made += 1
    return products

def product_weights(products):
    return [12.0 if p["product_id"] == HERO_ID else (1.3 if p["category"] == "Electronics" else 1.0) for p in products]

def _messy_products(products):
    """Planted issues: missing category on 3 products, prices sent as text with a dollar sign on 2."""
    out = []
    for i, p in enumerate(products):
        p = dict(p)
        if i in (10, 45, 120):
            p.pop("category")
        if i in (30, 77):
            p["list_price"] = "$" + f"{p['list_price']:.2f}"
        out.append(p)
    return out

def make_customer(rng, num, signup_lo, signup_hi, updated_hi):
    fn, ln = rng.choice(FIRST), rng.choice(LAST)
    country = rng.choice(COUNTRY_VARIANTS)
    city = rng.choice(FOREIGN[country]) if country in FOREIGN else rng.choice(CITIES)
    signup = signup_lo + timedelta(days=rng.randint(0, (signup_hi - signup_lo).days))
    updated = _rand_ts(rng, datetime.combine(signup, datetime.min.time()), updated_hi)
    return dict(customer_id=f"C{num:05d}", first_name=fn, last_name=ln,
                email=f"{_ascii(fn)}.{_ascii(ln)}{rng.randint(1, 999)}@{rng.choice(DOMAINS)}",
                phone=(lambda a, n: f"+1 ({a}) {str(n)[:3]}-{str(n)[3:]}")(300 + rng.randint(50, 79), rng.randint(1000000, 9999999)),
                city=city, country=country, signup_date=signup.isoformat(),
                loyalty_tier=rng.choices(TIERS, [50, 30, 15, 5])[0], updated_at=_iso(updated))

def make_base_customers():
    rng = random.Random(SEED + 2)
    old = [make_customer(rng, i, date(2021, 1, 1), date(2024, 12, 31), datetime(2025, 12, 31)) for i in range(1, 3001)]
    new = [make_customer(rng, i, date(2025, 1, 1), date(2025, 11, 30), datetime(2025, 12, 31)) for i in range(3001, 3601)]
    return old + new

def _messy_customers(customers, rng):
    """Planted issues: bad emails, shouty emails, MM/dd/yyyy dates, exact dupes, stale versions, missing IDs."""
    rows = []
    for c in customers:
        c = dict(c)
        r = rng.random()
        if r < 0.02:
            c["email"] = rng.choice(["n/a", "", c["email"].split("@")[0] + "@", c["email"].replace("@", " at ")])
        elif r < 0.06:
            c["email"] = "  " + c["email"].upper() + " "
        if rng.random() < 0.03:
            d = date.fromisoformat(c["signup_date"])
            c["signup_date"] = d.strftime("%m/%d/%Y")
        rows.append(c)
        if rng.random() < 0.03:  # an OLDER version of the same customer also sits in the export
            old = dict(c)
            old["loyalty_tier"] = TIERS[max(0, TIERS.index(c["loyalty_tier"]) - 1)]
            old["city"] = rng.choice(CITIES)
            old["updated_at"] = _iso(datetime.fromisoformat(c["updated_at"]) - timedelta(days=rng.randint(30, 300)))
            rows.append(old)
    rows += [dict(r) for r in rng.sample(rows, int(len(rows) * 0.015))]  # exact duplicates
    for _ in range(8):  # rows with no customer_id at all
        bad = dict(rng.choice(rows)); bad["customer_id"] = None; rows.append(bad)
    rng.shuffle(rows)
    return rows

CUSTOMER_FIELDS = ["customer_id", "first_name", "last_name", "email", "phone", "city", "country", "signup_date", "loyalty_tier", "updated_at"]


# ---------- transactions ----------
SEASON = {1: .8, 2: .75, 3: .9, 4: .95, 5: 1.0, 6: 1.05, 7: 1.1, 8: 1.0, 9: .95, 10: 1.0, 11: 1.35, 12: 1.6}

def gen_orders(y, m, next_id, cust_pool, products, pweights, rng, promo=False):
    start, end = _month_bounds(y, m)
    eligible = [(cid, w) for cid, w, signup in cust_pool if signup < end.date()]
    cids, cws = [c for c, _ in eligible], [w for _, w in eligible]
    orders = []
    for _ in range(int(3200 * SEASON[m] * rng.uniform(0.95, 1.05))):
        store = rng.choices(STORE_IDS, STORE_W)[0]
        online = store == "S020"
        ts = _rand_ts(rng, start, end)
        ts = ts.replace(hour=rng.choice(range(0, 24) if online else range(9, 21)))
        cust = None if (not online and rng.random() < 0.15) else rng.choices(cids, cws)[0]
        bugged = store == POS_BUG_STORE and POS_BUG_START <= ts < POS_BUG_END
        disc_pool = [0] * 7 + [5, 10, 10, 15, 20] + ([20, 25, 30] * 3 if (m == 11 and ts.day >= 24) else [])
        items = []
        for line, p in enumerate(rng.choices(products, pweights, k=rng.choices([1, 2, 3, 4, 5], [50, 28, 13, 6, 3])[0]), 1):
            price = round(p["list_price"] * rng.choice([1, 1, 1, 0.95, 0.9]), 2)
            items.append({"line_no": line, "product_id": p["product_id"], "quantity": rng.choices([1, 2, 3], [80, 15, 5])[0],
                          "unit_price": int(round(price * 100)) if bugged else price,   # The source unit depends on the POS version.
                          "discount_pct": rng.choice(disc_pool), "_true_price": price})
        o = {"order_id": f"O{next_id:07d}", "customer_id": cust, "store_id": store, "order_ts": _iso(ts),
             "channel": "online" if online else "in_store",
             "payment_method": rng.choice(["card", "paypal", "klarna", "card"] if online else ["card", "cash", "card", "apple_pay"]),
             "status": rng.choices(["completed", "cancelled", "pending"], [95, 4, 1])[0],
             "pos_version": "v2" if bugged else "v1", "items": items}
        if promo:
            o["promo_code"] = rng.choice(["WINTER26", "NEWYEAR10", "LOYAL15"]) if rng.random() < 0.2 else None
        orders.append(o)
        next_id += 1
    orders.sort(key=lambda o: o["order_ts"])
    return orders, next_id

def _strip(orders):
    return [{**o, "items": [{k: v for k, v in i.items() if not k.startswith("_")} for i in o["items"]]} for o in orders]

def gen_returns(orders, pmap, next_rid, rng, cutoff, fraud=True):
    rets = []
    def emp(store):
        return f"EMP-{int(store[1:]):02d}{rng.randint(1, 5):02d}"
    for o in orders:
        if o["status"] != "completed":
            continue
        ots = datetime.fromisoformat(o["order_ts"])
        for it in o["items"]:
            p = pmap[it["product_id"]]
            defect = p["product_id"] == HERO_ID and DEFECT_START <= ots < DEFECT_END
            rate = 0.38 if defect else (0.05 if p["product_id"] == HERO_ID else RETURN_RATE[p["category"]])
            rate *= 1.6 if o["channel"] == "online" else 1
            if rng.random() >= rate:
                continue
            rts = ots + timedelta(days=rng.randint(1, 28), hours=rng.randint(0, 8))
            if rts >= cutoff:
                continue
            store = o["store_id"] if rng.random() < 0.9 else rng.choice(PHYSICAL)
            qty = rng.randint(1, it["quantity"])
            paid = it["_true_price"] * (1 - it["discount_pct"] / 100)
            rets.append({"return_id": f"R{next_rid:07d}", "order_id": o["order_id"], "product_id": p["product_id"],
                         "return_ts": _iso(rts.replace(hour=rng.randint(9, 19))), "return_store_id": store, "quantity": qty,
                         "refund_amount": round(qty * paid, 2),
                         "reason": rng.choice(DEFECT_REASONS) if (defect and rng.random() < 0.85) else rng.choice(GENERIC_REASONS[p["category"]]),
                         "condition": "defective" if defect else rng.choice(["unopened", "used", "used", "damaged"]),
                         "processed_by": emp(store)})
            next_rid += 1
    if fraud:  # Add cross-store refunds and unmatched order references.
        months = sorted({o["order_ts"][:7] for o in orders})
        for ym in months:
            y, m = map(int, ym.split("-"))
            ms, me = _month_bounds(y, m)
            if ms < FRAUD_START:
                continue
            pool = [(o, it) for o in orders if o["order_ts"].startswith(ym) and o["status"] == "completed"
                    and o["store_id"] != FRAUD_STORE for it in o["items"] if it["_true_price"] > 80]
            for o, it in rng.sample(pool, min(len(pool), rng.randint(24, 34))):
                rts = _rand_ts(rng, datetime.fromisoformat(o["order_ts"]), min(me + timedelta(days=10), cutoff))
                paid = it["_true_price"] * (1 - it["discount_pct"] / 100)
                rets.append({"return_id": f"R{next_rid:07d}", "order_id": o["order_id"], "product_id": it["product_id"],
                             "return_ts": _iso(rts.replace(hour=rng.choice([19, 20, 20, 21]))), "return_store_id": FRAUD_STORE,
                             "quantity": it["quantity"], "refund_amount": round(it["quantity"] * paid * rng.uniform(1.0, 1.45), 2),
                             "reason": rng.choice(FRAUD_REASONS), "condition": "unopened", "processed_by": FRAUD_EMP})
                next_rid += 1
            for _ in range(rng.randint(4, 8)):  # refunds against orders that do not exist
                p = pmap[rng.choice([k for k, v in pmap.items() if v["list_price"] > 150])]
                rts = _rand_ts(rng, ms, min(me, cutoff))
                rets.append({"return_id": f"R{next_rid:07d}", "order_id": f"O9{rng.randint(100000, 999999)}", "product_id": p["product_id"],
                             "return_ts": _iso(rts.replace(hour=rng.choice([20, 21]))), "return_store_id": FRAUD_STORE, "quantity": 1,
                             "refund_amount": round(p["list_price"] * rng.uniform(0.9, 1.2), 2), "reason": rng.choice(FRAUD_REASONS),
                             "condition": "unopened", "processed_by": FRAUD_EMP})
                next_rid += 1
    rets.sort(key=lambda r: r["return_ts"])
    return rets, next_rid

RETURN_FIELDS = ["return_id", "order_id", "product_id", "return_ts", "return_store_id", "quantity", "refund_amount", "reason", "condition", "processed_by"]

def _customer_pool(customers, extra=()):
    rng = random.Random(SEED + 3)
    pool = [(c["customer_id"], rng.paretovariate(1.4), date.fromisoformat(c["signup_date"])) for c in customers]
    return pool + [(cid, rng.paretovariate(1.4), date.fromisoformat(s)) for cid, s in extra]

def make_new_products(y, m):
    rng = random.Random(SEED + 500 + m)
    out = []
    for k in range(4):
        cat, sub, lo, hi, nouns, brands = rng.choice(PRODUCT_SPEC)
        brand = rng.choice(brands)
        price = round(rng.uniform(lo, hi)) - 0.01
        pid = 300 + (m - 1) * 10 + k
        out.append(dict(product_id=f"P{pid:04d}", sku=f"{sub[:3].upper()}-{pid:05d}", product_name=f"{brand} {rng.choice(nouns)} Gen2",
                        category=cat, subcategory=sub, brand=brand, supplier=rng.choice(SUPPLIERS[cat]),
                        unit_cost=round(price * 0.5, 2), list_price=price, launched_date=f"{y}-{m:02d}-05"))
    return out

STATE_FILE = lambda: f"{LANDING}/_generator_state.json"


# ---------- entry points ----------
# Reinitialising resets the ID counters but leaves existing incremental files and checkpoints in place.
def run_initial():
    rng = random.Random(SEED)
    products, customers = make_products(), make_base_customers()
    pmap = {p["product_id"]: p for p in products}

    _write_csv(f"{_mkdir('stores')}/stores.csv",
               [dict(zip(["store_id", "store_name", "city", "region", "store_type", "opened_date"], s)) for s in STORES],
               ["store_id", "store_name", "city", "region", "store_type", "opened_date"])
    _write_jsonl(f"{_mkdir('products')}/products_2025-01-01.json", _messy_products(products))
    _write_csv(f"{_mkdir('customers')}/customers_2025-12-31.csv", _messy_customers(customers, rng), CUSTOMER_FIELDS)

    pool, pw = _customer_pool(customers), product_weights(products)
    next_oid, all_orders = 1, []
    _mkdir("orders")
    for m in range(1, 13):
        orders, next_oid = gen_orders(2025, m, next_oid, pool, products, pw, rng)
        _write_jsonl(f"{LANDING}/orders/orders_2025-{m:02d}.json", _strip(orders))
        all_orders += orders
    aug = [o for o in all_orders if o["order_ts"].startswith("2025-08")]
    _write_jsonl(f"{LANDING}/orders/orders_2025-08_resend.json", _strip(rng.sample(aug, 300)))  # Simulate a partial resend of 300 August orders.

    returns, next_rid = gen_returns(all_orders, pmap, 1, rng, cutoff=datetime(2026, 1, 1))
    _mkdir("returns")
    for q in range(1, 5):
        _write_csv(f"{LANDING}/returns/returns_2025_Q{q}.csv",
                   [r for r in returns if (int(r["return_ts"][5:7]) - 1) // 3 + 1 == q], RETURN_FIELDS)

    state = {"next_order_id": next_oid, "next_return_id": next_rid, "next_customer_num": 3601, "extra_customers": [], "batches": ["initial"]}
    with open(STATE_FILE(), "w") as f:
        json.dump(state, f)
    return dict(products=len(products), customers=len(customers), orders=len(all_orders),
                order_lines=sum(len(o["items"]) for o in all_orders), returns=len(returns))

def run_incremental(batch):
    y, m = {"incremental_1": (2026, 1), "incremental_2": (2026, 2)}[batch]
    if not os.path.exists(STATE_FILE()):
        raise RuntimeError("Run mode=initial first.")
    with open(STATE_FILE()) as f:
        state = json.load(f)
    # Reruns advance the saved IDs and overwrite files despite the message below. Generate each batch once.
    if batch in state["batches"]:
        print(f"⚠️ {batch} was already generated — files are simply re-written with identical content.")
    rng = random.Random(SEED + y * 100 + m)
    products, customers = make_products(), make_base_customers()

    # new products + one price change (→ MERGE upserts in silver)
    new_p = make_new_products(y, m)
    changed = dict(products[4 + m]); changed["list_price"] = round(changed["list_price"] * 0.9, 2)
    _write_jsonl(f"{_mkdir('products')}/products_{y}-{m:02d}-01.json", new_p + [changed])
    for mm in range(1, m + 1):          # catalog now includes every new product launched so far
        products += make_new_products(y, mm)
    pmap = {p["product_id"]: p for p in products}

    # customer changes (→ SCD2) + brand new customers
    start, end = _month_bounds(y, m)
    updates = []
    for c in rng.sample(customers, 150):
        c = dict(c)
        if rng.random() < 0.5:
            c["city"] = rng.choice([x for x in CITIES if x != c["city"]])
        else:
            c["loyalty_tier"] = TIERS[min(3, TIERS.index(c["loyalty_tier"]) + 1)]
        c["updated_at"] = _iso(_rand_ts(rng, start, end))
        updates.append(c)
    num = state["next_customer_num"]
    fresh = [make_customer(rng, num + i, start.date(), (end - timedelta(days=1)).date(), end - timedelta(seconds=1)) for i in range(120)]
    _write_csv(f"{_mkdir('customers')}/customers_updates_{y}-{m:02d}.csv", updates + fresh, CUSTOMER_FIELDS)
    state["extra_customers"] += [[c["customer_id"], c["signup_date"]] for c in fresh]
    state["next_customer_num"] = num + 120

    pool = _customer_pool(customers, state["extra_customers"])
    orders, state["next_order_id"] = gen_orders(y, m, state["next_order_id"], pool, products, product_weights(products), rng, promo=True)
    _write_jsonl(f"{LANDING}/orders/orders_{y}-{m:02d}.json", _strip(orders))   # has a NEW column: promo_code
    returns, state["next_return_id"] = gen_returns(orders, pmap, state["next_return_id"], rng, cutoff=end)
    _write_csv(f"{LANDING}/returns/returns_{y}_{m:02d}.csv", returns, RETURN_FIELDS)

    state["batches"] = sorted(set(state["batches"] + [batch]))
    with open(STATE_FILE(), "w") as f:
        json.dump(state, f)
    return dict(new_products=len(new_p), customer_changes=len(updates), new_customers=len(fresh), orders=len(orders), returns=len(returns))
# --- GENERATOR END ---

# COMMAND ----------

# 3 · Write the selected batch to the landing volume
if MODE == "initial":
    result = run_initial()
else:
    result = run_incremental(MODE)
print(result)

# COMMAND ----------

# 4 · Check file counts and sizes by source
for folder in ["stores", "products", "customers", "orders", "returns"]:
    files = dbutils.fs.ls(f"{LANDING}/{folder}")
    print(f"📁 {folder:<10} {len(files):>3} file(s)  {sum(f.size for f in files)/1e6:6.2f} MB")

# COMMAND ----------

# Peek at raw text — this is what the "source system" really sent
print(dbutils.fs.head(f"{LANDING}/orders/orders_2025-01.json", 700))
