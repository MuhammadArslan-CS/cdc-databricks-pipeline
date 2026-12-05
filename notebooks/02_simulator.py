# Databricks notebook source
dbutils.widgets.text("volume_path", "/Volumes/cdc_project/landing/raw_files")
dbutils.widgets.text("cutoff_date", "2018-01-01")
dbutils.widgets.text("num_batches", "6")
dbutils.widgets.text("seed", "42")
dbutils.widgets.dropdown("reset", "true", ["true", "false"])

VOLUME = dbutils.widgets.get("volume_path")
OLIST = f"{VOLUME}/olist"
EVENTS = f"{VOLUME}/cdc_events"
CUTOFF = dbutils.widgets.get("cutoff_date")
NUM_BATCHES = int(dbutils.widgets.get("num_batches"))
SEED = int(dbutils.widgets.get("seed"))
RESET = dbutils.widgets.get("reset") == "true"

print(OLIST, EVENTS, CUTOFF, NUM_BATCHES, SEED, RESET)

# COMMAND ----------

from pyspark.sql import functions as F

def read_csv(name):
    return spark.read.csv(f"{OLIST}/{name}.csv", header=True, inferSchema=True)

orders_raw    = read_csv("olist_orders_dataset")
customers_raw = read_csv("olist_customers_dataset")
items_raw     = read_csv("olist_order_items_dataset")
products_raw  = read_csv("olist_products_dataset")

cutoff = F.to_timestamp(F.lit(CUTOFF))

# Orders placed on or before the cutoff form the initial snapshot
snap_orders = orders_raw.filter(F.col("order_purchase_timestamp") <= cutoff)

# As of the cutoff, anything that happened later has not happened yet
for c in ["order_approved_at", "order_delivered_carrier_date", "order_delivered_customer_date"]:
    snap_orders = snap_orders.withColumn(c, F.when(F.col(c) <= cutoff, F.col(c)))

# Derive the status as of the cutoff from the lifecycle timestamps
snap_orders = snap_orders.withColumn(
    "order_status",
    F.when(F.col("order_delivered_customer_date").isNotNull(), "delivered")
     .when(F.col("order_delivered_carrier_date").isNotNull(), "shipped")
     .when(F.col("order_approved_at").isNotNull(), "approved")
     .otherwise("created"))

# Related rows: only those belonging to snapshot orders
snap_customers = customers_raw.join(snap_orders.select("customer_id").distinct(), "customer_id", "left_semi")
snap_items     = items_raw.join(snap_orders.select("order_id"), "order_id", "left_semi")
snap_products  = products_raw

print("snapshot orders:   ", snap_orders.count())
print("snapshot customers:", snap_customers.count())
print("snapshot items:    ", snap_items.count())
print("snapshot products: ", snap_products.count())
print("orders after cutoff (future inserts):", orders_raw.filter(F.col("order_purchase_timestamp") > cutoff).count())
display(snap_orders.groupBy("order_status").count())

# COMMAND ----------

from pyspark.sql.window import Window

def build_events(df, source_table, op, event_ts_expr, order_cols, seq_start):
    """Wrap each row in the CDC envelope: event_id, op, event_ts, sequence_num, source_table, payload."""
    w = Window.orderBy(*order_cols)
    cols = df.columns
    return (df
        .withColumn("sequence_num", (F.row_number().over(w) + F.lit(seq_start - 1)).cast("long"))
        .withColumn("event_ts", event_ts_expr)
        .select(
            F.format_string("e-%09d", "sequence_num").alias("event_id"),
            F.lit(op).alias("op"),
            "event_ts",
            "sequence_num",
            F.lit(source_table).alias("source_table"),
            F.struct(*[F.col(c) for c in cols]).alias("payload")))

def write_batch(events_df, source_table, batch_no):
    path = f"{EVENTS}/{source_table}/batch_{batch_no:03d}"
    events_df.coalesce(1).write.mode("overwrite").json(path)
    return path

# Start clean so the notebook can be re-run
if RESET:
    dbutils.fs.rm(EVENTS, True)

seq = 1
snapshot_specs = [
    (snap_orders,    "orders",      ["order_id"]),
    (snap_customers, "customers",   ["customer_id"]),
    (snap_items,     "order_items", ["order_id", "order_item_id"]),
    (snap_products,  "products",    ["product_id"]),
]

for df, name, keys in snapshot_specs:
    n = df.count()
    ev = build_events(df, name, "I", cutoff, keys, seq)
    write_batch(ev, name, 0)
    print(f"{name}: {n} events, sequence {seq} to {seq + n - 1}")
    seq += n

SNAPSHOT_LAST_SEQ = seq - 1
print("Snapshot done. Last sequence_num:", SNAPSHOT_LAST_SEQ)

# COMMAND ----------

for t in ["orders", "customers", "order_items", "products"]:
    d = spark.read.json(f"{EVENTS}/{t}/batch_000")
    print(t, d.count())

display(spark.read.json(f"{EVENTS}/orders/batch_000").limit(3))

# COMMAND ----------

dbutils.widgets.text("catalog", "cdc_project")
CATALOG = dbutils.widgets.get("catalog")
STAGE = f"{CATALOG}.landing"
CUT = F.to_timestamp(F.lit(CUTOFF))

# 1. Event time for each lifecycle step, forced into lifecycle order
o = (orders_raw
  .withColumn("ts_created", F.col("order_purchase_timestamp"))
  .withColumn("ts_approved", F.when(F.col("order_approved_at").isNotNull(),
        F.greatest("order_approved_at", "ts_created")))
  .withColumn("ts_shipped", F.when(F.col("order_delivered_carrier_date").isNotNull(),
        F.greatest("order_delivered_carrier_date", "ts_approved", "ts_created")))
  .withColumn("ts_delivered", F.when(F.col("order_delivered_customer_date").isNotNull(),
        F.greatest("order_delivered_customer_date", "ts_shipped", "ts_approved", "ts_created"))))

ORDER_COLS = orders_raw.columns

def step_events(step, ts_col, op, rank, null_cols):
    df = o.filter(F.col(ts_col) > CUT)          # only changes after the cutoff
    for c in null_cols:                          # the row as it looked at this step
        df = df.withColumn(c, F.lit(None).cast("timestamp"))
    df = df.withColumn("order_status", F.lit(step))
    return df.select(
        F.lit(op).alias("op"),
        F.col(ts_col).alias("event_ts"),
        F.lit(rank).alias("step_rank"),
        F.struct(*[F.col(c) for c in ORDER_COLS]).alias("payload"))

orders_changes = (
    step_events("created",   "ts_created",   "I", 1, ["order_approved_at", "order_delivered_carrier_date", "order_delivered_customer_date"])
    .unionByName(step_events("approved",  "ts_approved",  "U", 2, ["order_delivered_carrier_date", "order_delivered_customer_date"]))
    .unionByName(step_events("shipped",   "ts_shipped",   "U", 3, ["order_delivered_customer_date"]))
    .unionByName(step_events("delivered", "ts_delivered", "U", 4, [])))

# 2. Customers and order items arrive together with their new order
new_orders = (orders_raw.filter(F.col("order_purchase_timestamp") > CUT)
              .select("order_id", "customer_id", F.col("order_purchase_timestamp").alias("event_ts")))

customers_changes = (customers_raw.join(new_orders, "customer_id")
    .select(F.lit("I").alias("op"), "event_ts", F.lit(0).alias("step_rank"),
            F.struct(*[F.col(c) for c in customers_raw.columns]).alias("payload")))

items_changes = (items_raw.join(new_orders.select("order_id", "event_ts"), "order_id")
    .select(F.lit("I").alias("op"), "event_ts", F.lit(0).alias("step_rank"),
            F.struct(*[F.col(c) for c in items_raw.columns]).alias("payload")))

# 3. Save as Delta tables so we compute them only once
for name, df in [("orders", orders_changes), ("customers", customers_changes), ("order_items", items_changes)]:
    df.write.mode("overwrite").saveAsTable(f"{STAGE}.sim_changes_{name}")
    print(name, spark.table(f"{STAGE}.sim_changes_{name}").count())

display(spark.table(f"{STAGE}.sim_changes_orders").groupBy("op", "step_rank").count().orderBy("step_rank"))

# COMMAND ----------

dbutils.widgets.text("city_changes", "1500")
N_CITY = int(dbutils.widgets.get("city_changes"))

ORDERS_STAGE    = f"{STAGE}.sim_changes_orders"
CUSTOMERS_STAGE = f"{STAGE}.sim_changes_customers"
ITEMS_STAGE     = f"{STAGE}.sim_changes_order_items"
DAY = 86400

# end of the normal order lifecycle (before any edge cases are added)
T_LAST = spark.table(ORDERS_STAGE).filter("step_rank <= 4").agg(F.max(F.unix_timestamp("event_ts"))).first()[0]

spark.sql(f"DELETE FROM {CUSTOMERS_STAGE} WHERE step_rank = 10")   # makes re-runs safe

# when each customer first exists in the source (snapshot customers: the cutoff)
cust = (customers_raw
    .join(orders_raw.select("customer_id", "order_purchase_timestamp"), "customer_id")
    .withColumn("first_ts", F.greatest(F.col("order_purchase_timestamp"), CUT))
    .filter(F.unix_timestamp("first_ts") < F.lit(T_LAST - 7 * DAY)))

chosen = (cust.orderBy(F.rand(SEED)).limit(N_CITY)
    .withColumn("rn", F.row_number().over(Window.orderBy("customer_id"))))

new_locs = (customers_raw
    .select(F.col("customer_zip_code_prefix").alias("new_zip"),
            F.col("customer_city").alias("new_city"),
            F.col("customer_state").alias("new_state"))
    .distinct().orderBy(F.rand(SEED + 1)).limit(N_CITY)
    .withColumn("rn", F.row_number().over(Window.orderBy("new_zip", "new_city", "new_state"))))

city_changes = (chosen.join(new_locs, "rn")
    .filter(F.col("customer_city") != F.col("new_city"))
    .withColumn("event_ts", F.timestamp_seconds(
        (F.unix_timestamp("first_ts") + F.rand(SEED + 2) * (F.lit(T_LAST) - F.unix_timestamp("first_ts"))).cast("long")))
    .select(F.lit("U").alias("op"), "event_ts", F.lit(10).alias("step_rank"),
            F.struct(F.col("customer_id"), F.col("customer_unique_id"),
                     F.col("new_zip").alias("customer_zip_code_prefix"),
                     F.col("new_city").alias("customer_city"),
                     F.col("new_state").alias("customer_state")).alias("payload")))

city_changes.write.mode("append").saveAsTable(CUSTOMERS_STAGE)
print("city-change events:", spark.table(CUSTOMERS_STAGE).filter("step_rank = 10").count())

# COMMAND ----------

dbutils.widgets.text("delete_pct", "1.0")
dbutils.widgets.text("gdpr_deletes", "500")
DELETE_PCT = float(dbutils.widgets.get("delete_pct")) / 100
N_GDPR = int(dbutils.widgets.get("gdpr_deletes"))

# makes re-runs safe
spark.sql(f"DELETE FROM {ORDERS_STAGE} WHERE step_rank IN (5, 20)")
spark.sql(f"DELETE FROM {ITEMS_STAGE} WHERE step_rank = 20")
spark.sql(f"DELETE FROM {CUSTOMERS_STAGE} WHERE step_rank = 20")

# anything below happens after the order's last normal event (and after the cutoff)
last_ts = F.greatest("ts_created", "ts_approved", "ts_shipped", "ts_delivered")
base_ts = F.unix_timestamp(F.greatest(last_ts, CUT))

# (a) cancellations: orders whose real final status is canceled / unavailable
cancel_events = (o.filter(F.col("order_status").isin("canceled", "unavailable"))
    .withColumn("event_ts", F.timestamp_seconds((base_ts + 3600 + F.rand(SEED + 3) * 72 * 3600).cast("long")))
    .select(F.lit("U").alias("op"), "event_ts", F.lit(5).alias("step_rank"),
            F.struct(*[F.col(c) for c in ORDER_COLS]).alias("payload")))

# (b) deleted orders (~1%): choose once and save, so orders and their items use the same list
TMP_DEL = f"{STAGE}.sim_tmp_deleted_orders"
n_del = int(orders_raw.count() * DELETE_PCT)
(o.orderBy(F.rand(SEED + 4)).limit(n_del)
   .withColumn("event_ts", F.timestamp_seconds((base_ts + 4 * DAY + F.rand(SEED + 5) * 10 * DAY).cast("long")))
   .select("order_id", "event_ts")
   .write.mode("overwrite").saveAsTable(TMP_DEL))
del_keys = spark.table(TMP_DEL)

order_del_events = (o.join(del_keys, "order_id")
    .select(F.lit("D").alias("op"), "event_ts", F.lit(20).alias("step_rank"),
            F.struct(*[F.col(c) for c in ORDER_COLS]).alias("payload")))

item_del_events = (items_raw.join(del_keys, "order_id")
    .select(F.lit("D").alias("op"), "event_ts", F.lit(20).alias("step_rank"),
            F.struct(*[F.col(c) for c in items_raw.columns]).alias("payload")))

# (c) GDPR-style customer deletes (not customers who also moved city)
city_keys = (spark.table(CUSTOMERS_STAGE).filter("step_rank = 10")
             .select(F.col("payload.customer_id").alias("customer_id")))
gdpr_events = (cust.join(city_keys, "customer_id", "left_anti")
    .orderBy(F.rand(SEED + 6)).limit(N_GDPR)
    .withColumn("event_ts", F.timestamp_seconds((F.unix_timestamp("first_ts") + 5 * DAY + F.rand(SEED + 7) * 30 * DAY).cast("long")))
    .select(F.lit("D").alias("op"), "event_ts", F.lit(20).alias("step_rank"),
            F.struct(*[F.col(c) for c in customers_raw.columns]).alias("payload")))

cancel_events.unionByName(order_del_events).write.mode("append").saveAsTable(ORDERS_STAGE)
item_del_events.write.mode("append").saveAsTable(ITEMS_STAGE)
gdpr_events.write.mode("append").saveAsTable(CUSTOMERS_STAGE)

print("cancellation events:", spark.table(ORDERS_STAGE).filter("step_rank = 5").count())
print("order deletes:      ", spark.table(ORDERS_STAGE).filter("step_rank = 20").count())
print("item deletes:       ", spark.table(ITEMS_STAGE).filter("step_rank = 20").count())
print("customer deletes:   ", spark.table(CUSTOMERS_STAGE).filter("step_rank = 20").count())

# COMMAND ----------

# Time range covered by the changes, split into NUM_BATCHES equal windows
T_START = spark.range(1).select(F.unix_timestamp(CUT)).first()[0]
T_END = max(spark.table(f"{STAGE}.sim_changes_{t}").agg(F.max(F.unix_timestamp("event_ts"))).first()[0]
            for t in ["orders", "customers", "order_items"])
WIDTH = (T_END - T_START) / NUM_BATCHES

def export_changes(table, key_cols, seq_start):
    stage = spark.table(f"{STAGE}.sim_changes_{table}")
    n = stage.count()
    w = Window.orderBy(F.col("event_ts"), F.col("step_rank"), *[F.col(k) for k in key_cols])
    ev = (stage
        .withColumn("sequence_num", (F.row_number().over(w) + F.lit(seq_start - 1)).cast("long"))
        .withColumn("batch_no", F.least(F.lit(NUM_BATCHES),
            F.floor((F.unix_timestamp("event_ts") - F.lit(T_START)) / F.lit(WIDTH)).cast("int") + 1))
        .select(F.format_string("e-%09d", "sequence_num").alias("event_id"), "op", "event_ts",
                "sequence_num", F.lit(table).alias("source_table"), "payload", "batch_no"))
    ev.write.mode("overwrite").saveAsTable(f"{STAGE}.sim_events_{table}")   # computed once

    # remove old change batches (keep the snapshot, batch_000), then write fresh ones
    for f in dbutils.fs.ls(f"{EVENTS}/{table}"):
        if f.name.rstrip("/") != "batch_000":
            dbutils.fs.rm(f.path, True)
    log = spark.table(f"{STAGE}.sim_events_{table}")
    for b in range(1, NUM_BATCHES + 1):
        write_batch(log.filter(F.col("batch_no") == b).drop("batch_no"), table, b)
    print(f"{table}: {n} events, sequence {seq_start} to {seq_start + n - 1}")
    return n

seq = SNAPSHOT_LAST_SEQ + 1
for table, keys in [("orders", ["payload.order_id"]),
                    ("customers", ["payload.customer_id"]),
                    ("order_items", ["payload.order_id", "payload.order_item_id"])]:
    seq += export_changes(table, keys, seq)
LAST_SEQ = seq - 1
print("Last sequence_num:", LAST_SEQ)

# COMMAND ----------

display(spark.sql(f"""
  SELECT source_table, batch_no, op, COUNT(*) AS events FROM (
    SELECT source_table, batch_no, op FROM {STAGE}.sim_events_orders
    UNION ALL SELECT source_table, batch_no, op FROM {STAGE}.sim_events_customers
    UNION ALL SELECT source_table, batch_no, op FROM {STAGE}.sim_events_order_items)
  GROUP BY ALL ORDER BY source_table, batch_no, op"""))

# one order's full life, in sequence order
sid = spark.table(f"{STAGE}.sim_changes_orders").filter("op = 'I'").select("payload.order_id").first()[0]
display(spark.table(f"{STAGE}.sim_events_orders")
        .filter(F.col("payload.order_id") == sid).orderBy("sequence_num")
        .select("event_id", "op", "event_ts", "sequence_num", "batch_no", F.col("payload.order_status")))

for t in ["orders", "customers", "order_items"]:
    e = spark.table(f"{STAGE}.sim_events_{t}")
    print(t, "rows:", e.count(), "distinct sequence_num:", e.select("sequence_num").distinct().count())

# COMMAND ----------

display(spark.sql(f"""
  SELECT source_table, op, COUNT(*) AS events FROM (
    SELECT source_table, op FROM {STAGE}.sim_events_orders
    UNION ALL SELECT source_table, op FROM {STAGE}.sim_events_customers
    UNION ALL SELECT source_table, op FROM {STAGE}.sim_events_order_items)
  GROUP BY ALL ORDER BY source_table, op"""))

# a customer who moved city
cid = spark.table(CUSTOMERS_STAGE).filter("step_rank = 10").select("payload.customer_id").first()[0]
display(spark.table(f"{STAGE}.sim_events_customers").filter(F.col("payload.customer_id") == cid)
        .orderBy("sequence_num").select("op", "event_ts", "sequence_num", "batch_no", "payload.customer_city", "payload.customer_state"))

# a deleted order
did = spark.table(TMP_DEL).first()["order_id"]
display(spark.table(f"{STAGE}.sim_events_orders").filter(F.col("payload.order_id") == did)
        .orderBy("sequence_num").select("op", "event_ts", "sequence_num", "batch_no", "payload.order_status"))

for t in ["orders", "customers", "order_items"]:
    e = spark.table(f"{STAGE}.sim_events_{t}")
    print(t, "rows:", e.count(), "distinct sequence_num:", e.select("sequence_num").distinct().count())

# COMMAND ----------

dbutils.widgets.text("dup_pct", "1.0")
dbutils.widgets.text("late_pct", "2.0")
dbutils.widgets.text("schema_change_batch", "4")
DUP_PCT = float(dbutils.widgets.get("dup_pct"))
LATE_PCT = float(dbutils.widgets.get("late_pct"))
SCHEMA_BATCH = int(dbutils.widgets.get("schema_change_batch"))

def pct_pick(pct, salt):
    """Repeatable pseudo-random pick, based on event_id and the seed."""
    return (F.abs(F.hash(F.col("event_id"), F.lit(SEED), F.lit(salt))) % 10000) < int(pct * 100)

# the new column that appears in the source from SCHEMA_BATCH onwards
channel = F.element_at(F.array(F.lit("web"), F.lit("app"), F.lit("marketplace")),
                       (F.abs(F.hash(F.col("payload.order_id"))) % 3).cast("int") + 1)

def deliver(table):
    ev = spark.table(f"{STAGE}.sim_events_{table}")        # the clean, unique event log

    # 2.10 late arrival: ~LATE_PCT% of updates arrive one batch late
    late = (F.col("op") == "U") & pct_pick(LATE_PCT, 1) & (F.col("batch_no") < NUM_BATCHES)
    ev = ev.withColumn("deliver_batch", F.when(late, F.col("batch_no") + 1).otherwise(F.col("batch_no")))

    # 2.9 duplicates: ~DUP_PCT% of events are sent again in the following batch
    dups = (ev.filter(pct_pick(DUP_PCT, 2))
              .withColumn("deliver_batch", F.least(F.lit(NUM_BATCHES), F.col("deliver_batch") + 1)))
    out = ev.unionByName(dups)

    # 2.11 malformed records, delivered in batch 4
    bad = None
    base = ev.filter((F.col("op") == "I") & (F.col("batch_no") == 4)).orderBy("event_id").limit(5)
    if table == "orders":
        bad = base.withColumn("payload", F.col("payload").withField("order_id", F.lit(None).cast("string")))
    elif table == "order_items":
        bad = base.withColumn("payload", F.col("payload").withField("price", F.lit(-10.0)))
    if bad is not None:
        bad = (bad.withColumn("event_id", F.concat(F.lit("bad-"), F.col("event_id")))
                  .withColumn("sequence_num", F.col("sequence_num") + 1000000)
                  .withColumn("deliver_batch", F.lit(4)))
        out = out.unionByName(bad)

    for b in range(1, NUM_BATCHES + 1):
        part = out.filter(F.col("deliver_batch") == b).drop("batch_no", "deliver_batch")
        if table == "orders" and b >= SCHEMA_BATCH:          # 2.11 new column appears in the source
            part = part.withColumn("payload", F.col("payload").withField("sales_channel", channel))
        write_batch(part.orderBy(F.rand(SEED + b)), table, b)   # shuffled rows inside each file

    print(f"{table}: {ev.count()} events | {ev.filter(late).count()} delivered a batch late | "
          f"{dups.count()} duplicates added | {bad.count() if bad is not None else 0} malformed")

for t in ["orders", "customers", "order_items"]:
    deliver(t)

# COMMAND ----------

# new column present from batch 4 only
for b in [3, 4]:
    cols = spark.read.json(f"{EVENTS}/orders/batch_{b:03d}").select("payload.*").columns
    print(f"batch_{b:03d} has sales_channel:", "sales_channel" in cols)

# what actually arrived in the files
r = (spark.read.json(f"{EVENTS}/orders/batch_00[1-6]")
       .select("event_id", "sequence_num", F.col("payload.order_id").alias("order_id"),
               F.regexp_extract(F.col("_metadata.file_path"), r"batch_(\d+)", 1).cast("int").alias("file_batch")))

print("event rows in files:", r.count(), "| distinct event_id:", r.select("event_id").distinct().count())
print("duplicated events:", r.groupBy("event_id").count().filter("count > 1").count())
print("malformed (null order_id):", r.filter("order_id IS NULL").count())

# out-of-order: a LOWER sequence_num for the same order arrives in a LATER batch
d = r.groupBy("event_id", "sequence_num", "order_id").agg(F.min("file_batch").alias("file_batch"))
ooo = (d.alias("a").join(d.alias("b"), F.col("a.order_id") == F.col("b.order_id"))
         .filter((F.col("a.sequence_num") < F.col("b.sequence_num")) & (F.col("a.file_batch") > F.col("b.file_batch"))))
print("orders with out-of-order arrival:", ooo.select("a.order_id").distinct().count())

# COMMAND ----------

def latest_state(snapshot_df, table):
    """Snapshot rows (sequence 0) plus every clean change event, as flat rows."""
    base = (snapshot_df
        .withColumn("op", F.lit("I"))
        .withColumn("sequence_num", F.lit(0).cast("long"))
        .withColumn("event_ts", CUT))
    changes = spark.table(f"{STAGE}.sim_events_{table}").select("op", "sequence_num", "event_ts", "payload.*")
    return base.unionByName(changes)

def truth_table(snapshot_df, table, keys):
    w = Window.partitionBy(*keys).orderBy(F.col("sequence_num").desc())
    latest = latest_state(snapshot_df, table).withColumn("rn", F.row_number().over(w)).filter("rn = 1")
    return latest.filter(F.col("op") != "D").drop("rn", "op", "sequence_num", "event_ts")

truths = {
    "orders":      truth_table(snap_orders,    "orders",      ["order_id"]),
    "customers":   truth_table(snap_customers, "customers",   ["customer_id"]),
    "order_items": truth_table(snap_items,     "order_items", ["order_id", "order_item_id"]),
}
for name, df in truths.items():
    df.write.mode("overwrite").saveAsTable(f"{STAGE}.truth_{name}")
products_raw.write.mode("overwrite").saveAsTable(f"{STAGE}.truth_products")

# customer history (for SCD Type 2): one row per version, closed by the next change or a delete
w = Window.partitionBy("customer_id").orderBy("sequence_num")
hist = (latest_state(snap_customers, "customers")
    .withColumn("valid_to", F.lead("event_ts").over(w))
    .filter(F.col("op") != "D")
    .select("customer_id", "customer_unique_id", "customer_zip_code_prefix", "customer_city", "customer_state",
            F.col("event_ts").alias("valid_from"), "valid_to")
    .withColumn("is_current", F.col("valid_to").isNull()))
hist.write.mode("overwrite").saveAsTable(f"{STAGE}.truth_customers_history")

# sanity checks
for t in ["orders", "customers", "order_items", "products", "customers_history"]:
    print(t, spark.table(f"{STAGE}.truth_{t}").count())
print("current customer versions:", spark.table(f"{STAGE}.truth_customers_history").filter("is_current").count())
display(spark.table(f"{STAGE}.truth_orders").groupBy("order_status").count().orderBy(F.desc("count")))

# COMMAND ----------

def fingerprint(table):
    d = spark.table(f"{STAGE}.{table}")
    r = d.agg(F.count("*").alias("rows"), F.sum(F.hash(*d.columns)).alias("h")).first()
    return r["rows"], r["h"]

for t in ["truth_orders", "truth_customers", "truth_order_items", "truth_customers_history",
          "sim_events_orders", "sim_events_customers", "sim_events_order_items"]:
    print(t, fingerprint(t))