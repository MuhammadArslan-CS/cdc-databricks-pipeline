# Databricks notebook source
# DBTITLE 1,List raw files
display(dbutils.fs.ls("/Volumes/cdc_project/landing/raw_files/olist/"))

# COMMAND ----------

# DBTITLE 1,Load tables and print schemas
base = "/Volumes/cdc_project/landing/raw_files/olist"
tables = ["olist_orders_dataset", "olist_customers_dataset",
          "olist_order_items_dataset", "olist_products_dataset"]

for t in tables:
    df = spark.read.csv(f"{base}/{t}.csv", header=True, inferSchema=True)
    print(f"=== {t}: {df.count()} rows, {len(df.columns)} columns")
    df.printSchema()

# COMMAND ----------

# DBTITLE 1,Check key uniqueness
base = "/Volumes/cdc_project/landing/raw_files/olist"

orders = spark.read.csv(f"{base}/olist_orders_dataset.csv", header=True, inferSchema=True)
customers = spark.read.csv(f"{base}/olist_customers_dataset.csv", header=True, inferSchema=True)
items = spark.read.csv(f"{base}/olist_order_items_dataset.csv", header=True, inferSchema=True)
products = spark.read.csv(f"{base}/olist_products_dataset.csv", header=True, inferSchema=True)

print("orders distinct order_id:", orders.select("order_id").distinct().count())
print("customers distinct customer_id:", customers.select("customer_id").distinct().count())
print("customers distinct customer_unique_id:", customers.select("customer_unique_id").distinct().count())
print("items distinct (order_id, order_item_id):", items.select("order_id", "order_item_id").distinct().count())
print("products distinct product_id:", products.select("product_id").distinct().count())

# COMMAND ----------

# DBTITLE 1,Count nulls per column
from pyspark.sql import functions as F
display(orders.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in orders.columns]))

# COMMAND ----------

# DBTITLE 1,Order status distribution
display(orders.groupBy("order_status").count().orderBy(F.desc("count")))

# COMMAND ----------

# DBTITLE 1,Purchase timestamp range
display(orders.agg(F.min("order_purchase_timestamp"), F.max("order_purchase_timestamp")))