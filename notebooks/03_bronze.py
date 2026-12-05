# Databricks notebook source
from pyspark.sql import functions as F

dbutils.widgets.text("volume_path", "/Volumes/cdc_project/landing/raw_files")
dbutils.widgets.text("catalog", "cdc_project")
VOLUME = dbutils.widgets.get("volume_path")
CATALOG = dbutils.widgets.get("catalog")

EVENTS = f"{VOLUME}/cdc_events"
CHECKPOINTS = f"{VOLUME}/_checkpoints/bronze"
TABLES = ["orders", "customers", "order_items", "products"]
print(EVENTS, CHECKPOINTS)

# COMMAND ----------

dbutils.widgets.dropdown("reset_bronze", "false", ["false", "true"])

if dbutils.widgets.get("reset_bronze") == "true":
    for t in TABLES:
        spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.bronze.{t}_raw")
    dbutils.fs.rm(CHECKPOINTS, True)
    print("Bronze reset")
else:
    print("reset skipped")

# COMMAND ----------

def ingest(table):
    chk = f"{CHECKPOINTS}/{table}"
    (spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaLocation", f"{chk}/schema")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(f"{EVENTS}/{table}")
        .select("*",
                F.col("_metadata.file_path").alias("_source_file"),
                F.col("_metadata.file_modification_time").alias("_file_modified"),
                F.current_timestamp().alias("_ingest_ts"))
        .writeStream
        .option("checkpointLocation", f"{chk}/checkpoint")
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(f"{CATALOG}.bronze.{table}_raw")
        .awaitTermination())
    print("ingested:", table)

for t in TABLES:
    ingest(t)

# COMMAND ----------

for t in TABLES:
    print(t, spark.table(f"{CATALOG}.bronze.{t}_raw").count())

b = spark.table(f"{CATALOG}.bronze.orders_raw")
print("orders distinct event_id:", b.select("event_id").distinct().count())
print("orders rows with rescued data:", b.filter("_rescued_data IS NOT NULL").count())
display(b.groupBy("op").count())
display(b.select("event_id", "op", "sequence_num", "payload.order_id", "payload.order_status",
                 "payload.sales_channel", "_source_file").limit(5))
b.printSchema()

# COMMAND ----------

spark.table("cdc_project.bronze.orders_raw").count()