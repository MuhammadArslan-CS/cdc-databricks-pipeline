-- Databricks notebook source
-- MAGIC %python
-- MAGIC from pyspark.sql import functions as F
-- MAGIC
-- MAGIC SRC = "/Volumes/cdc_project/landing/raw_files/cdc_events/orders"
-- MAGIC CHK = "/Volumes/cdc_project/landing/raw_files/_checkpoints/restart_demo"
-- MAGIC TARGET = "cdc_project.bronze.restart_demo"
-- MAGIC
-- MAGIC spark.sql(f"DROP TABLE IF EXISTS {TARGET}")
-- MAGIC dbutils.fs.rm(CHK, True)

-- COMMAND ----------

-- MAGIC %python
-- MAGIC def run_ingest(fail_after_batch=None):
-- MAGIC     def write(batch_df, batch_id):
-- MAGIC         (batch_df.write.format("delta").mode("append")
-- MAGIC             .option("mergeSchema", "true")
-- MAGIC             .option("txnAppId", "restart_demo")     # idempotent write: the same
-- MAGIC             .option("txnVersion", batch_id)         # batch is never applied twice
-- MAGIC             .saveAsTable(TARGET))
-- MAGIC         if fail_after_batch is not None and batch_id == fail_after_batch:
-- MAGIC             raise Exception(f"SIMULATED CRASH after writing micro-batch {batch_id}")
-- MAGIC
-- MAGIC     (spark.readStream.format("cloudFiles")
-- MAGIC         .option("cloudFiles.format", "json")
-- MAGIC         .option("cloudFiles.inferColumnTypes", "true")
-- MAGIC         .option("cloudFiles.schemaLocation", f"{CHK}/schema")
-- MAGIC         .option("cloudFiles.maxFilesPerTrigger", 1)       # one file per micro-batch
-- MAGIC         .load(SRC)
-- MAGIC         .select("*", F.col("_metadata.file_path").alias("_source_file"))
-- MAGIC         .writeStream
-- MAGIC         .foreachBatch(write)
-- MAGIC         .option("checkpointLocation", f"{CHK}/checkpoint")
-- MAGIC         .trigger(availableNow=True)
-- MAGIC         .start()
-- MAGIC         .awaitTermination())

-- COMMAND ----------

-- MAGIC %python
-- MAGIC try:
-- MAGIC     run_ingest(fail_after_batch=2)
-- MAGIC except Exception as e:
-- MAGIC     print("Run 1 stopped:", str(e)[:200])
-- MAGIC
-- MAGIC print("rows after the crash:", spark.table(TARGET).count())   # less than 267,164

-- COMMAND ----------

-- MAGIC %python
-- MAGIC run_ingest()    # no failure this time: continues from the checkpoint

-- COMMAND ----------

-- MAGIC %python
-- MAGIC t = spark.table(TARGET)
-- MAGIC real = spark.table("cdc_project.bronze.orders_raw")
-- MAGIC
-- MAGIC print("restart table rows:", t.count())     # 267,164
-- MAGIC print("real Bronze rows:  ", real.count())  # 267,164
-- MAGIC
-- MAGIC a = t.groupBy("_source_file").count()
-- MAGIC b = real.groupBy("_source_file").count()
-- MAGIC print("files whose counts differ:", a.exceptAll(b).count() + b.exceptAll(a).count())   # 0