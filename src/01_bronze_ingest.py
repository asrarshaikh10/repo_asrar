# Databricks notebook source
# ============================================================
# Step 2B: Bronze Layer - Incremental Ingestion with Auto Loader
# Principles:
#   1. Append-only raw mirror (never drop or silently mutate rows)
#   2. Keep all source columns as STRING so dirty values never fail load
#   3. Capture rescued data + audit metadata (_ingest_ts, _source_file)
#   4. Trigger availableNow=True -> incremental & Serverless-friendly
# ============================================================

from pyspark.sql import functions as F

# ---- Configuration ----
CATALOG = "workspace"
RAW_PATH = f"/Volumes/{CATALOG}/bronze/raw_landing/"
SCHEMA_PATH = f"/Volumes/{CATALOG}/bronze/checkpoints/patients_bronze/schema"
CHECKPOINT_PATH = f"/Volumes/{CATALOG}/bronze/checkpoints/patients_bronze/checkpoint"
TARGET_TABLE = f"{CATALOG}.bronze.patients_raw"

# ---- 1. Read stream with Auto Loader (cloudFiles) ----
raw_stream = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", SCHEMA_PATH)
    .option("cloudFiles.inferColumnTypes", "false")       # keep everything STRING in Bronze
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .option("cloudFiles.rescuedDataColumn", "_rescued_data")
    .option("header", "true")
    .option("mode", "PERMISSIVE")                         # never fail on corrupt rows
    .load(RAW_PATH)
)

# ---- 2. Add Bronze lineage & audit metadata ----
# Note: Use `_metadata.*` (Unity Catalog & Serverless safe; input_file_name() is deprecated).
bronze_stream = (
    raw_stream
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_file_mod_ts", F.col("_metadata.file_modification_time"))
    .withColumn("_ingest_ts", F.current_timestamp())
)

# ---- 3. Write incrementally to Delta table ----
query = (
    bronze_stream.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_PATH)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(TARGET_TABLE)
)

query.awaitTermination()

# ---- 4. Quick Bronze verification & return metrics to DABs CLI ----
import json

row_count = spark.table(TARGET_TABLE).count()
print(f"Bronze table row count: {row_count}")
spark.table(TARGET_TABLE).printSchema()
spark.table(TARGET_TABLE).show(10, truncate=False)
dbutils.notebook.exit(json.dumps({"bronze_table": TARGET_TABLE, "row_count": row_count}))
