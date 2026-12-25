# Databricks notebook source
# Step 2A: Idempotent Unity Catalog setup (runs on Serverless via DABs)

CATALOG = "workspace"

for sql_stmt in [
    f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.bronze COMMENT 'Raw immutable layer'",
    f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.silver COMMENT 'Cleaned & validated layer'",
    f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.gold COMMENT 'Analytics-ready star schema'",
    f"CREATE VOLUME IF NOT EXISTS {CATALOG}.bronze.raw_landing COMMENT 'Raw CSV landing zone'",
    f"CREATE VOLUME IF NOT EXISTS {CATALOG}.bronze.checkpoints COMMENT 'Auto Loader schema & checkpoints'",
]:
    spark.sql(sql_stmt)

print("Unity Catalog setup complete:")
spark.sql(f"SHOW SCHEMAS IN {CATALOG}").show(truncate=False)
spark.sql(f"SHOW VOLUMES IN {CATALOG}.bronze").show(truncate=False)
