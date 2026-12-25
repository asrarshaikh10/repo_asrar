# Databricks notebook source
# ============================================================
# Step 4: Gold Layer - Star Schema, KPI Marts & Liquid Clustering
# Outputs (workspace.gold.*):
#   - dim_patient              (unique patient dim w/ masked PII)
#   - dim_procedure            (CPT dim w/ category & price tier)
#   - fact_patient_procedures  (encounter fact table, Liquid Clustered)
#   - kpi_revenue_by_category  (analytics-ready revenue mart)
#   - kpi_dq_health            (data quality observability mart)
# ============================================================

import json
from pyspark.sql import functions as F

CATALOG = "workspace"
BRONZE_RAW = f"{CATALOG}.bronze.patients_raw"
SILVER_CLEAN = f"{CATALOG}.silver.patients_clean"
SILVER_QUARANTINE = f"{CATALOG}.silver.patients_quarantine"
REF_CPT = f"{CATALOG}.silver.ref_cpt_codes"

DIM_PATIENT = f"{CATALOG}.gold.dim_patient"
DIM_PROCEDURE = f"{CATALOG}.gold.dim_procedure"
FACT_TABLE = f"{CATALOG}.gold.fact_patient_procedures"
KPI_REVENUE = f"{CATALOG}.gold.kpi_revenue_by_category"
KPI_DQ = f"{CATALOG}.gold.kpi_dq_health"

# ---- 1. dim_patient (unique grain: 1 row per patient, PII masked for BI) ----
spark.sql(f"""
    CREATE OR REPLACE TABLE {DIM_PATIENT}
    USING DELTA
    CLUSTER BY (patient_id)
    AS
    SELECT
        SHA2(patient_id, 256)                                          AS patient_sk,
        patient_id,
        MAX(patient_name)                                              AS patient_name,
        CONCAT(LEFT(MAX(email_id), 1), '***@', SPLIT(MAX(email_id), '@')[1]) AS email_masked,
        CONCAT('+1-***-***-', RIGHT(MAX(mob_no), 4))                   AS phone_masked,
        COUNT(*)                                                       AS total_procedures,
        CAST(SUM(standard_charge_usd) AS DECIMAL(12,2))              AS total_charge_usd,
        MAX(_silver_ts)                                                AS last_updated_ts
    FROM {SILVER_CLEAN}
    GROUP BY patient_id
""")

# ---- 2. dim_procedure (grain: 1 row per CPT code + price tier) ----
spark.sql(f"""
    CREATE OR REPLACE TABLE {DIM_PROCEDURE}
    USING DELTA
    CLUSTER BY (category, cpt_code)
    AS
    SELECT
        SHA2(cpt_code, 256)                                            AS procedure_sk,
        cpt_code,
        official_procedure                                             AS procedure_name,
        category,
        CAST(standard_charge_usd AS DECIMAL(10,2))                     AS standard_charge_usd,
        CASE
            WHEN standard_charge_usd < 100  THEN 'Low (<$100)'
            WHEN standard_charge_usd <= 500 THEN 'Medium ($100-$500)'
            ELSE 'High (>$500)'
        END                                                            AS price_tier
    FROM {REF_CPT}
""")

# ---- 3. fact_patient_procedures (grain: 1 row per patient x CPT) ----
spark.sql(f"""
    CREATE OR REPLACE TABLE {FACT_TABLE}
    USING DELTA
    CLUSTER BY (ingest_date, procedure_sk)
    AS
    SELECT
        SHA2(CONCAT(s.patient_id, '||', s.cpt_code), 256)              AS encounter_sk,
        SHA2(s.patient_id, 256)                                        AS patient_sk,
        SHA2(s.cpt_code, 256)                                          AS procedure_sk,
        s.patient_id,
        s.cpt_code,
        s.procedure_category,
        s.standard_charge_usd,
        TO_DATE(s._ingest_ts)                                          AS ingest_date,
        s._ingest_ts,
        s._silver_ts
    FROM {SILVER_CLEAN} s
""")

# ---- 4. KPI Mart: Revenue & Volume by Procedure Category ----
spark.sql(f"""
    CREATE OR REPLACE TABLE {KPI_REVENUE}
    USING DELTA
    AS
    WITH agg AS (
        SELECT
            d.category,
            COUNT(*)                                                   AS procedure_count,
            COUNT(DISTINCT f.patient_sk)                               AS unique_patients,
            CAST(SUM(f.standard_charge_usd) AS DECIMAL(14,2))          AS total_revenue_usd,
            CAST(AVG(f.standard_charge_usd) AS DECIMAL(10,2))          AS avg_charge_usd
        FROM {FACT_TABLE} f
        JOIN {DIM_PROCEDURE} d ON f.procedure_sk = d.procedure_sk
        GROUP BY d.category
    )
    SELECT
        category,
        procedure_count,
        unique_patients,
        total_revenue_usd,
        avg_charge_usd,
        ROUND(100.0 * total_revenue_usd / SUM(total_revenue_usd) OVER (), 2) AS revenue_share_pct,
        current_timestamp()                                            AS _refreshed_ts
    FROM agg
    ORDER BY total_revenue_usd DESC
""")

# ---- 5. KPI Mart: Data Quality Observability ----
spark.sql(f"""
    CREATE OR REPLACE TABLE {KPI_DQ}
    USING DELTA
    AS
    SELECT
        current_timestamp()                                            AS snapshot_ts,
        (SELECT COUNT(*) FROM {BRONZE_RAW})                            AS bronze_total_rows,
        (SELECT COUNT(*) FROM {SILVER_CLEAN})                          AS silver_clean_rows,
        (SELECT COUNT(*) FROM {SILVER_QUARANTINE})                     AS quarantine_rows,
        ROUND(
            100.0 * (
                (SELECT COUNT(*) FROM {BRONZE_RAW}) - (SELECT COUNT(*) FROM {SILVER_QUARANTINE})
            ) / NULLIF((SELECT COUNT(*) FROM {BRONZE_RAW}), 0),
            2
        )                                                              AS dq_pass_rate_pct
""")

# ---- 6. Optimize Gold tables (applies Liquid Clustering layout) ----
for tbl in [DIM_PATIENT, DIM_PROCEDURE, FACT_TABLE]:
    spark.sql(f"OPTIMIZE {tbl}")

# ---- 7. Return concise metrics to VS Code PowerShell ----
rev_total = float(spark.sql(f"SELECT COALESCE(SUM(total_revenue_usd), 0) FROM {KPI_REVENUE}").first()[0])
dq_row = spark.table(KPI_DQ).first()

summary = {
    "dim_patient_rows": spark.table(DIM_PATIENT).count(),
    "dim_procedure_rows": spark.table(DIM_PROCEDURE).count(),
    "fact_rows": spark.table(FACT_TABLE).count(),
    "kpi_categories": spark.table(KPI_REVENUE).count(),
    "total_revenue_usd": round(rev_total, 2),
    "dq_pass_rate_pct": float(dq_row["dq_pass_rate_pct"]),
}

spark.table(KPI_REVENUE).show(truncate=False)
dbutils.notebook.exit(json.dumps(summary))
