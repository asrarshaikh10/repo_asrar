# Databricks notebook source
# ============================================================
# Step 3: Silver Layer - Cleanse, Validate, Quarantine, Dedup & SCD2
# Outputs:
#   - workspace.silver.ref_cpt_codes         (CPT master reference)
#   - workspace.silver.patients_clean        (SCD1 current clean table)
#   - workspace.silver.patients_history_scd2 (SCD2 full change history)
#   - workspace.silver.patients_quarantine   (failed DQ rows w/ reasons)
# ============================================================

import json
from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = "workspace"
BRONZE_TABLE = f"{CATALOG}.bronze.patients_raw"
REF_CPT_TABLE = f"{CATALOG}.silver.ref_cpt_codes"
CLEAN_TABLE = f"{CATALOG}.silver.patients_clean"
SCD2_TABLE = f"{CATALOG}.silver.patients_history_scd2"
QUARANTINE_TABLE = f"{CATALOG}.silver.patients_quarantine"

# ---- 1. Seed CPT Master Reference Table (idempotent) ----
cpt_seed = [
    ("99213", "Office Visit - Established Patient (Low)", "E&M", 110.00),
    ("99214", "Office Visit - Established Patient (Moderate)", "E&M", 165.00),
    ("99203", "Office Visit - New Patient (Low)", "E&M", 150.00),
    ("99283", "Emergency Dept Visit (Moderate)", "Emergency", 420.00),
    ("71046", "Chest X-Ray (2 Views)", "Radiology", 130.00),
    ("93000", "Electrocardiogram (ECG) Complete", "Cardiology", 95.00),
    ("85025", "Complete Blood Count (CBC) w/ Diff", "Laboratory", 45.00),
    ("80053", "Comprehensive Metabolic Panel", "Laboratory", 60.00),
    ("36415", "Collection of Venous Blood", "Laboratory", 25.00),
    ("70553", "MRI Brain w/ & w/o Contrast", "Radiology", 1250.00),
    ("74177", "CT Abdomen and Pelvis w/ Contrast", "Radiology", 890.00),
    ("45378", "Colonoscopy - Diagnostic", "Gastroenterology", 980.00),
    ("90471", "Immunization Administration", "Preventive", 40.00),
    ("29881", "Knee Arthroscopy w/ Meniscectomy", "Orthopedics", 2400.00),
    ("87880", "Rapid Strep A Test", "Laboratory", 35.00),
    ("97110", "Therapeutic Exercise (15 min)", "Rehab", 75.00),
    ("83036", "Hemoglobin A1c Test", "Laboratory", 50.00),
    ("76700", "Abdominal Ultrasound Complete", "Radiology", 310.00),
]
cpt_df = spark.createDataFrame(
    cpt_seed,
    ["cpt_code", "official_procedure", "category", "standard_charge_usd"],
)
cpt_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(REF_CPT_TABLE)

# ---- 2. Helper: convert sentinel null strings -> true SQL NULL ----
NULL_TOKENS = ["", "NULL", "N/A", "NA", "NONE", "-"]

def null_if_sentinel(col_name: str):
    trimmed = F.trim(F.col(col_name))
    return F.when(
        F.col(col_name).isNull() | F.upper(trimmed).isin(NULL_TOKENS),
        F.lit(None).cast("string"),
    ).otherwise(trimmed)

# ---- 3. Read Bronze & Cleanse / Standardize ----
bronze_df = spark.table(BRONZE_TABLE)
bronze_count = bronze_df.count()

raw_norm = (
    bronze_df
    .withColumn("patient_id_norm", null_if_sentinel("patient_id"))
    .withColumn("patient_name_norm", null_if_sentinel("patient_name"))
    .withColumn("procedure_norm", null_if_sentinel("procedure"))
    .withColumn("cpt_code_norm", null_if_sentinel("cpt_code"))
    .withColumn("email_norm", null_if_sentinel("email_id"))
    .withColumn("mob_no_norm", null_if_sentinel("mob_no"))
)

cleansed = (
    raw_norm
    .withColumn("patient_id_clean", F.upper(F.col("patient_id_norm")))
    .withColumn(
        "patient_name_clean",
        F.when(
            F.col("patient_name_norm").isNotNull(),
            F.initcap(
                F.trim(
                    F.regexp_replace(
                        F.regexp_replace(F.col("patient_name_norm"), r"[^A-Za-z\s'-]", " "),
                        r"\s+",
                        " ",
                    )
                )
            ),
        ),
    )
    .withColumn(
        "procedure_clean",
        F.when(
            F.col("procedure_norm").isNotNull(),
            F.trim(F.regexp_replace(F.col("procedure_norm"), r"\s+", " ")),
        ),
    )
    .withColumn("cpt_code_clean", F.upper(F.col("cpt_code_norm")))
    .withColumn("email_clean", F.lower(F.col("email_norm")))
    # Normalize phones: strip non-digits; accept 10 digits or 11 starting with '1'
    .withColumn("_phone_digits", F.regexp_replace(F.col("mob_no_norm"), r"\D", ""))
    .withColumn(
        "_phone_10",
        F.when(F.length("_phone_digits") == 10, F.col("_phone_digits"))
        .when(
            (F.length("_phone_digits") == 11) & F.col("_phone_digits").startswith("1"),
            F.substring("_phone_digits", 2, 10),
        ),
    )
    .withColumn(
        "mob_no_clean",
        F.when(
            F.col("_phone_10").isNotNull() & (~F.col("_phone_10").rlike(r"^(\d)\1{9}$")),
            F.concat(
                F.lit("+1-"),
                F.substring("_phone_10", 1, 3),
                F.lit("-"),
                F.substring("_phone_10", 4, 3),
                F.lit("-"),
                F.substring("_phone_10", 7, 4),
            ),
        ),
    )
)

# ---- 4. Join CPT Reference & Evaluate Data-Quality Rules ----
ref_df = spark.table(REF_CPT_TABLE)

EMAIL_REGEX = r"^[a-z0-9._%+-]+@(?:[a-z0-9-]+\.)+[a-z]{2,}$"
PATIENT_ID_REGEX = r"^PAT-\d{5}$"
CPT_REGEX = r"^\d{5}$"

dq_evaluated = (
    cleansed.alias("s")
    .join(ref_df.alias("r"), F.col("s.cpt_code_clean") == F.col("r.cpt_code"), "left")
    .select("s.*", "r.official_procedure", "r.category", "r.standard_charge_usd")
    .withColumn(
        "_dq_errors",
        F.filter(
            F.array(
                F.when(
                    F.col("patient_id_clean").isNull() | (~F.col("patient_id_clean").rlike(PATIENT_ID_REGEX)),
                    F.lit("INVALID_PATIENT_ID"),
                ),
                F.when(
                    F.col("patient_name_clean").isNull() | (F.length("patient_name_clean") < 2),
                    F.lit("NULL_PATIENT_NAME"),
                ),
                F.when(
                    F.col("cpt_code_clean").isNull()
                    | (~F.col("cpt_code_clean").rlike(CPT_REGEX))
                    | F.col("official_procedure").isNull(),
                    F.lit("INVALID_CPT_CODE"),
                ),
                F.when(
                    F.col("procedure_clean").isNull() | (F.upper("procedure_clean") == "UNKNOWN_PROC"),
                    F.lit("NULL_OR_UNKNOWN_PROCEDURE"),
                ),
                F.when(
                    F.col("official_procedure").isNotNull()
                    & F.col("procedure_clean").isNotNull()
                    & (F.upper("procedure_clean") != "UNKNOWN_PROC")
                    & (F.lower("procedure_clean") != F.lower("official_procedure")),
                    F.lit("CPT_PROCEDURE_MISMATCH"),
                ),
                F.when(F.col("email_clean").isNull(), F.lit("NULL_EMAIL")),
                F.when(
                    F.col("email_clean").isNotNull()
                    & ((~F.col("email_clean").rlike(EMAIL_REGEX)) | F.col("email_clean").contains("..")),
                    F.lit("INVALID_EMAIL"),
                ),
                F.when(F.col("mob_no_norm").isNull(), F.lit("NULL_PHONE")),
                F.when(
                    F.col("mob_no_norm").isNotNull() & F.col("mob_no_clean").isNull(),
                    F.lit("INVALID_PHONE"),
                ),
            ),
            lambda x: x.isNotNull(),
        ),
    )
)

# ---- 5. Split Valid vs Quarantine ----
quarantine_df = (
    dq_evaluated
    .filter(F.size("_dq_errors") > 0)
    .select(
        "patient_id", "patient_name", "procedure", "cpt_code", "email_id", "mob_no",
        "_dq_errors", "_source_file", "_ingest_ts",
        F.current_timestamp().alias("_quarantined_ts"),
    )
)
quarantine_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(QUARANTINE_TABLE)
quarantine_count = quarantine_df.count()

valid_raw = dq_evaluated.filter(F.size("_dq_errors") == 0)
valid_pre_dedup = valid_raw.count()

# ---- 6. Deduplicate (Exact + Near-Duplicates by patient_id + cpt_code) ----
dedup_win = Window.partitionBy("patient_id_clean", "cpt_code_clean").orderBy(
    F.col("_file_mod_ts").desc(),
    F.col("_ingest_ts").desc(),
    F.col("email_clean").desc_nulls_last(),
)

deduped_df = (
    valid_raw
    .withColumn("_rn", F.row_number().over(dedup_win))
    .filter(F.col("_rn") == 1)
    .select(
        F.col("patient_id_clean").alias("patient_id"),
        F.col("patient_name_clean").alias("patient_name"),
        F.col("official_procedure").alias("procedure"),
        F.col("cpt_code_clean").alias("cpt_code"),
        F.col("category").alias("procedure_category"),
        F.col("standard_charge_usd").cast("decimal(10,2)").alias("standard_charge_usd"),
        F.col("email_clean").alias("email_id"),
        F.col("mob_no_clean").alias("mob_no"),
        F.col("_source_file"),
        F.col("_ingest_ts"),
        F.current_timestamp().alias("_silver_ts"),
    )
    .withColumn(
        "_record_hash",
        F.sha2(
            F.concat_ws("|", "patient_name", "procedure", "procedure_category", "email_id", "mob_no"),
            256,
        ),
    )
)

deduped_df.createOrReplaceTempView("silver_staged")
clean_staged_count = deduped_df.count()
duplicates_removed = valid_pre_dedup - clean_staged_count

# ---- 7. SCD Type 1 Upsert -> silver.patients_clean ----
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {CLEAN_TABLE} (
        patient_id          STRING,
        patient_name        STRING,
        procedure           STRING,
        cpt_code            STRING,
        procedure_category  STRING,
        standard_charge_usd DECIMAL(10,2),
        email_id            STRING,
        mob_no              STRING,
        _source_file        STRING,
        _ingest_ts          TIMESTAMP,
        _silver_ts          TIMESTAMP,
        _record_hash        STRING
    ) USING DELTA
""")

spark.sql(f"""
    MERGE INTO {CLEAN_TABLE} AS t
    USING silver_staged AS s
      ON t.patient_id = s.patient_id AND t.cpt_code = s.cpt_code
    WHEN MATCHED AND t._record_hash <> s._record_hash THEN
      UPDATE SET *
    WHEN NOT MATCHED THEN
      INSERT *
""")

# ---- 8. SCD Type 2 History -> silver.patients_history_scd2 ----
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {SCD2_TABLE} (
        patient_id          STRING,
        patient_name        STRING,
        procedure           STRING,
        cpt_code            STRING,
        procedure_category  STRING,
        standard_charge_usd DECIMAL(10,2),
        email_id            STRING,
        mob_no              STRING,
        _record_hash        STRING,
        effective_start_ts  TIMESTAMP,
        effective_end_ts    TIMESTAMP,
        is_current          BOOLEAN
    ) USING DELTA
""")

# Classic SCD2 staged MERGE:
#   - Matched rows (non-NULL merge_key) expire old active version
#   - NULL merge_key rows insert the brand-new active version
spark.sql(f"""
    MERGE INTO {SCD2_TABLE} AS t
    USING (
        SELECT
            CONCAT(s.patient_id, '||', s.cpt_code) AS merge_key,
            s.*
        FROM silver_staged s

        UNION ALL

        SELECT
            NULL AS merge_key,
            s.*
        FROM silver_staged s
        JOIN {SCD2_TABLE} cur
          ON cur.patient_id = s.patient_id
         AND cur.cpt_code = s.cpt_code
         AND cur.is_current = TRUE
        WHERE cur._record_hash <> s._record_hash
    ) AS u
      ON CONCAT(t.patient_id, '||', t.cpt_code) = u.merge_key
     AND t.is_current = TRUE
    WHEN MATCHED AND t._record_hash <> u._record_hash THEN
      UPDATE SET
        t.effective_end_ts = current_timestamp(),
        t.is_current       = FALSE
    WHEN NOT MATCHED THEN
      INSERT (
        patient_id, patient_name, procedure, cpt_code, procedure_category,
        standard_charge_usd, email_id, mob_no, _record_hash,
        effective_start_ts, effective_end_ts, is_current
      )
      VALUES (
        u.patient_id, u.patient_name, u.procedure, u.cpt_code, u.procedure_category,
        u.standard_charge_usd, u.email_id, u.mob_no, u._record_hash,
        current_timestamp(), NULL, TRUE
      )
""")

# ---- 9. DQ Summary & Exit Metrics (visible in PowerShell DABs output!) ----
summary = {
    "bronze_rows": bronze_count,
    "quarantined_rows": quarantine_count,
    "duplicates_removed": duplicates_removed,
    "silver_clean_rows": spark.table(CLEAN_TABLE).count(),
    "silver_scd2_rows": spark.table(SCD2_TABLE).count(),
    "dq_pass_rate_pct": round((valid_pre_dedup / bronze_count) * 100, 2) if bronze_count else 0.0,
}

# Print breakdown by error code
(
    spark.table(QUARANTINE_TABLE)
    .select(F.explode("_dq_errors").alias("dq_error"))
    .groupBy("dq_error")
    .count()
    .orderBy(F.desc("count"))
    .show(truncate=False)
)

dbutils.notebook.exit(json.dumps(summary))
