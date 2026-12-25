-- ============================================================
-- Step 5: End-to-End Verification Queries (Databricks SQL Editor)
-- ============================================================

-- 1. Layer Row-Count Reconciliation
SELECT 'bronze.patients_raw'          AS table_name, COUNT(*) AS row_count FROM workspace.bronze.patients_raw
UNION ALL
SELECT 'silver.patients_clean',                      COUNT(*) FROM workspace.silver.patients_clean
UNION ALL
SELECT 'silver.patients_history_scd2',               COUNT(*) FROM workspace.silver.patients_history_scd2
UNION ALL
SELECT 'silver.patients_quarantine',                 COUNT(*) FROM workspace.silver.patients_quarantine
UNION ALL
SELECT 'gold.dim_patient',                           COUNT(*) FROM workspace.gold.dim_patient
UNION ALL
SELECT 'gold.dim_procedure',                         COUNT(*) FROM workspace.gold.dim_procedure
UNION ALL
SELECT 'gold.fact_patient_procedures',               COUNT(*) FROM workspace.gold.fact_patient_procedures;

-- 2. Quarantine Error Breakdown
SELECT dq_error, COUNT(*) AS affected_rows
FROM workspace.silver.patients_quarantine
LATERAL VIEW EXPLODE(_dq_errors) e AS dq_error
GROUP BY dq_error
ORDER BY affected_rows DESC;

-- 3. SCD Type 2 Audit (run AFTER uploading patients_batch_2_cdc.csv!)
SELECT patient_id, cpt_code, email_id, mob_no, effective_start_ts, effective_end_ts, is_current
FROM workspace.silver.patients_history_scd2
WHERE patient_id IN ('PAT-00001', 'PAT-00184', 'PAT-00501', 'PAT-00502')
ORDER BY patient_id, effective_start_ts;

-- 4. Gold Business KPIs
SELECT * FROM workspace.gold.kpi_revenue_by_category;
SELECT * FROM workspace.gold.kpi_dq_health;
SELECT * FROM workspace.gold.dim_patient LIMIT 10;
