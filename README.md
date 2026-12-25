# Healthcare Medallion Lakehouse (Databricks + DABs + GitHub Actions)

End-to-end incremental **Medallion Architecture** pipeline built on **Databricks Free Edition (Serverless + Unity Catalog)**, orchestrated with **Databricks Asset Bundles (`databricks.yml`)**, tested with **`pytest`**, and checked via **GitHub Actions CI**.

## Architecture

```mermaid
flowchart LR
    Raw["Raw CSVs\n(Unity Catalog Volume)"] --> B["Bronze\nAuto Loader (cloudFiles)\nAppend-only + Metadata"]
    B --> S["Silver\nCleanse, Validate, Dedup\nSCD1 + SCD2 MERGE"]
    B --> Q["Quarantine\nFailed Rows + _dq_errors"]
    S --> G["Gold Star Schema\ndim_patient (PII masked)\ndim_procedure\nfact_patient_procedures"]
    G --> K["KPI Marts\nkpi_revenue_by_category\nkpi_dq_health"]
```

## Key Data Engineering Fundamentals Covered
- **Unity Catalog Governance:** Managed schemas (`bronze`, `silver`, `gold`) and Volumes (`raw_landing`, `checkpoints`).
- **Incremental Streaming Ingestion:** Auto Loader (`cloudFiles`) with `availableNow=True`, schema evolution, `_rescued_data`, and `_metadata.file_path`.
- **Data Quality & Quarantine:** Sentinel-NULL normalization (`N/A`, `na`, `none`, `-`), regex checks, E.164 phone normalization, CPT reference-table join, mismatch detection, never silently dropping bad rows.
- **Deduplication & History:** `ROW_NUMBER()` dedup (exact + near-duplicates), SHA-256 `_record_hash` change detection, **SCD Type 1** upsert and **SCD Type 2** history `MERGE`.
- **Dimensional Modeling & Optimization:** Kimball star schema, surrogate keys, masked PII in Gold, **Liquid Clustering** (`CLUSTER BY`) + `OPTIMIZE`, and Data Observability KPI mart.
- **Software Engineering & CI/CD:** Infrastructure-as-Code (`databricks.yml`), reusable pure-Python DQ rules (`src/dq_rules.py`), `pytest` unit tests, and GitHub Actions CI.

## Quick Start (PowerShell)

```powershell
# 1. Authenticate Databricks CLI
databricks auth login --host https://<your-workspace-url> --profile DEFAULT

# 2. Validate, deploy & run the 4-task Serverless DAG
databricks bundle validate
databricks bundle deploy
databricks bundle run medallion_pipeline_job

# 3. Run local unit tests
pytest -v
```

## Test Incremental CDC + SCD Type 2
1. Upload `data/raw/patients_batch_2_cdc.csv` into `/Volumes/workspace/bronze/raw_landing/`.
2. Re-run `databricks bundle run medallion_pipeline_job`.
   - `PAT-00001` & `PAT-00184` trigger **SCD2** (old row `is_current=FALSE`, new row `is_current=TRUE`).
   - `PAT-00501` & `PAT-00502` insert as new encounters.
   - `PAT-00503` routes cleanly to `workspace.silver.patients_quarantine`.
3. Inspect results with `sql/04_verify_gold_and_scd2.sql`.
