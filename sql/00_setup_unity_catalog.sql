-- ============================================================
-- Step 2A: Unity Catalog Setup (Medallion Architecture)
-- Uses default `workspace` catalog (works on Free Edition too).
-- On paid cloud workspaces, replace `workspace` with `healthcare_dev`
-- after running: CREATE CATALOG IF NOT EXISTS healthcare_dev;
-- ============================================================

USE CATALOG workspace;

-- 1. Create Medallion schemas (layers)
CREATE SCHEMA IF NOT EXISTS workspace.bronze
  COMMENT 'Raw immutable data as received from source systems11';

CREATE SCHEMA IF NOT EXISTS workspace.silver
  COMMENT 'Cleaned, deduplicated, validated, and conformed data';

CREATE SCHEMA IF NOT EXISTS workspace.gold
  COMMENT 'Analytics-ready star schema and business KPIs';

-- 2. Create managed Volumes (replaces legacy dbfs:/)
-- Keep incoming raw files SEPARATE from streaming state/checkpoints.
CREATE VOLUME IF NOT EXISTS workspace.bronze.raw_landing
  COMMENT 'Landing zone for incoming raw patient CSV files';

CREATE VOLUME IF NOT EXISTS workspace.bronze.checkpoints
  COMMENT 'Auto Loader schemaLocation and Structured Streaming checkpoints';

-- 3. Verify setup
SHOW SCHEMAS IN workspace;
SHOW VOLUMES IN workspace.bronze;
