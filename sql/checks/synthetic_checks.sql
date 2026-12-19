-- =====================================================================
-- Synthetic-data integrity checks in BigQuery
-- Same checks as src/validate_synthetic.py, but on the LIVE warehouse:
-- the original CSV in the raw bucket is compared with the batch rows
-- of fact_machine_cycle (event_id IS NULL = the 10,000 historical cycles).
--
-- Step 1: set your bucket name, then run the CREATE EXTERNAL TABLE (reads the CSV in place, copies nothing).
-- Step 2: run the SELECT. Every row must say PASS.
-- Step 3: the two fingerprints must equal the ones printed by the local test:
--           original values   021db2bafbba0c906c8e4cebc1885465
--           synthetic columns 6e310ff5d180da687ab30749b4d85073
--         Equal fingerprints = the Dataproc run in GCP produced exactly the same data
--         as the local run (deterministic) and BigQuery holds the original values unchanged.
-- =====================================================================

-- Step 1: the original file as a table (column names of the CSV header are replaced)
CREATE OR REPLACE EXTERNAL TABLE ai4i_warehouse.ext_raw_ai4i2020 (
  udi INT64, product_id STRING, type STRING, air_temp_k FLOAT64, process_temp_k FLOAT64,
  rotational_speed_rpm INT64, torque_nm FLOAT64, tool_wear_min INT64, machine_failure INT64,
  twf INT64, hdf INT64, pwf INT64, osf INT64, rnf INT64)
OPTIONS (format = 'CSV', uris = ['gs://YOUR_RAW_BUCKET/ai4i2020.csv'], skip_leading_rows = 1);

-- Step 2: all checks, one row each
WITH raw AS (SELECT * FROM ai4i_warehouse.ext_raw_ai4i2020),
batch AS (SELECT * FROM ai4i_warehouse.fact_machine_cycle WHERE event_id IS NULL),
allrows AS (SELECT f.*, DATETIME(f.cycle_ts, 'Europe/Berlin') AS local_ts, m.product_type AS machine_type
            FROM ai4i_warehouse.fact_machine_cycle f
            LEFT JOIN ai4i_warehouse.dim_machine m USING (machine_id)),
diffs AS (
  SELECT
    COUNTIF(b.cycle_id IS NULL) AS missing,
    COUNTIF(r.udi IS NULL)      AS added,
    COUNTIF(r.udi IS NOT NULL AND b.cycle_id IS NOT NULL AND (
      r.product_id IS DISTINCT FROM b.product_serial OR r.type IS DISTINCT FROM b.product_type
      OR r.air_temp_k IS DISTINCT FROM b.air_temp_k OR r.process_temp_k IS DISTINCT FROM b.process_temp_k
      OR r.rotational_speed_rpm IS DISTINCT FROM b.rotational_speed_rpm OR r.torque_nm IS DISTINCT FROM b.torque_nm
      OR r.tool_wear_min IS DISTINCT FROM b.tool_wear_min OR r.machine_failure IS DISTINCT FROM b.machine_failure_raw
      OR r.twf IS DISTINCT FROM b.twf OR r.hdf IS DISTINCT FROM b.hdf OR r.pwf IS DISTINCT FROM b.pwf
      OR r.osf IS DISTINCT FROM b.osf OR r.rnf IS DISTINCT FROM b.rnf)) AS changed_rows
  FROM raw r FULL JOIN batch b ON r.udi = b.cycle_id
),
fp AS (
  SELECT
    (SELECT TO_HEX(MD5(STRING_AGG(CONCAT(CAST(udi AS STRING), '|', product_id, '|', type, '|',
        FORMAT('%.1f', air_temp_k), '|', FORMAT('%.1f', process_temp_k), '|', CAST(rotational_speed_rpm AS STRING), '|',
        FORMAT('%.1f', torque_nm), '|', CAST(tool_wear_min AS STRING), '|', CAST(machine_failure AS STRING), '|',
        CAST(twf AS STRING), '|', CAST(hdf AS STRING), '|', CAST(pwf AS STRING), '|', CAST(osf AS STRING), '|',
        CAST(rnf AS STRING)), '\n' ORDER BY udi))) FROM raw) AS fp_csv,
    (SELECT TO_HEX(MD5(STRING_AGG(CONCAT(CAST(cycle_id AS STRING), '|', product_serial, '|', product_type, '|',
        FORMAT('%.1f', air_temp_k), '|', FORMAT('%.1f', process_temp_k), '|', CAST(rotational_speed_rpm AS STRING), '|',
        FORMAT('%.1f', torque_nm), '|', CAST(tool_wear_min AS STRING), '|', CAST(machine_failure_raw AS STRING), '|',
        CAST(twf AS STRING), '|', CAST(hdf AS STRING), '|', CAST(pwf AS STRING), '|', CAST(osf AS STRING), '|',
        CAST(rnf AS STRING)), '\n' ORDER BY cycle_id))) FROM batch) AS fp_fact,
    (SELECT TO_HEX(MD5(STRING_AGG(CONCAT(CAST(cycle_id AS STRING), '|', CAST(UNIX_SECONDS(cycle_ts) AS STRING), '|',
        CAST(cycle_date AS STRING), '|', shift, '|', machine_id), '\n' ORDER BY cycle_id))) FROM batch) AS fp_synth
)
SELECT check_id, description, IF(ok, 'PASS', 'FAIL') AS result, detail FROM (
  SELECT 'A1' AS check_id, 'row count CSV = batch rows in fact table' AS description,
         (SELECT COUNT(*) FROM raw) = (SELECT COUNT(*) FROM batch) AS ok,
         FORMAT('%d / %d', (SELECT COUNT(*) FROM raw), (SELECT COUNT(*) FROM batch)) AS detail
  UNION ALL SELECT 'A2', 'same cycles: none missing, none added', missing = 0 AND added = 0,
         FORMAT('missing %d, added %d', missing, added) FROM diffs
  UNION ALL SELECT 'A3', 'every original value identical (13 columns)', changed_rows = 0,
         FORMAT('%d rows with a changed value', changed_rows) FROM diffs
  UNION ALL SELECT 'A4', 'MD5 fingerprint of original values: CSV = fact', fp_csv = fp_fact, fp_fact FROM fp
  UNION ALL SELECT 'B1', 'no NULLs in synthetic columns (all rows)',
         COUNTIF(cycle_ts IS NULL OR cycle_date IS NULL OR shift IS NULL OR machine_id IS NULL) = 0,
         FORMAT('%d NULLs in %d rows', COUNTIF(cycle_ts IS NULL OR cycle_date IS NULL OR shift IS NULL OR machine_id IS NULL), COUNT(*)) FROM allrows
  UNION ALL SELECT 'B2', 'batch timestamps within 1 Sep - 30 Nov 2026',
         COUNTIF(cycle_date NOT BETWEEN '2026-09-01' AND '2026-11-30') = 0,
         FORMAT('%t .. %t', MIN(cycle_date), MAX(cycle_date)) FROM batch
  UNION ALL SELECT 'B3', 'cycle_date = Berlin date of cycle_ts (all rows)',
         COUNTIF(cycle_date != DATE(local_ts)) = 0, FORMAT('%d wrong', COUNTIF(cycle_date != DATE(local_ts))) FROM allrows
  UNION ALL SELECT 'B4', 'shift matches Berlin hour (all rows)',
         COUNTIF(shift != CASE WHEN EXTRACT(HOUR FROM local_ts) BETWEEN 6 AND 13 THEN 'MORNING'
                               WHEN EXTRACT(HOUR FROM local_ts) BETWEEN 14 AND 21 THEN 'AFTERNOON' ELSE 'NIGHT' END) = 0,
         FORMAT('%d wrong', COUNTIF(shift != CASE WHEN EXTRACT(HOUR FROM local_ts) BETWEEN 6 AND 13 THEN 'MORNING'
                               WHEN EXTRACT(HOUR FROM local_ts) BETWEEN 14 AND 21 THEN 'AFTERNOON' ELSE 'NIGHT' END)) FROM allrows
  UNION ALL SELECT 'B5', 'machine exists and fits product type (all rows)',
         COUNTIF(machine_type IS NULL OR machine_type != product_type) = 0,
         FORMAT('%d wrong', COUNTIF(machine_type IS NULL OR machine_type != product_type)) FROM allrows
  UNION ALL SELECT 'B6', 'synthetic fingerprint = local run (deterministic)',
         fp_synth = '6e310ff5d180da687ab30749b4d85073', fp_synth FROM fp
)
ORDER BY check_id;
