-- =====================================================================
-- Is the table partitioned, and how much less does a query read?
-- Run each block on its own in BigQuery Studio (select it, then Run).
-- =====================================================================

-- A) Table settings: the partition column and the 4 clustering columns in order
SELECT column_name, is_partitioning_column, clustering_ordinal_position
FROM ai4i_warehouse.INFORMATION_SCHEMA.COLUMNS
WHERE table_name = 'fact_machine_cycle'
  AND (is_partitioning_column = 'YES' OR clustering_ordinal_position IS NOT NULL)
ORDER BY clustering_ordinal_position;

-- B) One partition per day (Sep-Nov batch days + the streamed December days)
SELECT partition_id, total_rows, total_logical_bytes
FROM ai4i_warehouse.INFORMATION_SCHEMA.PARTITIONS
WHERE table_name = 'fact_machine_cycle'
ORDER BY partition_id DESC;

-- C) The SAME dashboard-style question on both tables: last 7 days, one machine type.
--    Before you click Run, read the estimate at the top right of the editor:
--    "This query will process X when run".
--    RAND() <= 1 is always true; it only stops BigQuery from answering from its cache.

-- C0) Unpartitioned copy, only needed for this comparison (drop it afterwards)
CREATE OR REPLACE TABLE ai4i_warehouse.fact_machine_cycle_unpartitioned AS
SELECT * FROM ai4i_warehouse.fact_machine_cycle;

-- C1) BEFORE: unpartitioned table -> reads every row
SELECT machine_id, COUNT(*) AS cycles, ROUND(100 * AVG(is_failure), 2) AS failure_rate_pct
FROM ai4i_warehouse.fact_machine_cycle_unpartitioned
WHERE cycle_date >= DATE_SUB(CURRENT_DATE('Europe/Berlin'), INTERVAL 7 DAY)
  AND product_type = 'L' AND RAND() <= 1
GROUP BY machine_id ORDER BY failure_rate_pct DESC;

-- C2) AFTER: partitioned + clustered table -> reads only the last 8 daily partitions
SELECT machine_id, COUNT(*) AS cycles, ROUND(100 * AVG(is_failure), 2) AS failure_rate_pct
FROM ai4i_warehouse.fact_machine_cycle
WHERE cycle_date >= DATE_SUB(CURRENT_DATE('Europe/Berlin'), INTERVAL 7 DAY)
  AND product_type = 'L' AND RAND() <= 1
GROUP BY machine_id ORDER BY failure_rate_pct DESC;

-- D) What the two queries actually read and were billed (run right after C1 and C2).
--    If the dataset is not in europe-west3, change the region (e.g. `region-eu`).
SELECT creation_time, total_bytes_processed, total_bytes_billed,
       REGEXP_EXTRACT(query, r'FROM (ai4i_warehouse\.\w+)') AS table_read
FROM `region-europe-west3`.INFORMATION_SCHEMA.JOBS_BY_USER
WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 MINUTE)
  AND query LIKE '%RAND() <= 1%' AND query NOT LIKE '%JOBS_BY_USER%' AND statement_type = 'SELECT'
ORDER BY creation_time DESC
LIMIT 4;
