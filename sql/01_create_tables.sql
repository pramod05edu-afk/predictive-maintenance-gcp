-- =====================================================================
-- One-time setup: fact table and daily summary table.
-- Run AFTER the dimensions and stg_fact_machine_cycle are loaded (docs/setup.md, step 3).
--
-- PARTITION BY cycle_date -> a query with a date filter reads only those days.
-- CLUSTER BY ...          -> inside a day, BigQuery skips blocks the filters do not need.
-- =====================================================================

-- 1) Empty fact table: columns of the staging table + two columns for streamed events.
--    Batch rows keep NULL in both; the MERGE (02_merge_batch.sql) fills the table.
CREATE TABLE IF NOT EXISTS ai4i_warehouse.fact_machine_cycle
PARTITION BY cycle_date
CLUSTER BY machine_id, product_type, risk_level, shift
OPTIONS (description = "One row per machine cycle. Batch rows: event_id NULL (MERGE); streamed rows: event_id set.")
AS
SELECT s.*, CAST(NULL AS STRING) AS event_id, CAST(NULL AS TIMESTAMP) AS event_ts
FROM ai4i_warehouse.stg_fact_machine_cycle AS s
WHERE FALSE;

-- 2) One row per day, written by POST /summary.
CREATE TABLE IF NOT EXISTS ai4i_warehouse.daily_machine_summary (
  summary_date          DATE      NOT NULL,
  total_cycles          INT64,
  total_failures        INT64,
  failure_rate_pct      FLOAT64,
  high_risk_cycles      INT64,
  anomalies             INT64,
  streamed_events_total INT64,
  events_last_24h       INT64,
  failures_last_24h     INT64,
  high_risk_last_24h    INT64,
  computed_at           TIMESTAMP
);
