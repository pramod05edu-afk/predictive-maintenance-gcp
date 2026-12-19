-- Warehouse checks (run one at a time in BigQuery Studio).

-- A) Nothing lost, everything enriched: expect missing_* = 0 and 50 machines
SELECT COUNT(*)                          AS total_rows,
       COUNTIF(event_id IS NOT NULL)     AS streamed_rows,
       COUNTIF(cycle_ts IS NULL)         AS missing_ts,
       COUNTIF(machine_id IS NULL)       AS missing_machine,
       COUNT(DISTINCT machine_id)        AS machines,
       MIN(cycle_date) AS first_day, MAX(cycle_date) AS last_day
FROM ai4i_warehouse.fact_machine_cycle;

-- B) Star schema joins: expect 0 orphans
SELECT COUNTIF(m.machine_id IS NULL) AS orphan_machine,
       COUNTIF(d.date IS NULL)       AS orphan_date
FROM ai4i_warehouse.fact_machine_cycle f
LEFT JOIN ai4i_warehouse.dim_machine m ON f.machine_id = m.machine_id
LEFT JOIN ai4i_warehouse.dim_date    d ON f.cycle_date = d.date;

-- C) Trend by month (the new time dimension in action)
SELECT d.year_month, COUNT(*) AS cycles, SUM(f.is_failure) AS failures,
       ROUND(100 * AVG(f.is_failure), 2) AS failure_rate_pct
FROM ai4i_warehouse.fact_machine_cycle f
JOIN ai4i_warehouse.dim_date d ON f.cycle_date = d.date
GROUP BY d.year_month ORDER BY d.year_month;

-- D) Drill-down: production line -> machine
SELECT m.line_name, f.machine_id, COUNT(*) AS cycles, SUM(f.is_failure) AS failures
FROM ai4i_warehouse.fact_machine_cycle f
JOIN ai4i_warehouse.dim_machine m USING (machine_id)
GROUP BY m.line_name, f.machine_id ORDER BY failures DESC LIMIT 10;
