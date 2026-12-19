-- =====================================================================
-- Create one VIEW per business question (run ONCE in BigQuery Studio).
-- Afterwards each answer is one short line, e.g.
--   SELECT * FROM ai4i_warehouse.v_q1_tool_wear_risk;
-- Views always read the current tables, so they show new data automatically.
-- =====================================================================

-- Q1 - MAINTENANCE RISK: At what tool age does failure risk rise, and does it
--      differ by product quality?  -> When should maintenance replace tools?
CREATE OR REPLACE VIEW ai4i_warehouse.v_q1_tool_wear_risk AS
SELECT
  w.wear_band_label,
  w.maintenance_stage,
  p.quality_level,
  COUNT(*)                                            AS cycles,
  SUM(f.is_failure)                                   AS failures,
  ROUND(100 * SUM(f.is_failure) / COUNT(*), 2)        AS failure_rate_pct,
  SUM(CASE WHEN f.risk_level = 'HIGH' THEN 1 ELSE 0 END) AS high_risk_cycles,
  ROUND(AVG(f.strain_pct_of_limit), 1)                AS avg_strain_pct_of_limit
FROM ai4i_warehouse.fact_machine_cycle AS f
JOIN ai4i_warehouse.dim_wear_band      AS w ON f.wear_band_id = w.wear_band_id
JOIN ai4i_warehouse.dim_product_type   AS p ON f.product_type = p.product_type
GROUP BY w.wear_band_id, w.wear_band_label, w.maintenance_stage, p.quality_level, p.product_type
ORDER BY w.wear_band_id, CASE p.product_type WHEN 'L' THEN 1 WHEN 'M' THEN 2 ELSE 3 END;

-- Q2 - ABNORMAL BEHAVIOUR: Which cycles ran under abnormal conditions but did
--      NOT fail yet?  -> Early-warning list for the maintenance team.
CREATE OR REPLACE VIEW ai4i_warehouse.v_q2_early_warning AS
SELECT
  f.cycle_id,
  f.product_serial,
  p.quality_level,
  f.tool_wear_min,
  f.rotational_speed_rpm,
  f.torque_nm,
  f.power_w,
  f.temp_diff_k,
  f.strain_pct_of_limit,
  TRIM(CONCAT(
    CASE WHEN f.heat_risk_flag = 1           THEN 'HEAT '       ELSE '' END,
    CASE WHEN f.power_risk_flag = 1          THEN 'POWER '      ELSE '' END,
    CASE WHEN f.overstrain_risk_flag = 1     THEN 'OVERSTRAIN ' ELSE '' END,
    CASE WHEN f.tool_wear_risk_flag = 1      THEN 'TOOL_WEAR '  ELSE '' END,
    CASE WHEN f.statistical_outlier_flag = 1 THEN 'OUTLIER'     ELSE '' END
  ))                                                  AS abnormal_signals,
  f.risk_level
FROM ai4i_warehouse.fact_machine_cycle AS f
JOIN ai4i_warehouse.dim_product_type   AS p ON f.product_type = p.product_type
WHERE f.is_failure = 0
  AND (f.is_anomaly = 1 OR f.risk_level = 'HIGH')
ORDER BY
  (f.heat_risk_flag + f.power_risk_flag + f.overstrain_risk_flag
   + f.tool_wear_risk_flag + f.statistical_outlier_flag) DESC,
  f.strain_pct_of_limit DESC
LIMIT 20;

-- Q3 - FAILURE CAUSES: Which failure causes dominate for each product quality,
--      and under which operating conditions do they happen?
CREATE OR REPLACE VIEW ai4i_warehouse.v_q3_failure_causes AS
SELECT
  p.quality_level,
  m.failure_mode_name,
  m.category,
  COUNT(*)                                     AS failures,
  ROUND(100 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY p.quality_level), 1)
                                               AS pct_of_quality_failures,
  ROUND(AVG(f.tool_wear_min), 0)               AS avg_tool_wear_min,
  ROUND(AVG(f.rotational_speed_rpm), 0)        AS avg_rpm,
  ROUND(AVG(f.torque_nm), 1)                   AS avg_torque_nm,
  ROUND(AVG(f.power_w), 0)                     AS avg_power_w,
  ROUND(AVG(f.temp_diff_k), 2)                 AS avg_temp_diff_k
FROM ai4i_warehouse.fact_machine_cycle AS f
JOIN ai4i_warehouse.dim_failure_mode   AS m ON f.failure_mode_code = m.failure_mode_code
JOIN ai4i_warehouse.dim_product_type   AS p ON f.product_type = p.product_type
WHERE f.is_failure = 1
GROUP BY p.quality_level, p.product_type, m.failure_mode_name, m.category
ORDER BY CASE p.product_type WHEN 'L' THEN 1 WHEN 'M' THEN 2 ELSE 3 END, failures DESC;

-- FINDING - LABEL QUALITY: Which rows had contradictory failure labels, and how were they resolved?
CREATE OR REPLACE VIEW ai4i_warehouse.v_finding_label_issues AS
SELECT label_issue, failure_mode_code, COUNT(*) AS cycles
FROM ai4i_warehouse.fact_machine_cycle
WHERE label_issue IS NOT NULL
GROUP BY label_issue, failure_mode_code
ORDER BY cycles DESC;
