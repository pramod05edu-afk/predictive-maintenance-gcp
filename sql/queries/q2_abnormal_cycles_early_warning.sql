-- Q2 - ABNORMAL BEHAVIOUR: Which cycles ran under abnormal conditions but did
--      NOT fail yet?  -> Early-warning list for the maintenance team.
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
