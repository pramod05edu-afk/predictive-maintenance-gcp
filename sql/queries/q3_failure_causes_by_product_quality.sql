-- Q3 - FAILURE CAUSES: Which failure causes dominate for each product quality,
--      and under which operating conditions do they happen?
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
