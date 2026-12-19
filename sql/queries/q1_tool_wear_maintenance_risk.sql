-- Q1 - MAINTENANCE RISK: At what tool age does failure risk rise, and does it
--      differ by product quality?  -> When should maintenance replace tools?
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
