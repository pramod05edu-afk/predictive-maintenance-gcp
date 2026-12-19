-- =====================================================================
-- Everything the dashboard reads.
-- =====================================================================

-- One flat, analysis-ready view = fact table + all 5 dimensions.
--    The dashboard only ever queries this view, so the star schema stays the
--    single source of truth and new rows (batch MERGE or streamed) appear instantly.
--    LEFT JOINs: a row is never hidden just because a dimension is missing.
CREATE OR REPLACE VIEW ai4i_warehouse.v_cycle_enriched AS
SELECT
  -- keys and time
  f.cycle_id, f.cycle_ts, f.cycle_date, f.shift,
  d.year, d.quarter, d.month, d.month_name, d.year_month, d.iso_week,
  d.day_of_week, d.day_name, d.is_weekend,
  -- machine
  f.machine_id, m.line_id, m.line_name, m.hall, m.install_date,
  -- product
  f.product_serial, f.product_type, p.quality_level,
  -- measurements
  f.air_temp_c, f.process_temp_c, f.temp_diff_k, f.rotational_speed_rpm, f.torque_nm,
  f.power_w, f.tool_wear_min, f.strain_pct_of_limit,
  f.wear_band_id, w.wear_band_label, w.maintenance_stage,
  -- outcome and risk
  f.is_failure, f.failure_mode_code, fm.failure_mode_name, fm.category AS failure_category,
  f.is_anomaly, f.risk_level, f.label_issue,
  f.heat_risk_flag, f.power_risk_flag, f.overstrain_risk_flag, f.tool_wear_risk_flag,
  f.statistical_outlier_flag,
  -- lineage: where did the row come from?
  IF(f.event_id IS NULL, 'BATCH', 'STREAM') AS source,
  f.event_id, f.loaded_at
FROM ai4i_warehouse.fact_machine_cycle      AS f
LEFT JOIN ai4i_warehouse.dim_machine        AS m  ON f.machine_id = m.machine_id
LEFT JOIN ai4i_warehouse.dim_date           AS d  ON f.cycle_date = d.date
LEFT JOIN ai4i_warehouse.dim_product_type   AS p  ON f.product_type = p.product_type
LEFT JOIN ai4i_warehouse.dim_failure_mode   AS fm ON f.failure_mode_code = fm.failure_mode_code
LEFT JOIN ai4i_warehouse.dim_wear_band      AS w  ON f.wear_band_id = w.wear_band_id;
