-- =====================================================================
-- Incremental batch load: staging table -> fact table.
-- Run after every batch run:
--   1) bq load --replace ai4i_warehouse.stg_fact_machine_cycle  <- curated Parquet
--   2) bq query --use_legacy_sql=false < sql/02_merge_batch.sql
-- Upsert on cycle_id, batch rows only (event_id IS NULL):
--   existing cycle  -> updated with the latest values (e.g. corrected data)
--   new cycle       -> inserted
--   streamed rows   -> never touched (they have event_id)
-- Re-running it changes nothing (idempotent).
-- =====================================================================
MERGE ai4i_warehouse.fact_machine_cycle AS T
USING ai4i_warehouse.stg_fact_machine_cycle AS S
ON T.cycle_id = S.cycle_id AND T.event_id IS NULL
WHEN MATCHED THEN UPDATE SET
  cycle_ts = S.cycle_ts,
  cycle_date = S.cycle_date,
  shift = S.shift,
  machine_id = S.machine_id,
  product_serial = S.product_serial,
  product_type = S.product_type,
  failure_mode_code = S.failure_mode_code,
  wear_band_id = S.wear_band_id,
  air_temp_k = S.air_temp_k,
  process_temp_k = S.process_temp_k,
  air_temp_c = S.air_temp_c,
  process_temp_c = S.process_temp_c,
  temp_diff_k = S.temp_diff_k,
  rotational_speed_rpm = S.rotational_speed_rpm,
  torque_nm = S.torque_nm,
  power_w = S.power_w,
  tool_wear_min = S.tool_wear_min,
  strain_minnm = S.strain_minnm,
  strain_pct_of_limit = S.strain_pct_of_limit,
  machine_failure_raw = S.machine_failure_raw,
  twf = S.twf,
  hdf = S.hdf,
  pwf = S.pwf,
  osf = S.osf,
  rnf = S.rnf,
  n_failure_modes = S.n_failure_modes,
  is_failure = S.is_failure,
  label_issue = S.label_issue,
  heat_risk_flag = S.heat_risk_flag,
  power_risk_flag = S.power_risk_flag,
  overstrain_risk_flag = S.overstrain_risk_flag,
  tool_wear_risk_flag = S.tool_wear_risk_flag,
  statistical_outlier_flag = S.statistical_outlier_flag,
  is_anomaly = S.is_anomaly,
  risk_level = S.risk_level,
  loaded_at = S.loaded_at
WHEN NOT MATCHED BY TARGET THEN INSERT (cycle_id, cycle_ts, cycle_date, shift, machine_id, product_serial, product_type, failure_mode_code, wear_band_id, air_temp_k, process_temp_k, air_temp_c, process_temp_c, temp_diff_k, rotational_speed_rpm, torque_nm, power_w, tool_wear_min, strain_minnm, strain_pct_of_limit, machine_failure_raw, twf, hdf, pwf, osf, rnf, n_failure_modes, is_failure, label_issue, heat_risk_flag, power_risk_flag, overstrain_risk_flag, tool_wear_risk_flag, statistical_outlier_flag, is_anomaly, risk_level, loaded_at)
VALUES (S.cycle_id, S.cycle_ts, S.cycle_date, S.shift, S.machine_id, S.product_serial, S.product_type, S.failure_mode_code, S.wear_band_id, S.air_temp_k, S.process_temp_k, S.air_temp_c, S.process_temp_c, S.temp_diff_k, S.rotational_speed_rpm, S.torque_nm, S.power_w, S.tool_wear_min, S.strain_minnm, S.strain_pct_of_limit, S.machine_failure_raw, S.twf, S.hdf, S.pwf, S.osf, S.rnf, S.n_failure_modes, S.is_failure, S.label_issue, S.heat_risk_flag, S.power_risk_flag, S.overstrain_risk_flag, S.tool_wear_risk_flag, S.statistical_outlier_flag, S.is_anomaly, S.risk_level, S.loaded_at);
