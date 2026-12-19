# AI4I 2020 – Transformation Decisions and Warehouse Schema

**Job:** `src/transform.py` (PySpark 3.5.3) — same script runs locally and on Dataproc Serverless.
**Input:** raw CSV, unchanged (10,000 rows) → **Output:** 4 Parquet tables (star schema).

## Transformations and reasoning

| # | Transformation | Why |
|---|---|---|
| T1 | **Rename columns to snake_case with units** (`Air temperature [K]` → `air_temp_k`) and set explicit types | 7 raw names contain spaces/brackets that BigQuery rejects; explicit types stop schema drift when new files arrive. |
| T2 | **Standardise and validate**: trim/upper-case IDs, keep only types L/M/H, drop rows missing key fields, deduplicate on `cycle_id` | Historical file is clean (0 rows removed), but the same job will process incoming data later — quality rules belong in the pipeline, not in a one-off fix. |
| T3 | **Kelvin → °C** (`air_temp_c`, `process_temp_c`), Kelvin kept | Business users read °C; Kelvin kept because the failure thresholds are defined in K. |
| T4 | **Derived physical metrics**: `temp_diff_k`, `power_w` (= torque × rpm × 2π/60), `strain_minnm` (= wear × torque), `strain_pct_of_limit` | Exploration showed HDF, PWF and OSF are explained 100% by these values. They are not in the raw data but are what operations should monitor. |
| T5 | **Resolve inconsistent failure labels**: one `failure_mode_code` (TWF/HDF/PWF/OSF/RNF/MULTIPLE/UNKNOWN/NONE), corrected `is_failure`, `label_issue` audit column, raw flag kept | 27 rows contradict each other (9 failures without a cause, 18 random failures not counted). For maintenance it is safer to count every flagged failure: **339 → 357 failures**. Raw values kept for traceability. |
| T6 | **Abnormal behaviour & maintenance risk**: per-rule risk flags, `statistical_outlier_flag` (> 3σ from product-type mean), `is_anomaly`, `risk_level` HIGH/MEDIUM/LOW | Shows abnormal behaviour and maintenance risk. HIGH = a failure threshold is breached; MEDIUM = within the warning margin before it. |
| T7 | **Tool wear band** key (`wear_band_id`, 50-min bands) | Failure rate jumps from ~2% to 15% at 200 min — bands make this a dimension analysts can group by. |
| — | **Write Parquet** (Snappy-compressed, columnar) | Columnar format → BigQuery/Spark read only needed columns; schema is embedded; 522 KB CSV → 288 KB despite 2× more columns. |

**Not done, on purpose:** no outlier removal (extremes are real operating points that cause power failures) and no imputation (no missing values).

## Results check

| Check | Result |
|---|---|
| Raw rows read | 10,000 |
| Rows dropped (invalid / duplicate) | 0 / 0 |
| Fact rows written | **10,000** ✔ (expected: no rows removed) |
| Orphan foreign keys | 0 ✔ |
| Failures (raw → corrected) | 339 → 357 |

**Risk level validates against real failures:**

| risk_level | cycles | failure rate |
|---|---|---|
| HIGH | 999 | **32.2%** |
| MEDIUM | 1,372 | 1.2% |
| LOW | 7,629 | 0.25% |

`is_anomaly` flags 407 cycles (4%) that contain **276 of the 357 failures (77%)**.

**Read this with care:** the heat, power and overstrain labels in this dataset are defined by the
same thresholds, so the match above shows that the rules are implemented correctly. It does not show
that failures can be predicted ahead of time.

## Schema choice: star schema

```
                 dim_product_type (3)
                 product_type PK
                        │
dim_failure_mode (8) ── fact_machine_cycle (10,000) ── dim_wear_band (6)
failure_mode_code PK     cycle_id PK                     wear_band_id PK
                         product_type FK
                         failure_mode_code FK
                         wear_band_id FK
                         + sensor measures, derived metrics, flags, risk_level
```

**Why star and not normalized:** the data is one flat table of events (machine cycles)
with natural analytical dimensions — product quality, failure mode, tool-wear stage —
that analysts filter and group by independently. A star schema keeps queries to one
join per dimension, gives the dimensions business-readable attributes
(e.g. maintenance stage, failure category, overstrain limit), and could be extended later
with `dim_machine` and `dim_date` (added by `src/enrich.py`) without redesigning the fact table.
