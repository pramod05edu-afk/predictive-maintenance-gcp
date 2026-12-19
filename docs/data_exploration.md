# AI4I 2020 – Data Exploration Findings

**Dataset:** UCI AI4I 2020 Predictive Maintenance (`ai4i2020.csv`, 522 KB)
**Tool:** PySpark 3.5.3 (`src/explore.py`)

## Observations

1. **One flat file of 10,000 machine operating cycles, 14 columns, no gaps.**
   Each row is one production cycle of a milling machine: 5 sensor readings
   (air temp, process temp, rotational speed, torque, tool wear), a product
   type, an overall failure flag and 5 failure-mode flags. There are **no
   nulls, no duplicate rows, no duplicate IDs** and the row ID (UDI) runs
   1–10,000 without gaps. The data is complete — but it has no timestamp and
   no machine identifier, so it cannot be analysed over time or per machine
   as-is.

2. **Failures are rare: 339 of 10,000 cycles (3.39%).**
   Any analysis or model must account for this imbalance — e.g. a model that
   always predicts "no failure" would be 96.6% "accurate" and useless.
   Failure rate differs by product quality: **L 3.92%, M 2.77%, H 2.09%** —
   low-quality products fail almost twice as often as high-quality ones.

3. **The failure labels are internally inconsistent in 27 rows.**
   - **9 cycles** are marked `Machine failure = 1` but have **no failure mode** flagged
     (a failure with no recorded cause).
   - **18 cycles** have a **random failure (RNF) flagged but `Machine failure = 0`**.
   - **24 cycles** have 2–3 failure modes at once.
   Reports that count "failures" from the overall flag vs. from the mode
   flags therefore give different numbers (339 vs. 373 mode flags).

4. **Tool wear is the strongest maintenance signal.**
   Failure rate stays flat at ~2.2–2.7% for tools under 200 minutes of use,
   then **jumps to 15.1% between 200–249 min** (7× higher); both cycles above
   250 min failed. → A tool replacement policy before ~200 min would avoid a
   large share of failures.

5. **Heat, power and overstrain failures follow exact physical thresholds.**
   Every HDF, PWF and OSF label is fully explained by a rule on derived values:
   - HDF: process−air temperature difference < 8.6 K **and** speed < 1380 rpm (115/115)
   - PWF: mechanical power < 3,500 W or > 9,000 W (95/95)
   - OSF: tool wear × torque above 11,000 (L) / 12,000 (M) / 13,000 (H) minNm (98/98)
   These metrics are not in the raw file — they must be **derived** — but they
   make "abnormal operating conditions" directly measurable.

6. **Column names and units are not analytics-friendly.**
   7 of 14 column names contain spaces or brackets (e.g. `Air temperature [K]`),
   which BigQuery does not accept. Temperatures are in **Kelvin**, which
   business users don't read intuitively.

7. **`Type` is redundant with `Product ID`.**
   The first letter of every Product ID equals its Type (0 mismatches), and
   every Product ID is unique — so Product ID is a serial number, not a
   product/machine key. Product mix: L 60%, M 30%, H 10%.

8. **Sensor ranges are plausible, with no outliers that suggest errors.**
   Air temp 295–305 K, process temp 306–314 K, speed 1,168–2,886 rpm,
   torque 3.8–76.6 Nm, tool wear 0–253 min. High speed / low torque extremes
   are real operating points (they are what drives power failures), so they
   must **not** be removed as outliers.

## Implications for the design

| Finding | Decision |
|---|---|
| Bad column names, Kelvin | Rename to snake_case; add °C columns |
| Label inconsistency (27 rows) | Derive one consistent `failure_mode` column (incl. `UNKNOWN` and `MULTIPLE`) and a corrected failure flag; keep originals for audit |
| Physics thresholds | Derive `temp_diff`, `power_w`, `strain`; add `is_anomaly` and `risk_level` |
| Tool wear signal | Add a `wear_band` dimension |
| Natural analysis dimensions (type, failure mode, wear band) | **Star schema** instead of a single flat table |
| Extremes are real | Keep all 10,000 rows — no outlier removal, no deduplication needed |
