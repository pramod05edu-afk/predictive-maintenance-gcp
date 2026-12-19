# Synthetic data: justification and integrity test

## 1. What is synthetic and what is original

The UCI AI4I 2020 file has 10,000 machine cycles with sensor readings and failure labels, but **no time and no machine**. `src/enrich.py` adds four columns to every cycle. Nothing else is synthetic.

| Column | Origin | How it is made |
|---|---|---|
| `cycle_ts` | **synthetic** | Cycles keep their original order (UDI 1 = oldest) and are spread evenly over 1 Sep – 30 Nov 2026, Berlin time, with a 0–10 min offset per cycle |
| `cycle_date` | **synthetic** (derived) | Berlin date of `cycle_ts` |
| `shift` | **synthetic** (derived) | Morning 06–14, afternoon 14–22, night 22–06, from the Berlin hour |
| `machine_id` | **synthetic** | One of 50 machines built for the cycle's product type (30 L, 15 M, 5 H, matching the 60/30/10 % split in the data); chosen by a hash of `cycle_id` |
| `dim_machine`, `dim_date` | **synthetic** | 50 machines on 5 lines in 2 halls; a calendar table |
| Product ID, type, air and process temperature, speed, torque, tool wear, the 6 failure flags | **original** | Unchanged from the UCI file |
| Derived values (power, strain, temperature gap, risk level, corrected failure label) | computed | Computed by `transform.py` from original values only, **before** the synthetic step |

The live stream is simulated as well: `/generate` takes a real historical cycle, adds small sensor noise and stamps it with the current time. Streamed rows are marked by `event_id` and kept apart from the 10,000 batch rows.

## 2. Why we used it

1. **The platform needs time and machines.** The dashboard shows trends, time ranges, period comparison, a live feed and drill-down from plant to line to machine. The streaming part needs events that arrive over time. Without a timestamp and a machine ID, none of this can be built or shown on this dataset.
2. **We kept the real measurements.** AI4I is a well-known dataset with realistic sensor behaviour and labelled failure modes. That is what the analysis is about, so we kept it and added only the context that was missing.
3. **Alternatives we rejected:**
   - *No time or machine columns:* no trends, no time filters, no drill-down, no streaming.
   - *A different dataset with real timestamps* (for example a public telemetry dataset): different structure and no labelled failure modes per cycle. The batch pipeline and the analysis would have to start again.
   - *Random values (`rand()`):* the result changes on every run, so published numbers could not be reproduced.
4. **Design rules that keep it safe:**
   - **Add, never change:** `enrich.py` only adds columns; the original values are never written to.
   - **Deterministic:** a hash of `cycle_id` decides machine and offset, so every run gives exactly the same result, locally and in Dataproc.
   - **Realistic constraints:** a cycle only runs on a machine built for its product type; machine counts follow the product mix; the original row order is kept.
   - **Clearly labelled:** in the code, the documentation and the architecture diagram.

## 3. Integrity test: was any data corrupted?

`src/validate_synthetic.py` compares the same 10,000 cycles at three stages:

- **Original:** the UCI CSV as downloaded.
- **Before:** after `transform.py`, before the synthetic step.
- **After:** after `enrich.py`, which is what BigQuery receives.

`sql/checks/synthetic_checks.sql` repeats the checks inside BigQuery against the CSV in the raw bucket. The script writes its full output to `output/synthetic_validation_report.txt`.

### A. Original data untouched: all passed

| Check | Result |
|---|---|
| A1 Row count original / before / after | 10,000 / 10,000 / 10,000 |
| A2 Same cycles | 0 missing, 0 added, 0 duplicates |
| A3 Every original value identical | 130,000 values compared (13 columns × 10,000), **0 different** |
| A4 Synthetic step changed none of the 32 existing columns | 0 rows differ; only `cycle_ts`, `cycle_date`, `shift`, `machine_id` were added |
| A5 Exactly the 4 synthetic columns added | yes |
| A6 MD5 fingerprint of all original values, CSV = enriched | `021db2bafbba0c906c8e4cebc1885465` on both |

Sensor statistics are identical to 4 decimals. For example, torque is 39.9869 ± 9.9689 Nm in both the CSV and the enriched table, and the original failure flag count is 339 in both. The corrected failure count of 357 comes from `transform.py`'s documented label rules, not from the synthetic step.

### B. Synthetic columns valid: all passed

| Check | Result |
|---|---|
| B1 No NULLs | 0 |
| B2 Time range | 01 Sep 00:09 – 30 Nov 23:47 (Berlin) |
| B3 Original order kept | 0 cycles out of order |
| B4 `cycle_date` = Berlin date of `cycle_ts` | 0 wrong |
| B5 `shift` matches the Berlin hour | 0 wrong |
| B6 Machine exists and fits the product type | 0 unknown, 0 wrong type |
| B7 All 50 machines used | 165–227 cycles each |
| B8 Fingerprint of synthetic columns | `6e310ff5d180da687ab30749b4d85073` (must match in BigQuery = deterministic) |

**Result: 13 of 13 checks passed.**

### Confirmed in BigQuery (11 Dec 2026)

`sql/checks/synthetic_checks.sql` was run in BigQuery Studio against the live warehouse. **All 10 checks passed** ([screenshot](images/integrity_checks.png)):
- 10,000 CSV rows = 10,000 batch rows; 0 missing, 0 added, 0 rows with a changed value.
- 0 NULLs, wrong dates, wrong shifts or wrong machine types in all 10,728 rows, streamed rows included.
- Both fingerprints equal the local test (`021db2ba…`, `6e310ff5…`): BigQuery holds the original values unchanged, and the Dataproc run in GCP produced exactly the same synthetic columns as the local run.

### C. Did the synthetic columns create fake patterns?

Chi-square test of independence between failure and each synthetic column. A p-value above 0.05 means the differences are no bigger than chance alone would produce.

| Synthetic column | Failure rates | p | Meaning |
|---|---|---|---|
| Shift | 3.28 / 3.48 / 3.96 % | 0.30 | No pattern |
| Machine, within L | 1.0 – 6.8 % | 0.13 | No pattern |
| Machine, within M | 1.0 – 5.0 % | 0.68 | No pattern |
| Machine, within H | 1.6 – 4.3 % | 0.41 | No pattern |
| Line, within L (lines 1–3) | 3.69 – 4.73 % | 0.21 | No pattern |
| Line, within M (lines 4–5) | 2.0 / 3.25 % | 0.07 | No pattern |
| Line, all types | 2.25 – 4.73 % | 0.001 | Significant, but only because lines hold different product types (L on lines 1–3) and L products fail most: a real effect of product quality |
| Month | Sep 2.58 / Oct 5.92 / Nov 2.12 % | < 0.001 | Significant, because time follows the original row order: failures are unevenly spread through the original file |

**Conclusion:**
- The synthetic step created no pattern of its own.
- Every significant difference traces back to the original data: product type and position in the file.

## 4. How we present the results (honest limits)

- **Real findings** come only from original columns: tool wear, failure modes, product quality, the rule-based risk level. These are unaffected by the synthetic step (test A).
- **Line, machine and shift views** show how the dashboard drills down. The differences between machines are random (test C), so "MC-L22 is the worst machine" or "Line 3 needs attention" are **not** real insights. With real machine IDs, the same dashboard would show real ones.
- **Months and trends** show the order of the original file, not seasons. We do not claim that October is a worse month.
- **Streamed events** are clearly marked by `event_id` and have no effect on the batch analysis.

## 5. How to rerun

```
python src/validate_synthetic.py          # local, exit code 0 = all passed
```
In BigQuery Studio, run `sql/checks/synthetic_checks.sql`: first the `CREATE EXTERNAL TABLE`, then the `SELECT`. Every row must say PASS.
