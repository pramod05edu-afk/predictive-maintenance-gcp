"""
Synthetic-data integrity test.

enrich.py adds four SYNTHETIC columns to every machine cycle:
    cycle_ts, cycle_date, shift, machine_id   (+ dim_machine, dim_date)
This script proves that adding them did NOT corrupt the original data and that the
synthetic values are valid. It compares three stages of the same 10,000 cycles:

    ORIGINAL   data/ai4i2020.csv                  (UCI file, as downloaded)
    BEFORE     output/warehouse/fact_machine_cycle (after transform.py, before enrich.py)
    AFTER      output/curated/fact_machine_cycle   (after enrich.py = what BigQuery gets)

  A  Original data untouched   - same rows, every original value identical, BEFORE == AFTER
  B  Synthetic columns valid   - no NULLs, range, order, date/shift consistent, machine fits type
  C  No invented patterns      - chi-square tests: failures vs synthetic shift / line / machine

Run from the repository root:  python src/validate_synthetic.py
Writes output/synthetic_validation_report.txt; exit code 1 if any check in A or B fails.
The FINGERPRINT lines can be compared with sql/checks/synthetic_checks.sql in BigQuery.
"""
import hashlib
import os
import sys

import duckdb
from scipy.stats import chi2_contingency

CSV = "data/ai4i2020.csv"
BEFORE = "output/warehouse/fact_machine_cycle/*.parquet"
AFTER = "output/curated/fact_machine_cycle/*.parquet"
MACHINE = "output/curated/dim_machine/*.parquet"
REPORT = "output/synthetic_validation_report.txt"
SYNTH = ["cycle_ts", "cycle_date", "shift", "machine_id"]
# original CSV column -> warehouse column (same mapping as transform.py)
ORIG = [("UDI", "cycle_id"), ("Product ID", "product_serial"), ("Type", "product_type"),
        ("Air temperature [K]", "air_temp_k"), ("Process temperature [K]", "process_temp_k"),
        ("Rotational speed [rpm]", "rotational_speed_rpm"), ("Torque [Nm]", "torque_nm"),
        ("Tool wear [min]", "tool_wear_min"), ("Machine failure", "machine_failure_raw"),
        ("TWF", "twf"), ("HDF", "hdf"), ("PWF", "pwf"), ("OSF", "osf"), ("RNF", "rnf")]

db = duckdb.connect()
db.execute("SET TimeZone = 'UTC'")
types = ("{'cycle_id':'INTEGER','product_serial':'VARCHAR','product_type':'VARCHAR',"
         "'air_temp_k':'DOUBLE','process_temp_k':'DOUBLE','rotational_speed_rpm':'INTEGER',"
         "'torque_nm':'DOUBLE','tool_wear_min':'INTEGER','machine_failure_raw':'INTEGER',"
         "'twf':'INTEGER','hdf':'INTEGER','pwf':'INTEGER','osf':'INTEGER','rnf':'INTEGER'}")
db.execute(f"CREATE TABLE original AS SELECT * FROM read_csv('{CSV}', header=true, columns={types})")
db.execute(f"CREATE TABLE before AS SELECT * FROM '{BEFORE}'")
db.execute(f"CREATE TABLE after AS SELECT * FROM '{AFTER}'")
db.execute(f"CREATE TABLE dim_machine AS SELECT * FROM '{MACHINE}'")
q = lambda sql: db.execute(sql).fetchone()[0]

out, results = [], []
def say(s=""):
    out.append(s); print(s)
def check(code, text, ok, detail):
    results.append((code, ok)); say(f"  {'PASS' if ok else 'FAIL'}  {code:3s} {text:58s} {detail}")

say("=" * 92)
say("SYNTHETIC DATA INTEGRITY TEST  -  original CSV  vs  before enrich  vs  after enrich")
say("=" * 92)

# ------------------------------------------------------------------ A
say("\nA  Original data untouched")
n_o, n_b, n_a = q("SELECT COUNT(*) FROM original"), q("SELECT COUNT(*) FROM before"), q("SELECT COUNT(*) FROM after")
check("A1", "row count original = before = after", n_o == n_b == n_a == 10000, f"{n_o:,} / {n_b:,} / {n_a:,}")
missing = q("SELECT COUNT(*) FROM original o ANTI JOIN after a USING (cycle_id)")
extra = q("SELECT COUNT(*) FROM after a ANTI JOIN original o USING (cycle_id)")
dupes = q("SELECT COUNT(*) - COUNT(DISTINCT cycle_id) FROM after")
check("A2", "same cycles: none missing, none added, no duplicates", missing == extra == dupes == 0,
      f"missing {missing}, added {extra}, duplicates {dupes}")
cols = [w for _, w in ORIG[1:]]
diff = " + ".join(f"(o.{c} IS DISTINCT FROM a.{c})::INT" for c in cols)
bad_vals = q(f"SELECT SUM({diff}) FROM original o JOIN after a USING (cycle_id)")
check("A3", f"every original value identical ({len(cols)} cols x 10,000 rows)", bad_vals == 0,
      f"{len(cols) * n_o:,} values compared, {bad_vals} different")
keep = [c for c in q("SELECT string_agg(column_name, ',') FROM (DESCRIBE before)").split(",") if c != "loaded_at"]
sel = ", ".join(keep)
changed = q(f"SELECT COUNT(*) FROM (SELECT {sel} FROM before EXCEPT ALL SELECT {sel} FROM after)") + \
          q(f"SELECT COUNT(*) FROM (SELECT {sel} FROM after EXCEPT ALL SELECT {sel} FROM before)")
new_cols = sorted(set(q("SELECT string_agg(column_name, ',') FROM (DESCRIBE after)").split(",")) - set(keep) - {"loaded_at"})
check("A4", f"enrich.py changed none of the {len(keep)} existing columns", changed == 0,
      f"{changed} rows differ; only new columns: {', '.join(new_cols)}")
check("A5", "enrich.py added exactly the 4 synthetic columns", new_cols == sorted(SYNTH), "")

def fingerprint(table, expr):
    rows = db.execute(f"SELECT {expr} FROM {table} ORDER BY cycle_id").fetchall()
    return hashlib.md5("\n".join(r[0] for r in rows).encode()).hexdigest()
orig_expr = ("concat_ws('|', cycle_id, product_serial, product_type, printf('%.1f', air_temp_k), "
             "printf('%.1f', process_temp_k), rotational_speed_rpm, printf('%.1f', torque_nm), tool_wear_min, "
             "machine_failure_raw, twf, hdf, pwf, osf, rnf)")
fp_o, fp_a = fingerprint("original", orig_expr), fingerprint("after", orig_expr)
check("A6", "MD5 fingerprint of all original values: CSV = enriched", fp_o == fp_a, fp_a)

say("\n     Sensor statistics (original CSV vs after enrich):")
say(f"     {'column':22s} {'mean (CSV)':>12s} {'mean (after)':>13s} {'std (CSV)':>11s} {'std (after)':>12s}")
for c in ["air_temp_k", "process_temp_k", "rotational_speed_rpm", "torque_nm", "tool_wear_min"]:
    mo, so = db.execute(f"SELECT AVG({c}), STDDEV_SAMP({c}) FROM original").fetchone()
    ma, sa = db.execute(f"SELECT AVG({c}), STDDEV_SAMP({c}) FROM after").fetchone()
    say(f"     {c:22s} {mo:12.4f} {ma:13.4f} {so:11.4f} {sa:12.4f}")
fo, fa = q("SELECT SUM(machine_failure_raw) FROM original"), q("SELECT SUM(machine_failure_raw) FROM after")
say(f"     original failure flags: CSV {fo}, after {fa}   (corrected label is_failure = "
    f"{q('SELECT SUM(is_failure) FROM after')}, set by transform.py rules, not by the synthetic step)")

# ------------------------------------------------------------------ B
say("\nB  Synthetic columns valid")
nulls = q("SELECT COUNT(*) FROM after WHERE cycle_ts IS NULL OR cycle_date IS NULL OR shift IS NULL OR machine_id IS NULL")
check("B1", "no NULLs in synthetic columns", nulls == 0, f"{nulls} NULLs")
lo, hi = db.execute("SELECT MIN(((cycle_ts AT TIME ZONE 'UTC') AT TIME ZONE 'Europe/Berlin')), MAX(((cycle_ts AT TIME ZONE 'UTC') AT TIME ZONE 'Europe/Berlin')) FROM after").fetchone()
out_rng = q("SELECT COUNT(*) FROM after WHERE cycle_date < DATE '2026-09-01' OR cycle_date > DATE '2026-11-30'")
check("B2", "all timestamps between 1 Sep and 30 Nov 2026 (Berlin)", out_rng == 0, f"{lo:%d %b %H:%M} .. {hi:%d %b %H:%M}")
unordered = q("SELECT COUNT(*) FROM (SELECT cycle_ts, LAG(cycle_ts) OVER (ORDER BY cycle_id) p FROM after) WHERE cycle_ts <= p")
check("B3", "original row order kept (time rises with cycle_id)", unordered == 0, f"{unordered} out of order")
bad_date = q("SELECT COUNT(*) FROM after WHERE cycle_date <> CAST(((cycle_ts AT TIME ZONE 'UTC') AT TIME ZONE 'Europe/Berlin') AS DATE)")
check("B4", "cycle_date = Berlin date of cycle_ts", bad_date == 0, f"{bad_date} wrong")
bad_shift = q("""SELECT COUNT(*) FROM (SELECT shift, HOUR(((cycle_ts AT TIME ZONE 'UTC') AT TIME ZONE 'Europe/Berlin')) h FROM after)
                 WHERE shift <> CASE WHEN h >= 6 AND h < 14 THEN 'MORNING' WHEN h >= 14 AND h < 22 THEN 'AFTERNOON' ELSE 'NIGHT' END""")
check("B5", "shift matches the Berlin hour (06/14/22)", bad_shift == 0, f"{bad_shift} wrong")
orphan = q("SELECT COUNT(*) FROM after a ANTI JOIN dim_machine m USING (machine_id)")
wrong_type = q("SELECT COUNT(*) FROM after a JOIN dim_machine m USING (machine_id) WHERE a.product_type <> m.product_type")
check("B6", "machine exists and is built for the cycle's product type", orphan == wrong_type == 0,
      f"{orphan} unknown, {wrong_type} wrong type")
spread = db.execute("SELECT MIN(c), MAX(c) FROM (SELECT COUNT(*) c FROM after GROUP BY machine_id)").fetchone()
check("B7", "every one of the 50 machines is used", q("SELECT COUNT(DISTINCT machine_id) FROM after") == 50,
      f"{spread[0]}-{spread[1]} cycles per machine")
synth_expr = "concat_ws('|', cycle_id, epoch(cycle_ts)::BIGINT, cycle_date, shift, machine_id)"
fp_s = fingerprint("after", synth_expr)
say(f"  INFO  B8  MD5 fingerprint of synthetic columns (compare with BigQuery)       {fp_s}")

# ------------------------------------------------------------------ C
say("\nC  No invented patterns (chi-square test of independence, failure vs synthetic column)")
say("     p > 0.05 = differences are what chance alone produces -> no pattern was created")
db.execute("CREATE TABLE fx AS SELECT a.*, m.line_id, strftime(cycle_date, '%Y-%m') AS month FROM after a JOIN dim_machine m USING (machine_id)")
def chi(col, where="TRUE", label=None):
    rows = db.execute(f"SELECT {col}, SUM(is_failure), COUNT(*) - SUM(is_failure), ROUND(100.0 * AVG(is_failure), 2) "
                      f"FROM fx WHERE {where} GROUP BY 1 ORDER BY 1").fetchall()
    stat, p, dof, _ = chi2_contingency([[r[1], r[2]] for r in rows])
    rates = ", ".join(f"{r[0]} {r[3]}%" for r in rows) if len(rows) <= 6 else \
        f"{min(r[3] for r in rows)}% .. {max(r[3] for r in rows)}% over {len(rows)} groups"
    say(f"     {label or col:30s} chi2 = {stat:6.2f}  df = {dof:2d}  p = {p:.3f}  {'no pattern' if p > 0.05 else 'SIGNIFICANT'}")
    say(f"     {'':30s} {rates}")
    return p
p_shift = chi("shift")
p_line = chi("line_id")
say("     -> lines hold different product types (L on lines 1-3, M on 4-5, H on 5) and L fails most;")
say("        tested again WITHIN one product type, where only the synthetic assignment differs:")
chi("line_id", "product_type = 'L'", "line_id (type L only)")
chi("line_id", "product_type = 'M'", "line_id (type M only)")
p_mach = [chi("machine_id", f"product_type = '{t}'", f"machine_id (type {t} only)") for t in "LMH"]
p_month = chi("month")
say("\n     Month is different on purpose: timestamps follow the ORIGINAL row order (UDI), so the")
say("     month split shows how failures are spread through the original file, not a synthetic effect.")
say("     It must be presented as 'position in the dataset', not as a real seasonal trend.")

# ------------------------------------------------------------------ summary
failed = [c for c, ok in results if not ok]
say("\n" + "=" * 92)
say(f"RESULT: {len(results) - len(failed)} of {len(results)} checks passed" +
    (f" - FAILED: {', '.join(failed)}" if failed else " - original data is unchanged, synthetic columns are valid"))
say(f"FINGERPRINT original values : {fp_a}")
say(f"FINGERPRINT synthetic cols  : {fp_s}")
say("=" * 92)
os.makedirs(os.path.dirname(REPORT), exist_ok=True)
open(REPORT, "w", encoding="utf-8").write("\n".join(out) + "\n")
sys.exit(1 if failed else 0)
