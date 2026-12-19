"""
Clean and transform AI4I 2020 into a star schema.

Reads the raw CSV (unchanged), applies the documented transformations and
writes one Parquet folder per warehouse table:

    <output>/fact_machine_cycle/
    <output>/dim_product_type/
    <output>/dim_failure_mode/
    <output>/dim_wear_band/

Local (Docker):
  docker run --rm -v "$PWD:/work" -w /work spark:3.5.3-python3 \
      /opt/spark/bin/spark-submit src/transform.py data/ai4i2020.csv output/warehouse
GCP (Dataproc Serverless):
  gcloud dataproc batches submit pyspark gs://<processed>/code/transform.py \
      --region=europe-west3 --deps-bucket=gs://<processed> \
      -- gs://<raw>/ai4i2020.csv gs://<processed>/warehouse
"""
import math
import sys

from pyspark.sql import SparkSession, functions as F, types as T

SRC = sys.argv[1] if len(sys.argv) > 1 else "data/ai4i2020.csv"
OUT = (sys.argv[2] if len(sys.argv) > 2 else "output/warehouse").rstrip("/")

spark = SparkSession.builder.appName("ai4i-transform").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

MODES = ["twf", "hdf", "pwf", "osf", "rnf"]

# --------------------------------------------------------------------------
# Thresholds from the dataset documentation (UCI AI4I 2020). They define when
# operating conditions are abnormal; "near" margins give an early warning.
# --------------------------------------------------------------------------
HDF_TEMP_DIFF_K, HDF_RPM = 8.6, 1380
PWF_MIN_W, PWF_MAX_W = 3500, 9000
TWF_WEAR_MIN = 200
OSF_LIMIT = {"L": 11000, "M": 12000, "H": 13000}

# ========================================================================== 0
raw = spark.read.option("header", True).option("inferSchema", True).csv(SRC)
raw_count = raw.count()

# ===================================================== T1: rename + cast types
# Raw names contain spaces/brackets that BigQuery rejects; units go into names.
RENAME = {
    "UDI": ("cycle_id", "int"),
    "Product ID": ("product_serial", "string"),
    "Type": ("product_type", "string"),
    "Air temperature [K]": ("air_temp_k", "double"),
    "Process temperature [K]": ("process_temp_k", "double"),
    "Rotational speed [rpm]": ("rotational_speed_rpm", "int"),
    "Torque [Nm]": ("torque_nm", "double"),
    "Tool wear [min]": ("tool_wear_min", "int"),
    "Machine failure": ("machine_failure_raw", "int"),
    "TWF": ("twf", "int"), "HDF": ("hdf", "int"), "PWF": ("pwf", "int"),
    "OSF": ("osf", "int"), "RNF": ("rnf", "int"),
}
df = raw.select([F.col(f"`{src}`").cast(t).alias(dst) for src, (dst, t) in RENAME.items()])

# ======================================== T2: standardise + defensive quality
# The historical file is clean, but the same job will process new data later,
# so the checks are part of the pipeline rather than one-off fixes.
df = (df.withColumn("product_serial", F.upper(F.trim("product_serial")))
        .withColumn("product_type", F.upper(F.substring(F.trim("product_type"), 1, 1))))
required = ["cycle_id", "product_type", "air_temp_k", "process_temp_k",
            "rotational_speed_rpm", "torque_nm", "tool_wear_min"]
df = df.dropna(subset=required).filter(F.col("product_type").isin("L", "M", "H"))
after_nulls = df.count()
df = df.dropDuplicates(["cycle_id"])
after_dedup = df.count()

# ============================================== T3: unit conversion K -> °C
df = (df.withColumn("air_temp_c", F.round(F.col("air_temp_k") - 273.15, 2))
        .withColumn("process_temp_c", F.round(F.col("process_temp_k") - 273.15, 2)))

# ================================================ T4: derived physical metrics
osf_limit_col = (F.when(F.col("product_type") == "L", OSF_LIMIT["L"])
                  .when(F.col("product_type") == "M", OSF_LIMIT["M"])
                  .otherwise(OSF_LIMIT["H"]))
df = (df.withColumn("temp_diff_k", F.round(F.col("process_temp_k") - F.col("air_temp_k"), 2))
        .withColumn("power_w", F.round(F.col("torque_nm") * F.col("rotational_speed_rpm")
                                        * 2 * math.pi / 60, 1))
        .withColumn("strain_minnm", F.round(F.col("tool_wear_min") * F.col("torque_nm"), 1))
        .withColumn("strain_pct_of_limit", F.round(F.col("strain_minnm") / osf_limit_col * 100, 1)))

# ================================ T5: resolve inconsistent failure labels
# 9 rows: failure=1 but no mode -> UNKNOWN.  18 rows: RNF flagged but failure=0.
# For maintenance we treat any flagged mode as a failure (safer to over-alert),
# keep the raw flag for audit and record which rule fired in label_issue.
n_modes = sum(F.col(m) for m in MODES)
single_mode = F.coalesce(*[F.when(F.col(m) == 1, F.lit(m.upper())) for m in MODES])
df = (df.withColumn("n_failure_modes", n_modes)
        .withColumn("failure_mode_code",
                    F.when(n_modes > 1, "MULTIPLE")
                     .when(n_modes == 1, single_mode)
                     .when(F.col("machine_failure_raw") == 1, "UNKNOWN")
                     .otherwise("NONE"))
        .withColumn("is_failure",
                    ((F.col("machine_failure_raw") == 1) | (n_modes > 0)).cast("int"))
        .withColumn("label_issue",
                    F.when((F.col("machine_failure_raw") == 1) & (n_modes == 0),
                           "FAILURE_WITHOUT_MODE")
                     .when((F.col("machine_failure_raw") == 0) & (n_modes > 0),
                           "MODE_WITHOUT_FAILURE")))

# ============================== T6: abnormal behaviour + maintenance risk
# Rule breaches = conditions that physically cause a failure.
# Near-limit = early warning zone before the breach.
# Statistical = reading > 3 standard deviations from its product type's mean.
heat_breach = (F.col("temp_diff_k") < HDF_TEMP_DIFF_K) & (F.col("rotational_speed_rpm") < HDF_RPM)
power_breach = (F.col("power_w") < PWF_MIN_W) | (F.col("power_w") > PWF_MAX_W)
strain_breach = F.col("strain_pct_of_limit") > 100
wear_breach = F.col("tool_wear_min") >= TWF_WEAR_MIN

heat_near = (F.col("temp_diff_k") < HDF_TEMP_DIFF_K + 0.4) & (F.col("rotational_speed_rpm") < HDF_RPM + 70)
power_near = (F.col("power_w") < PWF_MIN_W * 1.15) | (F.col("power_w") > PWF_MAX_W * 0.95)
strain_near = F.col("strain_pct_of_limit") > 90
wear_near = F.col("tool_wear_min") >= TWF_WEAR_MIN - 20

stats = df.groupBy("product_type").agg(
    *[F.avg(c).alias(f"{c}_mu") for c in ("rotational_speed_rpm", "torque_nm")],
    *[F.stddev(c).alias(f"{c}_sd") for c in ("rotational_speed_rpm", "torque_nm")])
df = df.join(F.broadcast(stats), "product_type")
stat_outlier = ((F.abs(F.col("rotational_speed_rpm") - F.col("rotational_speed_rpm_mu"))
                 / F.col("rotational_speed_rpm_sd") > 3) |
                (F.abs(F.col("torque_nm") - F.col("torque_nm_mu")) / F.col("torque_nm_sd") > 3))

df = (df.withColumn("heat_risk_flag", heat_breach.cast("int"))
        .withColumn("power_risk_flag", power_breach.cast("int"))
        .withColumn("overstrain_risk_flag", strain_breach.cast("int"))
        .withColumn("tool_wear_risk_flag", wear_breach.cast("int"))
        .withColumn("statistical_outlier_flag", stat_outlier.cast("int"))
        .withColumn("is_anomaly",
                    (heat_breach | power_breach | strain_breach | stat_outlier).cast("int"))
        .withColumn("risk_level",
                    F.when(heat_breach | power_breach | strain_breach | wear_breach, "HIGH")
                     .when(heat_near | power_near | strain_near | wear_near, "MEDIUM")
                     .otherwise("LOW"))
        .drop(*[c for c in df.columns if c.endswith("_mu") or c.endswith("_sd")]))

# ================================================== T7: tool wear band key
df = df.withColumn("wear_band_id", F.least(F.floor(F.col("tool_wear_min") / 50), F.lit(5)).cast("int"))

# ====================================================== Dimension tables
dim_product_type = spark.createDataFrame(
    [("L", "Low", "Low-quality variant", OSF_LIMIT["L"]),
     ("M", "Medium", "Medium-quality variant", OSF_LIMIT["M"]),
     ("H", "High", "High-quality variant", OSF_LIMIT["H"])],
    "product_type string, quality_level string, description string, overstrain_limit_minnm int")

dim_failure_mode = spark.createDataFrame(
    [("NONE", "No failure", "Operating normally", "None", 0),
     ("TWF", "Tool wear failure", "Tool replaced/failed at 200-240 min of use", "Wear", 1),
     ("HDF", "Heat dissipation failure", "Temp difference < 8.6 K and speed < 1380 rpm", "Thermal", 1),
     ("PWF", "Power failure", "Power below 3500 W or above 9000 W", "Electrical", 1),
     ("OSF", "Overstrain failure", "Tool wear x torque above product-type limit", "Mechanical", 1),
     ("RNF", "Random failure", "Random failure independent of process parameters", "Random", 1),
     ("MULTIPLE", "Multiple failure modes", "Two or more modes flagged in the same cycle", "Combined", 1),
     ("UNKNOWN", "Unknown cause", "Failure flagged in source without any mode", "Unknown", 1)],
    "failure_mode_code string, failure_mode_name string, description string, "
    "category string, is_failure int")

dim_wear_band = spark.createDataFrame(
    [(0, "0-49 min", 0, 49, "New tool"),
     (1, "50-99 min", 50, 99, "Normal"),
     (2, "100-149 min", 100, 149, "Normal"),
     (3, "150-199 min", 150, 199, "Approaching replacement"),
     (4, "200-249 min", 200, 249, "Replacement due"),
     (5, "250+ min", 250, 9999, "Overdue")],
    "wear_band_id int, wear_band_label string, min_wear_min int, max_wear_min int, "
    "maintenance_stage string")

# ============================================================ Fact table
fact = df.select(
    "cycle_id", "product_serial", "product_type", "failure_mode_code", "wear_band_id",
    "air_temp_k", "process_temp_k", "air_temp_c", "process_temp_c", "temp_diff_k",
    "rotational_speed_rpm", "torque_nm", "power_w", "tool_wear_min",
    "strain_minnm", "strain_pct_of_limit",
    "machine_failure_raw", "twf", "hdf", "pwf", "osf", "rnf", "n_failure_modes",
    "is_failure", "label_issue",
    "heat_risk_flag", "power_risk_flag", "overstrain_risk_flag", "tool_wear_risk_flag",
    "statistical_outlier_flag", "is_anomaly", "risk_level",
).withColumn("loaded_at", F.current_timestamp()).orderBy("cycle_id").cache()

# =================================================== Integrity checks
orphans = {
    "product_type": fact.join(dim_product_type, "product_type", "left_anti").count(),
    "failure_mode_code": fact.join(dim_failure_mode, "failure_mode_code", "left_anti").count(),
    "wear_band_id": fact.join(dim_wear_band, "wear_band_id", "left_anti").count(),
}
assert all(v == 0 for v in orphans.values()), f"Orphan foreign keys: {orphans}"
assert fact.count() == after_dedup

# ================================================================ Write
tables = {"fact_machine_cycle": fact, "dim_product_type": dim_product_type,
          "dim_failure_mode": dim_failure_mode, "dim_wear_band": dim_wear_band}
for name, tdf in tables.items():
    tdf.coalesce(1).write.mode("overwrite").parquet(f"{OUT}/{name}")

# ================================================================ Report
print("\n" + "=" * 60 + "\nTRANSFORM SUMMARY\n" + "=" * 60)
print(f"Raw rows read                 : {raw_count:,}")
print(f"Dropped (missing/invalid keys): {raw_count - after_nulls:,}")
print(f"Dropped (duplicate cycle_id)  : {after_nulls - after_dedup:,}")
print(f"Fact rows written             : {fact.count():,}")
print(f"Foreign-key orphans           : {orphans}")
for name, tdf in tables.items():
    print(f"  {name:22s} {spark.read.parquet(f'{OUT}/{name}').count():>6,} rows -> {OUT}/{name}")

print("\nFailures: raw flag =", fact.filter("machine_failure_raw = 1").count(),
      "| corrected is_failure =", fact.filter("is_failure = 1").count())
fact.groupBy("label_issue").count().filter("label_issue IS NOT NULL").show()
fact.groupBy("failure_mode_code").count().orderBy(F.desc("count")).show()
fact.groupBy("risk_level").agg(F.count("*").alias("cycles"),
                               F.round(F.avg("is_failure") * 100, 2).alias("failure_rate_pct")) \
    .orderBy("risk_level").show()
fact.groupBy("is_anomaly").agg(F.count("*").alias("cycles"),
                               F.sum("is_failure").alias("failures")).show()
fact.select("cycle_id", "product_type", "air_temp_c", "temp_diff_k", "power_w",
            "strain_pct_of_limit", "failure_mode_code", "risk_level").show(5)

spark.stop()
