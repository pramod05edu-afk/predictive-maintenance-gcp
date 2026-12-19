"""
Explore the AI4I 2020 Predictive Maintenance dataset.

Profiles the raw CSV exactly as received (no changes) so we can document its
shape, quality and content before designing transformations and the schema.

Run locally (Docker):
  docker run --rm -v "$PWD:/work" -w /work spark:3.5.3-python3 \
      /opt/spark/bin/spark-submit src/explore.py data/ai4i2020.csv
Run on GCP: pass gs://<raw-bucket>/ai4i2020.csv as the argument.
"""
import sys

from pyspark.sql import SparkSession, functions as F

path = sys.argv[1] if len(sys.argv) > 1 else "data/ai4i2020.csv"

spark = SparkSession.builder.appName("ai4i-explore").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

df = spark.read.option("header", True).option("inferSchema", True).csv(path)


def section(title):
    print("\n" + "=" * 70 + f"\n{title}\n" + "=" * 70)


# ---------------------------------------------------------------- 1. Shape
section("1. SHAPE AND SCHEMA")
first_col = df.columns[0]
print(f"Rows: {df.count():,}   Columns: {len(df.columns)}")
print(f"First column name as read: {first_col!r}  "
      f"(BOM present: {first_col.startswith(chr(0xFEFF))})")
df.printSchema()
bad_names = [c for c in df.columns if any(ch in c for ch in " []")]
print(f"Column names with spaces/brackets (not BigQuery-safe): {len(bad_names)}")
for c in bad_names:
    print(f"   {c!r}")

# Use clean short aliases for the rest of the analysis (raw file untouched)
df = df.toDF("udi", "product_id", "type", "air_temp_k", "process_temp_k",
             "rpm", "torque_nm", "tool_wear_min", "machine_failure",
             "twf", "hdf", "pwf", "osf", "rnf")
modes = ["twf", "hdf", "pwf", "osf", "rnf"]
sensors = ["air_temp_k", "process_temp_k", "rpm", "torque_nm", "tool_wear_min"]
total = df.count()

# ---------------------------------------------------------------- 2. Quality
section("2. COMPLETENESS AND DUPLICATES")
nulls = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns])
nulls.show(truncate=False, vertical=False)
print(f"Fully duplicated rows      : {total - df.dropDuplicates().count()}")
print(f"Duplicate UDI values       : {total - df.select('udi').distinct().count()}")
print(f"Duplicate Product IDs      : {total - df.select('product_id').distinct().count()}")
sensor_dupes = total - df.dropDuplicates(["type"] + sensors).count()
print(f"Duplicate sensor readings (same type + all 5 sensors): {sensor_dupes}")
mn, mx = df.agg(F.min("udi"), F.max("udi")).first()
print(f"UDI range {mn}..{mx} -> contiguous: {mx - mn + 1 == total}")

# ---------------------------------------------------------------- 3. Categories
section("3. PRODUCT TYPE")
df.groupBy("type").count() \
  .withColumn("pct", F.round(F.col("count") / total * 100, 1)).orderBy("type").show()
mismatch = df.filter(F.substring("product_id", 1, 1) != F.col("type")).count()
print(f"Rows where Product ID prefix != Type: {mismatch} "
      "(0 means Type is derivable from Product ID -> redundant)")

# ---------------------------------------------------------------- 4. Target
section("4. FAILURE LABELS")
fails = df.filter("machine_failure = 1").count()
print(f"Machine failures: {fails} of {total} = {fails / total * 100:.2f}%  (class imbalance)")
df.select([F.sum(c).alias(c.upper()) for c in modes]).show()

mode_sum = sum(F.col(c) for c in modes)
df = df.withColumn("n_modes", mode_sum)
print("Number of failure modes flagged per row:")
df.groupBy("n_modes").count().orderBy("n_modes").show()

no_cause = df.filter("machine_failure = 1 AND n_modes = 0").count()
print(f"INCONSISTENCY A - failure=1 but NO mode flagged : {no_cause}")
flag_no_fail = df.filter("machine_failure = 0 AND n_modes > 0")
print(f"INCONSISTENCY B - mode flagged but failure=0    : {flag_no_fail.count()}")
flag_no_fail.select([F.sum(c).alias(c.upper()) for c in modes]).show()

# ---------------------------------------------------------------- 5. Sensors
section("5. SENSOR STATISTICS")
df.select(sensors).summary("count", "min", "25%", "50%", "75%", "max", "mean", "stddev") \
  .show(truncate=False)
print(f"Rows with tool wear = 0 min (fresh tool): {df.filter('tool_wear_min = 0').count()}")

df = (df.withColumn("temp_diff_k", F.col("process_temp_k") - F.col("air_temp_k"))
        .withColumn("power_w", F.col("torque_nm") * F.col("rpm") * 2 * 3.141592653589793 / 60)
        .withColumn("strain", F.col("tool_wear_min") * F.col("torque_nm")))
df.select("temp_diff_k", "power_w", "strain").summary("min", "50%", "max", "mean").show()

print("Averages and failure rate by product type:")
df.groupBy("type").agg(
    F.count("*").alias("cycles"),
    F.round(F.avg("rpm"), 0).alias("avg_rpm"),
    F.round(F.avg("torque_nm"), 1).alias("avg_torque"),
    F.round(F.avg("tool_wear_min"), 1).alias("avg_wear"),
    F.sum("machine_failure").alias("failures"),
    F.round(F.avg("machine_failure") * 100, 2).alias("failure_rate_pct"),
).orderBy("type").show()

# ---------------------------------------------------------------- 6. Physics rules
section("6. DOCUMENTED FAILURE RULES vs LABELS")
osf_limit = (F.when(F.col("type") == "L", 11000)
              .when(F.col("type") == "M", 12000).otherwise(13000))
rules = {
    "HDF: temp_diff<8.6K & rpm<1380": (F.col("temp_diff_k") < 8.6) & (F.col("rpm") < 1380),
    "PWF: power<3500W or >9000W": (F.col("power_w") < 3500) | (F.col("power_w") > 9000),
    "OSF: strain > type limit": F.col("strain") > osf_limit,
    "TWF: wear 200-240 min": F.col("tool_wear_min").between(200, 240),
}
label = {"HDF": "hdf", "PWF": "pwf", "OSF": "osf", "TWF": "twf"}
for name, cond in rules.items():
    lbl = label[name[:3]]
    hit = df.filter(cond)
    print(f"{name:34s} rows meeting condition={hit.count():5d}  "
          f"of which labelled {lbl.upper()}={hit.filter(F.col(lbl) == 1).count():4d}  "
          f"| total {lbl.upper()} labels={df.filter(F.col(lbl) == 1).count()}")

section("7. TOOL WEAR BAND vs FAILURE RATE")
df.withColumn("wear_band", (F.floor(F.col("tool_wear_min") / 50) * 50).cast("int")) \
  .groupBy("wear_band").agg(F.count("*").alias("cycles"),
                            F.sum("machine_failure").alias("failures"),
                            F.round(F.avg("machine_failure") * 100, 2).alias("failure_rate_pct")) \
  .orderBy("wear_band").show()

spark.stop()
