"""
Enrich the cleaned data (processed zone -> curated zone).

The AI4I 2020 dataset has no timestamps and no machine identifiers, so it cannot
answer "when?" or "which machine?". This job adds SYNTHETIC but deterministic
context so the warehouse and dashboard can support time ranges, trends and
drill-down by machine:

  cycle_ts     TIMESTAMP  cycles spread in order over 1 Sep - 30 Nov 2026 (Berlin)
  cycle_date   DATE       local (Europe/Berlin) date  -> key to dim_date
  shift        STRING     MORNING 06-14 / AFTERNOON 14-22 / NIGHT 22-06 (local)
  machine_id   STRING     one of 50 machines of the cycle's product type -> dim_machine

Deterministic = a hash of cycle_id decides machine and jitter, so every rerun
produces exactly the same result (no random seed state).

Input : <processed>/fact_machine_cycle + the 3 existing dimensions (from transform.py)
Output: <curated>/fact_machine_cycle   (enriched)
        <curated>/dim_machine          (new, 50 rows)
        <curated>/dim_date             (new, 2026-01-01 .. 2027-12-31)
        <curated>/dim_product_type, dim_failure_mode, dim_wear_band (copied)

Local (Docker):
  docker run --rm -v "$PWD:/work" -w /work spark:3.5.3-python3 \
      /opt/spark/bin/spark-submit src/enrich.py output/warehouse output/curated
GCP (Dataproc Serverless):
  gcloud dataproc batches submit pyspark gs://<processed>/code/enrich.py \
      --region=europe-west3 --deps-bucket=gs://<processed> \
      -- gs://<processed>/warehouse gs://<curated>/warehouse
"""
import sys
from datetime import date, datetime, timedelta, timezone

from pyspark.sql import SparkSession, functions as F

SRC = (sys.argv[1] if len(sys.argv) > 1 else "output/warehouse").rstrip("/")
OUT = (sys.argv[2] if len(sys.argv) > 2 else "output/curated").rstrip("/")

spark = (SparkSession.builder.appName("ai4i-enrich")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# ------------------------------------------------------------------ settings
# 1 Sep 2026 00:00 Berlin (CEST, UTC+2) = 31 Aug 2026 22:00 UTC
START_UTC = datetime(2026, 8, 31, 22, 0, tzinfo=timezone.utc)
END_UTC = datetime(2026, 11, 30, 23, 0, tzinfo=timezone.utc)    # 1 Dec 00:00 Berlin (CET)
JITTER_S = 600                                                   # 0-10 min, forward only
MACHINES = {"L": 30, "M": 15, "H": 5}                            # 60/30/10 like the data
TZ = "Europe/Berlin"
DIM_DATE_FROM, DIM_DATE_TO = date(2026, 1, 1), date(2027, 12, 31)

fact = spark.read.parquet(f"{SRC}/fact_machine_cycle")
n = fact.count()
max_id = fact.agg(F.max("cycle_id")).first()[0]
step_s = (END_UTC - START_UTC).total_seconds() / max_id          # ~786 s between cycles

# ------------------------------------------------- E1: timestamp per cycle
# Cycles keep their original order (cycle_id 1 = oldest). A small hash-based
# jitter avoids a perfectly regular clock that would look artificial.
jitter = F.pmod(F.xxhash64("cycle_id", F.lit("ts")), JITTER_S)   # < step, so order is kept
epoch = F.lit(int(START_UTC.timestamp())) + (F.col("cycle_id") - 1) * F.lit(step_s) + jitter
fact = fact.withColumn("cycle_ts", F.timestamp_seconds(F.round(epoch).cast("long")))

# --------------------------------------------- E2: local date + work shift
local = F.from_utc_timestamp("cycle_ts", TZ)
hour = F.hour(local)
fact = (fact.withColumn("cycle_date", F.to_date(local))
            .withColumn("shift", F.when((hour >= 6) & (hour < 14), "MORNING")
                                  .when((hour >= 14) & (hour < 22), "AFTERNOON")
                                  .otherwise("NIGHT")))

# ---------------------------------------------- E3: machine per cycle
# A cycle can only run on a machine built for its product type (L/M/H).
n_for_type = (F.when(F.col("product_type") == "L", MACHINES["L"])
               .when(F.col("product_type") == "M", MACHINES["M"])
               .otherwise(MACHINES["H"]))
slot = F.pmod(F.xxhash64("cycle_id", F.lit("machine")), n_for_type) + 1
fact = fact.withColumn("machine_id",
                       F.concat(F.lit("MC-"), F.col("product_type"), F.lpad(slot.cast("string"), 2, "0")))

# ------------------------------------------------------- dim_machine
# 5 production lines of 10 machines; install dates spread over 2015-2024.
rows, line_pos = [], 0
for ptype, count in MACHINES.items():
    for i in range(1, count + 1):
        line = line_pos // 10 + 1
        install = date(2015, 1, 1) + timedelta(days=(line_pos * 73) % 3650)
        rows.append((f"MC-{ptype}{i:02d}", ptype, f"LINE-{line}", f"Line {line}",
                     install, f"Hall {'A' if line <= 3 else 'B'}"))
        line_pos += 1
dim_machine = spark.createDataFrame(
    rows, "machine_id string, product_type string, line_id string, line_name string, "
          "install_date date, hall string")

# ---------------------------------------------------------- dim_date
days = (DIM_DATE_TO - DIM_DATE_FROM).days + 1
dim_date = (spark.range(days)
            .select(F.date_add(F.lit(DIM_DATE_FROM), F.col("id").cast("int")).alias("date"))
            .select("date",
                    F.year("date").alias("year"),
                    F.quarter("date").alias("quarter"),
                    F.month("date").alias("month"),
                    F.date_format("date", "MMMM").alias("month_name"),
                    F.date_format("date", "yyyy-MM").alias("year_month"),
                    F.weekofyear("date").alias("iso_week"),
                    F.dayofmonth("date").alias("day_of_month"),
                    ((F.dayofweek("date") + 5) % 7 + 1).alias("day_of_week"),   # 1 = Monday
                    F.date_format("date", "EEEE").alias("day_name"),
                    F.dayofweek("date").isin(1, 7).cast("int").alias("is_weekend")))

# ------------------------------------------------------------ fact output
# New columns go after the keys; everything from transform.py is unchanged.
cols = fact.columns
front = ["cycle_id", "cycle_ts", "cycle_date", "shift", "machine_id"]
fact = fact.select(front + [c for c in cols if c not in front]).orderBy("cycle_id").cache()

# ------------------------------------------------------ integrity checks
orphan_machine = fact.join(dim_machine, "machine_id", "left_anti").count()
orphan_date = fact.join(dim_date.withColumnRenamed("date", "cycle_date"), "cycle_date", "left_anti").count()
wrong_type = fact.join(dim_machine.withColumnRenamed("product_type", "m_type"), "machine_id") \
                 .filter("product_type <> m_type").count()
nulls = fact.filter("cycle_ts IS NULL OR machine_id IS NULL OR shift IS NULL").count()
assert fact.count() == n, "row count changed"
assert orphan_machine == orphan_date == wrong_type == nulls == 0, \
    (orphan_machine, orphan_date, wrong_type, nulls)

# ----------------------------------------------------------------- write
tables = {"fact_machine_cycle": fact, "dim_machine": dim_machine, "dim_date": dim_date}
for name in ("dim_product_type", "dim_failure_mode", "dim_wear_band"):
    tables[name] = spark.read.parquet(f"{SRC}/{name}")
for name, tdf in tables.items():
    tdf.coalesce(1).write.mode("overwrite").parquet(f"{OUT}/{name}")

# ---------------------------------------------------------------- report
print("\n" + "=" * 60 + "\nENRICH SUMMARY\n" + "=" * 60)
print(f"Fact rows in / out       : {n:,} / {fact.count():,}")
print(f"Seconds between cycles   : {step_s:.0f} (+ 0-{JITTER_S} s jitter)")
fact.agg(F.min("cycle_ts").alias("first_cycle_utc"), F.max("cycle_ts").alias("last_cycle_utc"),
         F.countDistinct("cycle_date").alias("days"),
         F.countDistinct("machine_id").alias("machines")).show(truncate=False)
print(f"Orphans machine/date     : {orphan_machine} / {orphan_date}   wrong type: {wrong_type}")
for name, tdf in tables.items():
    print(f"  {name:20s} {spark.read.parquet(f'{OUT}/{name}').count():>6,} rows -> {OUT}/{name}")

print("\nCycles and failures per month:")
fact.groupBy(F.date_format("cycle_date", "yyyy-MM").alias("month")) \
    .agg(F.count("*").alias("cycles"), F.sum("is_failure").alias("failures"),
         F.round(F.avg("is_failure") * 100, 2).alias("failure_rate_pct")).orderBy("month").show()
print("Per shift:")
fact.groupBy("shift").agg(F.count("*").alias("cycles"), F.sum("is_failure").alias("failures")) \
    .orderBy("shift").show()
print("Cycles per machine (spread):")
per_m = fact.groupBy("machine_id", "product_type").agg(F.count("*").alias("cycles"),
                                                       F.sum("is_failure").alias("failures"))
per_m.groupBy("product_type").agg(F.count("*").alias("machines"), F.min("cycles").alias("min_cycles"),
                                  F.max("cycles").alias("max_cycles"),
                                  F.min("failures").alias("min_fail"),
                                  F.max("failures").alias("max_fail")).orderBy("product_type").show()
fact.select("cycle_id", "cycle_ts", "cycle_date", "shift", "machine_id", "product_type",
            "is_failure", "risk_level").show(5, truncate=False)
dim_machine.show(5)
spark.stop()
