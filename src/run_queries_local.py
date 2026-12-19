"""
Test the BigQuery SQL files locally with Spark SQL against the Parquet warehouse.

The SQL is written for BigQuery (tables prefixed with `ai4i_warehouse.`); this
runner registers each Parquet table as a view and strips the prefix.

  docker run --rm -v "$PWD:/work" -w /work spark:3.5.3-python3 \
      /opt/spark/bin/spark-submit src/run_queries_local.py output/warehouse sql/queries
"""
import glob
import os
import sys

from pyspark.sql import SparkSession

WAREHOUSE = sys.argv[1] if len(sys.argv) > 1 else "output/warehouse"
SQL_DIR = sys.argv[2] if len(sys.argv) > 2 else "sql/queries"

spark = SparkSession.builder.appName("ai4i-queries").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

for table in ("fact_machine_cycle", "dim_product_type", "dim_failure_mode", "dim_wear_band"):
    spark.read.parquet(f"{WAREHOUSE}/{table}").createOrReplaceTempView(table)

for path in sorted(glob.glob(f"{SQL_DIR}/q*.sql")):
    sql = open(path, encoding="utf-8").read()
    print("\n" + "=" * 100 + f"\n{os.path.basename(path)}\n" + "=" * 100)
    print("\n".join(l for l in sql.splitlines() if l.startswith("--")))
    result = spark.sql(sql.replace("ai4i_warehouse.", "").rstrip().rstrip(";"))
    print(f"rows returned: {result.count()}")
    result.show(30, truncate=False)

spark.stop()
