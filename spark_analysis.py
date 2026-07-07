"""
PySpark — Handling Data Too Big for Pandas
=============================================
Run:  python spark_analysis.py

Setup:  pip install pyspark   (needs Java installed — check with `java -version`)

Concepts this teaches:
    - Spark processes data in PARALLEL, splitting work across multiple
      "partitions" (chunks), potentially across many machines. Pandas
      processes everything in a single process, single machine, in memory.
    - LAZY EVALUATION: Spark doesn't actually run anything until you ask
      for a result (like .show() or .collect()). It builds up a PLAN first,
      then optimizes and executes it all at once. This is different from
      Pandas, which runs each line immediately.
    - Same kind of analysis as your attrition_predictor.py, but written
      in Spark's style, on a dataset 1000x bigger (500,000 rows vs 500)

This uses Spark's "local mode" — simulating a multi-machine cluster using
just the cores on your one computer. Real-world Spark usually runs across
an actual cluster of many machines, but the CODE you write is identical.
"""

import time
import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, when

# Tell PySpark exactly which Python executable to use for the driver and worker nodes
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

CSV_PATH = "big_employees.csv"


# ---------------------------------------------------------------------------
# 1. Start a Spark session — this is Spark's equivalent of "import pandas"
# ---------------------------------------------------------------------------

spark = SparkSession.builder \
    .appName("EmployeeAnalysis") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")  # hide Spark's noisy startup logs


# ---------------------------------------------------------------------------
# 2. Load the CSV — notice this happens almost instantly, even for 500k rows
# ---------------------------------------------------------------------------
# WHY it's instant: Spark is LAZY. It hasn't actually read/processed the
# data yet — it just noted "here's where the data lives and its structure."
# The real work only happens when you call an "action" like .show() or .count()

start = time.time()
df = spark.read.csv(CSV_PATH, header=True, inferSchema=True)
print(f"'Loaded' in {time.time() - start:.3f} seconds (this is misleading — see below)")

print(f"\nSchema (Spark inferred these types automatically):")
df.printSchema()


# ---------------------------------------------------------------------------
# 3. Now trigger an actual computation — THIS is when Spark really works
# ---------------------------------------------------------------------------

start = time.time()
row_count = df.count()  # an "action" — this forces Spark to actually read all the data
print(f"\nActual row count: {row_count:,} (took {time.time() - start:.3f} seconds to compute)")


# ---------------------------------------------------------------------------
# 4. Group-by analysis — similar to Pandas groupby, but distributed
# ---------------------------------------------------------------------------

print("\n--- Average salary and attrition rate by department ---")
start = time.time()

department_stats = df.groupBy("department").agg(
    count("*").alias("num_employees"),
    avg("salary").alias("avg_salary"),
    avg(when(col("left_company") == "Yes", 1).otherwise(0)).alias("attrition_rate")
).orderBy("department")

department_stats.show()
print(f"(computed in {time.time() - start:.3f} seconds)")


# ---------------------------------------------------------------------------
# 5. Filtering — find low-satisfaction, high-risk employees
# ---------------------------------------------------------------------------

print("\n--- Employees with low satisfaction (<3) who left ---")
start = time.time()

at_risk = df.filter((col("satisfaction_score") < 3) & (col("left_company") == "Yes"))
at_risk_count = at_risk.count()

print(f"Found {at_risk_count:,} matching employees (took {time.time() - start:.3f} seconds)")
at_risk.select("age", "department", "satisfaction_score", "salary").show(5)


# ---------------------------------------------------------------------------
# 6. Compare: how long would the SAME analysis take in plain Pandas?
# ---------------------------------------------------------------------------

print("\n--- For comparison: same groupby analysis in Pandas ---")
import pandas as pd

start = time.time()
pandas_df = pd.read_csv(CSV_PATH)
pandas_stats = pandas_df.groupby("department").agg(
    num_employees=("age", "count"),
    avg_salary=("salary", "mean"),
    attrition_rate=("left_company", lambda x: (x == "Yes").mean())
)
pandas_time = time.time() - start

print(pandas_stats)
print(f"\nPandas total time (load + groupby): {pandas_time:.3f} seconds")

spark.stop()

print("\n--- Takeaway ---")
print("At 500,000 rows on a single machine, Pandas may actually be COMPARABLE")
print("or even faster than Spark — Spark's parallelism overhead only pays off")
print("at MUCH larger scale (millions/billions of rows) or across a real")
print("multi-machine cluster. This is a genuinely important, honest lesson:")
print("Spark isn't 'better,' it's a different tool for a different scale.")