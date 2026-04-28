"""
Spark Broadcast Join Benchmark
-------------------------------
Demonstrates Sort Merge Join vs Broadcast Hash Join on a star-schema pattern.

Production context (10-node EMR r5.xlarge):
  - orders table:   500M rows
  - products table: 50K rows (47 MB)
  - SMJ runtime:    13m 47s, 118 GB shuffle
  - BHJ runtime:    48s,     0 bytes shuffle
  - Monthly saving: $1,125 at 50 runs/day

This script runs a scaled-down version locally so you can see the same
pattern without an EMR cluster.
"""

import time

from pyspark.sql import SparkSession
from pyspark.sql.functions import broadcast, col, rand, floor
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType


# ---------------------------------------------------------------------------
# Setup
# ---------------------------------------------------------------------------

spark = (
    SparkSession.builder
    .appName("BroadcastJoinBenchmark")
    # Disable auto-broadcast so Spark uses Sort Merge Join by default.
    # In production this is the default behaviour when the lookup table
    # exceeds spark.sql.autoBroadcastJoinThreshold (10 MB by default).
    .config("spark.sql.autoBroadcastJoinThreshold", "-1")
    .config("spark.sql.shuffle.partitions", "8")   # reduced for local mode
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")


# ---------------------------------------------------------------------------
# Generate synthetic data
# ---------------------------------------------------------------------------

NUM_ORDERS = 2_000_000   # local demo; production = 500_000_000
NUM_PRODUCTS = 50_000

print(f"Generating {NUM_ORDERS:,} orders and {NUM_PRODUCTS:,} products...")

products_schema = StructType([
    StructField("product_id", IntegerType(), False),
    StructField("product_name", StringType(), False),
    StructField("category", StringType(), False),
    StructField("unit_cost", DoubleType(), False),
])

orders_schema = StructType([
    StructField("order_id", LongType(), False),
    StructField("product_id", IntegerType(), False),
    StructField("quantity", IntegerType(), False),
    StructField("order_date", StringType(), False),
])

products = spark.range(NUM_PRODUCTS).select(
    col("id").cast(IntegerType()).alias("product_id"),
    (col("id").cast(StringType())).alias("product_name"),
    (floor(rand() * 10).cast(StringType())).alias("category"),
    (rand() * 500 + 1).alias("unit_cost"),
)

orders = spark.range(NUM_ORDERS).select(
    col("id").cast(LongType()).alias("order_id"),
    (floor(rand() * NUM_PRODUCTS).cast(IntegerType())).alias("product_id"),
    (floor(rand() * 10 + 1).cast(IntegerType())).alias("quantity"),
    "2026-01-01",
).toDF("order_id", "product_id", "quantity", "order_date")

# Cache both so data generation time doesn't pollute join timing
products.cache().count()
orders.cache().count()
print("Data cached.\n")


# ---------------------------------------------------------------------------
# Version 1: Sort Merge Join (the slow default)
# ---------------------------------------------------------------------------

print("=" * 60)
print("VERSION 1: Sort Merge Join (autoBroadcastJoinThreshold = -1)")
print("=" * 60)

start = time.perf_counter()
result_smj = orders.join(products, "product_id").select(
    "order_id", "product_name", "category", "quantity", "unit_cost"
)
row_count = result_smj.count()
smj_elapsed = time.perf_counter() - start

print(f"Rows joined : {row_count:,}")
print(f"Runtime     : {smj_elapsed:.2f}s")
print()

# Explain shows SortMergeJoin in the plan
result_smj.explain()


# ---------------------------------------------------------------------------
# Version 2: Broadcast Hash Join (the fix)
# ---------------------------------------------------------------------------

print("=" * 60)
print("VERSION 2: Broadcast Hash Join  — broadcast(products)")
print("=" * 60)

start = time.perf_counter()
result_bhj = orders.join(broadcast(products), "product_id").select(
    "order_id", "product_name", "category", "quantity", "unit_cost"
)
row_count = result_bhj.count()
bhj_elapsed = time.perf_counter() - start

print(f"Rows joined : {row_count:,}")
print(f"Runtime     : {bhj_elapsed:.2f}s")
print()

# Explain shows BroadcastHashJoin in the plan
result_bhj.explain()


# ---------------------------------------------------------------------------
# Results
# ---------------------------------------------------------------------------

print("=" * 60)
print("RESULTS")
print("=" * 60)
print(f"Sort Merge Join      : {smj_elapsed:.2f}s")
print(f"Broadcast Hash Join  : {bhj_elapsed:.2f}s")
if bhj_elapsed > 0:
    print(f"Speedup              : {smj_elapsed / bhj_elapsed:.1f}x faster")

print()
print("Production numbers (10-node EMR r5.xlarge, 500M-row orders):")
print("  SMJ  → 13m 47s, 118 GB shuffle, $0.80/run")
print("  BHJ  → 48s,       0 GB shuffle, $0.05/run")
print("  At 50 runs/day over 30 days: $1,200 → $75/month")

spark.stop()
