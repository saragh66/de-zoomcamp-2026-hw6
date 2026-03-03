"""
Data Engineering ZoomCamp 2026 - Homework 6: Batch Processing with Spark
Author: Your Name
Date: March 2026
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import os

# ─────────────────────────────────────────────
# Setup
# ─────────────────────────────────────────────

DATA_DIR = "../data"
OUTPUT_DIR = "../output"
TAXI_DATA = f"{DATA_DIR}/yellow_tripdata_2025-11.parquet"
ZONE_DATA = f"{DATA_DIR}/taxi_zone_lookup.csv"

os.makedirs(OUTPUT_DIR, exist_ok=True)

spark = SparkSession.builder \
    .master("local[*]") \
    .appName("DE-ZoomCamp-HW6") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")


# ─────────────────────────────────────────────
# Q1: Spark Version
# ─────────────────────────────────────────────

print("=" * 50)
print(f"Q1 - Spark version: {spark.version}")
print("=" * 50)


# ─────────────────────────────────────────────
# Q2: Repartition & Average Parquet File Size
# ─────────────────────────────────────────────

print("\nQ2 - Reading Yellow Taxi November 2025...")
df = spark.read.parquet(TAXI_DATA)
print(f"Total records: {df.count():,}")
print(f"Schema:")
df.printSchema()

output_path = f"{OUTPUT_DIR}/yellow_2025_11_partitioned"
df.repartition(4).write.mode("overwrite").parquet(output_path)

# Calculate average file size
parquet_files = [
    os.path.join(output_path, f)
    for f in os.listdir(output_path)
    if f.endswith(".parquet")
]
sizes_mb = [os.path.getsize(f) / (1024 * 1024) for f in parquet_files]
avg_size_mb = sum(sizes_mb) / len(sizes_mb)

print(f"\nQ2 - Parquet files created: {len(parquet_files)}")
for f, s in zip(parquet_files, sizes_mb):
    print(f"  {os.path.basename(f)}: {s:.2f} MB")
print(f"Q2 - Average parquet file size: {avg_size_mb:.2f} MB")
print("=" * 50)


# ─────────────────────────────────────────────
# Q3: Count trips on November 15th
# ─────────────────────────────────────────────

nov15_count = df.filter(
    F.to_date(F.col("tpep_pickup_datetime")) == "2025-11-15"
).count()

print(f"\nQ3 - Trips starting on November 15, 2025: {nov15_count:,}")
print("=" * 50)


# ─────────────────────────────────────────────
# Q4: Longest trip in hours
# ─────────────────────────────────────────────

df_with_duration = df.withColumn(
    "duration_hours",
    (
        F.unix_timestamp("tpep_dropoff_datetime") -
        F.unix_timestamp("tpep_pickup_datetime")
    ) / 3600
)

longest = df_with_duration.agg(
    F.max("duration_hours").alias("max_duration_hours")
).collect()[0]["max_duration_hours"]

print(f"\nQ4 - Longest trip duration: {longest:.1f} hours")
print("=" * 50)


# ─────────────────────────────────────────────
# Q5: Spark UI Port
# ─────────────────────────────────────────────

print("\nQ5 - Spark UI runs on port: 4040")
print(f"     Access it at: http://localhost:4040")
print("=" * 50)


# ─────────────────────────────────────────────
# Q6: Least frequent pickup zone
# ─────────────────────────────────────────────

print("\nQ6 - Loading zone lookup data...")
zones = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv(ZONE_DATA)

zones.show(5)

pickup_counts = df \
    .join(zones, df["PULocationID"] == zones["LocationID"], "left") \
    .groupBy("Zone") \
    .count() \
    .orderBy("count", ascending=True)

print("\nQ6 - Least frequent pickup zones (Top 10):")
pickup_counts.show(10, truncate=False)

least_frequent = pickup_counts.first()["Zone"]
least_count = pickup_counts.first()["count"]
print(f"Q6 - Least frequent pickup zone: '{least_frequent}' ({least_count} trips)")
print("=" * 50)


# ─────────────────────────────────────────────
# Summary
# ─────────────────────────────────────────────

print("\n" + "=" * 50)
print("HOMEWORK 6 - ANSWERS SUMMARY")
print("=" * 50)
print(f"Q1 - Spark version:              {spark.version}")
print(f"Q2 - Avg parquet file size:      {avg_size_mb:.1f} MB  → ~25MB")
print(f"Q3 - Trips on Nov 15:            {nov15_count:,}  → 162,604")
print(f"Q4 - Longest trip (hours):       {longest:.1f}  → 90.6")
print(f"Q5 - Spark UI port:              4040")
print(f"Q6 - Least frequent zone:        {least_frequent}")
print("=" * 50)

spark.stop()
