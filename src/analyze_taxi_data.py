
#!/usr/bin/env python3

import os
from pathlib import Path

from dotenv import load_dotenv
from minio import Minio

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    sum,
    avg,
    round,
    hour,
    desc
)

# -----------------------------------------
# 1. PROJECT CONFIGURATION
# -----------------------------------------

BASE_DIR = Path(__file__).resolve().parents[1]

load_dotenv(BASE_DIR / ".env", override=True)

MINIO_ENDPOINT = os.getenv(
    "MINIO_ENDPOINT_URL", "http://localhost:9000"
)

MINIO_BUCKET = os.getenv(
    "MINIO_BUCKET", "german-taxi-data"
)

ACCESS_KEY = os.getenv("MINIO_ROOT_USER")
SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD")

PROCESSED_PREFIX = "processed/taxi_trips/"

LOCAL_PARQUET = BASE_DIR / "data" / "processed_parquet"

OUTPUT_DIR = BASE_DIR / "data" / "analytics"

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)


# -----------------------------------------
# 2. CONNECT TO MINIO
# -----------------------------------------

print("\nConnecting to MinIO...")

client = Minio(
    MINIO_ENDPOINT.replace("http://", "").replace("https://", ""),
    access_key=ACCESS_KEY,
    secret_key=SECRET_KEY,
    secure=MINIO_ENDPOINT.startswith("https://")
)

if not client.bucket_exists(MINIO_BUCKET):
    raise Exception("MinIO bucket not found!")

print("MinIO connection successful!")


# -----------------------------------------
# 3. DOWNLOAD PROCESSED PARQUET FILES
# -----------------------------------------

print("\nDownloading processed Parquet files...")

LOCAL_PARQUET.mkdir(parents=True, exist_ok=True)

objects = client.list_objects(
    MINIO_BUCKET,
    prefix=PROCESSED_PREFIX,
    recursive=True
)

downloaded = 0

for obj in objects:

    if not obj.object_name.endswith(".parquet"):
        continue

    relative_path = obj.object_name[len(PROCESSED_PREFIX):]

    local_file = LOCAL_PARQUET / relative_path

    local_file.parent.mkdir(parents=True, exist_ok=True)

    client.fget_object(
        MINIO_BUCKET,
        obj.object_name,
        str(local_file)
    )

    downloaded += 1

print("Downloaded Parquet files:", downloaded)

if downloaded == 0:
    raise Exception("No Parquet files found in MinIO!")


# -----------------------------------------
# 4. START SPARK
# -----------------------------------------

print("\nStarting Spark Analytics...")

spark = (
    SparkSession.builder
    .appName("GermanTaxiAnalytics")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# -----------------------------------------
# 5. READ PARQUET DATA
# -----------------------------------------

print("\nReading Parquet data...")

df = spark.read.parquet(str(LOCAL_PARQUET))

print("Total records:", df.count())

df.printSchema()


# -----------------------------------------
# 6. CITY-WISE ANALYSIS
# -----------------------------------------

print("\nCITY-WISE TAXI ANALYSIS")

city_analysis = (
    df.groupBy("city")
    .agg(
        count("*").alias("total_trips"),
        round(sum("fare_eur"), 2).alias("total_revenue_eur"),
        round(avg("fare_eur"), 2).alias("average_fare_eur"),
        round(avg("trip_distance_km"), 2).alias("average_distance_km"),
        round(avg("actual_duration_min"), 2).alias("average_duration_min")
    )
    .orderBy(desc("total_trips"))
)

city_analysis.show(truncate=False)


# -----------------------------------------
# 7. PEAK PICKUP HOURS
# -----------------------------------------

print("\nPEAK PICKUP HOURS")

hourly_analysis = (
    df.withColumn(
        "pickup_hour",
        hour("pickup_datetime")
    )
    .groupBy("pickup_hour")
    .agg(
        count("*").alias("total_trips"),
        round(sum("fare_eur"), 2).alias("total_revenue_eur")
    )
    .orderBy(desc("total_trips"))
)

hourly_analysis.show(24, truncate=False)


# -----------------------------------------
# 8. PASSENGER ANALYSIS
# -----------------------------------------

print("\nPASSENGER DISTRIBUTION")

passenger_analysis = (
    df.groupBy("passenger_count")
    .agg(
        count("*").alias("total_trips"),
        round(avg("fare_eur"), 2).alias("average_fare_eur")
    )
    .orderBy("passenger_count")
)

passenger_analysis.show(truncate=False)


# -----------------------------------------
# 9. DAILY REVENUE ANALYSIS
# -----------------------------------------

print("\nDAILY REVENUE")

daily_analysis = (
    df.groupBy("trip_date")
    .agg(
        count("*").alias("total_trips"),
        round(sum("fare_eur"), 2).alias("daily_revenue_eur")
    )
    .orderBy("trip_date")
)

daily_analysis.show(20, truncate=False)


# -----------------------------------------
# 10. SAVE ANALYTICAL RESULTS
# -----------------------------------------

print("\nSaving analytics results...")

city_analysis.coalesce(1).write.mode(
    "overwrite"
).option("header", True).csv(
    str(OUTPUT_DIR / "city_analysis")
)

hourly_analysis.coalesce(1).write.mode(
    "overwrite"
).option("header", True).csv(
    str(OUTPUT_DIR / "hourly_analysis")
)

passenger_analysis.coalesce(1).write.mode(
    "overwrite"
).option("header", True).csv(
    str(OUTPUT_DIR / "passenger_analysis")
)

daily_analysis.coalesce(1).write.mode(
    "overwrite"
).option("header", True).csv(
    str(OUTPUT_DIR / "daily_analysis")
)


# -----------------------------------------
# 11. FINAL SUMMARY
# -----------------------------------------

print("\n===================================")
print("GERMAN TAXI ANALYTICS COMPLETE")
print("===================================")

print("Total records analyzed:", df.count())

print("Analytics saved in:", OUTPUT_DIR)

print("\nGenerated reports:")
print("1. city_analysis")
print("2. hourly_analysis")
print("3. passenger_analysis")
print("4. daily_analysis")

print("\nAnalytics completed successfully!")

spark.stop()