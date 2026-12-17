import os
import shutil
from pathlib import Path

from dotenv import load_dotenv
from minio import Minio

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    to_timestamp,
    unix_timestamp,
    round,
    when
)

# --------------------------------------------------
# 1. PROJECT CONFIGURATION
# --------------------------------------------------

BASE_DIR = Path(__file__).resolve().parents[1]

load_dotenv(BASE_DIR / ".env", override=True)

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT_URL", "http://localhost:9000")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "german-taxi-data")

MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD")

RAW_OBJECT = "raw/german_taxi_trips.csv"

LOCAL_RAW = BASE_DIR / "data" / "raw" / "german_taxi_trips.csv"

LOCAL_OUTPUT = BASE_DIR / "data" / "processed_parquet"

PROCESSED_PREFIX = "processed/taxi_trips/"


# --------------------------------------------------
# 2. MINIO CONNECTION
# --------------------------------------------------

print("\nConnecting to MinIO...")

minio_client = Minio(
    MINIO_ENDPOINT.replace("http://", "").replace("https://", ""),
    access_key=MINIO_ACCESS_KEY,
    secret_key=MINIO_SECRET_KEY,
    secure=MINIO_ENDPOINT.startswith("https://")
)

if not minio_client.bucket_exists(MINIO_BUCKET):
    raise Exception("MinIO bucket does not exist!")

print("MinIO connection successful!")


# --------------------------------------------------
# 3. DOWNLOAD RAW CSV FROM MINIO
# --------------------------------------------------

print("\nDownloading raw taxi data...")

LOCAL_RAW.parent.mkdir(parents=True, exist_ok=True)

minio_client.fget_object(
    MINIO_BUCKET,
    RAW_OBJECT,
    str(LOCAL_RAW)
)

print("Raw CSV downloaded successfully!")


# --------------------------------------------------
# 4. CREATE SPARK SESSION
# --------------------------------------------------

print("\nStarting Apache Spark...")

spark = (
    SparkSession.builder
    .appName("GermanTaxiDataEngineering")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("Spark Version:", spark.version)


# --------------------------------------------------
# 5. READ RAW CSV
# --------------------------------------------------

print("\nReading raw CSV using Spark...")

df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .option("mode", "PERMISSIVE")
    .csv(str(LOCAL_RAW))
)

print("Raw record count:", df.count())

df.printSchema()


# --------------------------------------------------
# 6. DATA CLEANING
# --------------------------------------------------

print("\nStarting data cleaning...")

# Remove duplicate trip IDs
df = df.dropDuplicates(["trip_id"])

# Convert datetime columns
df = (
    df.withColumn(
        "pickup_datetime",
        to_timestamp(col("pickup_datetime"))
    )
    .withColumn(
        "dropoff_datetime",
        to_timestamp(col("dropoff_datetime"))
    )
)

# Convert numeric columns
numeric_columns = [
    "pickup_latitude",
    "pickup_longitude",
    "dropoff_latitude",
    "dropoff_longitude",
    "trip_distance_km",
    "trip_duration_min",
    "passenger_count",
    "fare_eur"
]

for column_name in numeric_columns:
    df = df.withColumn(
        column_name,
        col(column_name).cast("double")
    )

# Remove invalid and incomplete records
df = df.dropna(
    subset=[
        "trip_id",
        "taxi_id",
        "city",
        "pickup_datetime",
        "dropoff_datetime",
        "trip_distance_km",
        "trip_duration_min",
        "passenger_count",
        "fare_eur"
    ]
)

# Keep valid German cities
valid_cities = [
    "Berlin",
    "Munich",
    "Hamburg",
    "Frankfurt",
    "Cologne"
]

df = df.filter(col("city").isin(valid_cities))

# Positive trip duration, distance and fare
df = df.filter(
    (col("dropoff_datetime") > col("pickup_datetime"))
    & (col("trip_distance_km") > 0)
    & (col("trip_duration_min") > 0)
    & (col("passenger_count") > 0)
    & (col("fare_eur") > 0)
)

print("Cleaned record count:", df.count())


# --------------------------------------------------
# 7. DATA TRANSFORMATION
# --------------------------------------------------

print("\nStarting data transformation...")

# Calculate actual trip duration
df = df.withColumn(
    "actual_duration_min",
    round(
        (
            unix_timestamp("dropoff_datetime")
            - unix_timestamp("pickup_datetime")
        ) / 60,
        2
    )
)

# Calculate fare per kilometer
df = df.withColumn(
    "fare_per_km",
    round(
        col("fare_eur") / col("trip_distance_km"),
        2
    )
)

# Add trip date
df = df.withColumn(
    "trip_date",
    col("pickup_datetime").cast("date")
)

print("Transformation completed!")


# --------------------------------------------------
# 8. SAVE PROCESSED DATA AS PARQUET
# --------------------------------------------------

print("\nWriting processed data to Parquet...")

if LOCAL_OUTPUT.exists():
    shutil.rmtree(LOCAL_OUTPUT)

df.write.mode("overwrite").parquet(str(LOCAL_OUTPUT))

print("Parquet files created successfully!")


# --------------------------------------------------
# 9. UPLOAD PROCESSED DATA TO MINIO
# --------------------------------------------------

print("\nUploading processed Parquet files to MinIO...")

uploaded_files = 0

for root, dirs, files in os.walk(LOCAL_OUTPUT):

    for filename in files:

        if filename.startswith(".") or filename.startswith("_"):
            continue

        local_file = Path(root) / filename

        relative_path = local_file.relative_to(LOCAL_OUTPUT)

        object_name = (
            PROCESSED_PREFIX + relative_path.as_posix()
        )

        minio_client.fput_object(
            MINIO_BUCKET,
            object_name,
            str(local_file)
        )

        uploaded_files += 1

print("Uploaded Parquet files:", uploaded_files)


# --------------------------------------------------
# 10. FINAL SUMMARY
# --------------------------------------------------

print("\n===================================")
print("GERMAN TAXI DATA PIPELINE COMPLETE")
print("===================================")

print("Raw records:", df.count())
print("Processed format: Parquet")
print("MinIO bucket:", MINIO_BUCKET)
print("Processed path:", PROCESSED_PREFIX)

print("\nPipeline executed successfully!")

spark.stop()