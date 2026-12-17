import os
from pathlib import Path
from dotenv import load_dotenv
from minio import Minio

# Load environment variables
BASE_DIR = Path(__file__).resolve().parents[1]
load_dotenv(BASE_DIR / ".env", override=True)

# MinIO connection
client = Minio(
    "localhost:9000",
    access_key=os.getenv("MINIO_ROOT_USER"),
    secret_key=os.getenv("MINIO_ROOT_PASSWORD"),
    secure=False
)

# Bucket name
bucket_name = os.getenv("MINIO_BUCKET")

# CSV file location
file_path = BASE_DIR / "data" / "raw" / "german_taxi_trips.csv"

# Destination inside MinIO
object_name = "raw/german_taxi_trips.csv"

try:
    if not client.bucket_exists(bucket_name):
        client.make_bucket(bucket_name)

    print("Uploading German Taxi CSV...")

    client.fput_object(
        bucket_name,
        object_name,
        str(file_path)
    )

    print("Upload successful!")
    print(f"Bucket: {bucket_name}")
    print(f"Object: {object_name}")

except Exception as e:
    print("Upload failed:")
    print(e)