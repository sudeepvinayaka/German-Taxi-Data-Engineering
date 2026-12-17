import os
from pathlib import Path
from dotenv import load_dotenv
from minio import Minio

# Load root .env file
env_path = Path(__file__).resolve().parents[1] / ".env"
load_dotenv(env_path, override=True)

print("Connecting to MinIO...")

client = Minio(
    "localhost:9000",
    access_key=os.getenv("MINIO_ROOT_USER"),
    secret_key=os.getenv("MINIO_ROOT_PASSWORD"),
    secure=False
)

try:
    buckets = client.list_buckets()

    print("\nMinIO connection successful!")
    print("Available buckets:")

    for bucket in buckets:
        print("-", bucket.name)

except Exception as e:
    print("Connection failed:")
    print(e)