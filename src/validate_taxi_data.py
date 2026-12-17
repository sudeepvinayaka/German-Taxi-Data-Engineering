#!/usr/bin/env python3
"""Basic quality checks for the generated taxi CSV."""
import csv
import sys
from pathlib import Path
from datetime import datetime

path = Path(sys.argv[1] if len(sys.argv) > 1 else "data/raw/german_taxi_trips.csv")
required = {
    "trip_id", "taxi_id", "city", "pickup_datetime", "dropoff_datetime",
    "pickup_latitude", "pickup_longitude", "dropoff_latitude",
    "dropoff_longitude", "trip_distance_km", "trip_duration_min",
    "passenger_count", "fare_eur"
}
count = 0
errors = []
seen_ids = set()
with path.open(newline="", encoding="utf-8") as f:
    reader = csv.DictReader(f)
    missing = required - set(reader.fieldnames or [])
    if missing:
        raise SystemExit(f"Missing columns: {sorted(missing)}")
    for row in reader:
        count += 1
        if row["trip_id"] in seen_ids:
            errors.append(f"Duplicate trip_id at row {count + 1}")
        seen_ids.add(row["trip_id"])
        try:
            pickup = datetime.fromisoformat(row["pickup_datetime"])
            dropoff = datetime.fromisoformat(row["dropoff_datetime"])
            if dropoff <= pickup:
                errors.append(f"Non-positive trip duration at row {count + 1}")
            if float(row["trip_distance_km"]) <= 0 or float(row["fare_eur"]) <= 0:
                errors.append(f"Non-positive distance/fare at row {count + 1}")
            if row["city"] not in {"Berlin", "Munich", "Hamburg", "Frankfurt", "Cologne"}:
                errors.append(f"Unexpected city at row {count + 1}")
        except (ValueError, KeyError) as exc:
            errors.append(f"Invalid value at row {count + 1}: {exc}")

print(f"Rows checked: {count:,}")
print(f"Validation errors: {len(errors)}")
for error in errors[:20]:
    print(" -", error)
if errors:
    raise SystemExit(1)
print("Basic validation passed.")
