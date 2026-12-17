#!/usr/bin/env python3
"""
Generate reproducible synthetic German taxi-trip records.

Important: These are simulated records, not observations from German taxi operators.
Coordinates are sampled within approximate city bounding boxes; they are not snapped
to roads and do not represent real routes.
"""
import argparse
import csv
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

CITY_BOUNDS = {
    # Approximate bounding boxes, longitude/latitude.
    "Berlin":    (13.088, 13.761, 52.338, 52.675),
    "Munich":    (11.360, 11.722, 48.061, 48.248),
    "Hamburg":   (9.734, 10.325, 53.395, 53.742),
    "Frankfurt": (8.477, 8.800, 50.015, 50.227),
    "Cologne":   (6.772, 7.162, 50.830, 51.084),
}

FIELDNAMES = [
    "trip_id", "taxi_id", "city", "pickup_datetime", "dropoff_datetime",
    "pickup_latitude", "pickup_longitude", "dropoff_latitude",
    "dropoff_longitude", "trip_distance_km", "trip_duration_min",
    "passenger_count", "fare_eur"
]

def random_point(rng, bounds):
    lon_min, lon_max, lat_min, lat_max = bounds
    return (
        round(rng.uniform(lat_min, lat_max), 6),
        round(rng.uniform(lon_min, lon_max), 6),
    )

def make_trip(rng, trip_number, start, end):
    city = rng.choice(list(CITY_BOUNDS))
    pickup = start + timedelta(seconds=rng.randrange(int((end - start).total_seconds())))
    distance = round(min(max(rng.lognormvariate(1.65, 0.65), 0.7), 65.0), 2)
    # A simplified urban average speed, with a modest random traffic factor.
    speed_kmh = rng.uniform(14.0, 34.0)
    duration = max(3, round((distance / speed_kmh) * 60 * rng.uniform(1.0, 1.35)))
    dropoff = pickup + timedelta(minutes=duration)
    pickup_lat, pickup_lon = random_point(rng, CITY_BOUNDS[city])
    dropoff_lat, dropoff_lon = random_point(rng, CITY_BOUNDS[city])
    passengers = rng.choices([1, 2, 3, 4], weights=[65, 20, 10, 5])[0]
    # Illustrative synthetic fare formula; not a reproduction of any city's tariff.
    fare = round(4.0 + distance * rng.uniform(1.8, 2.5) + duration * 0.12, 2)

    return {
        "trip_id": f"DE-{trip_number:010d}",
        "taxi_id": f"TAXI-{rng.randint(1, 12000):05d}",
        "city": city,
        "pickup_datetime": pickup.isoformat(timespec="seconds"),
        "dropoff_datetime": dropoff.isoformat(timespec="seconds"),
        "pickup_latitude": pickup_lat,
        "pickup_longitude": pickup_lon,
        "dropoff_latitude": dropoff_lat,
        "dropoff_longitude": dropoff_lon,
        "trip_distance_km": distance,
        "trip_duration_min": duration,
        "passenger_count": passengers,
        "fare_eur": fare,
    }

def main():
    parser = argparse.ArgumentParser(description="Generate synthetic German taxi trips.")
    parser.add_argument("--records", type=int, default=1_000_000)
    parser.add_argument("--chunk-size", type=int, default=100_000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output", default="data/raw/german_taxi_trips.csv")
    args = parser.parse_args()

    if args.records < 1 or args.chunk_size < 1:
        parser.error("--records and --chunk-size must be positive integers")

    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    rng = random.Random(args.seed)
    start = datetime(2024, 1, 1, tzinfo=timezone.utc)
    end = datetime(2026, 1, 1, tzinfo=timezone.utc)

    with output.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=FIELDNAMES)
        writer.writeheader()
        for first in range(1, args.records + 1, args.chunk_size):
            last = min(first + args.chunk_size, args.records + 1)
            rows = (make_trip(rng, n, start, end) for n in range(first, last))
            writer.writerows(rows)
            print(f"Generated {last - 1:,} / {args.records:,} records")

    print(f"Finished: {output.resolve()}")

if __name__ == "__main__":
    main()
