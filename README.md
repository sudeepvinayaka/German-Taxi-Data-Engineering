# German Taxi Trip Analytics — Phase 2 starter

This starter generates a reproducible synthetic taxi-trip CSV for five German cities.
It does **not** contain real taxi-company records.

## Requirements
- Python 3.9 or newer
- No third-party Python packages are needed for generation or basic validation

## Generate 1 million records
From this project directory:

```bash
python src/generate_taxi_data.py --records 1000000 --chunk-size 100000 --seed 42
```

Output: `data/raw/german_taxi_trips.csv`

To make a smaller test file first:

```bash
python src/generate_taxi_data.py --records 10000 --output data/raw/test_trips.csv
```

## Validate the generated file

```bash
python src/validate_taxi_data.py data/raw/german_taxi_trips.csv
```

## Dataset notes
- Time range: 2024-01-01 through 2025-12-31 (UTC).
- Cities: Berlin, Munich, Hamburg, Frankfurt and Cologne.
- Coordinates are sampled from approximate city bounding boxes, not real street routes.
- Distance, duration, passenger count and fare are simulated.
- The fare formula is illustrative and is not an official German taxi tariff.
- The random seed makes a run reproducible when the same parameters are used.

## Next development milestone
After generating and validating the CSV, the next step is to containerize the storage and processing services, then convert the raw CSV to partitioned Parquet with Spark.
