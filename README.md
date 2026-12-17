# German Taxi Data Engineering Project

An end-to-end data engineering project that generates, processes, stores, and analyzes **1 million synthetic taxi trip records** across five major German cities using Python, PySpark, MinIO, and Power BI.

> **Note:** This project uses synthetic data. It does not contain real taxi-company records.

## Project Overview

The project demonstrates a complete data engineering workflow:

1. Generate synthetic German taxi trip data.
2. Validate data quality.
3. Store raw data in MinIO.
4. Process and clean data using PySpark.
5. Store processed data in Parquet format.
6. Generate analytical reports.
7. Build an interactive Power BI dashboard.

## Technologies Used

- **Python** — Data generation and processing scripts.
- **PySpark** — Large-scale data processing and transformation.
- **MinIO** — S3-compatible object storage.
- **Docker** — Running MinIO.
- **Parquet** — Optimized columnar data storage.
- **Power BI** — Interactive dashboards and visualization.
- **Git & GitHub** — Version control and project hosting.

## Dataset Information

The project generates 1,000,000 synthetic taxi trip records across:

- Berlin
- Munich
- Hamburg
- Frankfurt
- Cologne

The dataset includes:

- Trip ID
- Taxi ID
- City
- Pickup and dropoff timestamps
- Pickup and dropoff coordinates
- Trip distance
- Trip duration
- Passenger count
- Fare in euros

## Project Architecture

```text
Synthetic Taxi Data
        |
        v
Python Data Generation
        |
        v
Data Validation
        |
        v
MinIO Raw Storage
        |
        v
PySpark ETL Processing
        |
        v
Parquet Storage
        |
        v
Analytics Generation
        |
        v
Power BI Dashboard
```

## Project Structure

```text
German-Taxi-Data-Engineering/
│
├── src/
│   ├── generate_taxi_data.py
│   ├── validate_taxi_data.py
│   ├── test_minio_connection.py
│   ├── upload_to_minio.py
│   ├── process_taxi_data.py
│   └── analyze_taxi_data.py
│
├── data/
│   └── powerbi/
│       ├── city_analysis.csv
│       ├── daily_analysis.csv
│       ├── hourly_analysis.csv
│       └── passenger_analysis.csv
│
├── .env.example
├── .gitignore
├── docker-compose.yml
└── README.md
```

## Data Pipeline

### 1. Data Generation

Generate one million synthetic taxi trip records using Python.

### 2. Data Validation

Validate required columns, duplicate trip IDs, timestamps, positive distances and fares, and supported city names.

### 3. MinIO Storage

Upload raw taxi data to the MinIO object storage bucket.

### 4. PySpark ETL

Clean and transform the dataset using PySpark.

Transformations include:
- Removing duplicate trip IDs.
- Converting timestamp and numeric columns.
- Removing invalid records.
- Calculating actual trip duration.
- Calculating fare per kilometer.
- Extracting trip dates.

### 5. Parquet Storage

Store the processed dataset in Parquet format and upload it to MinIO.

### 6. Analytics

Generate four analytical reports:

- City Analysis
- Daily Analysis
- Hourly Analysis
- Passenger Analysis

## Power BI Dashboard
![German Taxi Power BI Dashboard](powerbi_dashboard.png)

An interactive Power BI dashboard was developed to analyze taxi operations.

Dashboard KPIs:

- Total Trips
- Total Revenue
- Average Fare
- Average Distance

Visualizations:

- Taxi trips by city
- Daily taxi revenue trend
- Taxi demand by hour
- Trips by passenger count

Interactive filters:

- City
- Trip Date
- Pickup Hour

## How to Run the Project

### Prerequisites

- Python 3.10 or newer
- Java 11
- Docker Desktop
- PySpark
- MinIO
- Power BI Desktop (for dashboard visualization)

### 1. Clone the Repository

```bash
git clone https://github.com/sudeepvinayaka/German-Taxi-Data-Engineering.git
cd German-Taxi-Data-Engineering
```

### 2. Configure Environment Variables

Copy `.env.example` to `.env` and enter your own MinIO credentials.

Never upload your actual `.env` file or passwords to GitHub.

### 3. Start MinIO

```bash
docker compose up -d
```

MinIO Console:

```text
http://localhost:9001
```

### 4. Generate Taxi Data

```bash
python src/generate_taxi_data.py --records 1000000 --chunk-size 100000 --seed 42
```

### 5. Validate Data

```bash
python src/validate_taxi_data.py
```

### 6. Test MinIO Connection

```bash
python src/test_minio_connection.py
```

### 7. Upload Raw Data

```bash
python src/upload_to_minio.py
```

### 8. Process Taxi Data

```bash
python src/process_taxi_data.py
```

### 9. Generate Analytics

```bash
python src/analyze_taxi_data.py
```

## Results

The completed pipeline successfully processed:

- **1,000,000** synthetic taxi trip records.
- **5** German cities.
- **8** processed Parquet output files.
- **4** analytical reports.
- **1** interactive Power BI dashboard.

The analytics cover city-level performance, hourly demand, daily revenue, and passenger distribution.

## Future Improvements

- Automate the complete data pipeline.
- Add scheduled ETL execution.
- Implement data quality monitoring.
- Deploy the pipeline to a cloud platform.
- Add automated testing and CI/CD.

## Author

**Sudeep V**

GitHub: https://github.com/sudeepvinayaka

---

If you find this project useful, feel free to explore the repository and give it a star!
