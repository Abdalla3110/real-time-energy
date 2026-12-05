```
# Real-time Energy Consumption Monitoring

A real-time big data pipeline that monitors and analyzes household electricity usage. Readings stream through Kafka and NiFi, are processed by Spark Streaming, and land in PostgreSQL for a dashboard.

The pipeline answers three questions: when consumption is highest, which device groups consume the most, and where consumption spikes unexpectedly.

## Architecture

Data Source -> Kafka (energy-raw) -> NiFi (ETL) -> Kafka (energy-clean) -> Spark Streaming -> PostgreSQL -> Dashboard

| Component | Role |
|-----------|------|
| Producer | Replays the dataset into the energy-raw topic |
| Kafka | Message broker; carries raw and cleaned data on two topics |
| NiFi | Consumes energy-raw, validates and reshapes, publishes energy-clean |
| Spark Streaming | Real-time analytics |
| PostgreSQL | Stores processed results |
| Dashboard | Reads PostgreSQL and visualizes the results |

## Dataset

We use the UCI Individual Household Electric Power Consumption dataset: real measurements from one household, sampled once per minute.

- Source: https://archive.ics.uci.edu/dataset/235/individual+household+electric+power+consumption
- The project uses the first 10,000 rows (about one week), stored as data/energy_week.csv
- The full raw file stays on the developer machine and is excluded from version control by .gitignore

Columns used: Global_active_power (kW, averaged over the minute), Global_reactive_power, Voltage, Global_intensity, and Sub_metering_1/2/3 (Wh for that minute).

The dataset has no per-device columns and no generation column. Device-level consumption is derived in NiFi from the three sub-meterings:

| Device group | Source |
|--------------|--------|
| Kitchen | Sub_metering_1 |
| Laundry | Sub_metering_2 |
| Water heater / AC | Sub_metering_3 |
| Other | Total minus the three sub-meterings |

## Analytics

- Peak usage hours: windowed aggregation of total consumption
- Device breakdown: consumption per device group
- Voltage monitoring: readings outside the normal range
- Anomaly detection: sudden increases in consumption

## Project structure

    data/        energy_week.csv (the slice) and raw/ (full file, not committed)
    producer/    producer.py, requirements.txt, Dockerfile
    nifi/        flow.json
    spark/       the three Spark jobs
    db/          schema and queries
    dashboard/   dashboard
    docs/        report

## Prerequisites

- Docker Desktop (with WSL 2 on Windows)
- Python 3.x
- Git

## Getting Started

### 1. Start the infrastructure

    docker compose up -d
    docker ps

You should see zookeeper, kafka, postgres and nifi running. The producer container starts as well, sends its rows, then exits.

### 2. Create the Kafka topics

    docker exec kafka kafka-topics --create --topic energy-raw --bootstrap-server kafka:29092 --partitions 3 --replication-factor 1
    docker exec kafka kafka-topics --create --topic energy-clean --bootstrap-server kafka:29092 --partitions 3 --replication-factor 1
    docker exec kafka kafka-topics --list --bootstrap-server kafka:29092

### 3. Run the producer

    docker compose up producer

### 4. Verify PostgreSQL

    docker exec -it postgres psql -U energy -d energy_db -c "SELECT 1;"

### 5. Open NiFi

NiFi takes 2-3 minutes to start: http://localhost:8080/nifi

## Connection Settings

| Service | From your machine | From inside Docker |
|---------|-------------------|--------------------|
| Kafka | localhost:9092 | kafka:29092 |
| PostgreSQL | localhost:5432 | postgres:5432 |
| NiFi UI | http://localhost:8080/nifi | - |

PostgreSQL: database energy_db, user energy, password energy123

## Useful Commands

    docker compose down          # stop everything (data is kept)
    docker compose up -d         # start again
    docker compose logs kafka    # view Kafka logs
    docker compose logs nifi     # view NiFi logs
```