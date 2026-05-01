# Real-Time Financial Transactions Data Pipeline

A production-style data pipeline built with Apache Airflow, dbt, Apache Kafka, and PostgreSQL.

## What This Project Does

This pipeline ingests transaction data, transforms it, validates quality, and processes it in real time.

## Architecture

```
Batch Layer:     CSV → Python ETL → PostgreSQL → dbt → Clean Tables
Quality Layer:   dbt tests → catches nulls, duplicates, bad data
Streaming Layer: Producer → Kafka → Consumer (real-time)
Orchestration:   Apache Airflow schedules and monitors everything
```

## Tools Used

- Apache Airflow (orchestration)
- dbt (SQL transformations)
- Apache Kafka (real-time streaming)
- PostgreSQL (data warehouse)
- Python + Pandas (ETL)
- Docker (containerization)

## Project Structure

```
data_pipeline_project/
├── airflow/          # Airflow DAGs and Docker setup
├── dbt/              # dbt models and tests
├── scripts/          # Python ETL and Kafka scripts
├── spark/            # Streaming consumer
└── data/             # Sample transaction data
```

## How to Run

1. Start all services: `docker compose up -d`
2. Trigger the pipeline in Airflow UI at `http://localhost:8080`
3. Run dbt tests: `dbt test`
4. Start streaming: `python scripts/kafka_consumer.py`
5. Send events: `python scripts/kafka_producer.py`

## Levels Completed

- Level 0: Basic ETL pipeline
- Level 1: Orchestration with Airflow and transformations with dbt
- Level 2: Modular, production-ready pipeline design
- Level 3: Data quality with automated dbt tests
- Level 4: Real-time streaming with Apache Kafka