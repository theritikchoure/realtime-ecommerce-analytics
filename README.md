# ShopStream — Real-Time E-Commerce Analytics Platform

A hands-on real-time data engineering project that simulates e-commerce order, payment, and inventory events, streams them through Apache Kafka, processes them with PySpark Structured Streaming, and stores the results in PostgreSQL for SQL analytics.

The project is built and run locally using Docker Compose and Python.

> **Project scope:** This is a production-oriented learning project, not a highly available production deployment. It focuses on understanding event streaming, micro-batch processing, event-time windows, watermarks, checkpoints, database idempotency, and practical pipeline testing without adding unnecessary infrastructure.

---

## Table of contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Technology stack](#technology-stack)
- [Project structure](#project-structure)
- [Prerequisites](#prerequisites)
- [Getting started](#getting-started)
  - [1. Clone the repository](#1-clone-the-repository)
  - [2. Create and activate the Python environment](#2-create-and-activate-the-python-environment)
  - [3. Start the infrastructure](#3-start-the-infrastructure)
  - [4. Create Kafka topics](#4-create-kafka-topics)
  - [5. Create PostgreSQL tables](#5-create-postgresql-tables)
- [Running the pipelines](#running-the-pipelines)
  - [Order pipeline](#order-pipeline)
  - [Payment pipeline](#payment-pipeline)
  - [Inventory pipeline](#inventory-pipeline)
- [Analytics queries](#analytics-queries)
- [Streaming concepts demonstrated](#streaming-concepts-demonstrated)
- [Data correctness and recovery](#data-correctness-and-recovery)
- [Performance test](#performance-test)
- [Configuration reference](#configuration-reference)
- [Troubleshooting](#troubleshooting)
- [Known limitations and future improvements](#known-limitations-and-future-improvements)

---

## Overview

ShopStream simulates three independent e-commerce business domains:

1. **Orders** — customers place orders.
2. **Payments** — payments are attempted and can succeed or fail.
3. **Inventory** — stock is added, reserved, or released.

Python producers generate JSON events and publish them to Kafka topics. Separate PySpark Structured Streaming applications consume those topics, parse and transform the events, and write processed records to PostgreSQL. The order pipeline also calculates order count and revenue in five-minute event-time windows.

### Main capabilities

- Generate order, payment, and inventory events with Python.
- Publish events to separate Apache Kafka topics.
- Consume Kafka records with PySpark Structured Streaming.
- Parse nested JSON into structured columns.
- Persist processed events in PostgreSQL.
- Calculate five-minute order and revenue metrics.
- Handle duplicate event IDs at the PostgreSQL write layer.
- Use Spark checkpoints to retain streaming progress and state.
- Calculate payment and inventory analytics using SQL.
- Run a local load test and measure producer and end-to-end throughput.

---

## Architecture

```mermaid
flowchart TD
    A[Python order producer] --> B[Kafka: orders]
    C[Python payment producer] --> D[Kafka: payments]
    E[Python inventory producer] --> F[Kafka: inventory]

    B --> G[PySpark order stream]
    D --> H[PySpark payment stream]
    F --> I[PySpark inventory stream]

    G --> J[(PostgreSQL: processed_orders)]
    G --> K[(PostgreSQL: order_metrics_5m)]
    H --> L[(PostgreSQL: payment_events)]
    I --> M[(PostgreSQL: inventory_events)]

    J --> N[SQL analytics]
    K --> N
    L --> N
    M --> N
```

### Event flow

1. A Python producer creates a business event and serializes it as JSON.
2. The producer publishes the message to the relevant Kafka topic. The message key is used to choose a partition; for example, order events use `order_id`.
3. Kafka stores the record in its topic-partition log.
4. A PySpark Structured Streaming application reads available Kafka records in micro-batches.
5. Spark parses the JSON and extracts the business fields.
6. The application writes processed data to PostgreSQL. The order stream also calculates five-minute event-time metrics.
7. SQL queries are used to inspect and reconcile the results.

### Important streaming detail

This project uses **Spark Structured Streaming in micro-batch mode**. Spark processes newly available records in small batches; it does not execute the transformation once for every event as an individual real-time operation.

---

## Technology stack

| Technology         | Purpose                                                         |
| ------------------ | --------------------------------------------------------------- |
| Python 3.12        | Event generation and producer applications                      |
| Apache Kafka 4.4.0 | Event ingestion, topic storage, and distribution                |
| Kafka UI           | Browser-based Kafka topic and message inspection                |
| PySpark 4.3.0      | Structured Streaming, parsing, transformations, and aggregation |
| PostgreSQL 16      | Storage for processed events and analytical results             |
| SQL                | Analytics and data validation                                   |
| Docker Compose     | Local infrastructure orchestration                              |
| Java 21            | JVM runtime used by Spark                                       |

No cloud account or managed data platform is required to run the project locally.

---

## Project structure

The project is organized by responsibility. Runtime folders such as `.venv/`, `.spark-local/`, and `checkpoints/` are local working data and should not be committed.

```text
realtime-ecommerce-analytics/
│
├── docker-compose.yml
├── requirements.txt
├── .gitignore
├── README.md
│
├── producers/
│   ├── order_producer.py
│   ├── payment_producer.py
│   ├── inventory_producer.py
│   └── load_test.py
│
├── spark/
│   ├── order_stream.py
│   ├── payment_stream.py
│   └── inventory_stream.py
│
├── checkpoints/               # Created at runtime; do not commit
├── .spark-local/              # Spark temporary files; do not commit
└── .venv/                     # Python virtual environment; do not commit
```

---

## Prerequisites

Install the following on your local machine:

- Docker Engine
- Docker Compose plugin
- Python 3.12
- Java 21
- Git (optional, for cloning and version control)
- DBeaver or another PostgreSQL client (optional, for GUI-based SQL work)

The project was developed and tested locally with Python 3.12.3, Java 21, PySpark 4.3.0, Kafka image `apache/kafka:4.4.0`, and PostgreSQL image `postgres:16`.

---

## Getting started

### 1. Clone the repository

```bash
git clone <YOUR_GITHUB_REPOSITORY_URL>
cd realtime-ecommerce-analytics
```

If you already have the project locally, change into its root directory instead.

### 2. Create and activate the Python environment

Create a project-specific virtual environment so dependencies do not affect other projects:

```bash
python3 -m venv .venv
source .venv/bin/activate
```

Install the Python dependencies:

```bash
python -m pip install --upgrade pip
pip install -r requirements.txt
```

The `requirements.txt` should contain:

```text
kafka-python
pyspark==4.3.0
psycopg2-binary
```

Verify the key versions:

```bash
python --version
java -version
python -c "import pyspark; print(pyspark.__version__)"
python -c "import kafka, psycopg2; print('Kafka and PostgreSQL Python clients available')"
```

### 3. Start the infrastructure

Start Kafka, Kafka UI, and PostgreSQL:

```bash
docker compose up -d
```

Check the containers:

```bash
docker compose ps
```

Wait until PostgreSQL reports `healthy`:

```text
shopstream-kafka       Up
shopstream-kafka-ui    Up
shopstream-postgres    Up (healthy)
```

#### Local service addresses

| Service    | Address from the host machine |
| ---------- | ----------------------------- |
| Kafka      | `localhost:9092`            |
| Kafka UI   | `http://127.0.0.1:8085`     |
| PostgreSQL | `localhost:5436`            |

Kafka UI connects to Kafka through the internal Docker address `kafka:19092`. Applications running directly on the host use `localhost:9092`.

#### PostgreSQL connection settings

| Setting  | Value              |
| -------- | ------------------ |
| Host     | `localhost`      |
| Port     | `5436`           |
| Database | `shopstream`     |
| Username | `shopstream`     |
| Password | `shopstream_dev` |

These credentials are for local development only. Do not use them in a deployed environment.

### 4. Create Kafka topics

Open Kafka UI at [http://127.0.0.1:8085](http://127.0.0.1:8085).

Create these topics in the `shopstream` cluster:

| Topic         | Partitions | Replication factor | Purpose          |
| ------------- | ---------: | -----------------: | ---------------- |
| `orders`    |          1 |                  1 | Order events     |
| `payments`  |          1 |                  1 | Payment events   |
| `inventory` |          1 |                  1 | Inventory events |

One partition and one broker are sufficient for this local learning setup. This configuration does not provide broker high availability.

### 5. Create PostgreSQL tables

#### Option A: Run the file with Docker Compose

This option uses the PostgreSQL container directly and does not require psql to be installed on your host machine:

```
docker compose exec -T postgres \
  psql -U shopstream -d shopstream \
  < sql/schema.sql
```
#### Option B: Run the following SQL
Connect to the `shopstream` database with DBeaver or `psql`, then execute the following SQL.

#### Processed orders

```sql
CREATE TABLE IF NOT EXISTS processed_orders (
    event_id UUID PRIMARY KEY,
    event_type VARCHAR(50) NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    order_id VARCHAR(50) NOT NULL,
    customer_id VARCHAR(50) NOT NULL,
    product_id VARCHAR(50) NOT NULL,
    quantity INTEGER NOT NULL,
    unit_price NUMERIC(12, 2) NOT NULL,
    total_amount NUMERIC(12, 2) NOT NULL,
    currency CHAR(3) NOT NULL
);
```

#### Five-minute order metrics

```sql
CREATE TABLE IF NOT EXISTS order_metrics_5m (
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    order_count BIGINT NOT NULL,
    total_revenue NUMERIC(14, 2) NOT NULL,
    PRIMARY KEY (window_start, window_end)
);
```

#### Payment events

```sql
CREATE TABLE IF NOT EXISTS payment_events (
    event_id UUID PRIMARY KEY,
    event_type VARCHAR(50) NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    payment_id VARCHAR(50) NOT NULL UNIQUE,
    order_id VARCHAR(50) NOT NULL,
    amount NUMERIC(14, 2) NOT NULL,
    currency CHAR(3) NOT NULL,
    payment_method VARCHAR(30) NOT NULL,
    payment_status VARCHAR(20) NOT NULL
);
```

#### Inventory events

```sql
CREATE TABLE IF NOT EXISTS inventory_events (
    event_id UUID PRIMARY KEY,
    event_type VARCHAR(50) NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    product_id VARCHAR(50) NOT NULL,
    quantity INTEGER NOT NULL
);
```

---

## Running the pipelines

Start the relevant Spark streaming application in one terminal and run its Python producer in another terminal. Keep the Spark terminal running while producing events.

Before starting a stream, make sure Docker services are up and the project virtual environment is active:

```bash
source .venv/bin/activate
docker compose ps
```

The first `spark-submit` run downloads the Kafka connector package from Maven, so network access may be required.

### Order pipeline

#### Start the order streaming application

```bash
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 \
  spark/order_stream.py
```

The order application:

- Reads from Kafka topic `orders`.
- Parses the JSON event and extracts order fields.
- Writes order records to `processed_orders`.
- Calculates five-minute order count and revenue windows.
- Writes finalized window metrics to `order_metrics_5m`.

The order application runs two independent streaming queries. Each query has its own checkpoint directory.

#### Generate orders

In another terminal:

```bash
source .venv/bin/activate
python producers/order_producer.py
```

The regular producer generates a small set of sample orders. To generate a larger load, see [Performance test](#performance-test).

### Payment pipeline

#### Start the payment streaming application

```bash
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 \
  spark/payment_stream.py
```

#### Generate payment events

In another terminal:

```bash
source .venv/bin/activate
python producers/payment_producer.py
```

The payment producer reads recent order records from `processed_orders` and creates payment events for those orders. It generates success and failure outcomes for simulation purposes.

### Inventory pipeline

#### Start the inventory streaming application

```bash
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 \
  spark/inventory_stream.py
```

#### Generate inventory events

In another terminal:

```bash
source .venv/bin/activate
python producers/inventory_producer.py
```

The producer generates `stock_added`, `stock_reserved`, and `stock_released` events for sample products.

### Kafka offset behavior

The streaming applications use `startingOffsets = earliest` for their initial read. Once a query has a checkpoint, Spark uses the progress recorded in that checkpoint when it restarts. Changing `startingOffsets` does not override an existing checkpoint.

Do not run multiple instances of the same streaming query against the same checkpoint directory. Stop the existing process before restarting that query.

---

## Analytics queries

Run these queries in DBeaver or another PostgreSQL client.

### Order metrics by five-minute window

```sql
SELECT
    window_start,
    window_end,
    order_count,
    total_revenue
FROM order_metrics_5m
ORDER BY window_start;
```

### Total processed orders and revenue

```sql
SELECT
    COUNT(*) AS total_orders,
    COUNT(DISTINCT event_id) AS unique_events,
    SUM(total_amount) AS total_revenue,
    SUM(quantity) AS total_items
FROM processed_orders
WHERE event_type = 'order_created';
```

### Payment success and failure metrics

```sql
SELECT
    COUNT(*) AS total_payments,
    COUNT(*) FILTER (
        WHERE payment_status = 'success'
    ) AS successful_payments,
    COUNT(*) FILTER (
        WHERE payment_status = 'failed'
    ) AS failed_payments,
    ROUND(
        COUNT(*) FILTER (
            WHERE payment_status = 'success'
        ) * 100.0 / NULLIF(COUNT(*), 0),
        2
    ) AS success_rate,
    SUM(amount) FILTER (
        WHERE payment_status = 'success'
    ) AS successful_amount,
    SUM(amount) FILTER (
        WHERE payment_status = 'failed'
    ) AS failed_amount
FROM payment_events;
```

### Payment metrics by method

```sql
SELECT
    payment_method,
    payment_status,
    COUNT(*) AS payment_count,
    SUM(amount) AS total_amount
FROM payment_events
GROUP BY payment_method, payment_status
ORDER BY payment_method, payment_status;
```

### Inventory movement by product

```sql
SELECT
    product_id,
    SUM(
        CASE
            WHEN event_type = 'stock_added' THEN quantity
            WHEN event_type = 'stock_reserved' THEN -quantity
            WHEN event_type = 'stock_released' THEN quantity
            ELSE 0
        END
    ) AS net_stock_movement
FROM inventory_events
GROUP BY product_id
ORDER BY product_id;
```

### Overall net inventory movement

```sql
SELECT
    SUM(
        CASE
            WHEN event_type = 'stock_added' THEN quantity
            WHEN event_type = 'stock_reserved' THEN -quantity
            WHEN event_type = 'stock_released' THEN quantity
            ELSE 0
        END
    ) AS net_stock_movement
FROM inventory_events;
```

This is net movement from the events recorded by this project. It is not a full physical stock balance because the project does not model an opening inventory balance or a complete inventory ledger.

### Payment-to-order reconciliation

Payments without a matching order:

```sql
SELECT COUNT(*) AS orphan_payments
FROM payment_events p
LEFT JOIN processed_orders o
    ON p.order_id = o.order_id
   AND o.event_type = 'order_created'
WHERE o.order_id IS NULL;
```

Payment amounts that do not match the associated order amount:

```sql
SELECT COUNT(*) AS mismatched_payments
FROM payment_events p
JOIN processed_orders o
    ON p.order_id = o.order_id
   AND o.event_type = 'order_created'
WHERE p.amount <> o.total_amount;
```

In the recorded validation run, both checks returned `0`.

---

## Streaming concepts demonstrated

### Kafka topics and messages

The project uses separate topics for orders, payments, and inventory. Producers publish JSON events to the appropriate topic. Kafka stores records in topic partitions and assigns offsets to them.

### Micro-batch processing

Spark Structured Streaming reads available Kafka records in micro-batches. Each micro-batch is represented as a DataFrame and passed through the parsing and transformation logic.

### `readStream` and `writeStream`

- `readStream` declares Kafka as a streaming source.
- Transformations such as `from_json`, filtering, and column selection are applied to the streaming DataFrame.
- `writeStream` starts the streaming output.
- `foreachBatch` invokes a Python function for each processed micro-batch, which the project uses to write records to PostgreSQL.

### Event time and processing time

- **Event time** is when the business event occurred, as recorded in the event payload.
- **Processing time** is when Spark processes the record.

The five-minute order aggregation uses event time, not the time at which the producer or Spark happens to process the message.

### Watermarks

The order aggregation and bounded deduplication use a ten-minute watermark. A watermark is an event-time progress threshold derived from the maximum event time observed minus the configured delay. It allows Spark to finalize old windows and clean up state while tolerating a bounded amount of late-arriving data.

A watermark is not a wall-clock timer. If Spark does not observe newer event timestamps, the watermark may not advance. Events that arrive behind the watermark can be dropped from the relevant stateful aggregation or deduplication operation.

### Checkpoints

Each streaming query has a separate checkpoint directory:

```text
checkpoints/
├── orders-to-postgres/
├── order-metrics-dedup/
├── payments-to-postgres/
└── inventory-to-postgres/
```

The exact order-metrics checkpoint name should match the value configured in `order_stream.py`. Checkpoints store streaming progress and, for stateful queries, state needed for recovery.

Keep checkpoint directories when restarting a query. Deleting a checkpoint resets that query's saved progress and may cause old Kafka records to be read again.

---

## Data correctness and recovery

### PostgreSQL idempotency

The processed event tables use unique event IDs (and `payment_id` is also unique in `payment_events`). The write functions use PostgreSQL conflict handling such as:

```sql
ON CONFLICT (event_id) DO NOTHING
```

This prevents a repeated event ID from creating another row in the corresponding table.

### Spark-side bounded deduplication

The order aggregation uses `dropDuplicatesWithinWatermark()` with `event_id` as the deduplication key and a ten-minute watermark. This is bounded deduplication: Spark retains event IDs within its state-retention horizon, not forever.

**Exactly-once note:** Checkpoints and database uniqueness are useful safeguards, but they do not by themselves prove end-to-end exactly-once behavior across Kafka, Spark, and PostgreSQL. The duplicate aggregation test in this project was not conclusively verified. Treat end-to-end duplicate-safe aggregation as a known validation gap, not as a guaranteed property.

### Checkpoint restart exercise

The payment stream was stopped and restarted using its existing checkpoint. The database count moved from 20 payment records to 30 after the producer generated ten new payment events, and the resulting table had 30 distinct event IDs.

This demonstrated a successful restart and processing of new events without duplicate rows in that test. It is not a complete proof of every failure/replay scenario.

---

## Performance test

The project includes `producers/load_test.py`, which generates a configurable batch of order events, publishes them to Kafka, and polls PostgreSQL until the generated order set is present or the configured wait limit is reached.

Run the order streaming application first, then execute:

```bash
source .venv/bin/activate
python producers/load_test.py
```

The recorded local test generated **2,000 orders** and produced the following results:

| Measurement                 |      Recorded result |
| --------------------------- | -------------------: |
| Orders generated            |                2,000 |
| Kafka publishing time       |         3.33 seconds |
| Producer throughput         | 599.77 events/second |
| End-to-end processing time  |        15.68 seconds |
| End-to-end throughput       | 127.51 events/second |
| PostgreSQL rows verified    |                2,000 |
| Distinct event IDs verified |                2,000 |
| Generated total revenue     |       ₹3,502,030.00 |

These are results from one local test run on a single-broker Kafka setup and local Spark execution. Results depend on the machine, Docker resources, Spark configuration, batch size, and current system load. They are not production capacity guarantees or a controlled benchmark comparison.

The test run ID was `4CD61E19`. Its output can be verified with:

```sql
SELECT
    COUNT(*) AS total_orders,
    COUNT(DISTINCT event_id) AS unique_events,
    SUM(total_amount) AS total_revenue
FROM processed_orders
WHERE order_id LIKE 'ORD-LOAD-4CD61E19-%';
```

Expected for that recorded run:

- `total_orders = 2000`
- `unique_events = 2000`
- `total_revenue = 3502030.00`

---

## Configuration reference

### Kafka connections

| Client location                          | Bootstrap server   |
| ---------------------------------------- | ------------------ |
| Python/Spark running on the host         | `localhost:9092` |
| Containers on the Docker Compose network | `kafka:19092`    |

### PostgreSQL connection

| Setting                | Value          |
| ---------------------- | -------------- |
| Host from host machine | `localhost`  |
| Port from host machine | `5436`       |
| Database               | `shopstream` |
| User                   | `shopstream` |

### Spark dependencies

The Spark Kafka connector is supplied to `spark-submit` with:

```text
org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0
```

The order, payment, and inventory Spark applications write to PostgreSQL through the Python `psycopg2` client. The Kafka connector is therefore the required Spark package for these applications. If the implementation is changed to use Spark's JDBC writer, add the matching PostgreSQL JDBC driver package as well.

---

## Troubleshooting

### `spark-submit: command not found`

Activate the project's virtual environment:

```bash
source .venv/bin/activate
which spark-submit
```

The executable should resolve from the project's `.venv` directory.

### Spark cannot connect to Kafka

Check that Kafka is running and that the host port is published:

```bash
docker compose ps
nc -vz localhost 9092
```

If Kafka is stopped:

```bash
docker compose up -d kafka
```

### Kafka UI does not open

Use:

```text
http://127.0.0.1:8085
```

The configured host port is `8085`, mapped to container port `8080`.

### PostgreSQL is still starting

Check:

```bash
docker compose ps
```

Wait for the PostgreSQL health status to become `healthy` before starting a Spark writer.

### `ModuleNotFoundError: No module named 'psycopg2'`

Activate the project's environment and install dependencies:

```bash
source .venv/bin/activate
pip install -r requirements.txt
```

### Spark temporary shuffle-file errors

The Spark applications use a project-local temporary directory:

```python
.config("spark.local.dir", "./.spark-local")
```

Ensure the directory exists and is writable:

```bash
mkdir -p .spark-local
```

### A restarted stream appears to skip or replay data

Check that the application is using the intended checkpoint directory. Do not run two copies of the same query against the same checkpoint. Remember that `startingOffsets` applies to a new query without an existing checkpoint; an existing checkpoint controls restart progress.

---

## Known limitations and future improvements

This project intentionally keeps the architecture small. The following are not implemented or are outside the current scope:

- **Single Kafka broker:** replication factor is one; there is no broker-level high availability.
- **No authentication or TLS:** local Kafka listeners use PLAINTEXT and are intended only for local development.
- **Local Spark execution:** Spark runs locally rather than on a distributed cluster.
- **No schema registry:** JSON schemas are defined in the Spark applications; schema compatibility is not centrally managed.
- **Bounded late-event handling:** the order aggregation uses a ten-minute watermark; sufficiently late events can be excluded from stateful results.
- **Duplicate aggregation validation gap:** database-level event ID protection was tested, and Spark-side bounded deduplication was implemented, but the end-to-end duplicate aggregation test was not conclusively completed.
- **Basic inventory model:** the inventory query calculates net movement from recorded events. It does not include opening stock, reservation lifecycle tracking, or a full physical inventory ledger.
- **Simulated business events:** payment outcomes and inventory movements are generated for learning and testing, not connected to a real payment gateway or warehouse system.
- **Basic observability:** the project uses Kafka UI, Spark logs, and SQL checks; it does not include a separate metrics or alerting platform.

Potential future improvements, if the project scope is expanded, include stronger end-to-end replay testing, more thorough late-event tests, payment and inventory deduplication tests, configurable producer rates, and controlled performance experiments.

---

## Learning outcomes

By building this project, you practice:

- Designing a simple event-driven data pipeline.
- Producing JSON events with Python.
- Working with Kafka topics, keys, partitions, and offsets.
- Reading Kafka data with Spark Structured Streaming.
- Parsing nested JSON with an explicit Spark schema.
- Processing streaming data in micro-batches.
- Using event time, five-minute windows, and watermarks.
- Understanding bounded streaming deduplication.
- Writing streaming output to PostgreSQL with `foreachBatch`.
- Using database constraints and conflict handling for idempotent inserts.
- Managing Spark checkpoints and testing application restarts.
- Writing SQL analytics and reconciliation queries.
- Measuring local producer and end-to-end pipeline throughput.

---

## Stopping the infrastructure

To stop the containers without deleting their persistent volumes:

```bash
docker compose down
```

To stop containers and delete the named Docker volumes as well (this removes the local Kafka and PostgreSQL persisted data):

```bash
docker compose down -v
```

Use the second command only when you intentionally want to reset the local infrastructure and are comfortable losing its persisted data.

---

## Author

**ShopStream — Real-Time E-Commerce Analytics Platform**

Built as a practical data engineering project using Python, Apache Kafka, PySpark, PostgreSQL, Docker Compose, and SQL.
