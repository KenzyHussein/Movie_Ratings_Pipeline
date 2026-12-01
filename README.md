# Real-Time Movie Ratings Analytics

A collaborative Big Data project that builds a real-time movie ratings analytics pipeline using Apache Kafka, Apache NiFi, Apache Spark Structured Streaming, and PostgreSQL.

---

## Table of Contents

- [Project Overview](#project-overview)
- [Prerequisites](#prerequisites)
- [Repository Setup](#repository-setup)
- [Data Source](#data-source)
- [Kafka Setup](#kafka-setup)
- [Data Ingestion](#data-ingestion)
- [Data Processing with NiFi](#data-processing-with-nifi)
- [Stream Analytics with Spark](#stream-analytics-with-spark)
- [Database Setup](#database-setup)
- [Dashboard & Visualization](#dashboard--visualization)
- [Pipeline Execution](#pipeline-execution)
- [Git Workflow](#git-workflow)

---

## Project Overview

The pipeline ingests raw movie ratings, streams them through Kafka, processes and enriches the data using NiFi, performs real-time analytical computations using Spark Structured Streaming, and stores the results in PostgreSQL for visualization and analysis.

### Pipeline Architecture

```text
Raw Movie Ratings Dataset
          │
          ▼
   Python Data Producer
          │
          ▼
        Kafka
     raw_ratings
          │
          ▼
       Apache NiFi
 (Validation & Transformation)
          │
          ▼
        Kafka
  processed_ratings
          │
          ▼
 Spark Structured Streaming
   (Real-Time Analytics)
          │
          ▼
     PostgreSQL
          │
          ▼
    Dashboard & Analytics
```

---

## Prerequisites

- Docker Desktop
- WSL 2 backend enabled (Windows)
- Python
- Git

Ensure Docker Desktop is installed and running before starting the pipeline.

---

## Repository Setup

Clone the repository:

```bash
git clone <REPO_URL>
cd movie-ratings-pipeline
```

Create a feature branch if you're contributing:

```bash
git checkout -b feature/<branch-name>
```

Ensure the dataset exists:

```text
data/movie_ratings_raw.csv
```

---

## Data Source

The pipeline uses the raw movie ratings dataset:

```text
data/movie_ratings_raw.csv
```

The Python producer reads the CSV, converts each record into JSON, and streams the records to Kafka.

---

## Kafka Setup

Start Kafka:

```bash
docker compose up -d kafka
```

### Create Kafka Topics

Create the `raw_ratings` topic:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh \
--bootstrap-server localhost:9092 \
--create --if-not-exists \
--topic raw_ratings \
--partitions 2 \
--replication-factor 1
```

Create the `processed_ratings` topic:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh \
--bootstrap-server localhost:9092 \
--create --if-not-exists \
--topic processed_ratings \
--partitions 2 \
--replication-factor 1
```

---

## Data Ingestion

The Python producer reads the raw CSV dataset and publishes rating records to Kafka.

### Dependencies

Install the producer requirements:

```bash
pip install -r producer/requirements.txt
```

### Producer Functionality

- Read `../data/movie_ratings_raw.csv` using pandas.
- Iterate through the dataset records.
- Convert each record into a JSON dictionary.
- Encode records using UTF-8.
- Publish messages to the `raw_ratings` Kafka topic using `KafkaProducer(bootstrap_servers=['localhost:9092'])`.
- Add a `time.sleep(0.1)` delay between records to simulate real-time streaming.

### Run the Producer

```bash
python producer/producer.py
```

### Verify Incoming Messages

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
--bootstrap-server localhost:9092 \
--topic raw_ratings \
--from-beginning
```

---

## Data Processing with NiFi

NiFi consumes records from `raw_ratings`, validates and transforms the data, and publishes the processed records to `processed_ratings`.

### Start Kafka & NiFi

```bash
docker compose up -d kafka nifi
```

Access NiFi:

[https://localhost:8443/nifi](https://localhost:8443/nifi)

**Credentials:**

| Username | Password |
|---|---|
| admin | `PipelineAdmin123!` |

### Ingestion & Validation

Configure `ConsumeKafka_2_6` with:

| Parameter | Value |
|---|---|
| Broker | `kafka:29092` |
| Topic | `raw_ratings` |
| Consumer Group | `nifi-cleaners` |

Use `ValidateRecord` / `EvaluateJsonPath` to check for missing fields:

- `user_id`
- `movie_id`
- `rating`
- `timestamp`

### Transformation & Publishing

The NiFi flow performs the following transformations:

- Extract the 4-digit `release_year` from `release_date` (e.g., `01-Jan-1960` → `1960`).
- Categorize ages into `age_group`:
  - `<18`
  - `18-24`
  - `25-34`
  - `35-49`
  - `50+`

Configure `PublishKafka_2_6`:

| Parameter | Value |
|---|---|
| Broker | `kafka:29092` |
| Topic | `processed_ratings` |

### Verify Processed Messages

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
--bootstrap-server localhost:9092 \
--topic processed_ratings \
--from-beginning
```

### Export NiFi Flow

1. Right-click the Process Group.
2. Select **Download flow definition**.
3. Save the exported flow as:

```text
nifi/flows/movie_ratings_flow.json
```

---

## Stream Analytics with Spark

Spark Structured Streaming consumes the processed rating events from Kafka and performs real-time aggregations.

### Start Spark Services

```bash
docker compose up -d kafka postgres spark-master spark-worker
```

Spark Web UI:

[http://localhost:8080](http://localhost:8080)

### Streaming Input

- Kafka broker: `kafka:29092`
- Topic: `processed_ratings`

The incoming JSON records are parsed into a Spark DataFrame using the defined schema.

### Analytics

#### Movie Analytics

Group by:

- `movie_id`
- `title`

Calculate:

- Average rating (`avg(rating)`)
- Total ratings (`count(rating)`)

#### Genre Analytics

- Split the `genre` field using `"|"`.
- Explode the genres.
- Group by genre.
- Calculate average rating and total ratings.

#### Demographics Analytics

Group by:

- `age_group`
- `gender`

Calculate:

- Average rating
- Total ratings

#### Release Year Analytics

Group by:

- `release_year`

Calculate:

- Average rating
- Total ratings

### PostgreSQL Sink

Spark writes the streaming aggregations to PostgreSQL using `foreachBatch` and the JDBC connector.

| Parameter | Value |
|---|---|
| JDBC URL | `jdbc:postgresql://postgres:5432/movies_analytics` |
| Username | `admin` |
| Password | `admin_password` |

### Run Spark Streaming

```bash
docker exec -it spark-master spark-submit \
--master spark://spark-master:7077 \
--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.6.0 \
/app/spark_streaming.py
```

---

## Database Setup

PostgreSQL stores the analytical results generated by Spark.

### Start PostgreSQL

```bash
docker compose up -d postgres
```

### Verify Database Availability

```bash
docker exec -it postgres pg_isready -U admin -d movies_analytics
```

### Database Schema

The database contains the following analytics tables:

| Table | Columns |
|---|---|
| `movie_analytics` | `movie_id`, `title`, `avg_rating`, `total_ratings`, `window_end` |
| `genre_analytics` | `genre`, `avg_rating`, `total_ratings`, `window_end` |
| `demographics_analytics` | `age_group`, `gender`, `avg_rating`, `total_ratings`, `window_end` |
| `yearly_analytics` | `release_year`, `avg_rating`, `total_ratings`, `window_end` |

### Initialize & Verify Schema

```bash
docker compose down -v
docker compose up -d postgres
```

Verify the tables:

```bash
docker exec -it postgres psql -U admin -d movies_analytics -c "\dt"
```

---

## Dashboard & Visualization

Connect your dashboard tool (Power BI, Metabase, or Streamlit) to PostgreSQL.

### Connection Configuration

| Parameter | Value |
|---|---|
| Host | `localhost` |
| Port | `5432` |
| Database | `movies_analytics` |
| Username | `admin` |
| Password | `admin_password` |

### Suggested Visualizations

- Top genres
- Rating trends over years
- Demographics comparison

---

## Pipeline Execution

### 1. Start the Services

Start the complete Docker environment:

```bash
docker compose up -d
```

Verify all containers:

```bash
docker compose ps
```

### 2. Import the NiFi Flow

Open:

[https://localhost:8443/nifi](https://localhost:8443/nifi)

Import the flow:

```text
nifi/flows/movie_ratings_flow.json
```

Start all processors.

### 3. Run Spark Streaming

```bash
docker exec -d spark-master spark-submit \
--master spark://spark-master:7077 \
--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.6.0 \
/app/spark_streaming.py
```

### 4. Launch the Producer

```bash
python producer/producer.py
```

### 5. Verify Pipeline Output

Check PostgreSQL updates in real time:

```bash
docker exec -it postgres psql -U admin -d movies_analytics -c "SELECT * FROM genre_analytics LIMIT 5;"
```

---

## Git Workflow

Create a feature branch:

```bash
git checkout -b feature/<branch-name>
```

Commit changes:

```bash
git add .
git commit -m "feat(component): describe implementation"
```

Push your branch:

```bash
git push origin feature/<branch-name>
```

Merge changes into `main` through a pull request.
