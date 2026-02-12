# Real-Time Intelligent Recommendation Pipeline

End-to-end Big Data project for real-time user behavior analytics and personalized recommendations using:

- Apache Kafka (event ingestion)
- Apache Flume (stream transport into HDFS)
- Hadoop HDFS (data lake)
- Apache Spark Structured Streaming + Spark SQL (ETL and recommendations)
- Graph Analysis + Collaborative Filtering (hybrid recommendation outputs)
- Flask API Dashboard (live service status, logs, result summaries)

## 1) Architecture

1. Synthetic web app generates user events (`page_view`, `click`, `product_view`, `add_to_cart`, `purchase`).
2. Events are published to Kafka topic `user_events`.
3. Flume consumes Kafka events and persists raw logs to HDFS (`/data/raw/events/...`).
4. Spark Structured Streaming consumes Kafka events and writes curated parquet to HDFS (`/data/curated/events`).
5. Batch Spark recommender builds:
   - Collaborative filtering recommendations (item-item CF) -> `/data/recommendations/cf`
   - Graph-based recommendations (co-visitation user graph) -> `/data/recommendations/graph`

## 2) Repository Layout

```text
.
├── docker-compose.yml
├── event_schema.json
├── run_demo.sh
├── dashboard-app/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── app.py
├── docs/
│   ├── presentation_report_template.md
│   └── speaking_script_5min.md
├── hadoop/
│   └── hadoop.env
├── flume/
│   ├── Dockerfile
│   ├── entrypoint.sh
│   └── conf/flume-kafka-hdfs.conf.template
├── synthetic-app/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── app.py
│   ├── producer.py
│   └── generate_events.py
├── spark/
│   ├── submit_streaming.sh
│   ├── submit_batch.sh
│   └── jobs/
│       ├── streaming_etl.py
│       └── batch_recommender.py
└── scripts/
    ├── create_kafka_topic.sh
    ├── init_hdfs.sh
    └── inspect_outputs.sh
```

## 3) Prerequisites

- Docker + Docker Compose
- At least 8 GB RAM available to Docker

## 4) Run the Pipeline

### One-Command Demo (Recommended)

```bash
bash run_demo.sh
```

Optional overrides:

```bash
BUILD_IMAGES=false STREAMING_WARMUP_SECONDS=60 bash run_demo.sh
```

### Step A: Start Infrastructure

```bash
docker compose up -d --build
```

Check services:

```bash
docker compose ps
```

### Step B: Create Kafka Topic

```bash
bash scripts/create_kafka_topic.sh
```

### Step C: Initialize HDFS Paths

```bash
bash scripts/init_hdfs.sh
```

### Step D: Confirm Event Generation

The synthetic app runs at `http://localhost:5000` and auto-generates events.

Optional manual event:

```bash
curl -X POST http://localhost:5000/event
```

Optional targeted simulation:

```bash
curl "http://localhost:5000/simulate/u_00001/p_0007?event_type=product_view"
```

### Step E: Start Spark Streaming ETL Job

```bash
docker compose exec spark-master bash /opt/spark/submit_streaming.sh
```

Keep it running for a few minutes to accumulate curated data.

### Step F: Run Batch Recommendation Job

Open a second terminal and run:

```bash
docker compose exec spark-master bash /opt/spark/submit_batch.sh
```

## 5) Verify Outputs

```bash
bash scripts/inspect_outputs.sh
```

You should see files under:

- `/data/raw/events` (Flume output)
- `/data/curated/events` (Spark structured streaming output)
- `/data/recommendations/cf` (collaborative filtering recommendations)
- `/data/recommendations/graph` (graph-based recommendations)

Dashboard API/UI:

- Dashboard UI: `http://localhost:5050`
- API health: `http://localhost:5050/api/health`
- API services: `http://localhost:5050/api/services`
- API results: `http://localhost:5050/api/results`
- API logs example: `http://localhost:5050/api/services/spark-master/logs?tail=120`
- API trending products: `http://localhost:5050/api/trending?top_n=10&window_minutes=60`
- API user journey: `http://localhost:5050/api/users/u_00001/journey?limit=20`
- API recommendations: `http://localhost:5050/api/recommendations/u_00001?top_n=10`
- API model comparison: `http://localhost:5050/api/recommendations/u_00001/compare?top_n=10`
- API recommendation explainability: `http://localhost:5050/api/recommendations/u_00001/explain?top_n=10`
- API pipeline alerts: `http://localhost:5050/api/alerts/pipeline?stale_minutes=10`
- API data quality: `http://localhost:5050/api/data-quality`
- API latency metrics: `http://localhost:5050/api/latency`
- API scenarios catalog: `http://localhost:5050/api/scenarios`
- API scenario injector (POST): `POST http://localhost:5050/api/scenarios/inject`
- API snapshot export (POST): `POST http://localhost:5050/api/snapshot`
- API snapshot list: `http://localhost:5050/api/snapshot/list`

## 6) Useful UIs

- Kafka broker (local listener): `localhost:9092`
- HDFS NameNode UI: <http://localhost:9870>
- Spark Master UI: <http://localhost:8080>
- Spark Worker UI: <http://localhost:8081>
- Synthetic web API: <http://localhost:5000>
- Dashboard UI/API: <http://localhost:5050>

## 7) Project Notes for Report/Presentation

- **Scalability**: Kafka decouples producers/consumers; HDFS provides distributed storage.
- **Fault tolerance**: Kafka offsets + HDFS replication strategy (set to 1 here for local dev).
- **Low-latency analytics**: Spark Structured Streaming window aggregation.
- **Recommendation strategy**:
  - CF captures user-item affinity patterns from implicit interactions.
  - Graph recommender propagates preferences over user similarity links.
- **Dashboard value**:
  - Central place for service health, logs, and HDFS output evidence.
  - Live recommendation analysis (trending, journey, compare, explainability).
  - Demo controls (scenario injection and snapshot export).

Presentation/report template:

- `docs/presentation_report_template.md`
- `docs/speaking_script_5min.md`

## 8) Suggested Evaluation Metrics

For class evaluation, add offline metrics from hold-out data:

- Precision@K
- Recall@K
- MAP@K
- NDCG@K

And system-level metrics:

- Event ingest throughput (events/sec)
- End-to-end latency (event time -> recommendation availability)
- HDFS write rate and storage growth

## 9) Stop and Cleanup

```bash
docker compose down
```

Remove volumes too:

```bash
docker compose down -v
```
