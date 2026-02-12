# 5-Minute Presentation Script (Slide-by-Slide)

Use this as your speaking script. Total time is ~5 minutes.

## Slide 1 (0:00-0:30) - Title + Goal

**Say:**
"This project is a real-time intelligent recommendation pipeline. The goal is to capture user behavior events instantly, process them in a Big Data architecture, and generate personalized recommendations using collaborative filtering and graph analysis."

**Show:**

- Title slide.
- Architecture image from your report.

## Slide 2 (0:30-1:00) - Tech Stack

**Say:**
"The stack is Kafka for ingestion, Flume for transport, Hadoop HDFS as data lake storage, Spark for streaming and batch analytics, and a Flask dashboard for live demo visibility. A synthetic web app generates behavior events continuously."

**Show:**

- Stack list.
- Mention these files briefly:
  - `docker-compose.yml`
  - `synthetic-app/app.py`
  - `flume/conf/flume-kafka-hdfs.conf.template`
  - `spark/jobs/streaming_etl.py`
  - `spark/jobs/batch_recommender.py`
  - `dashboard-app/app.py`

## Slide 3 (1:00-1:45) - End-to-End Data Flow

**Say:**
"Step-by-step: the synthetic app creates events and sends them to Kafka topic `user_events`. Flume consumes that topic and writes raw logs to HDFS under `/data/raw/events`. Spark streaming reads Kafka, parses and cleans events, then writes curated parquet to `/data/curated/events` and real-time metrics to `/data/analytics/realtime_event_counts`."

**Show:**

- Pipeline diagram with arrows.

## Slide 4 (1:45-2:20) - Event Model

**Say:**
"Each event includes user, session, event type, product, category, timestamp, and price. We define one schema so all pipeline stages read the same structure consistently."

**Show:**

- `event_schema.json`.
- Mention event types: `page_view`, `click`, `product_view`, `add_to_cart`, `purchase`.

## Slide 5 (2:20-3:00) - Streaming ETL Logic

**Say:**
"In `streaming_etl.py`, Spark reads Kafka records, parses JSON using schema, filters invalid rows, adds event-time columns, and writes partitioned parquet. This gives query-ready data with low-latency ingestion."

**Show:**

- `spark/jobs/streaming_etl.py`.
- Mention outputs:
  - `/data/curated/events`
  - `/data/analytics/realtime_event_counts`

## Slide 6 (3:00-3:45) - Recommendation Logic

**Say:**
"In `batch_recommender.py`, user actions are converted to implicit feedback scores, where purchase is weighted higher than page view. Then two recommenders run: item-item collaborative filtering and graph-based recommendation using user similarity edges. Both produce top-N product recommendations per user."

**Show:**

- `spark/jobs/batch_recommender.py`.
- Output paths:
  - `/data/recommendations/cf`
  - `/data/recommendations/graph`

## Slide 7 (3:45-4:30) - Live Demo Evidence

**Say:**
"I can execute the whole flow with one command: `bash run_demo.sh`. For demo visibility, I use a dashboard that shows service status, quick links, logs, and HDFS result summaries."

**Show live:**

1. Dashboard: `http://localhost:5050`
2. `docker compose ps`
3. `bash scripts/inspect_outputs.sh`
4. HDFS UI: `http://localhost:9870`
5. Spark UI: `http://localhost:8080`

## Slide 8 (4:30-5:00) - Results + Closing

**Say:**
"The pipeline successfully produces raw data, curated data, and two recommendation outputs in HDFS. This demonstrates an end-to-end real-time Big Data architecture with personalized recommendation capability. Future work includes offline evaluation metrics like Precision@K and NDCG@K, and scaling to multi-node clusters."

**Show:**

- Final results table from `docs/presentation_report_template.md`.

## 20-Second Backup Closing

1. Dashboard: `http://localhost:5050`
2. `docker compose ps`
3. `bash scripts/inspect_outputs.sh`
4. HDFS UI: `http://localhost:9870`
5. Spark UI: `http://localhost:8080`

## Slide 8 (4:30-5:00) - Results + Closing

**Say:**
"The pipeline successfully produces raw data, curated data, and two recommendation outputs in HDFS. This demonstrates an end-to-end real-time Big Data architecture with personalized recommendation capability. Future work includes offline evaluation metrics like Precision@K and NDCG@K, and scaling to multi-node clusters."

**Show:**

- Final results table from `docs/presentation_report_template.md`.

## 20-Second Backup Closing

"In summary, this project proves a complete real-time recommendation architecture: ingest with Kafka, persist with Flume and HDFS, process with Spark, and generate recommendations with both collaborative and graph-based methods."
