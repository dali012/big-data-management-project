# 5-Minute Presentation Script (Slide-by-Slide)

Use this script directly during your demo.

## Slide 1 (0:00-0:30) - Goal

**Say:**
"This project implements a real-time intelligent recommendation pipeline. We capture user interaction events, process them through a Big Data stack, and generate personalized recommendations using collaborative filtering and graph analysis."

**Show:**

- Title + architecture diagram.

## Slide 2 (0:30-1:00) - Stack

**Say:**
"The stack is Kafka for ingestion, Flume for transport, Hadoop HDFS for storage, Spark for streaming and batch analytics, and a Flask dashboard for observability and presentation."

**Show:**

- `docker-compose.yml`
- Main modules: `synthetic-app/`, `flume/`, `spark/jobs/`, `dashboard-app/`

## Slide 3 (1:00-1:45) - End-to-End Flow

**Say:**
"Synthetic events are produced and sent to Kafka topic `user_events`. Flume persists raw logs into HDFS. Spark Structured Streaming cleans and transforms these events into curated parquet and real-time counts. Then a batch Spark job generates two recommendation outputs: CF and graph."

**Show:**

- Pipeline diagram with output paths:
  - `/data/raw/events`
  - `/data/curated/events`
  - `/data/recommendations/cf`
  - `/data/recommendations/graph`

## Slide 4 (1:45-2:15) - Data Model

**Say:**
"We standardize event data with one JSON schema including user, session, event type, product, device, and price fields, so all pipeline components remain consistent."

**Show:**

- `event_schema.json`

## Slide 5 (2:15-3:00) - Processing + Recommenders

**Say:**
"Streaming ETL handles ingestion and curation in near real time. In batch mode, event types are weighted as implicit feedback. We run two recommenders: collaborative filtering for item affinity and graph analysis for neighbor-based discovery."

**Show:**

- `spark/jobs/streaming_etl.py`
- `spark/jobs/batch_recommender.py`

## Slide 6 (3:00-4:20) - Live Demo

**Say:**
"I run the complete pipeline with one command: `bash run_demo.sh`. The dashboard then acts as my control and evidence board."

**Show live (in this order):**

1. Dashboard home: `http://localhost:5050`
2. Services/logs panel (all containers running)
3. Results panel (HDFS output summaries)
4. Trending products + user journey
5. Recommendation final/compare/explain panels
6. Data quality + latency + pipeline alerts
7. Inject a scenario and refresh trending/recommendations
8. Create snapshot and open downloaded file list

## Slide 7 (4:20-5:00) - Results + Closing

**Say:**
"The project successfully demonstrates a full real-time recommendation architecture. We can trace the full lifecycle from event ingestion to two recommendation outputs, and we can monitor quality, latency, and system health in one dashboard."

**Show:**

## Slide 7 (4:20-5:00) - Results + Closing

**Say:**
"The project successfully demonstrates a full real-time recommendation architecture. We can trace the full lifecycle from event ingestion to two recommendation outputs, and we can monitor quality, latency, and system health in one dashboard."

**Show:**

- Filled table from `docs/presentation_report_template.md`
- Optional quick proof commands:
  - `docker compose ps`
  - `bash scripts/inspect_outputs.sh`

## 20-Second Backup Closing

"This implementation proves an end-to-end Big Data recommendation pipeline using Kafka, Flume, Hadoop, and Spark, with a dashboard that makes both operations and recommendation results easy to validate live."
