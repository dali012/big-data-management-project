# Real-Time Intelligent Recommendation Pipeline

## 1) Title

- **Project**: Real-Time Intelligent Recommendation Pipeline
- **Course**: Big Data Management
- **Student**: `<Your Name>`
- **Date**: `<Month Day, Year>`

## 2) Problem Statement

- Build an end-to-end pipeline for real-time behavioral analytics and recommendations.
- Ingest web interaction events and transform them into recommendation-ready data.
- Compare collaborative filtering and graph-based recommendation outputs.

## 3) Architecture

- **Event generation**: synthetic web app (`synthetic-app/`) emits user events.
- **Ingestion**: Kafka topic `user_events`.
- **Data transport**: Flume consumes Kafka and writes raw logs to HDFS.
- **Streaming ETL**: Spark Structured Streaming parses/cleans events into curated parquet.
- **Recommendation jobs**: Spark batch job writes CF and graph recommendations.
- **Demo layer**: Flask dashboard shows system health, logs, results, analytics, and model outputs.

Add architecture diagram screenshot here (`Kafka -> Flume -> HDFS -> Spark -> Dashboard`).

## 4) Methodology

### 4.1 Event Schema

- Source of truth: `event_schema.json`
- Key fields: `event_id`, `timestamp`, `user_id`, `event_type`, `product_id`, `category`, `device_type`, `price`

### 4.2 Streaming Processing

- Spark reads Kafka stream and parses JSON using defined schema.
- Invalid/empty records filtered.
- Outputs:
  - Curated events: `/data/curated/events`
  - Real-time counts: `/data/analytics/realtime_event_counts`

### 4.3 Recommendation Logic

- **Collaborative filtering**: weighted implicit feedback + item similarity.
- **Graph recommender**: user similarity/co-visitation propagation.
- Outputs:
  - CF: `/data/recommendations/cf`
  - Graph: `/data/recommendations/graph`

### 4.4 Dashboard/Observability

- Service status and live logs.
- Result summaries from HDFS paths.
- Trending products and user journey views.
- Model comparison, explainability, data quality, latency, and health alerts.
- Scenario injector and snapshot export for presentation evidence.

## 5) Implementation Stack

- Apache Kafka + Zookeeper
- Apache Flume
- Hadoop HDFS (NameNode/DataNode)
- Apache Spark (Structured Streaming + Spark SQL)
- Python/Flask dashboard
- Docker Compose

## 6) Demo Procedure

1. Run full pipeline: `bash run_demo.sh`
2. Open dashboard: `http://localhost:5050`
3. Show service state/logs panel.
4. Show HDFS result summaries.
5. Show recommendation panels (final/compare/explain).
6. Trigger scenario injection and refresh trending/recommendations.
7. Export snapshot and show downloaded artifact.

## 7) Results (Fill with your run)

### 7.1 Pipeline Output Evidence

| Artifact              | Path                                    | Result/Count | Evidence           |
| --------------------- | --------------------------------------- | ------------ | ------------------ |
| Raw events            | `/data/raw/events`                      | `<value>`    | `<screenshot/log>` |
| Curated events        | `/data/curated/events`                  | `<value>`    | `<screenshot/log>` |
| Real-time counts      | `/data/analytics/realtime_event_counts` | `<value>`    | `<screenshot/log>` |
| CF recommendations    | `/data/recommendations/cf`              | `<value>`    | `<screenshot/log>` |
| Graph recommendations | `/data/recommendations/graph`           | `<value>`    | `<screenshot/log>` |

### 7.2 Recommendation Quality Snapshot

- Sample user: `<user_id>`
- Top-N CF recommendations: `<products>`
- Top-N Graph recommendations: `<products>`
- Overlap/Jaccard: `<value>`
- Explainability note: `<summary>`

### 7.3 System Metrics Snapshot

- Data quality (invalid JSON rate): `<value>`
- Raw -> curated latency (minutes): `<value>`
- Curated -> recommendations latency (minutes): `<value>`
- Pipeline alert status: `<ok/warning/critical>`

## 8) Screenshot Checklist

1. `docker compose ps` with all services running.
2. Dashboard home (`http://localhost:5050`) showing links/services.
3. Dashboard results panel (`/api/results` data).
4. Trending + user journey panels.
5. Recommendations final/compare/explain panels.
6. Data quality + latency + alerts panels.
7. Scenario injection result panel.
8. Snapshot export/list + downloaded file proof.
9. NameNode UI (`http://localhost:9870`) showing HDFS directories.
10. Spark UI (`http://localhost:8080`) showing running/completed jobs.

## 9) Discussion

- What worked well in architecture and deployment.
- Technical challenges (startup ordering, Spark query cost, resource limits).
- Why hybrid recommendation methods were useful.

## 10) Conclusion

- End-to-end real-time recommendation pipeline was implemented successfully.
- Pipeline produced both collaborative filtering and graph-based recommendations.
- Dashboard improved observability and demo readiness for evaluation.

## 11) Future Work

- Offline ranking metrics (Precision@K, Recall@K, NDCG@K).
- Model retraining schedule and versioning.
- Scale-out tests for higher throughput and lower latency.
