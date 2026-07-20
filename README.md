## Music Sales & Streaming Analytics Pipeline

### 1.1 Project Description
This project builds a data pipeline that combines music sales data (Chinook) with streaming engagement data (Spotify tracks dataset) to analyze the relationship between commercial sales performance and streaming popularity. The pipeline demonstrates a medallion (Bronze/Silver/Gold) architecture on Snowflake, orchestrated with Airflow, transformed with dbt, and extended with a lightweight machine learning component (track clustering).
 
### 1.2 Core Business Questions
- Do genres/artists with high streaming popularity also drive higher sales revenue?
- Are there "hidden gems" — high streaming popularity but low sales — or the reverse?
- How do audio characteristics (danceability, energy, tempo, etc.) correlate with actual purchases?
- Can tracks be naturally segmented into archetypes based on audio profile and regional sales concentration?
### 1.3 Out of Scope
- A web application for presenting results is planned as a downstream consumer of the Gold layer, but is explicitly out of scope for this document. This TDD covers the data engineering pipeline only (ingestion → transformation → marts → ML feature layer).
- Real-time/streaming ingestion is out of scope. Both data sources are static, point-in-time datasets.
- Live Spotify Web API integration was evaluated and rejected (see Section 3.3).
---
 
## 2. Tech Stack
 
| Layer | Tool | Purpose |
|---|---|---|
| Storage & Compute | Snowflake | Central warehouse — all data layers (Bronze/Silver/Gold), compute via virtual warehouses |
| Orchestration | Apache Airflow | DAG-based scheduling and dependency management across ingestion, transformation, and ML tasks |
| Transformation | dbt (dbt-snowflake) | SQL-based modeling for staging, intermediate, and mart layers; testing; SCD via snapshots |
| Loading interface | Python (`snowflake-connector-python`) | Programmatic loading inside Airflow tasks (PUT/COPY INTO), used within automated pipeline steps |
| Admin/setup interface | SnowSQL (CLI) | One-time infrastructure setup scripts (databases, schemas, warehouses, stages, file formats) |
| ML | Python (scikit-learn) | K-means clustering, run as a standalone Airflow task, writing results back to Snowflake |