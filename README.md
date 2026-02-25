# Streaming Funnel Forecasting & Anomaly Detection (Kafka/Spark/Postgres/Grafana)

A local, zero-cloud streaming analytics project: generate clickstream events → aggregate minute-level funnel metrics with Spark Structured Streaming → write to Postgres → run an EWMA-based forecast + anomaly detector → visualize everything in Grafana (including pipeline lag/freshness).
<img width="1915" height="957" alt="image" src="https://github.com/user-attachments/assets/2f73d6d3-0b7e-4834-b6d2-ff6de722f95a" />


## What this project does

**Event stream → Warehouse tables → Forecasting + anomalies → Dashboard**

- **Redpanda (Kafka-compatible)** ingests events: `page_view`, `add_to_cart`, `purchase`
- **Spark Structured Streaming** aggregates events by **event_time** into **per-minute funnel metrics**
- **Postgres** stores:
  - `funnel.funnel_metrics_minute` (views/carts/purchases + conversion_rate + lag)
  - `funnel.forecast_results` (yhat + prediction band)
  - `funnel.anomaly_flags` (is_anomaly + score + reason)
- **ML forecast job** (Python) computes EWMA forecast + bands and flags outliers
- **Grafana** dashboard visualizes funnel trends, forecast bands, anomaly table, and pipeline lag

## Architecture

**generator → Redpanda → Spark agg → Postgres → forecast job → Postgres → Grafana**

## Tech Stack

- **Streaming:** Redpanda (Kafka API)
- **Compute:** Spark 3.5 Structured Streaming
- **Warehouse:** Postgres 16
- **Forecast/Anomaly:** Python (pandas + SQLAlchemy), EWMA bands
- **Dashboards:** Grafana

## Database Tables

### `funnel.funnel_metrics_minute`
- `dt_minute` (timestamptz)
- `views`, `carts`, `purchases`
- `conversion_rate`
- `loaded_time`, `max_event_time_seen`, `lag_seconds`

### `funnel.forecast_results`
- `dt_minute`, `model_version`
- `yhat`, `yhat_lower`, `yhat_upper`

### `funnel.anomaly_flags`
- `dt_minute`, `model_version`
- `is_anomaly`, `anomaly_score`, `reason`

## Run Locally (Docker Compose)

From repo root:

```bash
docker compose -f docker-compose.yml \
  -f docker-compose.spark.yml \
  -f docker-compose.ml.yml \
  -f docker-compose.grafana.provision.yml \
  up -d --build

Check services:

docker compose -f docker-compose.yml ps
Grafana

URL: http://localhost:3000

Default login (if you kept it simple): admin / admin

Postgres quick checks
docker exec -it streaming-funnel-postgres-1 bash -lc '
psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -P pager=off \
  -c "select dt_minute,views,carts,purchases,conversion_rate,lag_seconds
      from funnel.funnel_metrics_minute
      order by dt_minute desc
      limit 10;"
'
Generate Events (Traffic)

The repo includes a basic generator under generator/.

Example: publish 90 page views (1/sec):

docker exec -it streaming-funnel-redpanda-1 bash -lc '
for i in $(seq 1 90); do
  t=$(date -u +"%Y-%m-%dT%H:%M:%SZ")
  echo "{\"event_type\":\"page_view\",\"user_id\":1,\"event_time\":\"$t\",\"meta\":{\"mode\":\"none\"}}"
  sleep 1
done | rpk topic produce funnel_events -X brokers=redpanda:9092
'

Example: emit a quick funnel (view → cart → purchase at the same timestamp):

docker exec -it streaming-funnel-redpanda-1 bash -lc '
t=$(date -u +"%Y-%m-%dT%H:%M:%SZ")
printf "%s\n" \
"{\"event_type\":\"page_view\",\"user_id\":1,\"event_time\":\"$t\",\"meta\":{\"mode\":\"none\"}}" \
"{\"event_type\":\"add_to_cart\",\"user_id\":1,\"event_time\":\"$t\",\"meta\":{\"mode\":\"none\"}}" \
"{\"event_type\":\"purchase\",\"user_id\":1,\"event_time\":\"$t\",\"meta\":{\"mode\":\"none\"}}"
' | docker exec -i streaming-funnel-redpanda-1 rpk topic produce funnel_events -X brokers=redpanda:9092
Forecasting + Anomalies

The ml/forecast_job.py reads recent rows from funnel_metrics_minute, computes EWMA forecast + bands, and upserts into:

funnel.forecast_results

funnel.anomaly_flags

Verify:

docker exec -it streaming-funnel-postgres-1 bash -lc '
psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -P pager=off \
  -c "select * from funnel.forecast_results order by dt_minute desc limit 10;";
psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -P pager=off \
  -c "select * from funnel.anomaly_flags order by dt_minute desc limit 10;";
'
Grafana Dashboard (Provisioned)

This repo provisions:

a Postgres datasource

the dashboard JSON at grafana/dashboards/streaming-funnel.json

If you ever reset Grafana or want to re-provision:

docker compose -f docker-compose.yml -f docker-compose.grafana.provision.yml up -d --force-recreate grafana
Project Structure
.
├── docker-compose.yml
├── docker-compose.spark.yml
├── docker-compose.ml.yml
├── docker-compose.grafana.provision.yml
├── generator/
├── spark/
│   └── stream_agg.py
├── ml/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── forecast_job.py
├── sql/
│   └── 01_init.sql
└── grafana/
    ├── dashboards/
    │   └── streaming-funnel.json
    └── provisioning/
        ├── dashboards/
        │   └── dashboards.yml
        └── datasources/
            └── datasources.yml
