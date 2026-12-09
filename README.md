# Agri Pulse

A live data pipeline for Punjab farms: **collect, stage, queue, transform, store, stream and monitor**.

It collects weather and soil moisture, river flow and mandi (market) rates for four districts
(Faisalabad, Multan, Sargodha, Bahawalpur), cleans them with a team of workers, stores them in PostgreSQL
and streams them live to a dashboard.

**Team:** Zunaira Tanveer (2025-AI-326), Eman Fatima (2025-AI-322)

## Run it (one command)

Requirements: Docker Desktop (running) and an internet connection.

```
git clone https://github.com/Zunaira-Tanveer/agri-pulse.git
cd agri-pulse
docker compose up -d --build
```

The first start downloads images and can take 5-10 minutes. After that it starts in about a minute.
Wait about 1-2 minutes, then open:

| What | Link |
|---|---|
| Live farm dashboard (WebSocket) | http://localhost:8080 |
| Grafana, pipeline health (no login) | http://localhost:3000 |
| Prometheus targets | http://localhost:9090/targets |
| RabbitMQ management (agri / agri_pass) | http://localhost:15672 |

Stop everything: `docker compose down` (data is kept). Delete data too: `docker compose down -v`.

## How it works

```
 Open-Meteo Forecast ─┐
 Open-Meteo Flood API ├─> ingestor (cron, every 5 min) ──> staging volume (raw files, untouched)
 CSV inbox (mandi)  ──┘            │
                                   └── 1 message per batch ──> RabbitMQ  batches.raw ──(3 fails)──> batches.dead
                                                                   │
                                                          4 identical workers
                              validate, clean, convert units, remove duplicates, derive fields
                                                                   │
                                  PostgreSQL (upsert)  ──>  ack  ──>  Redis event
                                                                          │
                                                       FastAPI (1 WebSocket per browser) ──> dashboard
 Prometheus <── worker /metrics, RabbitMQ plugin, Pushgateway (ingestor)  ──>  Grafana (+ 3 alerts)
```

| Service | Job |
|---|---|
| `ingestor` | Cron job. Calls 2 APIs, reads CSV files, saves raw data as received, creates one queue message per batch, pushes its metrics to the Pushgateway and exits. It never cleans data. |
| `rabbitmq` | Queue `batches.raw` with manual acknowledgements and a dead-letter queue `batches.dead`. |
| `worker` (x4) | Identical copies. Clean the batch, write to PostgreSQL, **ack only after the database commit**, publish an event. |
| `postgres` | Tables `batches`, `city_readings`, `crop_prices` and view `latest_city_status`. |
| `redis` | Pub/sub channel `batch_events`. |
| `api` + `ui` | FastAPI REST + WebSocket and the dashboard served by nginx. |
| `pushgateway`, `prometheus`, `grafana` | Observability. The dashboard and alerts load from files at startup. |

## The five qualities and how to show them

Demo scripts are in `demo/`. Run them from the project folder (Windows PowerShell):

```
powershell -ExecutionPolicy Bypass -File demo\1_scaling.ps1
```

| Quality | How it is done | Script |
|---|---|---|
| **Scaling** | More worker replicas share one queue. `docker compose up -d --scale worker=4` | `1_scaling.ps1` |
| **Fault tolerance** | Manual acks: an unfinished batch goes back to the queue. `restart: unless-stopped` brings a crashed worker back. | `2_fault_tolerance.ps1` |
| **Idempotency** | Unique key `(city, source, time)` + `INSERT ... ON CONFLICT DO UPDATE`. The same batch twice gives the same rows. | `3_idempotency.ps1` |
| **Decoupling** | The queue and the staging volume sit between the stages. Workers can be stopped while ingestion continues. | `4_decoupling_and_backlog.ps1` |
| **Observability** | Workers expose `/metrics`; Prometheus scrapes them through Docker DNS; Grafana shows panels and the alerts `WorkerDown`, `QueueBacklog`, `DeadLetterGrowing`. | `5_bad_batch.ps1` |

Extra: `6_flood_alert.ps1` shows a HIGH flood alert (see the note below).

Other live checks:

- Live push: `docker compose exec ingestor python /app/ingest.py` and watch the dashboard counter go up without refreshing.
- Price alert through the whole pipeline: `Copy-Item demo\price_drop.csv inbox\` then run the ingestor as above.
- Stop one worker: `docker stop agri-pulse-worker-3` and watch `WorkerDown` turn FIRING in Grafana. Then `docker start agri-pulse-worker-3`.

## Data and rules

- **Sources:** Open-Meteo Forecast (temperature, rain, soil moisture, evapotranspiration), Open-Meteo Flood API (river discharge), CSV files dropped into `inbox/` (wheat and cotton rates in PKR per 40 kg).
- **Cleaning:** required fields and numeric ranges are checked, soil moisture is converted to %, duplicate rows in a batch are removed.
- **Derived fields:** `soil_status` (below 15% IRRIGATE, 15-30% OK, above 30% WET), `flood_risk` (HIGH above the threshold), `price_change_pct`, `alert_flag`.
- **Alerts on the dashboard:** soil needs irrigation, flood risk HIGH, wheat price fell 5% or more.

## Settings (docker-compose.yml)

| Setting | Meaning |
|---|---|
| `CRON_SCHEDULE` | How often the ingestor runs (default every 5 minutes). |
| `PROCESSING_DELAY_SECONDS` | **Demo only.** Each batch waits 2 s so scaling and crashes are visible. Set it to `0` for full speed. |
| `FLOOD_THRESHOLD_M3S` | River flow above this value is HIGH (default 1500). At our coordinates the real values are below 1.1 m3/s, so the real alert would fire only in a flood. `6_flood_alert.ps1` lowers it to 0.5 as a demo calibration. |
| `MAX_ATTEMPTS` | Failed attempts before a batch goes to the dead-letter queue (default 3). |

## Project layout

```
docker-compose.yml     all services
.env                   database and RabbitMQ passwords (class project)
db/init.sql            tables and view (created on first start)
ingestor/              cron ingestor
worker/                transform.py (cleaning rules) and worker.py (queue, upsert, ack, metrics)
api/                   FastAPI REST + WebSocket
ui/                    dashboard (index.html)
monitoring/            Prometheus, alert rules, Grafana dashboard and provisioning, RabbitMQ image
inbox/                 drop CSV files here
demo/                  demo scripts and helpers
```

## Troubleshooting

- **A page does not open:** wait 1-2 minutes and run `docker compose ps`. All containers should be `Up`.
- **WorkerDown is FIRING right after start:** workers start one by one. It clears by itself.
- **Grafana "Ingestor" panels say No data:** the Pushgateway is empty after a restart. They fill after the next cron run (5 minutes) or run the ingestor once by hand.
- **A port is already in use:** close the program that uses it (ports 3000, 5432, 5672, 6379, 8000, 8080, 9090, 9091, 15672).
- **Logs of one service:** `docker compose logs api`, `docker compose logs worker --tail 30`.
