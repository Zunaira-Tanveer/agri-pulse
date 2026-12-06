"""
Agri Pulse ingestor.

What it does every run (then it exits):
  1. Calls two APIs (weather+soil, river flow) for each city
  2. Looks in the CSV inbox for new mandi-rate files
  3. Saves every response EXACTLY as received into the staging volume
  4. Adds a row in the `batches` table (status = pending)
  5. Publishes ONE message per batch to the RabbitMQ queue `batches.raw`

It never cleans data. Cleaning is the workers' job.
"""
import glob
import json
import logging
import os
import shutil
import sys
import time
from datetime import datetime, timezone

import pika
import psycopg2
import requests
from prometheus_client import CollectorRegistry, Gauge, push_to_gateway

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [ingestor] %(message)s")
logging.getLogger("pika").setLevel(logging.WARNING)   # hide pika's very chatty logs
log = logging.getLogger("ingestor")

STAGING_DIR = os.getenv("STAGING_DIR", "/staging")
INBOX_DIR = os.getenv("INBOX_DIR", "/inbox")

QUEUE = "batches.raw"
DEAD_QUEUE = "batches.dead"

WEATHER_URL = "https://api.open-meteo.com/v1/forecast"
FLOOD_URL = "https://flood-api.open-meteo.com/v1/flood"

CITIES = {
    "Faisalabad": (31.4504, 73.1350),
    "Multan": (30.1575, 71.5249),
    "Sargodha": (32.0836, 72.6711),
    "Bahawalpur": (29.3956, 71.6836),
}


# ---------- helpers ----------
def fetch_json(url, params, tries=3):
    """Call an API. Try 3 times before giving up."""
    last = None
    for attempt in range(1, tries + 1):
        try:
            r = requests.get(url, params=params, timeout=20)
            r.raise_for_status()
            return r.json()
        except Exception as exc:  # noqa
            last = exc
            log.warning("API call failed (try %d/%d): %s", attempt, tries, exc)
            time.sleep(2 * attempt)
    raise RuntimeError(f"API failed after {tries} tries: {last}")


def save_raw(source, name, data: bytes, ext, stamp):
    """Write the raw bytes into staging/raw/<date>/ without changing them."""
    day = stamp[:8]
    folder = os.path.join(STAGING_DIR, "raw", f"{day[:4]}-{day[4:6]}-{day[6:]}")
    os.makedirs(folder, exist_ok=True)
    final = os.path.join(folder, f"{source}_{name}_{stamp}.{ext}")
    tmp = final + ".tmp"
    with open(tmp, "wb") as fh:
        fh.write(data)
    os.replace(tmp, final)  # file appears only when completely written
    return final


def connect_db(tries=10):
    for i in range(tries):
        try:
            return psycopg2.connect(
                host=os.getenv("POSTGRES_HOST", "postgres"),
                dbname=os.environ["POSTGRES_DB"],
                user=os.environ["POSTGRES_USER"],
                password=os.environ["POSTGRES_PASSWORD"],
            )
        except psycopg2.OperationalError as exc:
            log.warning("database not ready (%d/%d): %s", i + 1, tries, exc)
            time.sleep(3)
    raise RuntimeError("cannot connect to database")


def connect_rabbit(tries=10):
    creds = pika.PlainCredentials(os.environ["RABBITMQ_DEFAULT_USER"], os.environ["RABBITMQ_DEFAULT_PASS"])
    params = pika.ConnectionParameters(host=os.getenv("RABBITMQ_HOST", "rabbitmq"), credentials=creds, heartbeat=60)
    for i in range(tries):
        try:
            return pika.BlockingConnection(params)
        except Exception as exc:  # noqa
            log.warning("rabbitmq not ready (%d/%d): %s", i + 1, tries, exc)
            time.sleep(3)
    raise RuntimeError("cannot connect to rabbitmq")


def declare_queues(channel):
    # Messages that fail 3 times end up in batches.dead (dead-letter queue)
    channel.queue_declare(queue=DEAD_QUEUE, durable=True)
    channel.queue_declare(
        queue=QUEUE,
        durable=True,
        arguments={"x-dead-letter-exchange": "", "x-dead-letter-routing-key": DEAD_QUEUE},
    )


def register_and_publish(db, channel, source, path, city=None):
    """Add a row to `batches`, then publish one message for it."""
    batch_id = os.path.splitext(os.path.basename(path))[0]
    with db.cursor() as cur:
        cur.execute(
            """INSERT INTO batches (batch_id, source, file_path, status)
               VALUES (%s, %s, %s, 'pending')
               ON CONFLICT (batch_id) DO NOTHING""",
            (batch_id, source, path),
        )
    db.commit()

    message = {"batch_id": batch_id, "source": source, "city": city, "file_path": path}
    channel.basic_publish(
        exchange="",
        routing_key=QUEUE,
        body=json.dumps(message),
        properties=pika.BasicProperties(delivery_mode=2, content_type="application/json"),  # 2 = survive restart
        mandatory=True,
    )
    log.info("batch %s saved and queued", batch_id)
    return batch_id


# ---------- the three collectors ----------
def collect_apis(db, channel, stamp):
    ok = fail = 0
    for city, (lat, lon) in CITIES.items():
        jobs = [
            ("weather", WEATHER_URL, {
                "latitude": lat, "longitude": lon, "timezone": "GMT", "forecast_hours": 1,
                "hourly": "temperature_2m,precipitation,soil_moisture_0_to_1cm,et0_fao_evapotranspiration",
            }),
            ("flood", FLOOD_URL, {
                "latitude": lat, "longitude": lon, "daily": "river_discharge", "forecast_days": 2,
            }),
        ]
        for source, url, params in jobs:
            try:
                payload = fetch_json(url, params)
                wrapper = {  # payload itself is untouched, we only add who/when
                    "city": city, "source": source,
                    "fetched_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                    "payload": payload,
                }
                path = save_raw(source, city.lower(), json.dumps(wrapper).encode(), "json", stamp)
                register_and_publish(db, channel, source, path, city)
                ok += 1
            except Exception:  # noqa
                log.exception("%s / %s failed", source, city)
                fail += 1
    return ok, fail


def collect_csv(db, channel, stamp):
    ok = fail = 0
    processed = os.path.join(INBOX_DIR, "processed")
    os.makedirs(processed, exist_ok=True)
    for f in sorted(glob.glob(os.path.join(INBOX_DIR, "*.csv"))):
        try:
            name = os.path.splitext(os.path.basename(f))[0].lower().replace(" ", "_")
            with open(f, "rb") as fh:
                data = fh.read()
            path = save_raw("csv", name, data, "csv", stamp)
            register_and_publish(db, channel, "csv", path)
            shutil.move(f, os.path.join(processed, os.path.basename(f) + "." + stamp))  # do not read it twice
            ok += 1
        except Exception:  # noqa
            log.exception("csv %s failed", f)
            fail += 1
    return ok, fail


def push_metrics(queued, failed, started):
    """This program exits after every run, so Prometheus cannot scrape it.
    Instead it PUSHES its numbers to the Pushgateway just before exiting."""
    gateway = os.getenv("PUSHGATEWAY")
    if not gateway:
        return
    try:
        reg = CollectorRegistry()
        Gauge("ingestor_last_run_timestamp_seconds", "When the last run ended", registry=reg).set(time.time())
        Gauge("ingestor_batches_queued", "Batches queued in the last run", registry=reg).set(queued)
        Gauge("ingestor_batches_failed", "Batches that failed in the last run", registry=reg).set(failed)
        Gauge("ingestor_run_duration_seconds", "How long the last run took", registry=reg).set(time.time() - started)
        push_to_gateway(gateway, job="ingestor", registry=reg)
        log.info("metrics pushed to %s", gateway)
    except Exception as exc:  # noqa
        log.warning("could not push metrics (not fatal): %s", exc)


def main():
    started = time.time()
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    log.info("run started %s", stamp)
    db = connect_db()
    rabbit = connect_rabbit()
    channel = rabbit.channel()
    declare_queues(channel)
    channel.confirm_delivery()  # RabbitMQ confirms it received each message

    ok1, fail1 = collect_apis(db, channel, stamp)
    ok2, fail2 = collect_csv(db, channel, stamp)

    rabbit.close()
    db.close()
    log.info("run finished: %d batches queued, %d failed", ok1 + ok2, fail1 + fail2)
    push_metrics(ok1 + ok2, fail1 + fail2, started)
    if (ok1 + ok2) == 0 and (fail1 + fail2) > 0:
        sys.exit(1)


if __name__ == "__main__":
    main()
