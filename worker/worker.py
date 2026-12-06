"""
Agri Pulse worker. Run 4 identical copies of this program.

For every message in the queue `batches.raw`:
  1. mark the batch as 'processing' (and count the attempt)
  2. read the raw file from staging, clean it (transform.py)
  3. UPSERT the rows into PostgreSQL and mark the batch 'done' (one transaction)
  4. ONLY THEN acknowledge (ack) the message
  5. publish a small event to Redis (the dashboard will use it in Step 4)

If anything fails: try again, and after 3 failed attempts the message goes
to the dead-letter queue `batches.dead`.
"""
import json
import logging
import os
import socket
import time

import pika
import psycopg2
import redis
from prometheus_client import Counter, Gauge, Histogram, start_http_server

from transform import transform_file

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [" + socket.gethostname() + "] %(message)s")
logging.getLogger("pika").setLevel(logging.WARNING)   # hide pika's very chatty logs
log = logging.getLogger("worker")

QUEUE = "batches.raw"
DEAD_QUEUE = "batches.dead"
EVENT_CHANNEL = "batch_events"
METRICS_PORT = int(os.getenv("METRICS_PORT", "9100"))

# ---- metrics that Prometheus collects from http://<worker>:9100/metrics ----
BATCHES_PROCESSED = Counter("batches_processed", "Batches finished successfully")
BATCHES_FAILED = Counter("batches_failed", "Failed attempts to process a batch")
BATCHES_DEAD = Counter("batches_dead_lettered", "Batches moved to the dead-letter queue")
ROWS_WRITTEN = Counter("rows_written", "Rows written to PostgreSQL")
BATCH_SECONDS = Histogram("batch_processing_seconds", "Time to process one batch",
                          buckets=(0.5, 1, 2, 3, 5, 10, 30))
WORKER_BUSY = Gauge("worker_busy", "1 while this worker is processing a batch, else 0")

MAX_ATTEMPTS = int(os.getenv("MAX_ATTEMPTS", "3"))
DELAY = float(os.getenv("PROCESSING_DELAY_SECONDS", "0"))   # demo only: makes work slow enough to watch


def connect_db():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"), dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"])


UPSERT_READING = """
INSERT INTO city_readings (city, source, time, temp_c, rain_mm, soil_moisture_pct, soil_status,
                           et0_mm, river_discharge, flood_risk, alert_flag, batch_id)
VALUES (%(city)s, %(source)s, %(time)s, %(temp_c)s, %(rain_mm)s, %(soil_moisture_pct)s, %(soil_status)s,
        %(et0_mm)s, %(river_discharge)s, %(flood_risk)s, %(alert_flag)s, %(batch_id)s)
ON CONFLICT (city, source, time) DO UPDATE SET
    temp_c = EXCLUDED.temp_c, rain_mm = EXCLUDED.rain_mm,
    soil_moisture_pct = EXCLUDED.soil_moisture_pct, soil_status = EXCLUDED.soil_status,
    et0_mm = EXCLUDED.et0_mm, river_discharge = EXCLUDED.river_discharge,
    flood_risk = EXCLUDED.flood_risk, alert_flag = EXCLUDED.alert_flag, batch_id = EXCLUDED.batch_id
"""

UPSERT_PRICE = """
INSERT INTO crop_prices (city, crop, price_date, price_pkr_40kg, price_change_pct, batch_id)
VALUES (%(city)s, %(crop)s, %(price_date)s, %(price_pkr_40kg)s, %(price_change_pct)s, %(batch_id)s)
ON CONFLICT (city, crop, price_date) DO UPDATE SET
    price_pkr_40kg = EXCLUDED.price_pkr_40kg, price_change_pct = EXCLUDED.price_change_pct,
    batch_id = EXCLUDED.batch_id
"""


def mark_processing(conn, msg):
    """Status -> processing, attempts + 1. Returns the new attempts number."""
    with conn.cursor() as cur:
        cur.execute(
            """INSERT INTO batches (batch_id, source, file_path, status, attempts)
               VALUES (%s, %s, %s, 'processing', 1)
               ON CONFLICT (batch_id) DO UPDATE
               SET status = 'processing', attempts = batches.attempts + 1, updated_at = now()
               RETURNING attempts""",
            (msg["batch_id"], msg["source"], msg["file_path"]))
        attempts = cur.fetchone()[0]
    conn.commit()
    return attempts


def set_status(batch_id, status):
    """Update status using a fresh connection (the old one may be broken)."""
    try:
        conn = connect_db()
        with conn.cursor() as cur:
            cur.execute("UPDATE batches SET status = %s, updated_at = now() WHERE batch_id = %s", (status, batch_id))
        conn.commit()
        conn.close()
    except Exception as exc:  # noqa
        log.error("could not set status %s for %s: %s", status, batch_id, exc)


def process(conn, msg):
    """Clean the file, upsert rows, mark done. ONE transaction: all or nothing."""
    readings, prices, dropped = transform_file(msg["source"], msg["file_path"])
    batch_id = msg["batch_id"]
    with conn.cursor() as cur:
        for row in readings:
            cur.execute(UPSERT_READING, {**row, "batch_id": batch_id})
        for row in prices:
            cur.execute(
                """SELECT price_pkr_40kg FROM crop_prices
                   WHERE city = %s AND crop = %s AND price_date < %s
                   ORDER BY price_date DESC LIMIT 1""",
                (row["city"], row["crop"], row["price_date"]))
            prev = cur.fetchone()
            change = round((row["price_pkr_40kg"] - prev[0]) / prev[0] * 100, 2) if prev else None
            cur.execute(UPSERT_PRICE, {**row, "price_change_pct": change, "batch_id": batch_id})
        cur.execute("UPDATE batches SET status = 'done', updated_at = now() WHERE batch_id = %s", (batch_id,))
    conn.commit()
    return len(readings) + len(prices), dropped


def publish_event(msg, rows):
    """Tell the dashboard something new arrived. Never breaks the worker."""
    try:
        r = redis.Redis(host=os.getenv("REDIS_HOST", "redis"), socket_connect_timeout=2)
        r.publish(EVENT_CHANNEL, json.dumps(
            {"batch_id": msg["batch_id"], "source": msg["source"], "city": msg.get("city"), "rows": rows}))
        r.close()
    except Exception as exc:  # noqa
        log.warning("redis event not sent (not fatal): %s", exc)


def on_message(ch, method, properties, body):
    try:
        msg = json.loads(body)
        batch_id, _, _ = msg["batch_id"], msg["source"], msg["file_path"]
    except Exception:  # noqa
        log.error("unreadable message, sending to dead-letter queue: %r", body[:200])
        ch.basic_nack(method.delivery_tag, requeue=False)
        return

    conn, attempts = None, 0
    started = time.time()
    WORKER_BUSY.set(1)
    try:
        conn = connect_db()
        attempts = mark_processing(conn, msg)
        log.info("%s: working (attempt %d)", batch_id, attempts)
        if DELAY:
            time.sleep(DELAY)
        rows, dropped = process(conn, msg)
    except Exception as exc:  # noqa
        log.warning("%s: FAILED on attempt %d: %s", batch_id, attempts, exc)
        BATCHES_FAILED.inc()
        if conn:
            try:
                conn.rollback()
            except Exception:  # noqa
                pass
        if attempts >= MAX_ATTEMPTS:
            set_status(batch_id, "failed")
            BATCHES_DEAD.inc()
            ch.basic_nack(method.delivery_tag, requeue=False)      # -> dead-letter queue
            log.error("%s: failed %d times, moved to dead-letter queue", batch_id, attempts)
        else:
            set_status(batch_id, "pending")
            time.sleep(min(2 * attempts + 1, 5))                   # small pause before retry
            ch.basic_nack(method.delivery_tag, requeue=True)       # put back in the queue
        return
    finally:
        WORKER_BUSY.set(0)
        if conn:
            try:
                conn.close()
            except Exception:  # noqa
                pass

    ch.basic_ack(method.delivery_tag)   # ack ONLY after the database commit
    BATCHES_PROCESSED.inc()
    ROWS_WRITTEN.inc(rows)
    BATCH_SECONDS.observe(time.time() - started)
    log.info("%s: done, %d rows stored, %d dropped", batch_id, rows, dropped)
    publish_event(msg, rows)


def run():
    creds = pika.PlainCredentials(os.environ["RABBITMQ_DEFAULT_USER"], os.environ["RABBITMQ_DEFAULT_PASS"])
    params = pika.ConnectionParameters(host=os.getenv("RABBITMQ_HOST", "rabbitmq"), credentials=creds, heartbeat=120)
    conn = pika.BlockingConnection(params)
    ch = conn.channel()
    ch.queue_declare(queue=DEAD_QUEUE, durable=True)
    ch.queue_declare(queue=QUEUE, durable=True,
                     arguments={"x-dead-letter-exchange": "", "x-dead-letter-routing-key": DEAD_QUEUE})
    ch.basic_qos(prefetch_count=1)                       # one batch at a time per worker
    ch.basic_consume(queue=QUEUE, on_message_callback=on_message, auto_ack=False)   # manual ack
    log.info("worker ready, waiting for batches...")
    ch.start_consuming()


if __name__ == "__main__":
    start_http_server(METRICS_PORT)                      # serves /metrics for Prometheus
    log.info("metrics on port %d (/metrics)", METRICS_PORT)
    while True:                                          # reconnect if RabbitMQ restarts
        try:
            run()
        except (pika.exceptions.AMQPError, OSError) as exc:
            log.warning("lost connection to rabbitmq (%s), retrying in 5 s", exc)
            time.sleep(5)
