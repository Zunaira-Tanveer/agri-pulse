"""
Demo helper: create a CORRUPT raw file and queue it as a batch.
The worker fails 3 times, then the message goes to the dead-letter queue.

Runs inside the ingestor container:
    docker compose exec -T ingestor python /demo/send_bad_batch.py
"""
import json
import os
from datetime import datetime, timezone

import pika
import psycopg2

QUEUE = "batches.raw"
DEAD_QUEUE = "batches.dead"


def main():
    now = datetime.now(timezone.utc)
    stamp = now.strftime("%Y%m%dT%H%M%S")
    folder = os.path.join(os.getenv("STAGING_DIR", "/staging"), "raw", now.strftime("%Y-%m-%d"))
    os.makedirs(folder, exist_ok=True)
    path = os.path.join(folder, f"weather_badtest_{stamp}.json")
    with open(path, "w") as fh:
        fh.write("{ this file is broken on purpose")
    batch_id = os.path.splitext(os.path.basename(path))[0]

    db = psycopg2.connect(host=os.getenv("POSTGRES_HOST", "postgres"), dbname=os.environ["POSTGRES_DB"],
                          user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"])
    with db.cursor() as cur:
        cur.execute("""INSERT INTO batches (batch_id, source, file_path, status)
                       VALUES (%s, 'weather', %s, 'pending') ON CONFLICT (batch_id) DO NOTHING""", (batch_id, path))
    db.commit()
    db.close()

    creds = pika.PlainCredentials(os.environ["RABBITMQ_DEFAULT_USER"], os.environ["RABBITMQ_DEFAULT_PASS"])
    conn = pika.BlockingConnection(pika.ConnectionParameters(host=os.getenv("RABBITMQ_HOST", "rabbitmq"), credentials=creds))
    ch = conn.channel()
    ch.queue_declare(queue=DEAD_QUEUE, durable=True)
    ch.queue_declare(queue=QUEUE, durable=True,
                     arguments={"x-dead-letter-exchange": "", "x-dead-letter-routing-key": DEAD_QUEUE})
    ch.confirm_delivery()
    ch.basic_publish(exchange="", routing_key=QUEUE,
                     body=json.dumps({"batch_id": batch_id, "source": "weather", "city": "Badtest", "file_path": path}),
                     properties=pika.BasicProperties(delivery_mode=2, content_type="application/json"))
    conn.close()
    print(f"BAD BATCH SENT {batch_id}")


if __name__ == "__main__":
    main()
