"""
Demo helper: send an ALREADY FINISHED batch to the queue again (a duplicate message).
Used to prove idempotency: the same batch twice must give the same rows.

Runs inside the ingestor container:
    docker compose exec -T ingestor python /demo/replay_batch.py --times 5
"""
import argparse
import json
import os
import sys

import pika
import psycopg2

QUEUE = "batches.raw"
DEAD_QUEUE = "batches.dead"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--batch-id", help="batch to replay (default: newest finished weather batch)")
    ap.add_argument("--times", type=int, default=1, help="how many duplicate messages to send")
    args = ap.parse_args()

    db = psycopg2.connect(host=os.getenv("POSTGRES_HOST", "postgres"), dbname=os.environ["POSTGRES_DB"],
                          user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"])
    with db.cursor() as cur:
        if args.batch_id:
            cur.execute("SELECT batch_id, source, file_path FROM batches WHERE batch_id = %s", (args.batch_id,))
        else:
            cur.execute("""SELECT batch_id, source, file_path FROM batches
                           WHERE status = 'done' AND source = 'weather'
                           ORDER BY created_at DESC LIMIT 1""")
        row = cur.fetchone()
    db.close()
    if not row:
        sys.exit("No finished batch found. Let the pipeline run first.")
    batch_id, source, file_path = row
    parts = batch_id.split("_")
    city = parts[1].title() if len(parts) > 2 else None

    creds = pika.PlainCredentials(os.environ["RABBITMQ_DEFAULT_USER"], os.environ["RABBITMQ_DEFAULT_PASS"])
    conn = pika.BlockingConnection(pika.ConnectionParameters(host=os.getenv("RABBITMQ_HOST", "rabbitmq"), credentials=creds))
    ch = conn.channel()
    ch.queue_declare(queue=DEAD_QUEUE, durable=True)
    ch.queue_declare(queue=QUEUE, durable=True,
                     arguments={"x-dead-letter-exchange": "", "x-dead-letter-routing-key": DEAD_QUEUE})
    ch.confirm_delivery()
    body = json.dumps({"batch_id": batch_id, "source": source, "city": city, "file_path": file_path})
    for _ in range(args.times):
        ch.basic_publish(exchange="", routing_key=QUEUE, body=body,
                         properties=pika.BasicProperties(delivery_mode=2, content_type="application/json"))
    conn.close()
    print(f"REPLAYED {batch_id} x{args.times}")


if __name__ == "__main__":
    main()
