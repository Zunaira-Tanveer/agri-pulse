"""
Agri Pulse API (FastAPI).

  * GET /health        -> is the API alive?
  * GET /api/status    -> latest numbers for every city (plain REST)
  * WS  /ws            -> ONE open WebSocket per browser. The server PUSHES new data
                          the moment a worker finishes a batch. The browser never polls.

How the live push works:
  worker --publish--> Redis channel "batch_events" --subscribe--> this API --push--> browsers
"""
import asyncio
import json
import logging
import os
from contextlib import asynccontextmanager
from datetime import date, datetime
from decimal import Decimal

import psycopg2
import psycopg2.extras
import redis.asyncio as aioredis
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [api] %(message)s")
log = logging.getLogger("api")

EVENT_CHANNEL = "batch_events"
clients = set()                 # every browser that is connected right now
events = asyncio.Queue()        # events coming from Redis, waiting to be pushed


# ---------- database ----------
def connect_db():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"), dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"])


HISTORY_SQL = """
SELECT city, time, soil_moisture_pct FROM (
    SELECT city, time, soil_moisture_pct,
           row_number() OVER (PARTITION BY city ORDER BY time DESC) AS rn
    FROM city_readings WHERE source = 'weather' AND soil_moisture_pct IS NOT NULL
) t WHERE rn <= 45 ORDER BY city, time
"""


def build_alerts(cities):
    """Turn the latest numbers into human-readable alerts."""
    alerts = []
    for c in cities:
        if c.get("flood_risk") == "HIGH":
            alerts.append({"level": "danger", "city": c["city"],
                           "text": f"{c['city']}: river flow is high ({c['river_discharge']} m3/s), flood risk"})
        if c.get("soil_status") == "IRRIGATE":
            alerts.append({"level": "warn", "city": c["city"],
                           "text": f"{c['city']}: soil moisture only {c['soil_moisture_pct']}%, irrigate now"})
        change = c.get("price_change_pct")
        if change is not None and change <= -5:
            alerts.append({"level": "info", "city": c["city"],
                           "text": f"{c['city']}: wheat price fell {abs(change)}% (now Rs {c['wheat_price']:.0f})"})
    order = {"danger": 0, "warn": 1, "info": 2}
    return sorted(alerts, key=lambda a: order[a["level"]])


def snapshot():
    """Everything the dashboard needs, read from PostgreSQL."""
    conn = connect_db()
    try:
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute("SELECT * FROM latest_city_status ORDER BY city")
        cities = [dict(r) for r in cur.fetchall()]
        cur.execute(HISTORY_SQL)
        history = {}
        for r in cur.fetchall():
            history.setdefault(r["city"], []).append({"t": r["time"], "v": r["soil_moisture_pct"]})
        cur.execute("SELECT status, count(*) AS n FROM batches GROUP BY status")
        batches = {r["status"]: r["n"] for r in cur.fetchall()}
    finally:
        conn.close()
    return {"cities": cities, "history": history, "alerts": build_alerts(cities), "batches": batches}


def to_json(obj):
    def default(o):
        if isinstance(o, (datetime, date)):
            return o.isoformat()
        if isinstance(o, Decimal):
            return float(o)
        raise TypeError(type(o))
    return json.dumps(obj, default=default)


# ---------- live push ----------
async def broadcast(message: str):
    dead = []
    for ws in list(clients):
        try:
            await ws.send_text(message)
        except Exception:  # noqa
            dead.append(ws)
    for ws in dead:
        clients.discard(ws)


async def redis_listener():
    """Listen to Redis. Reconnects by itself if Redis restarts."""
    while True:
        try:
            r = aioredis.Redis(host=os.getenv("REDIS_HOST", "redis"))
            pubsub = r.pubsub()
            await pubsub.subscribe(EVENT_CHANNEL)
            log.info("subscribed to Redis channel %s", EVENT_CHANNEL)
            async for m in pubsub.listen():
                if m["type"] == "message":
                    await events.put(json.loads(m["data"]))
        except Exception as exc:  # noqa
            log.warning("redis listener error (%s), retrying in 3 s", exc)
            await asyncio.sleep(3)


async def broadcaster():
    """Wait for events, then push ONE fresh snapshot to every browser."""
    while True:
        first = await events.get()
        batch = [first]
        await asyncio.sleep(0.4)                 # a burst of batches becomes one update
        while not events.empty():
            batch.append(events.get_nowait())
        try:
            data = await asyncio.to_thread(snapshot)
            data.update(type="update", new_events=len(batch), last_event=batch[-1])
            await broadcast(to_json(data))
            log.info("pushed update (%d new batches) to %d browser(s)", len(batch), len(clients))
        except Exception:  # noqa
            log.exception("could not build update")


@asynccontextmanager
async def lifespan(app):
    tasks = [asyncio.create_task(redis_listener()), asyncio.create_task(broadcaster())]
    yield
    for t in tasks:
        t.cancel()


app = FastAPI(title="Agri Pulse API", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


@app.get("/health")
def health():
    return {"status": "ok", "browsers_connected": len(clients)}


@app.get("/api/status")
def status():
    return json.loads(to_json(snapshot()))


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    clients.add(ws)
    log.info("browser connected (%d total)", len(clients))
    try:
        data = await asyncio.to_thread(snapshot)
        data.update(type="snapshot")
        await ws.send_text(to_json(data))        # first picture, right after connecting
        while True:
            await ws.receive_text()              # we only wait here to notice when the browser leaves
    except WebSocketDisconnect:
        pass
    except Exception:  # noqa
        log.exception("websocket error")
    finally:
        clients.discard(ws)
        log.info("browser left (%d total)", len(clients))
