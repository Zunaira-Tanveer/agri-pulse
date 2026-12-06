"""
Cleaning rules for Agri Pulse. Pure functions: no network, no database.
That makes them easy to test and easy to explain in the viva.

Input  = a raw file saved by the ingestor
Output = clean rows ready for PostgreSQL
"""
import csv
import io
import json
import os
from datetime import date, datetime, timezone

# River flow above this value (m3/s) is called HIGH flood risk.
# Demo value: change it with the FLOOD_THRESHOLD_M3S setting.
FLOOD_THRESHOLD = float(os.getenv("FLOOD_THRESHOLD_M3S", "1500"))


class BadBatch(Exception):
    """The whole file is unusable (corrupt, wrong format, or no valid rows)."""


def _num(value):
    """Convert to float. Returns None for missing / not-a-number values."""
    if value is None:
        return None
    try:
        x = float(value)
    except (TypeError, ValueError):
        return None
    return None if x != x else x  # x != x is True only for NaN


def _at(block, key, i):
    """Value number i of a list inside the API response, or None."""
    values = block.get(key) or []
    return values[i] if i < len(values) else None


def _parse_time(text):
    dt = datetime.fromisoformat(text)
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)  # API times are GMT


def soil_status(pct):
    """Below 15% = needs water, 15-30% = fine, above 30% = very wet."""
    if pct is None:
        return None
    if pct < 15:
        return "IRRIGATE"
    if pct <= 30:
        return "OK"
    return "WET"


def _reading(city, source, ts, **fields):
    row = {"city": city, "source": source, "time": ts, "temp_c": None, "rain_mm": None,
           "soil_moisture_pct": None, "soil_status": None, "et0_mm": None,
           "river_discharge": None, "flood_risk": None, "alert_flag": False}
    row.update(fields)
    return row


# ---------- weather + soil ----------
def transform_weather(wrapper):
    city = wrapper["city"].strip().title()
    hourly = wrapper["payload"]["hourly"]
    rows, dropped = {}, 0
    for i, t in enumerate(hourly["time"]):
        try:
            ts = _parse_time(t)
        except ValueError:
            dropped += 1
            continue
        temp = _num(_at(hourly, "temperature_2m", i))
        rain = _num(_at(hourly, "precipitation", i))
        soil = _num(_at(hourly, "soil_moisture_0_to_1cm", i))
        et0 = _num(_at(hourly, "et0_fao_evapotranspiration", i))
        # validation: temperature is required, every value must be in a sane range
        if temp is None or not -20 <= temp <= 55:
            dropped += 1
            continue
        if (rain is not None and rain < 0) or (et0 is not None and et0 < 0) \
                or (soil is not None and not 0 <= soil <= 1):
            dropped += 1
            continue
        pct = round(soil * 100, 1) if soil is not None else None   # unit: m3/m3 -> %
        status = soil_status(pct)
        rows[(city, "weather", ts)] = _reading(            # same key twice = duplicate, keep one
            city, "weather", ts, temp_c=temp, rain_mm=rain, soil_moisture_pct=pct,
            soil_status=status, et0_mm=et0, alert_flag=(status == "IRRIGATE"))
    return list(rows.values()), dropped


# ---------- river flow ----------
def transform_flood(wrapper):
    city = wrapper["city"].strip().title()
    daily = wrapper["payload"]["daily"]
    rows, dropped = {}, 0
    for i, d in enumerate(daily["time"]):
        try:
            ts = datetime.combine(date.fromisoformat(d), datetime.min.time(), tzinfo=timezone.utc)
        except ValueError:
            dropped += 1
            continue
        flow = _num(_at(daily, "river_discharge", i))
        if flow is None or flow < 0:
            dropped += 1
            continue
        risk = "HIGH" if flow > FLOOD_THRESHOLD else "LOW"
        rows[(city, "flood", ts)] = _reading(
            city, "flood", ts, river_discharge=flow, flood_risk=risk, alert_flag=(risk == "HIGH"))
    return list(rows.values()), dropped


# ---------- mandi prices (CSV) ----------
def transform_csv(raw_bytes):
    reader = csv.DictReader(io.StringIO(raw_bytes.decode("utf-8-sig")))
    needed = {"city", "date", "crop", "price_pkr_per_40kg"}
    if not reader.fieldnames or not needed.issubset({f.strip() for f in reader.fieldnames}):
        raise BadBatch(f"CSV needs these columns: {sorted(needed)}")
    rows, dropped = {}, 0
    for rec in reader:
        try:
            city = rec["city"].strip().title()
            crop = rec["crop"].strip().lower()
            day = date.fromisoformat(rec["date"].strip())
            price = float(rec["price_pkr_per_40kg"])
        except (ValueError, AttributeError, TypeError):
            dropped += 1
            continue
        if not city or not crop or price <= 0:
            dropped += 1
            continue
        rows[(city, crop, day)] = {"city": city, "crop": crop, "price_date": day, "price_pkr_40kg": price}
    return list(rows.values()), dropped


# ---------- entry point used by the worker ----------
def transform_file(source, path):
    """Returns (readings, prices, dropped). Raises BadBatch if nothing usable."""
    if source == "csv":
        with open(path, "rb") as fh:
            prices, dropped = transform_csv(fh.read())
        readings = []
    else:
        try:
            with open(path, "r", encoding="utf-8") as fh:
                wrapper = json.load(fh)
            fn = {"weather": transform_weather, "flood": transform_flood}[source]
            readings, dropped = fn(wrapper)
        except (json.JSONDecodeError, KeyError, TypeError) as exc:
            raise BadBatch(f"bad {source} file: {exc!r}") from exc
        prices = []
    if not readings and not prices:
        raise BadBatch("no valid rows in this batch")
    return readings, prices, dropped
