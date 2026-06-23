"""Telemetry producer. Emits vehicle events to the raw topic and deliberately
injects a configurable fraction of quality faults so the DQ layer has work to do.

Run:  python -m pipeline.producer
"""
from __future__ import annotations

import json
import random
import signal
import sys
import time
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from .config import Settings, settings
from .kafka_utils import make_producer, wait_and_create_topics

_FAULTS = (
    "null_vehicle",
    "missing_event_id",
    "speed_out_of_range",
    "fuel_out_of_range",
    "coord_out_of_range",
    "bad_type",
    "stale_timestamp",
    "future_timestamp",
    "missing_timestamp",
)


def _clean_event(s: Settings) -> dict:
    now = datetime.now(timezone.utc)
    return {
        "event_id": str(uuid4()),
        "vehicle_id": random.choice(s.vehicle_ids),
        "event_time": now.isoformat(),
        "speed_kmh": round(random.uniform(0, 120), 1),
        "fuel_pct": round(random.uniform(5, 100), 1),
        "lat": round(random.uniform(s.lat_min + 1, s.lat_max - 1), 5),
        "lon": round(random.uniform(s.lon_min + 1, s.lon_max - 1), 5),
    }


def _injure(ev: dict, s: Settings) -> tuple[dict, str]:
    fault = random.choice(_FAULTS)
    now = datetime.now(timezone.utc)
    if fault == "null_vehicle":
        ev["vehicle_id"] = None
    elif fault == "missing_event_id":
        ev.pop("event_id", None)
    elif fault == "speed_out_of_range":
        ev["speed_kmh"] = random.choice([999.0, -8.0])
    elif fault == "fuel_out_of_range":
        ev["fuel_pct"] = 250.0
    elif fault == "coord_out_of_range":
        ev["lat"] = 0.0  # gulf of guinea, not Vietnam
    elif fault == "bad_type":
        ev["speed_kmh"] = "fast"
    elif fault == "stale_timestamp":
        ev["event_time"] = (now - timedelta(seconds=s.freshness_max_lag_s + 90)).isoformat()
    elif fault == "future_timestamp":
        ev["event_time"] = (now + timedelta(hours=1)).isoformat()
    elif fault == "missing_timestamp":
        ev.pop("event_time", None)
    return ev, fault


def run(s: Settings = settings) -> None:
    wait_and_create_topics(s)
    producer = make_producer(s)
    stop = {"flag": False}
    signal.signal(signal.SIGINT, lambda *_: stop.update(flag=True))
    signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))

    interval = 1.0 / s.events_per_sec if s.events_per_sec > 0 else 0
    sent = bad = 0
    print(
        f"[producer] -> {s.bootstrap_servers} topic={s.topic_raw} "
        f"rate={s.events_per_sec}/s fault_rate={s.fault_rate:.0%}  (Ctrl-C to stop)"
    )
    while not stop["flag"]:
        ev = _clean_event(s)
        tag = "ok"
        if random.random() < s.fault_rate:
            ev, tag = _injure(ev, s)
            bad += 1
        producer.produce(s.topic_raw, value=json.dumps(ev).encode("utf-8"))
        producer.poll(0)
        sent += 1
        if sent % 50 == 0:
            print(f"[producer] sent={sent} injected_faults={bad} last={tag}")
        if interval:
            time.sleep(interval)

    producer.flush(10)
    print(f"[producer] stopped. sent={sent} injected_faults={bad}")


if __name__ == "__main__":
    try:
        run()
    except KeyboardInterrupt:
        sys.exit(0)
