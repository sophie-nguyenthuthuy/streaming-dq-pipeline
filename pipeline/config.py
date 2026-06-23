"""Central configuration. Everything overridable via environment variables."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
SINK_DIR = DATA_DIR / "sink"
DLQ_DIR = DATA_DIR / "dlq"
METRICS_DB = DATA_DIR / "metrics.db"


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


@dataclass(frozen=True)
class Settings:
    bootstrap_servers: str = _env("KAFKA_BOOTSTRAP", "localhost:19092")
    topic_raw: str = _env("TOPIC_RAW", "telemetry.raw")
    topic_clean: str = _env("TOPIC_CLEAN", "telemetry.clean")
    topic_dlq: str = _env("TOPIC_DLQ", "telemetry.dlq")
    consumer_group: str = _env("CONSUMER_GROUP", "dq-consumer")

    # Micro-batch window: flush when EITHER limit is hit.
    batch_max_records: int = int(_env("BATCH_MAX_RECORDS", "100"))
    batch_max_seconds: float = float(_env("BATCH_MAX_SECONDS", "2.0"))

    # Producer behaviour.
    events_per_sec: float = float(_env("EVENTS_PER_SEC", "20"))
    fault_rate: float = float(_env("FAULT_RATE", "0.15"))  # fraction of bad events

    # Freshness threshold (seconds). event_time older than this => stale.
    freshness_max_lag_s: float = float(_env("FRESHNESS_MAX_LAG_S", "30"))
    # Tolerate small clock skew into the "future".
    freshness_future_tol_s: float = float(_env("FRESHNESS_FUTURE_TOL_S", "5"))

    # Alert thresholds.
    alert_fail_rate: float = float(_env("ALERT_FAIL_RATE", "0.20"))

    # Valid ranges (Vietnam-ish bounding box for coords).
    speed_min: float = 0.0
    speed_max: float = 200.0
    fuel_min: float = 0.0
    fuel_max: float = 100.0
    lat_min: float = 8.0
    lat_max: float = 24.0
    lon_min: float = 102.0
    lon_max: float = 110.0

    vehicle_ids: tuple[str, ...] = field(
        default=tuple(f"VN-{1000 + i}" for i in range(12))
    )


settings = Settings()


def ensure_dirs() -> None:
    for d in (DATA_DIR, SINK_DIR, DLQ_DIR):
        d.mkdir(parents=True, exist_ok=True)
