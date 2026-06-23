"""Pandera-based data-quality validation for a micro-batch of telemetry events.

Kept deliberately free of any Kafka dependency so it can be unit-tested offline
and reused by the consumer. The single entry point is ``validate_batch``.

Quality dimensions enforced:
  * schema / type  -> numeric fields must coerce to numbers
  * null           -> required fields must be present and non-null
  * range          -> speed/fuel/lat/lon within physical bounds
  * freshness      -> event_time must exist and be recent (not stale, not future)
"""
from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass

import pandas as pd

try:  # pandera >= 0.20 moved the pandas API under pandera.pandas
    from pandera.pandas import Check, Column, DataFrameSchema
except ImportError:  # older pandera
    from pandera import Check, Column, DataFrameSchema
from pandera.errors import SchemaErrors

from .config import Settings, settings as default_settings

_EPOCH = pd.Timestamp("1970-01-01", tz="UTC")


def build_schema(s: Settings) -> DataFrameSchema:
    """Build the DQ schema. ``freshness_lag_s`` is a derived column (seconds the
    event lags behind ingest time); null => missing/unparseable timestamp,
    out-of-range => stale or implausibly-future."""
    return DataFrameSchema(
        {
            "event_id": Column("string", nullable=False),
            "vehicle_id": Column("string", nullable=False),
            "speed_kmh": Column(
                float, Check.in_range(s.speed_min, s.speed_max), nullable=False
            ),
            "fuel_pct": Column(
                float, Check.in_range(s.fuel_min, s.fuel_max), nullable=False
            ),
            "lat": Column(float, Check.in_range(s.lat_min, s.lat_max), nullable=False),
            "lon": Column(float, Check.in_range(s.lon_min, s.lon_max), nullable=False),
            "freshness_lag_s": Column(
                float,
                Check.in_range(-s.freshness_future_tol_s, s.freshness_max_lag_s),
                nullable=False,
            ),
        },
        strict=False,
        coerce=False,
    )


@dataclass
class BatchResult:
    good: list[dict]
    bad: list[dict]            # each carries a "_dq_errors" list
    check_counts: Counter      # "{kind}:{column}" -> count
    n_total: int
    n_passed: int
    n_failed: int


def _series(df: pd.DataFrame, name: str) -> pd.Series:
    if name in df.columns:
        return df[name]
    return pd.Series([None] * len(df), index=df.index)


def _kind(check_str: str) -> str:
    return "null" if check_str == "not_nullable" else "range"


def _typed_frame(records: list[dict], ingest_time: float, s: Settings) -> pd.DataFrame:
    raw = pd.DataFrame(records)
    raw.index = range(len(records))
    out = pd.DataFrame(index=raw.index)

    # String fields: normalise empty-string to <NA> so it reads as null.
    for col in ("event_id", "vehicle_id"):
        ser = pd.Series(_series(raw, col), dtype="object").astype("string")
        out[col] = ser.replace("", pd.NA)

    # Numeric fields: bad type or missing -> NaN, which the not_nullable check flags.
    for col in ("speed_kmh", "fuel_pct", "lat", "lon"):
        out[col] = pd.to_numeric(_series(raw, col), errors="coerce").astype(float)

    # Freshness: parse event_time, derive lag in seconds vs ingest time.
    et = pd.to_datetime(_series(raw, "event_time"), errors="coerce", utc=True)
    event_ts = (et - _EPOCH).dt.total_seconds()
    out["freshness_lag_s"] = (ingest_time - event_ts).astype(float)
    return out


def validate_batch(
    records: list[dict],
    ingest_time: float,
    s: Settings | None = None,
) -> BatchResult:
    s = s or default_settings
    if not records:
        return BatchResult([], [], Counter(), 0, 0, 0)

    typed = _typed_frame(records, ingest_time, s)
    schema = build_schema(s)

    reasons: dict[int, list[tuple[str, str]]] = defaultdict(list)
    try:
        schema.validate(typed, lazy=True)
    except SchemaErrors as err:
        fc = err.failure_cases
        for _, row in fc.iterrows():
            idx = row.get("index")
            if idx is None or pd.isna(idx):
                # Schema-level error (e.g. missing column) — fail whole batch defensively.
                for i in range(len(records)):
                    reasons[i].append((str(row.get("column")), _kind(str(row["check"]))))
                continue
            reasons[int(idx)].append((str(row["column"]), _kind(str(row["check"]))))

    good, bad = [], []
    counts: Counter = Counter()
    for i, rec in enumerate(records):
        if i in reasons:
            labels = sorted({f"{kind}:{col}" for col, kind in reasons[i]})
            counts.update(labels)
            bad.append({**rec, "_dq_errors": labels})
        else:
            good.append(rec)

    return BatchResult(
        good=good,
        bad=bad,
        check_counts=counts,
        n_total=len(records),
        n_passed=len(good),
        n_failed=len(bad),
    )
