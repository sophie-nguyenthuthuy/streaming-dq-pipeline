"""Offline unit tests for the Pandera DQ layer — no Kafka required."""
from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone

from pipeline.alerts import evaluate
from pipeline.config import settings
from pipeline.validation import validate_batch


def _now_iso(offset_s: float = 0.0) -> str:
    return (datetime.now(timezone.utc) + timedelta(seconds=offset_s)).isoformat()


def _good() -> dict:
    return {
        "event_id": "e1",
        "vehicle_id": "VN-1000",
        "event_time": _now_iso(),
        "speed_kmh": 42.0,
        "fuel_pct": 80.0,
        "lat": 21.0,
        "lon": 105.8,
    }


def test_all_good_pass():
    recs = [_good() for _ in range(5)]
    res = validate_batch(recs, time.time())
    assert res.n_passed == 5
    assert res.n_failed == 0
    assert not res.check_counts


def test_null_vehicle_flagged():
    rec = _good()
    rec["vehicle_id"] = None
    res = validate_batch([rec], time.time())
    assert res.n_failed == 1
    assert "null:vehicle_id" in res.check_counts


def test_speed_out_of_range():
    rec = _good()
    rec["speed_kmh"] = 999.0
    res = validate_batch([rec], time.time())
    assert "range:speed_kmh" in res.check_counts


def test_bad_type_treated_as_null():
    rec = _good()
    rec["speed_kmh"] = "fast"
    res = validate_batch([rec], time.time())
    assert res.n_failed == 1
    assert "null:speed_kmh" in res.check_counts


def test_coord_out_of_vietnam():
    rec = _good()
    rec["lat"] = 0.0
    res = validate_batch([rec], time.time())
    assert "range:lat" in res.check_counts


def test_stale_timestamp():
    rec = _good()
    rec["event_time"] = _now_iso(-(settings.freshness_max_lag_s + 60))
    res = validate_batch([rec], time.time())
    assert "range:freshness_lag_s" in res.check_counts


def test_future_timestamp():
    rec = _good()
    rec["event_time"] = _now_iso(3600)
    res = validate_batch([rec], time.time())
    assert "range:freshness_lag_s" in res.check_counts


def test_missing_timestamp_is_null():
    rec = _good()
    rec.pop("event_time")
    res = validate_batch([rec], time.time())
    assert "null:freshness_lag_s" in res.check_counts


def test_mixed_batch_split():
    good = [_good() for _ in range(8)]
    bad = _good()
    bad["fuel_pct"] = 500.0
    res = validate_batch(good + [bad], time.time())
    assert res.n_passed == 8
    assert res.n_failed == 1


def test_alert_fires_on_high_fail_rate():
    bad = []
    for _ in range(6):
        r = _good()
        r["speed_kmh"] = 999.0
        bad.append(r)
    res = validate_batch(bad + [_good() for _ in range(4)], time.time())
    alerts = evaluate(res, settings)
    assert any(sev in ("warning", "critical") for sev, _ in alerts)


def test_empty_batch():
    res = validate_batch([], time.time())
    assert res.n_total == 0
    assert evaluate(res, settings) == []
