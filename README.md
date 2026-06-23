# Streaming Data-Quality Pipeline

A small but production-shaped demo: **Kafka (Redpanda) → Pandera validation → clean / DLQ sink**,
with schema / null / range / freshness checks, threshold **alerting**, and a live **Streamlit** dashboard.

It models vehicle telemetry. The producer deliberately injects a configurable fraction
of quality faults so the DQ layer has something to catch.

```
                 inject faults
 producer ──► telemetry.raw ──►  DQ consumer  ──► telemetry.clean ─► data/sink/*.parquet
 (Python)      (Kafka)        (Pandera batch)  └─► telemetry.dlq   ─► data/dlq/*.parquet
                                     │
                                     ├─► metrics.db (SQLite, WAL)
                                     └─► alerts ──► Streamlit dashboard :8520
```

## Quality dimensions

| Dimension   | Rule (see `pipeline/config.py`)                                   |
|-------------|------------------------------------------------------------------|
| Schema/type | numeric fields must parse as numbers (else flagged null)         |
| Null        | `event_id`, `vehicle_id`, numerics, timestamp required           |
| Range       | speed 0–200, fuel 0–100, lat 8–24, lon 102–110 (VN bbox)         |
| Freshness   | `event_time` within 30 s of ingest, ≤ 5 s into the future        |

All checks are declared as a single Pandera `DataFrameSchema`; freshness is a derived
`freshness_lag_s` column so it validates with the same machinery.

## Quick start

```bash
make install            # venv + deps
make up                 # start Redpanda (Docker) + console on :8089

# three terminals:
make consumer ARGS=--reset   # DQ consumer (wipes old metrics)
make producer                # event generator
make dashboard               # http://localhost:8520
```

No Docker handy? The validation layer is fully testable offline:

```bash
make test               # Pandera unit tests, no Kafka required
```

## Tuning

Everything is env-overridable, e.g.:

```bash
EVENTS_PER_SEC=50 FAULT_RATE=0.3 make producer
FRESHNESS_MAX_LAG_S=10 ALERT_FAIL_RATE=0.1 make consumer
```

## Layout

```
pipeline/
  config.py       settings (env-overridable)
  validation.py   Pandera schema + validate_batch()  ← core, Kafka-free
  alerts.py       threshold alert rules
  producer.py     telemetry generator + fault injection
  consumer.py     micro-batch DQ + routing + sinks + metrics
  metrics.py      SQLite metrics store (WAL)
  kafka_utils.py  topic creation / client factories
  dashboard.py    Streamlit live view
tests/            offline unit tests
docker-compose.yml  Redpanda + console
```
