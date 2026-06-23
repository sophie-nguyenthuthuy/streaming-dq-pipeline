# DEMO — Streaming Data-Quality Pipeline

## Ports
| Service           | Port  | URL                     |
|-------------------|-------|-------------------------|
| Redpanda (Kafka)  | 19092 | localhost:19092         |
| Redpanda Console  | 8089  | http://localhost:8089   |
| DQ Dashboard      | 8520  | http://localhost:8520   |

## One-time
```bash
make install          # .venv + deps
make up               # start Redpanda + console (Docker)
```

## Run the demo (3 terminals)
```bash
make consumer ARGS=--reset    # 1) DQ consumer — validates, routes, alerts
make producer                 # 2) telemetry generator (15% faults by default)
make dashboard                # 3) open http://localhost:8520
```

Watch: pass-rate line dips and red alerts appear as faults flow; the **Failures by check**
bar shows which dimension is breaking (null / range / freshness / parse).

## Knobs
```bash
EVENTS_PER_SEC=50 FAULT_RATE=0.30 make producer
FRESHNESS_MAX_LAG_S=10 ALERT_FAIL_RATE=0.10 make consumer ARGS=--reset
```

## Sinks
- `data/sink/clean-*.parquet` — passing records (lakehouse-style, one file per micro-batch)
- `data/dlq/dlq-*.parquet` — quarantined records with `_dq_errors`
- `data/metrics.db` — SQLite metrics (read by the dashboard)

## No-Docker path
```bash
make test            # offline Pandera unit tests, no Kafka needed (11 tests)
```

## Topics
`telemetry.raw` → consumer → `telemetry.clean` + `telemetry.dlq`
