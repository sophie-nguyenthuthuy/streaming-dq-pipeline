"""DQ consumer: read raw telemetry in micro-batches, validate with Pandera,
route good -> clean topic + parquet sink, bad -> DLQ topic + parquet quarantine,
write metrics, and raise alerts on threshold breaches.

Run:  python -m pipeline.consumer            (resume)
      python -m pipeline.consumer --reset    (wipe metrics, re-read from start)
"""
from __future__ import annotations

import argparse
import json
import signal
import sys
import time
from collections import Counter

import pandas as pd

from . import metrics
from .alerts import evaluate
from .config import SINK_DIR, DLQ_DIR, Settings, ensure_dirs, settings
from .kafka_utils import make_producer, make_consumer, wait_and_create_topics
from .validation import BatchResult, validate_batch


def _write_parquet(records: list[dict], directory, ts: float, prefix: str, stringify: bool = False) -> None:
    if not records:
        return
    df = pd.DataFrame(records)
    if "_dq_errors" in df.columns:
        df["_dq_errors"] = df["_dq_errors"].apply(
            lambda v: ",".join(v) if isinstance(v, list) else v
        )
    # DLQ rows are quarantined raw events with mixed/invalid column types
    # (e.g. speed_kmh "fast"), so cast everything to string for a stable parquet schema.
    if stringify:
        df = df.astype("string")
    path = directory / f"{prefix}-{int(ts * 1000)}.parquet"
    df.to_parquet(path, index=False)


def _flush(batch: list[bytes], producer, conn, s: Settings) -> tuple[int, int]:
    ingest_time = time.time()
    records: list[dict] = []
    parse_bad: list[dict] = []
    for raw in batch:
        try:
            records.append(json.loads(raw))
        except (json.JSONDecodeError, UnicodeDecodeError):
            parse_bad.append(
                {"_raw": raw.decode("utf-8", "replace"), "_dq_errors": ["parse:payload"]}
            )

    res = validate_batch(records, ingest_time, s)
    bad = res.bad + parse_bad
    counts = Counter(res.check_counts)
    if parse_bad:
        counts["parse:payload"] += len(parse_bad)

    combined = BatchResult(
        good=res.good,
        bad=bad,
        check_counts=counts,
        n_total=len(batch),
        n_passed=len(res.good),
        n_failed=len(bad),
    )

    # Sinks: clean lakehouse files + quarantined DLQ files.
    _write_parquet(res.good, SINK_DIR, ingest_time, "clean")
    _write_parquet(bad, DLQ_DIR, ingest_time, "dlq", stringify=True)

    # Re-emit to downstream Kafka topics.
    for rec in res.good:
        producer.produce(s.topic_clean, value=json.dumps(rec).encode())
    for rec in bad:
        producer.produce(s.topic_dlq, value=json.dumps(rec, default=str).encode())
    producer.poll(0)

    # Metrics + violations + alerts.
    metrics.record_batch(
        conn, ingest_time, combined.n_total, combined.n_passed, combined.n_failed, dict(counts)
    )
    if bad:
        metrics.record_violations(conn, ingest_time, bad)
    for severity, message in evaluate(combined, s):
        metrics.record_alert(conn, ingest_time, severity, message)
        print(f"[ALERT/{severity}] {message}", file=sys.stderr)

    return combined.n_passed, combined.n_failed


def run(s: Settings = settings, reset: bool = False) -> None:
    ensure_dirs()
    conn = metrics.connect()
    metrics.init_db(conn)
    if reset:
        metrics.reset_db(conn)
        print("[consumer] metrics reset")

    wait_and_create_topics(s)
    producer = make_producer(s)
    consumer = make_consumer(s)
    consumer.subscribe([s.topic_raw])

    stop = {"flag": False}
    signal.signal(signal.SIGINT, lambda *_: stop.update(flag=True))
    signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))

    batch: list[bytes] = []
    last_flush = time.time()
    total_pass = total_fail = 0
    print(
        f"[consumer] <- {s.bootstrap_servers} topic={s.topic_raw} "
        f"batch={s.batch_max_records}/{s.batch_max_seconds}s  (Ctrl-C to stop)"
    )
    while not stop["flag"]:
        msg = consumer.poll(0.2)
        if msg is not None and not msg.error():
            batch.append(msg.value())
        elif msg is not None and msg.error():
            print(f"[consumer] {msg.error()}", file=sys.stderr)

        now = time.time()
        due = len(batch) >= s.batch_max_records or (now - last_flush) >= s.batch_max_seconds
        if batch and due:
            p, f = _flush(batch, producer, conn, s)
            total_pass += p
            total_fail += f
            print(
                f"[consumer] batch={len(batch):>3}  pass={p:>3} fail={f:>3}  "
                f"(cum pass={total_pass} fail={total_fail})"
            )
            consumer.commit(asynchronous=False)
            batch = []
            last_flush = now

    if batch:
        _flush(batch, producer, conn, s)
        consumer.commit(asynchronous=False)
    producer.flush(10)
    consumer.close()
    conn.close()
    print(f"[consumer] stopped. cum pass={total_pass} fail={total_fail}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--reset", action="store_true", help="wipe metrics and re-read from earliest")
    args = ap.parse_args()
    try:
        run(reset=args.reset)
    except KeyboardInterrupt:
        sys.exit(0)
