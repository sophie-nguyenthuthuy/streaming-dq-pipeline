"""Thin helpers around confluent-kafka so producer/consumer stay focused."""
from __future__ import annotations

import sys
import time

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from .config import Settings


def wait_and_create_topics(s: Settings, timeout_s: float = 60.0) -> None:
    """Block until the broker is reachable, then ensure all topics exist."""
    admin = AdminClient({"bootstrap.servers": s.bootstrap_servers})
    deadline = time.time() + timeout_s
    while True:
        try:
            md = admin.list_topics(timeout=5)
            break
        except Exception as exc:  # noqa: BLE001
            if time.time() > deadline:
                print(f"[kafka] broker unreachable: {exc}", file=sys.stderr)
                raise
            print("[kafka] waiting for broker...", file=sys.stderr)
            time.sleep(2)

    want = [s.topic_raw, s.topic_clean, s.topic_dlq]
    missing = [t for t in want if t not in md.topics]
    if not missing:
        return
    fs = admin.create_topics([NewTopic(t, num_partitions=1, replication_factor=1) for t in missing])
    for topic, fut in fs.items():
        try:
            fut.result()
            print(f"[kafka] created topic {topic}")
        except Exception as exc:  # noqa: BLE001
            print(f"[kafka] topic {topic}: {exc}", file=sys.stderr)


def make_producer(s: Settings) -> Producer:
    return Producer(
        {
            "bootstrap.servers": s.bootstrap_servers,
            "linger.ms": 50,
            "acks": "all",
            "enable.idempotence": True,
        }
    )


def make_consumer(s: Settings) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": s.bootstrap_servers,
            "group.id": s.consumer_group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
