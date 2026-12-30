"""Generate synthetic FASTag events and publish them to Confluent Cloud."""
from __future__ import annotations

import argparse
import copy
import json
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.json_schema import JSONSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env")

CITIES = ["Noida", "Delhi", "Ghaziabad", "Meerut", "Gurugram", "Jaipur"]
VEHICLE_CLASSES = ["CAR", "LCV", "BUS", "TRUCK", "MULTI_AXLE"]
STATUSES = ["SUCCESS", "SUCCESS", "SUCCESS", "FAILED", "REVERSED"]


def required_env(key: str) -> str:
    value = os.getenv(key)
    if not value:
        raise SystemExit(f"Missing {key}; set it in your .env file")
    return value


def build_event(index: int, bad: bool = False) -> dict:
    now = datetime.now(timezone.utc)
    event_time = now - timedelta(minutes=random.randint(0, 60 * 72))
    tx_id = f"TXN-{uuid.uuid4().hex[:16].upper()}"
    event = {
        "event_id": f"EVT-{uuid.uuid4().hex[:20].upper()}",
        "transaction_id": tx_id,
        "event_version": 1,
        "customer_id": f"CUST-{random.randint(1, 1000):04d}",
        "vehicle_registration": f"UP{random.randint(1, 32):02d}{random.choice('ABCDEFGHJKLMNPRSTUVWXYZ')}{random.choice('ABCDEFGHJKLMNPRSTUVWXYZ')}{random.randint(1000, 9999)}",
        "vehicle_class": random.choice(VEHICLE_CLASSES),
        "toll_plaza_id": f"TP-{random.choice(CITIES).upper()}-{random.randint(1, 8):03d}",
        "lane_id": f"LANE-{random.randint(1, 12):02d}",
        "transaction_status": random.choice(STATUSES),
        "amount": round(random.uniform(25, 350), 2),
        "event_time": event_time.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
    }
    if bad:
        defect = random.choice(["negative_amount", "unknown_status", "missing_plaza", "missing_time"])
        if defect == "negative_amount":
            event["amount"] = -round(random.uniform(1, 100), 2)
        elif defect == "unknown_status":
            event["transaction_status"] = "UNKNOWN_STATUS"
        elif defect == "missing_plaza":
            event["toll_plaza_id"] = None
        elif defect == "missing_time":
            event["event_time"] = None
    return event


def main() -> None:
    parser = argparse.ArgumentParser(description="Synthetic FASTag Confluent Cloud producer")
    parser.add_argument("--count", type=int, default=10000, help="Number of records to publish")
    parser.add_argument("--rate", type=float, default=100.0, help="Target records per second; 0 means unthrottled")
    parser.add_argument("--bad-rate", type=float, default=0.02, help="Fraction of semantically bad records")
    parser.add_argument("--duplicate-rate", type=float, default=0.03, help="Fraction reusing a previous transaction_id")
    args = parser.parse_args()

    if args.count < 1 or not 0 <= args.bad_rate <= 1 or not 0 <= args.duplicate_rate <= 1:
        raise SystemExit("count must be positive and rates must be between 0 and 1")

    kafka_conf = {
        "bootstrap.servers": required_env("KAFKA_BOOTSTRAP_SERVERS"),
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "PLAIN",
        "sasl.username": required_env("KAFKA_API_KEY"),
        "sasl.password": required_env("KAFKA_API_SECRET"),
        "client.id": "fastag-lakehouse-python-producer",
        "acks": "all",
        "enable.idempotence": True,
        "compression.type": "zstd",
        "linger.ms": 20,
    }
    sr_conf = {
        "url": required_env("SCHEMA_REGISTRY_URL"),
        "basic.auth.user.info": (
            f"{required_env('SCHEMA_REGISTRY_API_KEY')}:"
            f"{required_env('SCHEMA_REGISTRY_API_SECRET')}"
        ),
    }
    schema = (ROOT / "schema" / "fastag_transaction.json").read_text(encoding="utf-8")
    sr_client = SchemaRegistryClient(sr_conf)
    serializer = JSONSerializer(
        schema,
        sr_client,
        to_dict=lambda obj, ctx: obj,
        conf={"auto.register.schemas": True},
    )
    producer = Producer(kafka_conf)
    topic = os.getenv("KAFKA_TOPIC", "fastag.transactions")
    delivered = 0
    errors = 0
    recent_events: list[dict] = []
    start = time.monotonic()
    interval = 1.0 / args.rate if args.rate > 0 else 0.0

    def on_delivery(err, msg):
        nonlocal delivered, errors
        if err is not None:
            errors += 1
            print(f"Delivery failed: {err}")
        else:
            delivered += 1

    for i in range(args.count):
        if recent_events and random.random() < args.duplicate_rate:
            event = copy.deepcopy(random.choice(recent_events))
            # Same transaction ID, new event ID: tests transaction-level deduplication.
            event["event_id"] = f"EVT-{uuid.uuid4().hex[:20].upper()}"
        else:
            event = build_event(i, bad=(random.random() < args.bad_rate))
            recent_events.append(copy.deepcopy(event))
            if len(recent_events) > 500:
                recent_events.pop(0)

        try:
            serialized = serializer(event, SerializationContext(topic, MessageField.VALUE))
            producer.produce(
                topic=topic,
                key=event["transaction_id"].encode("utf-8"),
                value=serialized,
                on_delivery=on_delivery,
            )
        except Exception as exc:  # Schema errors should be visible, not silently discarded.
            errors += 1
            print(f"Serialization/produce error for record {i}: {exc}")

        producer.poll(0)
        if i and i % 1000 == 0:
            print(f"Submitted {i:,}/{args.count:,} events")
        if interval:
            elapsed = time.monotonic() - start
            expected = (i + 1) * interval
            if expected > elapsed:
                time.sleep(expected - elapsed)

    remaining = producer.flush(60)
    if remaining:
        print(f"WARNING: {remaining} messages remained queued after flush")
    print(json.dumps({"topic": topic, "requested": args.count, "delivered": delivered, "errors": errors}, indent=2))


if __name__ == "__main__":
    main()
