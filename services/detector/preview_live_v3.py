"""Preview v3 scoring from one Kafka event and Redis account history."""

import json
import os
import time
import uuid
from datetime import datetime
from pathlib import Path

import joblib
import redis
from confluent_kafka import Consumer, TopicPartition

from context_parity_v3 import calculate, scope
from score_replay_v3 import NAMES, features


FEATURE_TOPIC = "txn.features.full.v3"
CURRENT = "fg:v3:account-context:current"
CUTOVER = Path("/data/live_v3_cutover_offsets.json")
MODEL = Path("/data/models/iforest_v3.joblib")


def compact(value):
    return json.dumps(value, separators=(",", ":"), allow_nan=False)


def as_original_event(row):
    return {
        "source": row["source"],
        "customer_id": row["customer_id"],
        "item_id": row["item_id"],
        "event_id": row["event_id"],
        "observed_at": row["observed_at"],
        "change_type": row["change_type"],
        "transaction": {
            "transaction_id": row["transaction_id"],
            "account_id": row.get("account_id"),
            "iso_currency_code": row.get("iso_currency_code"),
            "amount": row.get("amount"),
            "pending": row.get("pending"),
            "name": row.get("transaction_name"),
            "merchant_name": row.get("merchant_name"),
            "personal_finance_category": {
                "primary": row.get("category_primary"),
            },
        },
    }


def find_probe(cutover):
    consumer = Consumer({
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "group.id": f"fraudguard-v3-preview-{uuid.uuid4()}",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })

    try:
        consumer.assign([
            TopicPartition(FEATURE_TOPIC, int(partition), offset)
            for partition, offset in cutover["features_before"].items()
        ])

        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(message.error())
            if message.value() is None:
                continue

            row = json.loads(message.value())
            if row.get("event_id") == cutover["probe_event_id"]:
                return row

        raise RuntimeError("Probe not found after captured feature offsets")
    finally:
        consumer.close()


def main():
    cutover = json.loads(CUTOVER.read_text(encoding="utf-8"))

    store = redis.Redis(
        host=os.environ["REDIS_HOST"],
        port=6379,
        decode_responses=True,
        socket_connect_timeout=5,
        socket_timeout=5,
    )
    namespace = store.get(CURRENT)
    if not namespace:
        raise RuntimeError("Redis v3 account-state snapshot is missing")

    metadata = json.loads(store.get(namespace + ":metadata"))
    if metadata["feature_start_offsets"] != cutover["features_before"]:
        raise RuntimeError("Redis snapshot and Kafka cutover do not match")

    row = find_probe(cutover)
    event = as_original_event(row)
    account_scope = scope(event)
    if account_scope is None:
        raise ValueError("Probe is missing its account or currency")

    saved = store.get(namespace + ":active:" + compact(account_scope))
    if saved is None:
        raise RuntimeError(f"No Redis history for {account_scope}")

    history = json.loads(saved)
    for transaction in history.values():
        transaction["first_posted_at"] = datetime.fromisoformat(
            transaction["first_posted_at"]
        )

    context = calculate(
        event,
        datetime.fromisoformat(row["observed_at"]),
        history,
    )
    scoring_row = {**row, **context}
    vector = features(scoring_row)
    if vector is None:
        raise RuntimeError("Probe did not meet v3 scoring requirements")

    bundle = joblib.load(MODEL)
    if (
        bundle["model_version"] != "iforest_v3"
        or tuple(bundle["feature_names"]) != NAMES
    ):
        raise RuntimeError("Saved model does not match v3 features")

    score = float(
        bundle["model"].score_samples(vector.reshape(1, -1))[0]
    )
    threshold = float(bundle["alert_threshold"])

    print("Event:", row["event_id"])
    print("Redis account scope:", account_scope)
    print("Calculated account context:", context)
    print("V3 features:", dict(zip(NAMES, map(float, vector))))
    print("V3 score:", score)
    print("Alert threshold:", threshold)
    print("Would flag:", score <= threshold)
    print(
        "Redis writes: 0; Kafka offsets committed: 0; "
        "context messages published: 0; alerts published: 0"
    )


if __name__ == "__main__":
    main()
