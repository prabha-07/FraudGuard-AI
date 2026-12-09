"""Read Kafka context and verify v3 scoring without writing offsets or alerts."""
import json
import math
import os
import uuid
from datetime import date
from pathlib import Path

import joblib
import numpy as np
from confluent_kafka import Consumer

TOPIC = "txn.account-context.full.v2"
MODEL = Path("/data/models/iforest_v3.joblib")
REFERENCE = Path("/data/ml_training_rows_v3.jsonl")
NAMES = (
    "log_amount", "log_amount_ratio", "log_matching_count",
    "log_amount_ratio_matching", "prior_7d_count", "merchant_is_new",
    "merchant_unknown", "is_weekend",
)
IDENTITY = ("customer_id", "item_id", "account_id", "transaction_id")


def key(row):
    return tuple(row[field] for field in IDENTITY)


def features(row):
    count = int(row["prior_count"])
    if count < 5:
        return None
    amount = float(row["amount"])
    mean = float(row["prior_mean"])
    matching = int(row["prior_matching_90d_count"])
    if not (math.isfinite(amount) and amount > 0 and
            math.isfinite(mean) and mean > 0 and
            0 <= matching <= count):
        raise ValueError(f"Invalid account context for {key(row)}")
    ratio = math.log1p(amount / max(mean, 1.0))
    matching_ratio = (
        math.log1p(amount / max(float(row["prior_matching_90d_mean"]), 1.0))
        if matching else ratio
    )
    values = (
        math.log1p(amount), ratio, math.log1p(matching), matching_ratio,
        int(row["prior_7d_count"]), int(row["merchant_is_new"] is True),
        int(row["merchant_unknown"] is True),
        int(date.fromisoformat(row["transaction_date"]).weekday() >= 5),
    )
    result = np.asarray(values, dtype=np.float32)
    if not np.isfinite(result).all():
        raise ValueError(f"Non-finite model feature for {key(row)}")
    return result


def main():
    bundle = joblib.load(MODEL)
    if bundle["model_version"] != "iforest_v3" or tuple(bundle["feature_names"]) != NAMES:
        raise ValueError("Saved model does not match v3 feature order")
    consumer = Consumer({
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "group.id": f"fraudguard-v3-readonly-{uuid.uuid4()}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })
    picked = {}
    inspected = 0
    idle = 0
    try:
        consumer.subscribe([TOPIC])
        while len(picked) < 100 and inspected < 30000 and idle < 20:
            message = consumer.poll(1.0)
            if message is None:
                idle += 1
                continue
            idle = 0
            if message.error():
                raise RuntimeError(message.error())
            inspected += 1
            if message.value() is None:
                continue
            row = json.loads(message.value())
            vector = features(row)
            if vector is not None:
                picked.setdefault(key(row), vector)
    finally:
        consumer.close()
    if len(picked) < 20:
        raise ValueError(f"Only {len(picked)} eligible messages in {inspected} inspected")

    found = set()
    with REFERENCE.open(encoding="utf-8") as source:
        for line in source:
            row = json.loads(line)
            ident = key(row)
            if ident not in picked:
                continue
            expected = np.asarray([row["features"][name] for name in NAMES], dtype=np.float32)
            if not np.allclose(picked[ident], expected, rtol=1e-6, atol=1e-6):
                raise ValueError(f"Feature mismatch for {ident}")
            found.add(ident)
    if found != picked.keys():
        raise ValueError(f"Missing {len(picked.keys() - found)} sampled identities in training rows")

    matrix = np.stack(list(picked.values()))
    scores = bundle["model"].score_samples(matrix)
    alerts = int((scores <= float(bundle["alert_threshold"])).sum())
    print("Kafka messages inspected:", inspected)
    print("V3 feature vectors matched to offline rows:", len(found))
    print("Sampled scores at/below v3 threshold:", alerts)
    print("Kafka offsets committed: 0; alerts published: 0")


if __name__ == "__main__":
    main()
