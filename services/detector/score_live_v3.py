"""Score live Kafka account context with the validated v3 model."""

import hashlib
import json
import os
from pathlib import Path

import joblib
from confluent_kafka import Consumer, Producer, TopicPartition

from score_replay_v3 import NAMES, features


TOPIC = "txn.account-context.full.v2"
ALERT_TOPIC = "txn.alerts.v1"
GROUP = "fraudguard-live-v3-detector-v1"
MANIFEST = Path("/data/live_detector_cutover_v1.json")
MODEL = Path("/data/models/iforest_v3.joblib")


def make_alert_id(row):
    identity = (
        "iforest_v3",
        row["source"],
        row["customer_id"],
        row["item_id"],
        row["account_id"],
        row["transaction_id"],
        row["event_id"],
    )
    return hashlib.sha256(
        json.dumps(
            identity,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()[:24]


def make_alert(row, vector, score, threshold):
    return {
        "schema_version": 1,
        "event_type": "anomaly_candidate",
        "alert_id": make_alert_id(row),
        "model_version": "iforest_v3",
        "source": row["source"],
        "customer_id": row["customer_id"],
        "item_id": row["item_id"],
        "account_id": row["account_id"],
        "transaction_id": row["transaction_id"],
        "event_id": row["event_id"],
        "observed_at": row["observed_at"],
        "transaction_date": row["transaction_date"],
        "amount": row["amount"],
        "iso_currency_code": row["iso_currency_code"],
        "transaction_name": row["transaction_name"],
        "merchant_name": row["merchant_name"],
        "category_primary": row["category_primary"],
        "prior_count": row["prior_count"],
        "prior_mean": row["prior_mean"],
        "prior_matching_90d_count": (
            row["prior_matching_90d_count"]
        ),
        "score": score,
        "threshold": threshold,
        "features": dict(
            zip(NAMES, map(float, vector))
        ),
    }


def main():
    manifest = json.loads(
        MANIFEST.read_text(encoding="utf-8")
    )
    if manifest["topic"] != TOPIC:
        raise RuntimeError(
            "Detector manifest points to another topic"
        )

    bundle = joblib.load(MODEL)
    if (
        bundle["model_version"] != "iforest_v3"
        or tuple(bundle["feature_names"]) != NAMES
    ):
        raise RuntimeError(
            "Model does not match v3 feature order"
        )
    threshold = float(bundle["alert_threshold"])

    consumer = Consumer({
        "bootstrap.servers": os.environ[
            "KAFKA_BOOTSTRAP_SERVERS"
        ],
        "group.id": GROUP,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })
    producer = Producer({
        "bootstrap.servers": os.environ[
            "KAFKA_BOOTSTRAP_SERVERS"
        ],
        "acks": "all",
        "enable.idempotence": True,
    })

    try:
        initial = manifest["initial_offsets"]
        partitions = [
            TopicPartition(TOPIC, int(partition))
            for partition in initial
        ]
        committed = consumer.committed(
            partitions, timeout=10
        )

        offsets = {}
        for partition in committed:
            start = int(
                initial[str(partition.partition)]
            )
            if (
                partition.offset >= 0
                and partition.offset < start
            ):
                raise RuntimeError(
                    "Detector offset predates live cutover"
                )
            offsets[str(partition.partition)] = (
                partition.offset
                if partition.offset >= 0 else start
            )

        consumer.assign([
            TopicPartition(
                TOPIC, int(partition), offset
            )
            for partition, offset in offsets.items()
        ])
        print(
            "Detector starting offsets:",
            offsets,
            flush=True,
        )

        limit = int(
            os.environ.get("MAX_MESSAGES", "0")
        )
        dry_run = os.environ.get("DRY_RUN") == "1"
        required = os.environ.get("REQUIRE_EVENT_ID")
        if limit < 0:
            raise ValueError(
                "MAX_MESSAGES cannot be negative"
            )

        processed = 0
        while not limit or processed < limit:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(message.error())
            if message.value() is None:
                raise ValueError(
                    "Empty account-context message"
                )

            row = json.loads(message.value())
            if (
                required
                and row["event_id"] != required
            ):
                raise RuntimeError(
                    "Unexpected first detector event"
                )

            vector = features(row)
            if vector is None:
                print(
                    "Skipped short history:",
                    row["event_id"],
                )
            else:
                score = float(
                    bundle["model"].score_samples(
                        vector.reshape(1, -1)
                    )[0]
                )
                flagged = score <= threshold

                print("Event:", row["event_id"])
                print(
                    "Score:", score,
                    "threshold:", threshold,
                )
                print("Flagged:", flagged)

                if flagged and not dry_run:
                    alert = make_alert(
                        row, vector, score, threshold
                    )
                    receipts = []
                    errors = []

                    def on_delivery(
                        error, delivered_message
                    ):
                        if error:
                            errors.append(str(error))
                        else:
                            receipts.append((
                                delivered_message.partition(),
                                delivered_message.offset(),
                            ))

                    producer.produce(
                        ALERT_TOPIC,
                        key=alert["alert_id"].encode(
                            "utf-8"
                        ),
                        value=json.dumps(
                            alert,
                            allow_nan=False,
                        ).encode("utf-8"),
                        on_delivery=on_delivery,
                    )

                    if (
                        producer.flush(30)
                        or errors
                        or len(receipts) != 1
                    ):
                        raise RuntimeError(
                            f"Alert delivery failed: "
                            f"{errors}"
                        )

                    print(
                        "Alert published:",
                        alert["alert_id"],
                        receipts[0],
                    )

            if not dry_run:
                positions = consumer.commit(
                    message=message,
                    asynchronous=False,
                )
                if (
                    not positions
                    or any(
                        position.error
                        for position in positions
                    )
                ):
                    raise RuntimeError(
                        f"Detector offset commit failed: "
                        f"{positions}"
                    )
                print(
                    "Committed:",
                    message.partition(),
                    message.offset() + 1,
                )
            else:
                print(
                    "DRY_RUN: no Kafka offset committed; "
                    "no alert published"
                )

            processed += 1

        print(
            "Messages handled this run:",
            processed,
        )
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
