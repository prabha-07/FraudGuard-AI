"""Publish one model-selected raw event and trace the live pipeline."""

import argparse
import json
import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import joblib
from confluent_kafka import Consumer, Producer, TopicPartition

from score_replay_v3 import NAMES, features


RAW = "txn.synthetic.full.v1"
NORMALIZED = "txn.normalized.full.v3"
FEATURES = "txn.features.full.v3"
CONTEXT = "txn.account-context.full.v2"
ALERTS = "txn.alerts.v1"
OUTPUTS = (NORMALIZED, FEATURES, CONTEXT, ALERTS)

MODEL = Path("/data/models/iforest_v3.joblib")
RECORD = Path("/data/live_pipeline_probe_v1.json")
ACCOUNT = "sim_acct_0001_1_1"


def topic_ends(consumer, topic):
    metadata = consumer.list_topics(topic, timeout=10)
    info = metadata.topics[topic]
    if info.error:
        raise RuntimeError(f"{topic}: {info.error}")

    ends = []
    for partition in info.partitions:
        _, high = consumer.get_watermark_offsets(
            TopicPartition(topic, partition),
            timeout=10,
            cached=False,
        )
        ends.append(TopicPartition(topic, partition, high))
    return ends


def candidate_scores(bundle, transaction_date):
    # The previous live probe added one posted $23.45 transaction.
    previous_count = 139
    previous_mean = 183.35410071942448
    current_count = previous_count + 1
    current_mean = (
        previous_count * previous_mean + 15000.0
    ) / current_count

    base = {
        "customer_id": "sim_customer_0001",
        "item_id": "sim_item_0001_1",
        "account_id": ACCOUNT,
        "transaction_id": "candidate-only",
        "transaction_date": transaction_date,
        "prior_count": current_count,
        "prior_mean": current_mean,
        "prior_7d_count": 2,
        "merchant_is_new": True,
        "merchant_unknown": False,
        "prior_matching_90d_count": 0,
        "prior_matching_90d_mean": None,
    }

    results = []
    for amount in (
        1.0, 3.0, 10.0, 23.45, 100.0, 500.0,
        1000.0, 3000.0, 7500.0, 15000.0, 25000.0,
    ):
        row = dict(base, amount=amount)
        vector = features(row)
        score = float(
            bundle["model"].score_samples(
                vector.reshape(1, -1)
            )[0]
        )
        results.append((score, amount))

    return sorted(results)


def make_event(amount, now):
    transaction_id = "live_v3_probe_" + uuid.uuid4().hex
    return {
        "schema_version": 1,
        "source": "synthetic",
        "customer_id": "sim_customer_0001",
        "item_id": "sim_item_0001_1",
        "event_id": transaction_id + ":added",
        "observed_at": now.isoformat(timespec="seconds"),
        "change_type": "added",
        "transaction": {
            "transaction_id": transaction_id,
            "account_id": ACCOUNT,
            "authorized_date": now.date().isoformat(),
            "date": now.date().isoformat(),
            "amount": amount,
            "pending": False,
            "pending_transaction_id": None,
            "name": "LIVE V3 PROBE PURCHASE",
            "merchant_name": "Live Probe Market " + transaction_id[-8:],
            "payment_channel": "online",
            "iso_currency_code": "USD",
            "personal_finance_category": {
                "primary": "FOOD_AND_DRINK",
                "detailed": None,
                "confidence_level": "LOW",
                "version": "v2",
            },
        },
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--publish", action="store_true")
    args = parser.parse_args()

    bundle = joblib.load(MODEL)
    if (
        bundle["model_version"] != "iforest_v3"
        or tuple(bundle["feature_names"]) != NAMES
    ):
        raise RuntimeError("Saved model does not match v3 features")

    threshold = float(bundle["alert_threshold"])
    now = datetime.now(timezone.utc)
    ranked = candidate_scores(bundle, now.date().isoformat())

    print("Threshold:", threshold, flush=True)
    print("Estimated candidate scores (lowest first):", flush=True)
    for score, amount in ranked:
        print(
            f"  amount={amount:.2f} score={score:.6f} "
            f"flagged={score <= threshold}",
            flush=True,
        )

    best_score, amount = ranked[0]
    if best_score > threshold:
        print(
            "No candidate crossed the threshold. "
            "No raw event published.",
            flush=True,
        )
        return

    if not args.publish:
        print(
            f"Preview only. Best candidate: ${amount:.2f}; "
            "no raw event published.",
            flush=True,
        )
        return

    broker = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    consumer = Consumer({
        "bootstrap.servers": broker,
        "group.id": f"fraudguard-live-probe-{uuid.uuid4()}",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })

    try:
        # Begin watching each output at its end BEFORE publishing.
        positions = [
            position
            for topic in OUTPUTS
            for position in topic_ends(consumer, topic)
        ]
        consumer.assign(positions)

        event = make_event(amount, now)
        event_id = event["event_id"]
        receipts = []
        producer = Producer({
            "bootstrap.servers": broker,
            "acks": "all",
            "enable.idempotence": True,
        })

        def on_delivery(error, message):
            receipts.append((
                str(error) if error else None,
                message.partition(),
                message.offset(),
            ))

        producer.produce(
            RAW,
            key=ACCOUNT.encode("utf-8"),
            value=json.dumps(event).encode("utf-8"),
            on_delivery=on_delivery,
        )
        remaining = producer.flush(20)
        if remaining or len(receipts) != 1 or receipts[0][0]:
            raise RuntimeError(
                f"Raw event delivery failed: {receipts}"
            )

        RECORD.write_text(
            json.dumps({
                "event_id": event_id,
                "transaction_id": event["transaction"]["transaction_id"],
                "amount": amount,
                "predicted_score": best_score,
                "threshold": threshold,
                "raw_partition": receipts[0][1],
                "raw_offset": receipts[0][2],
            }, indent=2) + "\n",
            encoding="utf-8",
        )

        print(
            f"Published raw event: {event_id}; "
            f"partition={receipts[0][1]} "
            f"offset={receipts[0][2]}",
            flush=True,
        )

        seen = set()
        actual_flagged = None
        deadline = time.monotonic() + 180

        while time.monotonic() < deadline:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(message.error())
            if message.value() is None:
                continue

            row = json.loads(message.value())
            if row.get("event_id") != event_id:
                continue

            topic = message.topic()
            seen.add(topic)
            print(
                f"Observed {topic}: partition={message.partition()} "
                f"offset={message.offset()}",
                flush=True,
            )

            if topic == FEATURES:
                if row.get("is_posted_outflow") is not True:
                    raise RuntimeError(
                        "Probe has incorrect posted-outflow feature"
                    )

            if topic == CONTEXT:
                vector = features(row)
                if vector is None:
                    raise RuntimeError(
                        "Unexpectedly insufficient account history"
                    )
                actual_score = float(
                    bundle["model"].score_samples(
                        vector.reshape(1, -1)
                    )[0]
                )
                actual_flagged = actual_score <= threshold
                print(
                    f"Actual context: prior_count={row['prior_count']} "
                    f"prior_mean={row['prior_mean']} "
                    f"prior_7d_count={row['prior_7d_count']} "
                    f"merchant_is_new={row['merchant_is_new']}",
                    flush=True,
                )
                print(
                    f"Actual score={actual_score}; "
                    f"flagged={actual_flagged}",
                    flush=True,
                )

            if topic == ALERTS:
                if message.key().decode("utf-8") != row["alert_id"]:
                    raise RuntimeError("Alert Kafka key does not match ID")
                print(
                    f"Alert ID: {row['alert_id']}",
                    flush=True,
                )

            required = {NORMALIZED, FEATURES, CONTEXT}
            if actual_flagged:
                required.add(ALERTS)
            if actual_flagged is not None and required <= seen:
                print(
                    "Live path verified for this event.",
                    flush=True,
                )
                print(
                    "Probe consumer Kafka offsets committed: 0",
                    flush=True,
                )
                return

        raise RuntimeError(
            f"Timed out; observed={sorted(seen)}, "
            f"actual_flagged={actual_flagged}"
        )
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
