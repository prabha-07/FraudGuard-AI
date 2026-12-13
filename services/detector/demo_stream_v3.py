"""Publish fresh synthetic transactions and observe the live v3 path."""

import json
import os
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import joblib
from confluent_kafka import Consumer, Producer

from live_pipeline_probe_v1 import (
    ACCOUNT,
    ALERTS,
    CONTEXT,
    FEATURES,
    NORMALIZED,
    OUTPUTS,
    RAW,
    make_event,
    topic_ends,
)
from score_replay_v3 import features


AMOUNTS = (32.15, 82.60, 130.58, 500.00, 15000.00, 25000.00)
RECORD = Path("/data/demo_stream_v3_latest.json")
MODEL = Path("/data/models/iforest_v3.joblib")


def main():
    broker = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    bundle = joblib.load(MODEL)
    threshold = float(bundle["alert_threshold"])

    watcher = Consumer({
        "bootstrap.servers": broker,
        "group.id": f"fraudguard-demo-watch-{uuid.uuid4()}",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })
    producer = Producer({
        "bootstrap.servers": broker,
        "acks": "all",
        "enable.idempotence": True,
    })

    records = {}
    seen = {}
    expected_alerts = set()
    observed_alerts = set()

    try:
        # Start at the end of each output topic before publishing.
        positions = [
            position
            for topic in OUTPUTS
            for position in topic_ends(watcher, topic)
        ]
        watcher.assign(positions)

        # These event times are already in the past, and increase in order.
        start = datetime.now(timezone.utc) - timedelta(seconds=25)

        print(f"Account: {ACCOUNT}", flush=True)
        print(f"V3 alert threshold: {threshold:.6f}", flush=True)
        print("Publishing six new transactions:", flush=True)

        for index, amount in enumerate(AMOUNTS):
            event_time = start + timedelta(seconds=index * 3)
            event = make_event(amount, event_time)
            event_id = event["event_id"]

            # Distinguish this presentation batch in the transaction name.
            event["transaction"]["name"] = "FRAUDGUARD LIVE DEMO"

            receipts = []

            def delivered(error, message, eid=event_id):
                receipts.append({
                    "event_id": eid,
                    "error": str(error) if error else None,
                    "partition": message.partition(),
                    "offset": message.offset(),
                })

            producer.produce(
                RAW,
                key=ACCOUNT.encode("utf-8"),
                value=json.dumps(event).encode("utf-8"),
                on_delivery=delivered,
            )

            if producer.flush(20) or len(receipts) != 1:
                raise RuntimeError(f"Raw delivery incomplete: {event_id}")
            if receipts[0]["error"]:
                raise RuntimeError(receipts[0]["error"])

            records[event_id] = {
                "event_id": event_id,
                "transaction_id": event["transaction"]["transaction_id"],
                "amount": amount,
                "observed_at": event["observed_at"],
                "raw_partition": receipts[0]["partition"],
                "raw_offset": receipts[0]["offset"],
                "score": None,
                "flagged": None,
                "alert_id": None,
            }
            seen[event_id] = set()

            print(
                f"RAW  ${amount:,.2f}  {event_id}  "
                f"partition={receipts[0]['partition']} "
                f"offset={receipts[0]['offset']}",
                flush=True,
            )

        RECORD.write_text(
            json.dumps(list(records.values()), indent=2) + "\n"
        )
        print(f"\nBatch record: {RECORD}", flush=True)
        print("Watching downstream Kafka topics...\n", flush=True)

        deadline = time.monotonic() + 300

        while time.monotonic() < deadline:
            message = watcher.poll(1)

            if message is None:
                continue
            if message.error():
                raise RuntimeError(message.error())
            if message.value() is None:
                continue

            row = json.loads(message.value())
            event_id = row.get("event_id")

            if event_id not in records:
                continue

            topic = message.topic()

            if topic in seen[event_id]:
                continue
            seen[event_id].add(topic)

            amount = records[event_id]["amount"]

            if topic == NORMALIZED:
                print(
                    f"NORMALIZED  ${amount:,.2f}  {event_id}",
                    flush=True,
                )

            elif topic == FEATURES:
                print(
                    f"FEATURES    ${amount:,.2f}  "
                    f"posted_outflow={row.get('is_posted_outflow')}  "
                    f"{event_id}",
                    flush=True,
                )

            elif topic == CONTEXT:
                vector = features(row)
                if vector is None:
                    raise RuntimeError(
                        f"Insufficient model context for {event_id}"
                    )

                score = float(
                    bundle["model"].score_samples(
                        vector.reshape(1, -1)
                    )[0]
                )
                flagged = score <= threshold

                records[event_id]["score"] = score
                records[event_id]["flagged"] = flagged

                if flagged:
                    expected_alerts.add(event_id)

                print(
                    f"CONTEXT     ${amount:,.2f}  "
                    f"prior_count={row['prior_count']}  "
                    f"score={score:.6f}  flagged={flagged}  "
                    f"{event_id}",
                    flush=True,
                )

            elif topic == ALERTS:
                records[event_id]["alert_id"] = row["alert_id"]
                observed_alerts.add(event_id)

                print(
                    f"ALERT       ${amount:,.2f}  "
                    f"alert_id={row['alert_id']}  "
                    f"{event_id}",
                    flush=True,
                )

            output_topics = {NORMALIZED, FEATURES, CONTEXT}
            all_scored = all(
                output_topics <= seen[eid]
                for eid in records
            )

            if all_scored and expected_alerts <= observed_alerts:
                break

        RECORD.write_text(
            json.dumps(list(records.values()), indent=2) + "\n"
        )

        print("\nDemo results:", flush=True)
        for row in records.values():
            score = row["score"]
            score_text = (
                f"{score:.6f}" if score is not None else "NOT OBSERVED"
            )
            print(
                f"${row['amount']:>9,.2f}  "
                f"score={score_text}  "
                f"flagged={row['flagged']}  "
                f"alert_id={row['alert_id']}",
                flush=True,
            )

        print(f"\nSaved: {RECORD}", flush=True)
        print("Observer Kafka offsets committed: 0", flush=True)

        if not all_scored or not expected_alerts <= observed_alerts:
            raise RuntimeError(
                "Not every expected stage appeared within five minutes. "
                "Check the service logs and saved batch record."
            )

    finally:
        watcher.close()


if __name__ == "__main__":
    main()
