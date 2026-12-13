"""Send one synthetic event and verify both shadow Flink outputs."""

import json
import os
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Consumer, Producer, TopicPartition


BROKER = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
RAW_TOPIC = "txn.synthetic.full.v1"
NORMALIZED_TOPIC = "txn.normalized.shadow.v1"
FEATURES_TOPIC = "txn.features.shadow.v1"
OUTPUT_TOPICS = (NORMALIZED_TOPIC, FEATURES_TOPIC)


def end_offsets(consumer, topic):
    metadata = consumer.list_topics(topic, timeout=10)
    topic_metadata = metadata.topics[topic]
    if topic_metadata.error:
        raise RuntimeError(f"{topic}: {topic_metadata.error}")

    offsets = {}
    for partition in topic_metadata.partitions:
        _, high = consumer.get_watermark_offsets(
            TopicPartition(topic, partition),
            timeout=10,
            cached=False,
        )
        offsets[partition] = high
    return offsets


def main():
    consumer = Consumer({
        "bootstrap.servers": BROKER,
        "group.id": f"fraudguard-shadow-probe-{uuid.uuid4()}",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })

    try:
        # Wait for historical backfill before measuring a new event.
        deadline = time.monotonic() + 180
        while True:
            raw_count = sum(end_offsets(consumer, RAW_TOPIC).values())
            output_counts = {
                topic: sum(end_offsets(consumer, topic).values())
                for topic in OUTPUT_TOPICS
            }
            print(
                f"Topic positions: raw={raw_count}, "
                f"normalized={output_counts[NORMALIZED_TOPIC]}, "
                f"features={output_counts[FEATURES_TOPIC]}",
                flush=True,
            )

            if all(count >= raw_count for count in output_counts.values()):
                break
            if time.monotonic() >= deadline:
                raise RuntimeError(
                    "Shadow backfill has not caught up; no probe was published"
                )
            time.sleep(10)

        # Start reading at each output partition's current end.
        positions = [
            TopicPartition(topic, partition, offset)
            for topic in OUTPUT_TOPICS
            for partition, offset in end_offsets(consumer, topic).items()
        ]
        consumer.assign(positions)

        now = datetime.now(timezone.utc)
        probe_id = "shadow_probe_" + uuid.uuid4().hex
        event = {
            "schema_version": 1,
            "source": "synthetic",
            "customer_id": "sim_customer_0001",
            "item_id": "sim_item_0001_1",
            "event_id": probe_id + ":added",
            "observed_at": now.isoformat(timespec="seconds"),
            "change_type": "added",
            "transaction": {
                "transaction_id": probe_id,
                "account_id": "sim_acct_0001_1_1",
                "authorized_date": now.date().isoformat(),
                "date": now.date().isoformat(),
                "amount": 23.45,
                "pending": False,
                "pending_transaction_id": None,
                "name": "SHADOW PROBE PURCHASE",
                "merchant_name": "Shadow Probe Market",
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

        delivery_errors = []
        producer = Producer({
            "bootstrap.servers": BROKER,
            "acks": "all",
        })
        producer.produce(
            RAW_TOPIC,
            key=event["transaction"]["account_id"],
            value=json.dumps(event).encode("utf-8"),
            on_delivery=lambda error, _: (
                delivery_errors.append(error) if error else None
            ),
        )
        if producer.flush(20) or delivery_errors:
            raise RuntimeError(
                f"Probe delivery failed: {delivery_errors}"
            )

        print(f"Published one raw event: {event['event_id']}", flush=True)

        seen = set()
        deadline = time.monotonic() + 120
        while seen != set(OUTPUT_TOPICS) and time.monotonic() < deadline:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(message.error())
            if message.value() is None:
                continue

            row = json.loads(message.value())
            if row.get("event_id") != event["event_id"]:
                continue

            if (
                message.topic() == FEATURES_TOPIC
                and row.get("is_posted_outflow") is not True
            ):
                raise ValueError("Probe arrived with incorrect features")

            seen.add(message.topic())
            print(f"Observed matching event in {message.topic()}", flush=True)

        if seen != set(OUTPUT_TOPICS):
            raise RuntimeError(
                f"Probe missing from {set(OUTPUT_TOPICS) - seen}"
            )

        print("Live shadow path passed.")
        print("Probe consumer offsets committed: 0; alerts published: 0")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
