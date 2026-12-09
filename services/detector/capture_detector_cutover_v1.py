"""Capture detector start offsets, including the known live probe."""

import json
import os
import uuid
from pathlib import Path

import redis
from confluent_kafka import Consumer, TopicPartition


TOPIC = "txn.account-context.full.v2"
CURRENT = "fg:v3:account-context:current"
OUTPUT = Path("/data/live_detector_cutover_v1.json")


def main():
    store = redis.Redis(
        host=os.environ["REDIS_HOST"],
        decode_responses=True,
    )
    namespace = store.get(CURRENT)
    if not namespace:
        raise RuntimeError("Redis account context is missing")

    metadata = json.loads(store.get(namespace + ":metadata"))
    probe = metadata["probe_event_id"]
    receipt_raw = store.hget(
        namespace + ":context-published",
        probe,
    )
    if not receipt_raw:
        raise RuntimeError(
            "Redis has no Kafka receipt for the live probe"
        )

    receipt = json.loads(receipt_raw)
    if receipt["topic"] != TOPIC:
        raise ValueError(
            f"Probe was published to {receipt['topic']}"
        )

    consumer = Consumer({
        "bootstrap.servers": os.environ[
            "KAFKA_BOOTSTRAP_SERVERS"
        ],
        "group.id": (
            f"fraudguard-detector-cutover-{uuid.uuid4()}"
        ),
        "enable.auto.commit": False,
    })

    try:
        details = consumer.list_topics(
            TOPIC, timeout=10
        ).topics[TOPIC]
        if details.error:
            raise RuntimeError(details.error)

        ends = {}
        for partition in sorted(details.partitions):
            low, high = consumer.get_watermark_offsets(
                TopicPartition(TOPIC, partition),
                timeout=10,
                cached=False,
            )
            if low:
                raise RuntimeError(
                    f"Partition {partition} starts at {low}"
                )
            ends[str(partition)] = high

        if sum(ends.values()) < (
            metadata["historical_context_rows"] + 1
        ):
            raise RuntimeError(
                "Context topic is missing the probe"
            )

        partition = int(receipt["partition"])
        offset = int(receipt["offset"])
        if not 0 <= offset < ends[str(partition)]:
            raise RuntimeError(
                "Probe offset is outside the context topic"
            )

        consumer.assign([
            TopicPartition(TOPIC, partition, offset)
        ])
        message = consumer.poll(15)
        if (
            message is None
            or message.error()
            or message.offset() != offset
        ):
            raise RuntimeError(
                "Could not read the published probe"
            )
        if (
            json.loads(message.value())["event_id"]
            != probe
        ):
            raise RuntimeError(
                "Kafka probe does not match Redis receipt"
            )

        starts = dict(ends)
        starts[str(partition)] = offset
        manifest = {
            "topic": TOPIC,
            "initial_offsets": starts,
            "probe_event_id": probe,
        }
        OUTPUT.write_text(
            json.dumps(manifest, indent=2) + "\n",
            encoding="utf-8",
        )

        print("Detector initial offsets:", starts)
        print("Probe event:", probe)
        print("Saved:", OUTPUT)
        print("Kafka offsets committed: 0")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
