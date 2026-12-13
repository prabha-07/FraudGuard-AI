"""Durably stage live Kafka features in Redis for event-time processing."""

import json
import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import redis
from confluent_kafka import Consumer, TopicPartition


TOPIC = "txn.features.full.v3"
CURRENT = "fg:v3:account-context:current"
CUTOVER = Path("/data/live_v3_cutover_offsets.json")

RENEW_LOCK = """
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('expire', KEYS[1], 60)
end
return 0
"""

RELEASE_LOCK = """
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('del', KEYS[1])
end
return 0
"""


def main():
    cutover = json.loads(CUTOVER.read_text(encoding="utf-8"))
    store = redis.Redis(
        host=os.environ["REDIS_HOST"],
        port=6379,
        decode_responses=True,
        socket_connect_timeout=5,
        socket_timeout=10,
    )
    namespace = store.get(CURRENT)
    if not namespace:
        raise RuntimeError("Redis account-state bootstrap is missing")

    metadata = json.loads(store.get(namespace + ":metadata"))
    starting = metadata["feature_start_offsets"]
    if starting != cutover["features_before"]:
        raise RuntimeError("Redis bootstrap and Kafka cutover disagree")

    next_offsets_key = namespace + ":feature-next-offsets"
    pending_key = namespace + ":pending-by-time"
    payload_key = namespace + ":pending-payload"
    lock_key = namespace + ":ingest-lock"
    token = uuid.uuid4().hex

    if not store.set(lock_key, token, nx=True, ex=60):
        raise RuntimeError("Another context ingester holds the Redis lock")

    consumer = None
    try:
        # Initialize once. On a later run, retain the offsets advanced
        # together with messages staged in Redis.
        for partition, offset in starting.items():
            store.hsetnx(next_offsets_key, partition, offset)

        saved = {
            partition: int(offset)
            for partition, offset in store.hgetall(next_offsets_key).items()
        }
        if set(saved) != set(starting):
            raise RuntimeError("Saved Kafka partitions differ from cutover")

        consumer = Consumer({
            "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            "group.id": f"fraudguard-context-ingest-{uuid.uuid4()}",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
        })

        topic_info = consumer.list_topics(TOPIC, timeout=10).topics[TOPIC]
        if topic_info.error:
            raise RuntimeError(topic_info.error)
        if {str(p) for p in topic_info.partitions} != set(saved):
            raise RuntimeError("Kafka partitions differ from saved offsets")

        consumer.assign([
            TopicPartition(TOPIC, int(partition), offset)
            for partition, offset in saved.items()
        ])

        print("Reading:", TOPIC, flush=True)
        print("Redis namespace:", namespace, flush=True)
        print("Starting offsets:", saved, flush=True)

        limit = int(os.environ.get("MAX_MESSAGES", "0"))
        if limit < 0:
            raise ValueError("MAX_MESSAGES cannot be negative")

        staged = 0
        while limit == 0 or staged < limit:
            if not store.eval(RENEW_LOCK, 1, lock_key, token):
                raise RuntimeError("Lost the Redis ingester lock")

            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(message.error())
            if message.value() is None:
                raise ValueError("Unexpected empty feature message")

            partition = str(message.partition())
            offset = message.offset()
            expected = int(store.hget(next_offsets_key, partition))

            if offset < expected:
                continue
            if offset != expected:
                raise RuntimeError(
                    f"Gap on partition {partition}: "
                    f"expected {expected}, received {offset}"
                )

            row = json.loads(message.value())
            if not row.get("event_id") or not row.get("observed_at"):
                raise ValueError("Feature event lacks identity or time")

            observed = datetime.fromisoformat(row["observed_at"])
            if observed.tzinfo is None:
                raise ValueError("Feature observed_at has no timezone")

            member = f"{partition}:{offset}"
            utc_observed = observed.astimezone(timezone.utc)
            elapsed = utc_observed - datetime(1970, 1, 1, tzinfo=timezone.utc)
            event_time_us = (elapsed.days * 86_400_000_000 + elapsed.seconds * 1_000_000 + elapsed.microseconds)

            # The queued event and its next offset become visible together.
            transaction = store.pipeline(transaction=True)
            transaction.hset(
                payload_key, member, message.value()
            )
            transaction.zadd(
                pending_key, {member: event_time_us}
            )
            transaction.hset(
                next_offsets_key, partition, offset + 1
            )
            transaction.execute()

            staged += 1
            print(
                f"Staged {row['event_id']} "
                f"from partition={partition}, offset={offset}",
                flush=True,
            )

        print("Messages staged this run:", staged)
        print("Pending events in Redis:", store.zcard(pending_key))
        print("Next offsets:", store.hgetall(next_offsets_key))
        print("Kafka offsets committed: 0; context published: 0")
    finally:
        if consumer is not None:
            consumer.close()
        store.eval(RELEASE_LOCK, 1, lock_key, token)


if __name__ == "__main__":
    main()
