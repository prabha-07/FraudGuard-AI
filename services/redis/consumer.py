import json
import os

import redis
from confluent_kafka import Consumer


store = redis.Redis(
    host=os.environ["REDIS_HOST"],
    port=6379,
    socket_connect_timeout=5,
    socket_timeout=5,
)

consumer = Consumer(
    {
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "group.id": "fraudguard-redis-features",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    }
)

consumer.subscribe(["txn.features"])
processed = 0

print("Reading txn.features and updating Redis.", flush=True)

try:
    while True:
        message = consumer.poll(1.0)

        if message is None:
            continue

        if message.error():
            raise RuntimeError(message.error())

        identity = json.loads(message.key())
        fields = ("customer_id", "item_id", "transaction_id")

        redis_key = "txn:feature:" + ":".join(
            identity[field] for field in fields
        )

        if message.value() is None:
            store.delete(redis_key)
        else:
            features = json.loads(message.value())

            if any(features.get(field) != identity[field] for field in fields):
                raise ValueError("Kafka key and feature identity do not match")

            store.set(redis_key, message.value())

        committed = consumer.commit(message=message, asynchronous=False)

        for partition in committed:
            if partition.error:
                raise RuntimeError(partition.error)

        processed += 1
        if processed == 1 or processed % 100 == 0:
            print(f"Applied {processed} message(s) to Redis.", flush=True)
finally:
    consumer.close()
