"""Publish Redis account-context outbox entries to Kafka."""

import json
import os
import time
import uuid

import redis
from confluent_kafka import Producer


TOPIC = "txn.account-context.full.v2"
CURRENT = "fg:v3:account-context:current"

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


def compact(value):
    return json.dumps(value, separators=(",", ":"), allow_nan=False)


def kafka_key(row):
    return compact({
        "source": row["source"],
        "customer_id": row["customer_id"],
        "item_id": row["item_id"],
        "transaction_id": row["transaction_id"],
    }).encode("utf-8")


def main():
    store = redis.Redis(
        host=os.environ["REDIS_HOST"],
        port=6379,
        decode_responses=True,
        socket_connect_timeout=5,
        socket_timeout=10,
    )
    namespace = store.get(CURRENT)
    if not namespace:
        raise RuntimeError("Redis account context is missing")

    outbox_key = namespace + ":context-outbox"
    published_key = namespace + ":context-published"
    lock_key = namespace + ":publish-lock"
    token = uuid.uuid4().hex

    if not store.set(lock_key, token, nx=True, ex=60):
        raise RuntimeError("Another context publisher is running")

    producer = Producer({
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "acks": "all",
        "enable.idempotence": True,
    })

    try:
        limit = int(os.environ.get("MAX_MESSAGES", "0"))
        if limit < 0:
            raise ValueError("MAX_MESSAGES cannot be negative")

        sent = 0
        while limit == 0 or sent < limit:
            if not store.eval(RENEW_LOCK, 1, lock_key, token):
                raise RuntimeError("Lost the context publisher lock")

            entry = next(
                store.hscan_iter(outbox_key, count=20),
                None,
            )
            if entry is None:
                if limit:
                    raise RuntimeError(
                        "Outbox is empty before MAX_MESSAGES was reached"
                    )
                time.sleep(1)
                continue

            event_id, payload = entry
            row = json.loads(payload)

            if (
                row.get("schema_version") != 2
                or row.get("event_id") != event_id
            ):
                raise ValueError(
                    f"Invalid context outbox entry: {event_id}"
                )

            # This covers a record left in the outbox after a
            # previously completed Redis acknowledgement.
            if store.hexists(published_key, event_id):
                store.hdel(outbox_key, event_id)
                continue

            errors = []
            receipts = []

            def on_delivery(error, message):
                if error is not None:
                    errors.append(str(error))
                else:
                    receipts.append({
                        "topic": message.topic(),
                        "partition": message.partition(),
                        "offset": message.offset(),
                    })

            producer.produce(
                TOPIC,
                key=kafka_key(row),
                value=payload.encode("utf-8"),
                on_delivery=on_delivery,
            )

            remaining = producer.flush(30)
            if remaining or errors or len(receipts) != 1:
                raise RuntimeError(
                    f"Context delivery not confirmed: "
                    f"remaining={remaining}, errors={errors}, "
                    f"receipts={receipts}"
                )

            # Remove only after Kafka confirms delivery. Record the
            # Kafka position and outbox removal together in Redis.
            transaction = store.pipeline(transaction=True)
            transaction.hset(
                published_key,
                event_id,
                compact(receipts[0]),
            )
            transaction.hdel(outbox_key, event_id)
            transaction.execute()

            sent += 1
            print(
                f"Published {event_id}: {receipts[0]}",
                flush=True,
            )

        print("Published this run:", sent)
        print("Remaining outbox entries:", store.hlen(outbox_key))
    finally:
        store.eval(RELEASE_LOCK, 1, lock_key, token)


if __name__ == "__main__":
    main()
