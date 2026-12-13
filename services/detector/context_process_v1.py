"""Apply staged features in event-time groups and stage account context."""

import json
import os
import time
import uuid
from datetime import datetime
from pathlib import Path

import redis
from confluent_kafka import Consumer, TopicPartition

from context_parity_v3 import (
    calculate,
    cleaned,
    identity,
    posted_outflow,
    scope,
)
from preview_live_v3 import as_original_event


TOPIC = "txn.features.full.v3"
CURRENT = "fg:v3:account-context:current"
HISTORY_FILE = Path("/data/synthetic/v2/events.jsonl")

RENEW_LOCK = """
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('expire', KEYS[1], 120)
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


def history_end():
    last = None
    with HISTORY_FILE.open(encoding="utf-8") as source:
        for line in source:
            last = json.loads(line)["observed_at"]
    if last is None:
        raise RuntimeError("Historical events file is empty")
    return datetime.fromisoformat(last)


def caught_up(consumer, store, namespace):
    positions = store.hgetall(namespace + ":feature-next-offsets")
    for partition, offset in positions.items():
        _, high = consumer.get_watermark_offsets(
            TopicPartition(TOPIC, int(partition)),
            timeout=10,
            cached=False,
        )
        if int(offset) < high:
            return False
    return True


def context_row(row, values):
    return {
        "schema_version": 2,
        "source": row["source"],
        "customer_id": row["customer_id"],
        "item_id": row["item_id"],
        "account_id": row["account_id"],
        "transaction_id": row["transaction_id"],
        "event_id": row["event_id"],
        "observed_at": row["observed_at"],
        "transaction_date": row["transaction_date"],
        "iso_currency_code": row["iso_currency_code"],
        "amount": row["amount"],
        "transaction_name": row["transaction_name"],
        "merchant_name": row["merchant_name"],
        "category_primary": row["category_primary"],
        "log_abs_amount": row["log_abs_amount"],
        "transaction_weekday": row["transaction_weekday"],
        **values,
    }


def process_time_group(store, namespace, members, historical_end):
    pending_key = namespace + ":pending-by-time"
    payload_key = namespace + ":pending-payload"
    first_key = namespace + ":first-posted-at"
    scope_key = namespace + ":transaction-scope"
    last_key = namespace + ":last-observed-at"
    seen_key = namespace + ":processed-event-id"
    outbox_key = namespace + ":context-outbox"

    at = None
    records = []

    for member in members:
        payload = store.hget(payload_key, member)
        if payload is None:
            raise RuntimeError(f"Missing staged Kafka payload: {member}")

        row = json.loads(payload)
        event = as_original_event(row)
        event_at = datetime.fromisoformat(row["observed_at"])
        if event_at.tzinfo is None:
            raise ValueError(f"No timezone on {row['event_id']}")

        if at is None:
            at = event_at
        elif event_at != at:
            raise RuntimeError(
                "Distinct timestamps share a Redis millisecond"
            )

        records.append((member, row, event))

    if at <= historical_end:
        raise RuntimeError(
            "New feature event is older than the Redis bootstrap"
        )

    # Within a timestamp, follow Kafka partition and offset order.
    records.sort(
        key=lambda item: tuple(map(int, item[0].split(":")))
    )
    active_cache = {}

    def history(account_scope):
        if account_scope not in active_cache:
            key = namespace + ":active:" + compact(account_scope)
            data = json.loads(store.get(key) or "{}")
            for value in data.values():
                value["first_posted_at"] = datetime.fromisoformat(
                    value["first_posted_at"]
                )
            active_cache[account_scope] = data
        return active_cache[account_scope]

    actions = []
    contexts = []
    unique_in_group = set()
    candidate_identities = set()
    last_scopes = set()

    # Calculate every first posting against the state before this time.
    for member, row, event in records:
        event_id = row["event_id"]
        if (
            event_id in unique_in_group
            or store.hexists(seen_key, event_id)
        ):
            continue

        unique_in_group.add(event_id)
        ident = identity(event)
        ident_field = compact(ident)
        new_scope = scope(event)

        if (
            event["change_type"] in ("added", "modified")
            and new_scope is None
        ):
            raise ValueError(
                f"Active event lacks account or currency: {event_id}"
            )

        old_scope_raw = store.hget(scope_key, ident_field)
        old_scope = (
            tuple(json.loads(old_scope_raw))
            if old_scope_raw else None
        )

        for account_scope in (old_scope, new_scope):
            if account_scope is None:
                continue

            last_raw = store.hget(
                last_key, compact(account_scope)
            )
            if (
                last_raw
                and at <= datetime.fromisoformat(last_raw)
            ):
                raise RuntimeError(
                    f"Late event for {account_scope}: {event_id}; "
                    "account state was not changed"
                )
            last_scopes.add(account_scope)

        first_raw = store.hget(first_key, ident_field)

        if (
            posted_outflow(event)
            and new_scope is not None
            and not first_raw
            and ident not in candidate_identities
        ):
            values = calculate(
                event, at, history(new_scope)
            )
            contexts.append(context_row(row, values))
            candidate_identities.add(ident)

        actions.append((
            event, ident, ident_field,
            new_scope, old_scope, first_raw,
        ))

    # Apply changes only after all contexts at this time are calculated.
    scope_updates = {}
    first_updates = {}

    for (
        event, ident, ident_field,
        new_scope, old_scope, first_raw,
    ) in actions:
        transaction = event["transaction"]
        transaction_id = ident[3]

        if old_scope is not None:
            history(old_scope).pop(transaction_id, None)

        if event["change_type"] == "removed":
            scope_updates[ident_field] = None
            continue

        if new_scope is not None:
            scope_updates[ident_field] = new_scope

        if not posted_outflow(event) or new_scope is None:
            continue

        first_at = (
            datetime.fromisoformat(first_raw)
            if first_raw else at
        )
        if not first_raw:
            first_updates[ident_field] = first_at.isoformat()

        history(new_scope)[transaction_id] = {
            "amount": float(transaction["amount"]),
            "first_posted_at": first_at,
            "merchant": cleaned(
                transaction.get("merchant_name")
            ),
            "description": cleaned(
                transaction.get("name")
            ),
            "category": (
                (transaction.get("personal_finance_category") or {})
                .get("primary")
            ),
        }

    # Account state, processed event IDs, outbox, and queue removal
    # become visible in one Redis transaction.
    transaction = store.pipeline(transaction=True)

    for account_scope, state in active_cache.items():
        serialized = {
            transaction_id: {
                **value,
                "first_posted_at": (
                    value["first_posted_at"].isoformat()
                ),
            }
            for transaction_id, value in state.items()
        }
        transaction.set(
            namespace + ":active:" + compact(account_scope),
            compact(serialized),
        )

    for ident_field, account_scope in scope_updates.items():
        if account_scope is None:
            transaction.hdel(scope_key, ident_field)
        else:
            transaction.hset(
                scope_key, ident_field, compact(account_scope)
            )

    for ident_field, timestamp in first_updates.items():
        transaction.hset(first_key, ident_field, timestamp)

    for account_scope in last_scopes:
        transaction.hset(
            last_key,
            compact(account_scope),
            at.isoformat(),
        )

    for _, row, _ in records:
        transaction.hset(
            seen_key, row["event_id"], at.isoformat()
        )

    for row in contexts:
        transaction.hset(
            outbox_key, row["event_id"], compact(row)
        )

    transaction.zrem(pending_key, *members)
    transaction.hdel(payload_key, *members)
    transaction.execute()

    return len(contexts)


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
        raise RuntimeError(
            "No Redis account history bootstrap"
        )

    token = uuid.uuid4().hex
    lock_key = namespace + ":process-lock"
    if not store.set(lock_key, token, nx=True, ex=120):
        raise RuntimeError(
            "Another account context processor is running"
        )

    consumer = None
    try:
        historical_end = history_end()
        consumer = Consumer({
            "bootstrap.servers": os.environ[
                "KAFKA_BOOTSTRAP_SERVERS"
            ],
            "group.id": (
                f"fraudguard-context-position-{uuid.uuid4()}"
            ),
            "enable.auto.commit": False,
        })

        grace = int(
            os.environ.get("CONTEXT_GRACE_SECONDS", "5")
        )
        limit = int(os.environ.get("MAX_GROUPS", "0"))
        if grace < 1 or limit < 0:
            raise ValueError(
                "Grace must be positive; "
                "MAX_GROUPS nonnegative"
            )

        groups = 0
        pending_key = namespace + ":pending-by-time"

        while not limit or groups < limit:
            if not store.eval(
                RENEW_LOCK, 1, lock_key, token
            ):
                raise RuntimeError(
                    "Lost the account processor lock"
                )

            # Process only after ingestion has reached the current end
            # of every feature partition.
            if not caught_up(consumer, store, namespace):
                time.sleep(1)
                continue

            cutoff = (
                time.time_ns() // 1000
                - grace * 1_000_000
            )
            oldest = store.zrangebyscore(
                pending_key,
                "-inf",
                cutoff,
                start=0,
                num=1,
                withscores=True,
            )
            if not oldest:
                time.sleep(1)
                continue

            members = store.zrangebyscore(
                pending_key,
                oldest[0][1],
                oldest[0][1],
            )
            created = process_time_group(
                store,
                namespace,
                members,
                historical_end,
            )
            groups += 1

            print(
                f"Processed timestamp group: "
                f"{len(members)} event(s); "
                f"context rows staged: {created}",
                flush=True,
            )

        print(
            "Pending events:",
            store.zcard(pending_key),
        )
        print(
            "Unpublished context rows:",
            store.hlen(
                namespace + ":context-outbox"
            ),
        )
        print(
            "Kafka offsets committed: 0; "
            "context messages published: 0"
        )
    finally:
        if consumer is not None:
            consumer.close()
        store.eval(
            RELEASE_LOCK, 1, lock_key, token
        )


if __name__ == "__main__":
    main()
