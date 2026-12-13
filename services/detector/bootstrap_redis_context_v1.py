"""Seed isolated Redis account state from validated historical events."""

import json
import os
import uuid
from pathlib import Path

import redis

from context_parity_v3 import main as build_validated_state


MANIFEST = Path("/data/live_v3_cutover_offsets.json")
CURRENT = "fg:v3:account-context:current"


def compact(value):
    return json.dumps(value, separators=(",", ":"), allow_nan=False)


def main():
    if os.environ.get("CONTEXT_EVENTS"):
        raise RuntimeError(
            "Bootstrap must use the original historical events file"
        )

    cutover = json.loads(MANIFEST.read_text(encoding="utf-8"))
    if not cutover.get("features_before"):
        raise RuntimeError("Cutover manifest lacks feature start offsets")

    # This checks all 129,000 rows against batch SQL before Redis is changed.
    active, transaction_scope, first_posted_at, checked = (
        build_validated_state()
    )
    if checked != 129000 or len(first_posted_at) != checked:
        raise RuntimeError("Historical context count is unexpected")

    store = redis.Redis(
        host=os.environ["REDIS_HOST"],
        port=6379,
        decode_responses=True,
        socket_connect_timeout=5,
        socket_timeout=30,
    )
    store.ping()

    if not store.info("persistence").get("aof_enabled"):
        raise RuntimeError("Redis AOF persistence is not enabled")
    if store.exists(CURRENT):
        raise RuntimeError(
            "A v3 account-state snapshot is already active; "
            "refusing to replace it"
        )

    # A new namespace keeps a partial attempt invisible to future readers.
    namespace = "fg:v3:account-context:" + uuid.uuid4().hex
    pipeline = store.pipeline(transaction=False)
    queued = 0

    for scope, transactions in active.items():
        value = {
            transaction_id: {
                **row,
                "first_posted_at": row["first_posted_at"].isoformat(),
            }
            for transaction_id, row in transactions.items()
        }
        pipeline.set(
            namespace + ":active:" + compact(scope),
            compact(value),
        )
        queued += 1
        if queued % 1000 == 0:
            pipeline.execute()

    for identity, scope in transaction_scope.items():
        pipeline.hset(
            namespace + ":transaction-scope",
            compact(identity),
            compact(scope),
        )
        queued += 1
        if queued % 1000 == 0:
            pipeline.execute()

    for identity, timestamp in first_posted_at.items():
        pipeline.hset(
            namespace + ":first-posted-at",
            compact(identity),
            timestamp.isoformat(),
        )
        queued += 1
        if queued % 1000 == 0:
            pipeline.execute()

    pipeline.execute()

    store.set(
        namespace + ":metadata",
        compact({
            "historical_context_rows": checked,
            "feature_start_offsets": cutover["features_before"],
            "probe_event_id": cutover["probe_event_id"],
        }),
    )

    # Publish the pointer only after every account key is present.
    if not store.set(CURRENT, namespace, nx=True):
        raise RuntimeError("Another account-state snapshot became active")

    print("Redis account-state namespace:", namespace)
    print("First posted transactions:", len(first_posted_at))
    print("Current transaction identities:", len(transaction_scope))
    print("Account scopes:", len(active))
    print("Feature start offsets:", cutover["features_before"])
    print("Kafka offsets committed: 0; context messages published: 0")


if __name__ == "__main__":
    main()
