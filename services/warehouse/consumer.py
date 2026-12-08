import json
import os
from pathlib import Path

import psycopg
from confluent_kafka import Consumer, TopicPartition
from psycopg.types.json import Jsonb


DATA_DIR = Path("/data/synthetic/v2")
FEATURE_TOPIC = "txn.features.full.v3"
CONTEXT_TOPIC = "txn.account-context.full.v2"

INSERT_EVENT = """
INSERT INTO fraudguard.fact_transaction_event (
    kafka_topic, kafka_partition, kafka_offset, source, event_id,
    observed_at, customer_id, item_id, account_id, transaction_id,
    change_type, amount, pending, transaction_date, merchant_name, payload
) VALUES (
    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
    %s, %s, %s, %s, %s, %s
)
ON CONFLICT (kafka_topic, kafka_partition, kafka_offset) DO NOTHING
"""

UPSERT_CURRENT = """
INSERT INTO fraudguard.fact_transaction_current AS current_state (
    customer_id, item_id, transaction_id, account_id, is_active,
    last_change_type, last_observed_at, last_kafka_topic,
    last_kafka_partition, last_kafka_offset, amount, pending,
    transaction_date, merchant_name, payload
) VALUES (
    %s, %s, %s, %s, %s,
    %s, %s, %s,
    %s, %s, %s, %s,
    %s, %s, %s
)
ON CONFLICT (customer_id, item_id, transaction_id) DO UPDATE SET
    account_id = COALESCE(EXCLUDED.account_id, current_state.account_id),
    is_active = EXCLUDED.is_active,
    last_change_type = EXCLUDED.last_change_type,
    last_observed_at = EXCLUDED.last_observed_at,
    last_kafka_topic = EXCLUDED.last_kafka_topic,
    last_kafka_partition = EXCLUDED.last_kafka_partition,
    last_kafka_offset = EXCLUDED.last_kafka_offset,
    amount = CASE WHEN EXCLUDED.last_change_type = 'removed'
        THEN current_state.amount ELSE EXCLUDED.amount END,
    pending = CASE WHEN EXCLUDED.last_change_type = 'removed'
        THEN current_state.pending ELSE EXCLUDED.pending END,
    transaction_date = CASE WHEN EXCLUDED.last_change_type = 'removed'
        THEN current_state.transaction_date ELSE EXCLUDED.transaction_date END,
    merchant_name = CASE WHEN EXCLUDED.last_change_type = 'removed'
        THEN current_state.merchant_name ELSE EXCLUDED.merchant_name END,
    payload = CASE WHEN EXCLUDED.last_change_type = 'removed'
        THEN current_state.payload ELSE EXCLUDED.payload END
WHERE current_state.last_kafka_topic = EXCLUDED.last_kafka_topic
  AND current_state.last_kafka_partition = EXCLUDED.last_kafka_partition
  AND current_state.last_kafka_offset < EXCLUDED.last_kafka_offset
"""

INSERT_CONTEXT = """
INSERT INTO fraudguard.fact_account_context (
    kafka_topic, kafka_partition, kafka_offset, customer_id, item_id,
    account_id, transaction_id, observed_at, amount, prior_count,
    prior_mean, prior_7d_count, prior_matching_90d_count,
    prior_matching_90d_mean, days_since_previous_match, payload
) VALUES (
    %s, %s, %s, %s, %s,
    %s, %s, %s, %s, %s,
    %s, %s, %s,
    %s, %s, %s
)
ON CONFLICT (kafka_topic, kafka_partition, kafka_offset) DO NOTHING
"""


def read_jsonl(filename):
    with (DATA_DIR / filename).open(encoding="utf-8") as file:
        for line in file:
            yield json.loads(line)


def seed_dimensions(connection):
    with connection.transaction():
        with connection.cursor() as cursor:
            for row in read_jsonl("customers.jsonl"):
                cursor.execute(
                    """
                    INSERT INTO fraudguard.dim_customer
                        (customer_id, source, attributes)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (customer_id) DO NOTHING
                    """,
                    (row["customer_id"], row["source"], Jsonb(row)),
                )

            for row in read_jsonl("items.jsonl"):
                cursor.execute(
                    """
                    INSERT INTO fraudguard.dim_item
                        (customer_id, item_id, institution_name,
                         source, attributes)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (customer_id, item_id) DO NOTHING
                    """,
                    (
                        row["customer_id"],
                        row["item_id"],
                        row.get("institution_name"),
                        row["source"],
                        Jsonb(row),
                    ),
                )

            for row in read_jsonl("accounts.jsonl"):
                cursor.execute(
                    """
                    INSERT INTO fraudguard.dim_account
                        (customer_id, item_id, account_id, account_type,
                         iso_currency_code, source, attributes)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (customer_id, item_id, account_id) DO NOTHING
                    """,
                    (
                        row["customer_id"],
                        row["item_id"],
                        row["account_id"],
                        row.get("account_type"),
                        row.get("iso_currency_code"),
                        row["source"],
                        Jsonb(row),
                    ),
                )

    print("Seeded synthetic customer, item and account dimensions.", flush=True)


def apply_message(cursor, message):
    if message.value() is None:
        raise ValueError("Unexpected Kafka tombstone")

    row = json.loads(message.value())
    identity = (message.topic(), message.partition(), message.offset())

    if message.topic() == FEATURE_TOPIC:
        cursor.execute(
            INSERT_EVENT,
            (
                *identity,
                row["source"],
                row.get("event_id"),
                row["observed_at"],
                row["customer_id"],
                row["item_id"],
                row.get("account_id"),
                row["transaction_id"],
                row["change_type"],
                row.get("amount"),
                row.get("pending"),
                row.get("transaction_date"),
                row.get("merchant_name"),
                Jsonb(row),
            ),
        )

        if cursor.rowcount:
            cursor.execute(
                UPSERT_CURRENT,
                (
                    row["customer_id"],
                    row["item_id"],
                    row["transaction_id"],
                    row.get("account_id"),
                    row["is_active"],
                    row["change_type"],
                    row["observed_at"],
                    *identity,
                    row.get("amount"),
                    row.get("pending"),
                    row.get("transaction_date"),
                    row.get("merchant_name"),
                    Jsonb(row),
                ),
            )

    elif message.topic() == CONTEXT_TOPIC:
        cursor.execute(
            INSERT_CONTEXT,
            (
                *identity,
                row["customer_id"],
                row["item_id"],
                row["account_id"],
                row["transaction_id"],
                row["observed_at"],
                row.get("amount"),
                row["prior_count"],
                row.get("prior_mean"),
                row["prior_7d_count"],
                row.get("prior_matching_90d_count"),
                row.get("prior_matching_90d_mean"),
                row.get("days_since_previous_match"),
                Jsonb(row),
            ),
        )
    else:
        raise ValueError(f"Unexpected Kafka topic: {message.topic()}")


def main():
    # libpq reads PGHOST, PGPORT, PGDATABASE, PGUSER and PGPASSWORD.
    connection = psycopg.connect(autocommit=True, connect_timeout=5)
    consumer = None

    try:
        seed_dimensions(connection)

        consumer = Consumer(
            {
                "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
                "group.id": "fraudguard-warehouse-v1",
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
                "auto.offset.reset": "earliest",
                "max.poll.interval.ms": 900000,
            }
        )

        consumer.subscribe([FEATURE_TOPIC, CONTEXT_TOPIC])
        print("Loading Kafka transaction events and account context.",
              flush=True)

        processed = 0

        while True:
            batch = consumer.consume(num_messages=250, timeout=5.0)
            if not batch:
                continue

            offsets = {}

            # Either the entire batch is in PostgreSQL, or none of it is.
            with connection.transaction():
                with connection.cursor() as cursor:
                    for message in batch:
                        if message.error():
                            raise RuntimeError(message.error())

                        apply_message(cursor, message)

                        offsets[
                            (message.topic(), message.partition())
                        ] = message.offset() + 1

            # Kafka progress is recorded after the database commit.
            committed = consumer.commit(
                offsets=[
                    TopicPartition(topic, partition, offset)
                    for (topic, partition), offset in offsets.items()
                ],
                asynchronous=False,
            )

            if not committed:
                raise RuntimeError("Kafka did not confirm offset commits")

            for position in committed:
                if position.error:
                    raise RuntimeError(position.error)

            processed += len(batch)

            if (
                processed == len(batch)
                or processed // 10000
                != (processed - len(batch)) // 10000
            ):
                print(f"Committed {processed} Kafka message(s).",
                      flush=True)
    finally:
        if consumer is not None:
            consumer.close()
        connection.close()


if __name__ == "__main__":
    main()
