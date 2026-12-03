import json
import os
import tempfile
from pathlib import Path

from confluent_kafka import Producer


EVENTS_FILE = Path("/data/transactions.jsonl")
CHECKPOINT_FILE = Path("/data/kafka_publish_offset.txt")
TOPIC = "txn.raw"
BATCH_SIZE = 50

if not EVENTS_FILE.exists():
    raise SystemExit("No transaction file found. Run sync.py first.")

position = (
    int(CHECKPOINT_FILE.read_text())
    if CHECKPOINT_FILE.exists()
    else 0
)

if position > EVENTS_FILE.stat().st_size:
    raise SystemExit("Publisher checkpoint is beyond the end of the file.")

producer = Producer({
    "bootstrap.servers": "kafka:9092",
    "acks": "all",
})

delivery_errors = []


def on_delivery(error, message):
    if error is not None:
        delivery_errors.append(str(error))


def save_checkpoint(new_position):
    with tempfile.NamedTemporaryFile(
        mode="w",
        dir=CHECKPOINT_FILE.parent,
        prefix=".kafka-checkpoint-",
        delete=False,
    ) as temporary:
        temporary.write(str(new_position))
        temporary.flush()
        os.fsync(temporary.fileno())
        temporary_name = temporary.name

    os.replace(temporary_name, CHECKPOINT_FILE)


published = 0

with EVENTS_FILE.open("rb") as source:
    source.seek(position)

    while True:
        batch = []

        for _ in range(BATCH_SIZE):
            line = source.readline()

            if not line:
                break

            if not line.endswith(b"\n"):
                raise SystemExit("Incomplete transaction line; retry later.")

            event = json.loads(line)
            customer_id = event["customer_id"]
            batch.append((source.tell(), customer_id, line))

        if not batch:
            break

        delivery_errors.clear()

        for _, customer_id, line in batch:
            producer.produce(
                TOPIC,
                key=customer_id,
                value=line.rstrip(b"\n"),
                callback=on_delivery,
            )

        remaining = producer.flush(30)

        if remaining or delivery_errors:
            raise SystemExit(
                "Kafka did not confirm this batch; checkpoint was not advanced."
            )

        save_checkpoint(batch[-1][0])
        published += len(batch)

print(f"Published {published} transaction changes to {TOPIC}.")
