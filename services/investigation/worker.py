import json
import os
import re
import subprocess
import sys
from pathlib import Path

from confluent_kafka import Consumer, Producer


REPORT_DIR = Path("/data/investigations")
INBOX_DIR = REPORT_DIR / "inbox"
INBOX_DIR.mkdir(parents=True, exist_ok=True)

servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]

consumer = Consumer({
    "bootstrap.servers": servers,
    "group.id": "fraudguard-investigation-v1",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "enable.auto.offset.store": False,
})
producer = Producer({
    "bootstrap.servers": servers,
    "acks": "all",
    "enable.idempotence": True,
})

consumer.subscribe(["txn.alerts.v1"])
print("Waiting for investigation alerts.", flush=True)

try:
    while True:
        message = consumer.poll(1.0)
        if message is None:
            continue
        if message.error():
            raise RuntimeError(message.error())
        if message.value() is None:
            raise ValueError("An investigation alert cannot be empty.")

        alert = json.loads(message.value())
        alert_id = alert["alert_id"]

        if not re.fullmatch(r"[0-9a-f]{24}", alert_id):
            raise ValueError("Invalid alert ID.")
        if message.key() != alert_id.encode("utf-8"):
            raise ValueError("Kafka key does not match alert ID.")

        report_file = REPORT_DIR / f"{alert_id}-case.json"

        if not report_file.exists():
            alert_file = INBOX_DIR / f"{alert_id}.json"
            alert_file.write_bytes(message.value())
            alert_file.chmod(0o600)

            subprocess.run(
                [sys.executable, "/app/run_once.py", str(alert_file)],
                check=True,
            )

        report = json.loads(report_file.read_text())
        if report["alert_id"] != alert_id:
            raise ValueError("Report alert ID does not match input alert.")

        delivery_errors = []

        def on_delivery(error, delivered_message):
            if error is not None:
                delivery_errors.append(error)

        producer.produce(
            "investigation.reports.v1",
            key=alert_id.encode("utf-8"),
            value=json.dumps(report).encode("utf-8"),
            on_delivery=on_delivery,
        )

        remaining = producer.flush(30)
        if remaining or delivery_errors:
            raise RuntimeError(
                f"Report delivery incomplete: {remaining} outstanding, "
                f"errors: {delivery_errors}"
            )

        committed = consumer.commit(message=message, asynchronous=False)
        for partition in committed:
            if partition.error:
                raise RuntimeError(partition.error)

        print(f"Investigated and committed alert {alert_id}.", flush=True)
finally:
    consumer.close()
