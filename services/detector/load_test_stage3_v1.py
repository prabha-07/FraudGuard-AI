"""Concurrent customers; verify context and observed CrewAI cases."""

import argparse
import json
import math
import os
import threading
import time
import uuid

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import (
    ProxyHandler,
    Request,
    build_opener,
)

from confluent_kafka import Consumer, TopicPartition


URL = os.environ.get(
    "INGRESS_URL",
    "http://transaction-ingress:8600",
)

ALERTS = "txn.alerts.v1"
RESULTS = Path("/data/evaluation")
opener = build_opener(ProxyHandler({}))


def request(method, path, body=None):
    data = (
        json.dumps(body).encode()
        if body is not None
        else None
    )

    req = Request(
        URL + path,
        data=data,
        method=method,
        headers={
            "Content-Type": "application/json"
        },
    )

    try:
        with opener.open(
            req,
            timeout=35,
        ) as response:
            return (
                response.status,
                json.load(response),
            )

    except HTTPError as error:
        try:
            payload = json.load(error)
        except ValueError:
            payload = {
                "error": str(error)
            }

        return error.code, payload


def percentile(values, percent):
    ordered = sorted(values)
    position = max(
        0,
        math.ceil(
            len(ordered) * percent
        ) - 1,
    )

    return round(
        ordered[position],
        3,
    )


def customer_accounts(count):
    chosen = {}

    with Path(
        "/data/synthetic/v2/accounts.jsonl"
    ).open() as source:
        for line in source:
            row = json.loads(line)

            if (
                row.get("source")
                == "synthetic"
                and row.get(
                    "iso_currency_code"
                ) == "USD"
            ):
                chosen.setdefault(
                    row["customer_id"],
                    row["account_id"],
                )

    rows = sorted(
        chosen.items()
    )[:count]

    if len(rows) < count:
        raise RuntimeError(
            "Not enough distinct "
            "synthetic customers"
        )

    return rows


def alert_consumer():
    consumer = Consumer({
        "bootstrap.servers": (
            os.environ[
                "KAFKA_BOOTSTRAP_SERVERS"
            ]
        ),
        "group.id": (
            "stage3-observer-"
            + uuid.uuid4().hex
        ),
        "enable.auto.commit": False,
    })

    info = consumer.list_topics(
        ALERTS,
        timeout=10,
    ).topics[ALERTS]

    if info.error:
        raise RuntimeError(
            info.error
        )

    positions = []

    for partition in info.partitions:
        _, end = (
            consumer.get_watermark_offsets(
                TopicPartition(
                    ALERTS,
                    partition,
                ),
                timeout=10,
                cached=False,
            )
        )

        positions.append(
            TopicPartition(
                ALERTS,
                partition,
                end,
            )
        )

    # Begin watching at the topic ends
    # before submitting new transactions.
    consumer.assign(positions)

    return consumer


def one_customer(
    barrier,
    customer,
    account,
    amount,
    retry_seconds,
):
    barrier.wait()

    began = time.monotonic()
    busy = 0

    while (
        time.monotonic() - began
        < retry_seconds
    ):
        try:
            status, body = request(
                "POST",
                "/v1/transactions",
                {
                    "customer_id": customer,
                    "account_id": account,
                    "amount": amount,
                },
            )

        except (
            URLError,
            OSError,
            TimeoutError,
        ) as error:
            return {
                "customer_id": customer,
                "error": str(error),
                "busy_responses": busy,
            }

        if status == 202:
            return {
                "customer_id": customer,
                "event_id": (
                    body["event_id"]
                ),
                "busy_responses": busy,
                "accept_latency_s": round(
                    time.monotonic()
                    - began,
                    3,
                ),
            }

        if (
            status == 503
            and body.get("error")
            == "Server Busy"
        ):
            busy += 1

            time.sleep(
                min(
                    2,
                    0.2 + 0.1 * busy,
                )
            )

            continue

        return {
            "customer_id": customer,
            "status": status,
            "error": body,
            "busy_responses": busy,
        }

    return {
        "customer_id": customer,
        "error": (
            "Timed out waiting "
            "for admission"
        ),
        "busy_responses": busy,
    }


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--users",
        type=int,
        required=True,
    )

    parser.add_argument(
        "--amount",
        type=float,
        default=82.60,
    )

    parser.add_argument(
        "--retry-seconds",
        type=int,
        default=180,
    )

    parser.add_argument(
        "--case-seconds",
        type=int,
        default=600,
    )

    args = parser.parse_args()

    if not 1 <= args.users <= 50:
        raise ValueError(
            "Use 1–50 concurrent customers"
        )

    customers = customer_accounts(
        args.users
    )

    consumer = alert_consumer()

    RESULTS.mkdir(
        parents=True,
        exist_ok=True,
    )

    started = time.monotonic()
    started_at = (
        datetime.now(
            timezone.utc
        ).isoformat()
    )

    try:
        barrier = threading.Barrier(
            args.users
        )

        with ThreadPoolExecutor(
            max_workers=args.users
        ) as pool:
            futures = [
                pool.submit(
                    one_customer,
                    barrier,
                    customer,
                    account,
                    args.amount,
                    args.retry_seconds,
                )
                for customer, account
                in customers
            ]

            rows_out = [
                future.result()
                for future in futures
            ]

        accepted = {
            row["event_id"]: row
            for row in rows_out
            if "event_id" in row
        }

        failures = [
            row
            for row in rows_out
            if "event_id" not in row
        ]

        busy_retries = sum(
            row["busy_responses"]
            for row in rows_out
        )

        admission_wall_s = round(
            time.monotonic()
            - started,
            3,
        )

        print(
            f"Customers={args.users} "
            f"accepted={len(accepted)} "
            f"503-busy-retries={busy_retries} "
            f"other-failures={len(failures)} "
            f"admission-wall-s="
            f"{admission_wall_s}",
            flush=True,
        )

        pending = set(accepted)

        context_deadline = (
            time.monotonic()
            + 240
        )

        while (
            pending
            and time.monotonic()
            < context_deadline
        ):
            for event_id in list(
                pending
            ):
                status, payload = request(
                    "GET",
                    (
                        "/v1/transactions/"
                        + event_id
                    ),
                )

                if (
                    status == 200
                    and payload.get(
                        "status"
                    ) == "context_ready"
                ):
                    pending.remove(
                        event_id
                    )

            if pending:
                time.sleep(1)

        context_wall_s = round(
            time.monotonic()
            - started,
            3,
        )

        completed_contexts = (
            len(accepted)
            - len(pending)
        )

        print(
            "Account contexts completed="
            f"{completed_contexts}/"
            f"{len(accepted)} "
            f"wall-s={context_wall_s}",
            flush=True,
        )

        # This observer commits no Kafka
        # offsets. It reads alerts
        # produced after this test began.
        alerts = {}

        alert_deadline = (
            time.monotonic()
            + 30
        )

        while (
            time.monotonic()
            < alert_deadline
        ):
            message = consumer.poll(1)

            if message is None:
                continue

            if message.error():
                raise RuntimeError(
                    message.error()
                )

            if message.value() is None:
                continue

            row = json.loads(
                message.value()
            )

            if (
                row.get("event_id")
                in accepted
            ):
                alerts[
                    row["event_id"]
                ] = row["alert_id"]

        print(
            "Alerts observed within "
            "30s of context check="
            f"{len(alerts)}",
            flush=True,
        )

        missing_cases = dict(
            alerts
        )

        bad_evidence = []

        case_deadline = (
            time.monotonic()
            + args.case_seconds
        )

        next_progress = (
            time.monotonic()
            + 30
        )

        while (
            missing_cases
            and time.monotonic()
            < case_deadline
        ):
            for (
                event_id,
                alert_id,
            ) in list(
                missing_cases.items()
            ):
                case_path = Path(
                    "/data/investigations/"
                    f"{alert_id}-case.json"
                )

                if not (
                    case_path.exists()
                ):
                    continue

                try:
                    case = json.loads(
                        case_path.read_text()
                    )

                    matched = case[
                        "postgresql_warehouse_evidence"
                    ][
                        "matched_transaction_event"
                    ][
                        "event_id"
                    ]

                    if (
                        case[
                            "source_alert"
                        ][
                            "event_id"
                        ] != event_id
                        or matched
                        != event_id
                    ):
                        bad_evidence.append(
                            event_id
                        )

                    missing_cases.pop(
                        event_id
                    )

                except (
                    OSError,
                    ValueError,
                    KeyError,
                    TypeError,
                ):
                    # A case might still
                    # be being written.
                    continue

            if missing_cases:
                if (
                    time.monotonic()
                    >= next_progress
                ):
                    print(
                        "Waiting for "
                        f"{len(missing_cases)} "
                        "CrewAI case(s)",
                        flush=True,
                    )

                    next_progress = (
                        time.monotonic()
                        + 30
                    )

                time.sleep(3)

        latencies = [
            row["accept_latency_s"]
            for row in rows_out
            if "accept_latency_s"
            in row
        ]

        record = {
            "started_at_utc": (
                started_at
            ),
            "users": args.users,
            "amount": args.amount,
            "accepted": len(
                accepted
            ),
            "503_busy_retries": (
                busy_retries
            ),
            "failures": failures,
            "missing_context_event_ids": sorted(
                pending
            ),
            "alerts_observed": alerts,
            "missing_case_ids": sorted(
                missing_cases.values()
            ),
            "bad_postgresql_evidence_event_ids": (
                bad_evidence
            ),
            "admission_wall_s": (
                admission_wall_s
            ),
            "context_wall_s": (
                context_wall_s
            ),
            "accepted_per_minute": (
                round(
                    60
                    * len(accepted)
                    / admission_wall_s,
                    2,
                )
                if admission_wall_s
                else None
            ),
            "contexts_per_minute": (
                round(
                    60
                    * completed_contexts
                    / context_wall_s,
                    2,
                )
                if context_wall_s
                else None
            ),
            "p50_accept_latency_s": (
                percentile(
                    latencies,
                    0.50,
                )
                if latencies
                else None
            ),
            "p95_accept_latency_s": (
                percentile(
                    latencies,
                    0.95,
                )
                if latencies
                else None
            ),
            "requests": rows_out,
        }

        name = (
            f"stage3_n{args.users}_"
            + datetime.now(
                timezone.utc
            ).strftime(
                "%Y%m%dT%H%M%SZ"
            )
            + ".json"
        )

        path = RESULTS / name

        path.write_text(
            json.dumps(
                record,
                indent=2,
            ) + "\n"
        )

        complete_cases = (
            len(alerts)
            - len(missing_cases)
            - len(bad_evidence)
        )

        print(
            "Cases with PostgreSQL "
            "evidence:",
            complete_cases,
            "/",
            len(alerts),
        )

        print(
            "Saved:",
            path,
        )

        if (
            failures
            or pending
            or missing_cases
            or bad_evidence
        ):
            raise SystemExit(
                "Load test incomplete; "
                "inspect saved record"
            )

    finally:
        consumer.close()


if __name__ == "__main__":
    main()
