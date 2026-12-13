"""Bounded synthetic transaction submission to the existing Kafka pipeline."""

import json
import os
import threading
import uuid
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import unquote, urlsplit

import redis
from confluent_kafka import Consumer, Producer


RAW = "txn.synthetic.full.v1"
CONTEXT = "txn.account-context.full.v2"

INFLIGHT = "fg:stage3:ingress:inflight"
STATS = "fg:stage3:ingress:stats"
DONE = "fg:stage3:ingress:done:"

LIMIT = int(os.environ.get("MAX_INFLIGHT_CONTEXT", "8"))
if LIMIT < 1:
    raise ValueError("MAX_INFLIGHT_CONTEXT must be positive")

store = redis.Redis(
    host=os.environ["REDIS_HOST"],
    decode_responses=True,
    socket_connect_timeout=3,
    socket_timeout=5,
)

producer = Producer({
    "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
    "acks": "all",
    "enable.idempotence": True,
})

producer_lock = threading.Lock()
ready = threading.Event()

accounts = {}

with Path("/data/synthetic/v2/accounts.jsonl").open() as source:
    for line in source:
        row = json.loads(line)

        if (
            row.get("source") == "synthetic"
            and row.get("iso_currency_code") == "USD"
        ):
            accounts[
                row["customer_id"],
                row["account_id"],
            ] = row


RESERVE = """
if redis.call('ZCARD', KEYS[1]) >= tonumber(ARGV[2]) then
    return 0
end
redis.call('ZADD', KEYS[1], ARGV[3], ARGV[1])
return 1
"""

COMPLETE = """
local removed = redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('SET', KEYS[2], ARGV[2], 'EX', 86400)

if removed == 1 then
    redis.call('HINCRBY', KEYS[3], 'context_complete', 1)
end

return removed
"""


def watch_context():
    consumer = Consumer({
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "group.id": "fraudguard-stage3-ingress-context-v1",
        "auto.offset.reset": "latest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })

    try:
        consumer.subscribe([CONTEXT])

        while True:
            message = consumer.poll(1)

            if consumer.assignment():
                ready.set()

            if message is None:
                continue

            if message.error():
                raise RuntimeError(message.error())

            if message.value():
                row = json.loads(message.value())
                event_id = row.get("event_id", "")

                if event_id.startswith("stage3_"):
                    store.eval(
                        COMPLETE,
                        3,
                        INFLIGHT,
                        DONE + event_id,
                        STATS,
                        event_id,
                        datetime.now(timezone.utc).isoformat(),
                    )

            committed = consumer.commit(
                message=message,
                asynchronous=False,
            )

            if not committed or any(
                position.error for position in committed
            ):
                raise RuntimeError(
                    f"Context offset commit failed: {committed}"
                )

    except Exception as error:
        print(
            f"Context observer stopped: {error}",
            flush=True,
        )
        # Compose restarts the service. Stop admission if its
        # context observer can no longer clear completed requests.
        os._exit(1)

    finally:
        consumer.close()


class Server(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 128


class Handler(BaseHTTPRequestHandler):
    def respond(self, status, payload):
        body = json.dumps(
            payload,
            separators=(",", ":"),
        ).encode()

        self.send_response(status)
        self.send_header(
            "Content-Type",
            "application/json",
        )
        self.send_header("Cache-Control", "no-store")
        self.send_header(
            "Content-Length",
            str(len(body)),
        )
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = urlsplit(self.path).path

        try:
            if path == "/health":
                self.respond(
                    200 if ready.is_set() else 503,
                    {
                        "ready": ready.is_set(),
                        "inflight": store.zcard(INFLIGHT),
                        "limit": LIMIT,
                    },
                )

            elif path == "/metrics":
                self.respond(
                    200,
                    {
                        "inflight": store.zcard(INFLIGHT),
                        "limit": LIMIT,
                        "counters": store.hgetall(STATS),
                    },
                )

            elif path.startswith("/v1/transactions/"):
                event_id = unquote(
                    path.rsplit("/", 1)[-1]
                )

                if (
                    not event_id.startswith("stage3_")
                    or len(event_id) > 90
                ):
                    self.respond(
                        404,
                        {"error": "Unknown event"},
                    )

                elif (
                    completed := store.get(DONE + event_id)
                ):
                    self.respond(
                        200,
                        {
                            "event_id": event_id,
                            "status": "context_ready",
                            "context_ready_at": completed,
                        },
                    )

                elif (
                    store.zscore(
                        INFLIGHT,
                        event_id,
                    ) is not None
                ):
                    self.respond(
                        200,
                        {
                            "event_id": event_id,
                            "status": "processing",
                        },
                    )

                else:
                    self.respond(
                        404,
                        {"error": "Unknown event"},
                    )

            else:
                self.respond(
                    404,
                    {"error": "Unknown path"},
                )

        except redis.RedisError as error:
            print(
                f"Redis read error: {error}",
                flush=True,
            )
            self.respond(
                503,
                {"error": "Service Unavailable"},
            )

    def do_POST(self):
        if (
            urlsplit(self.path).path
            != "/v1/transactions"
        ):
            return self.respond(
                404,
                {"error": "Unknown path"},
            )

        try:
            length = int(
                self.headers.get(
                    "Content-Length",
                    "0",
                )
            )

            if not 0 < length <= 4096:
                raise ValueError(
                    "JSON body must be 1–4096 bytes"
                )

            body = json.loads(
                self.rfile.read(length)
            )

            if not isinstance(body, dict):
                raise ValueError(
                    "JSON body must be an object"
                )

            customer = body["customer_id"]
            account_id = body["account_id"]

            if (
                not isinstance(customer, str)
                or not isinstance(account_id, str)
            ):
                raise ValueError(
                    "customer_id and account_id "
                    "must be strings"
                )

            account = accounts.get(
                (customer, account_id)
            )

            if account is None:
                raise ValueError(
                    "Unknown synthetic "
                    "customer/account pair"
                )

            if isinstance(
                body["amount"],
                bool,
            ):
                raise ValueError(
                    "Invalid amount"
                )

            amount = Decimal(
                str(body["amount"])
            )

            if (
                not amount.is_finite()
                or not (
                    Decimal("0.01")
                    <= amount
                    <= Decimal("25000")
                )
            ):
                raise ValueError(
                    "Amount must be between "
                    "0.01 and 25000"
                )

            if amount != amount.quantize(
                Decimal("0.01")
            ):
                raise ValueError(
                    "Amount must have at most "
                    "two decimal places"
                )

        except (
            KeyError,
            ValueError,
            TypeError,
            InvalidOperation,
        ) as error:
            return self.respond(
                400,
                {
                    "error": "Invalid request",
                    "detail": str(error),
                },
            )

        if not ready.is_set():
            return self.respond(
                503,
                {"error": "Service Unavailable"},
            )

        now = datetime.now(timezone.utc)
        txn_id = (
            "stage3_" + uuid.uuid4().hex
        )
        event_id = txn_id + ":added"

        try:
            admitted = store.eval(
                RESERVE,
                1,
                INFLIGHT,
                event_id,
                LIMIT,
                int(
                    now.timestamp() * 1000
                ),
            )

            if not admitted:
                store.hincrby(
                    STATS,
                    "busy",
                    1,
                )
                return self.respond(
                    503,
                    {
                        "error": "Server Busy",
                        "retryable": True,
                        "limit": LIMIT,
                    },
                )

        except redis.RedisError as error:
            print(
                f"Redis admission error: {error}",
                flush=True,
            )
            return self.respond(
                503,
                {"error": "Service Unavailable"},
            )

        event = {
            "schema_version": 1,
            "source": "synthetic",
            "customer_id": customer,
            "item_id": account["item_id"],
            "event_id": event_id,
            "observed_at": now.isoformat(),
            "change_type": "added",
            "transaction": {
                "transaction_id": txn_id,
                "account_id": account_id,
                "authorized_date": (
                    now.date().isoformat()
                ),
                "date": (
                    now.date().isoformat()
                ),
                "amount": float(amount),
                "pending": False,
                "pending_transaction_id": None,
                "name": (
                    "STAGE 3 SYNTHETIC PURCHASE"
                ),
                "merchant_name": (
                    "Stage 3 Test Merchant"
                ),
                "payment_channel": "online",
                "iso_currency_code": "USD",
                "personal_finance_category": {
                    "primary": (
                        "FOOD_AND_DRINK"
                    ),
                    "detailed": None,
                    "confidence_level": (
                        "LOW"
                    ),
                    "version": "v2",
                },
            },
        }

        receipts = []

        def delivered(error, message):
            receipts.append((
                str(error) if error else None,
                message.partition(),
                message.offset(),
            ))

        try:
            with producer_lock:
                producer.produce(
                    RAW,
                    key=account_id.encode(),
                    value=json.dumps(
                        event
                    ).encode(),
                    on_delivery=delivered,
                )
                remaining = producer.flush(
                    30
                )

            if (
                remaining
                or len(receipts) != 1
            ):
                # Delivery may be ambiguous:
                # retain the reservation.
                return self.respond(
                    502,
                    {
                        "error": (
                            "Kafka delivery "
                            "unconfirmed"
                        ),
                        "retryable": False,
                        "event_id": event_id,
                    },
                )

            if receipts[0][0]:
                store.zrem(
                    INFLIGHT,
                    event_id,
                )
                return self.respond(
                    502,
                    {
                        "error": (
                            "Kafka delivery "
                            "failed"
                        ),
                        "retryable": False,
                        "event_id": event_id,
                    },
                )

        except Exception as error:
            print(
                f"Kafka produce error "
                f"for {event_id}: {error}",
                flush=True,
            )
            # If delivery is ambiguous,
            # keep the slot for inspection.
            return self.respond(
                502,
                {
                    "error": (
                        "Kafka delivery "
                        "unconfirmed"
                    ),
                    "retryable": False,
                    "event_id": event_id,
                },
            )

        try:
            store.hincrby(
                STATS,
                "accepted",
                1,
            )
        except redis.RedisError as error:
            print(
                f"Accepted {event_id}; "
                f"stats error: {error}",
                flush=True,
            )

        self.respond(
            202,
            {
                "event_id": event_id,
                "customer_id": customer,
                "account_id": account_id,
                "accepted_at": (
                    now.isoformat()
                ),
                "raw_partition": (
                    receipts[0][1]
                ),
                "raw_offset": (
                    receipts[0][2]
                ),
            },
        )


def main():
    store.ping()

    threading.Thread(
        target=watch_context,
        daemon=True,
    ).start()

    if not ready.wait(30):
        raise RuntimeError(
            "Kafka context observer "
            "did not receive partitions"
        )

    print(
        "Stage 3 ingress ready: "
        f"capacity={LIMIT}, "
        f"accounts={len(accounts)}",
        flush=True,
    )

    Server(
        ("0.0.0.0", 8600),
        Handler,
    ).serve_forever()


if __name__ == "__main__":
    main()
