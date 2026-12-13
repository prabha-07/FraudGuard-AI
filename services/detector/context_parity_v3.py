"""Rebuild account context in event-time order and compare with batch SQL."""

import json
import math
from collections import defaultdict
from datetime import datetime, timedelta
from itertools import groupby
from pathlib import Path


DATA = Path("/data")
EVENTS = DATA / "synthetic/v2/events.jsonl"
REFERENCE = DATA / "ml_account_context_v2.jsonl"

FIELDS = (
    "prior_count",
    "prior_mean",
    "prior_7d_count",
    "merchant_is_new",
    "merchant_unknown",
    "prior_matching_90d_count",
    "prior_matching_90d_mean",
    "days_since_previous_match",
)


def cleaned(value):
    return value.strip().lower() or None if isinstance(value, str) else None


def identity(event):
    transaction = event["transaction"]
    return (
        event["source"],
        event["customer_id"],
        event["item_id"],
        transaction["transaction_id"],
    )


def scope(event):
    transaction = event["transaction"]
    account_id = transaction.get("account_id")
    currency = transaction.get("iso_currency_code")
    if account_id is None or currency is None:
        return None
    return (
        event["source"],
        event["customer_id"],
        event["item_id"],
        account_id,
        currency,
    )


def posted_outflow(event):
    transaction = event["transaction"]
    return (
        event["change_type"] in ("added", "modified")
        and transaction.get("pending") is False
        and (transaction.get("amount") or 0) > 0
    )


def calculate(event, at, history):
    transaction = event["transaction"]
    transaction_id = transaction["transaction_id"]
    earlier = [
        value
        for other_id, value in history.items()
        if other_id != transaction_id
    ]

    merchant = cleaned(transaction.get("merchant_name"))
    description = cleaned(transaction.get("name"))
    category = (
        (transaction.get("personal_finance_category") or {}).get("primary")
    )

    last_7d = at - timedelta(days=7)
    last_90d = at - timedelta(days=90)

    matches = [
        row for row in earlier
        if description is not None
        and category is not None
        and row["description"] == description
        and row["category"] == category
        and row["first_posted_at"] >= last_90d
    ]

    latest_match = max(
        (row["first_posted_at"] for row in matches),
        default=None,
    )

    return {
        "prior_count": len(earlier),
        "prior_mean": (
            sum(row["amount"] for row in earlier) / len(earlier)
            if earlier else None
        ),
        "prior_7d_count": sum(
            row["first_posted_at"] >= last_7d
            for row in earlier
        ),
        "merchant_is_new": (
            None if merchant is None
            else not any(row["merchant"] == merchant for row in earlier)
        ),
        "merchant_unknown": merchant is None,
        "prior_matching_90d_count": len(matches),
        "prior_matching_90d_mean": (
            sum(row["amount"] for row in matches) / len(matches)
            if matches else None
        ),
        "days_since_previous_match": (
            (at - latest_match).days if latest_match else None
        ),
    }


def equal(actual, expected):
    if actual is None or expected is None:
        return actual is expected
    if isinstance(actual, float) or isinstance(expected, float):
        return math.isclose(
            actual, expected, rel_tol=1e-6, abs_tol=1e-6
        )
    return actual == expected


def main():
    reference = {}
    with REFERENCE.open(encoding="utf-8") as source:
        for line in source:
            row = json.loads(line)
            key = (
                row["source"],
                row["customer_id"],
                row["item_id"],
                row["transaction_id"],
            )
            if key in reference:
                raise ValueError(f"Duplicate reference identity: {key}")
            reference[key] = row

    # Each scope holds currently active, posted outflows.
    active = defaultdict(dict)
    transaction_scope = {}
    first_posted_at = {}
    seen_events = set()
    checked = 0
    previous_time = None

    with EVENTS.open(encoding="utf-8") as source:
        rows = (json.loads(line) for line in source)

        # Events in this generated file were saved in observed_at order.
        # Process all events with the same timestamp against the same
        # previous state: SQL requires prior_observed_at < observed_at.
        for observed_at, group in groupby(
            rows, key=lambda event: event["observed_at"]
        ):
            at = datetime.fromisoformat(observed_at)
            if previous_time is not None and at < previous_time:
                raise ValueError("Input is not in observed_at order")
            previous_time = at

            batch = []
            for event in group:
                key = identity(event)
                event_key = (*key, event["event_id"])
                if event_key in seen_events:
                    continue
                seen_events.add(event_key)
                batch.append((event, key))

            # First calculate contexts using the state before this time.
            for event, key in batch:
                current_scope = scope(event)
                if not posted_outflow(event):
                    continue
                if current_scope is None or key in first_posted_at:
                    continue

                actual = calculate(event, at, active[current_scope])
                expected = reference.pop(key, None)
                if expected is None:
                    raise ValueError(f"No batch SQL context for {key}")

                for field in FIELDS:
                    if not equal(actual[field], expected[field]):
                        raise ValueError(
                            f"{key}: {field}: "
                            f"calculated={actual[field]!r}, "
                            f"batch_sql={expected[field]!r}"
                        )
                checked += 1

            # Then apply this timestamp's changes to account state.
            for event, key in batch:
                transaction = event["transaction"]
                new_scope = scope(event)
                old_scope = transaction_scope.get(key)

                if old_scope is not None:
                    active[old_scope].pop(key[3], None)

                if event["change_type"] == "removed":
                    transaction_scope.pop(key, None)
                    continue

                if new_scope is not None:
                    transaction_scope[key] = new_scope

                if not posted_outflow(event) or new_scope is None:
                    continue

                first_posted_at.setdefault(key, at)
                active[new_scope][key[3]] = {
                    "amount": float(transaction["amount"]),
                    "first_posted_at": first_posted_at[key],
                    "merchant": cleaned(transaction.get("merchant_name")),
                    "description": cleaned(transaction.get("name")),
                    "category": (
                        (transaction.get("personal_finance_category") or {})
                        .get("primary")
                    ),
                }

    if reference:
        raise ValueError(
            f"{len(reference)} batch SQL context rows were not rebuilt; "
            f"first missing identity: {next(iter(reference))}"
        )

    print(f"Account-context rows matched batch SQL: {checked}")
    print("Compared fields:", ", ".join(FIELDS))
    print("Kafka messages published: 0; Redis writes: 0")
    return active, transaction_scope, first_posted_at, checked

if __name__ == "__main__":
    main()
