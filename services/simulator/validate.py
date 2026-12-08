import argparse
import json
from collections import Counter
from pathlib import Path


def read_jsonl(path):
    with path.open(encoding="utf-8") as source:
        for number, line in enumerate(source, 1):
            try:
                yield json.loads(line)
            except json.JSONDecodeError as error:
                raise ValueError(
                    f"{path}:{number}: invalid JSON"
                ) from error


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    root = args.directory

    customers = {
        row["customer_id"]
        for row in read_jsonl(root / "customers.jsonl")
    }
    items = {
        (row["customer_id"], row["item_id"])
        for row in read_jsonl(root / "items.jsonl")
    }
    accounts = {
        (
            row["customer_id"],
            row["item_id"],
            row["account_id"],
        )
        for row in read_jsonl(root / "accounts.jsonl")
    }

    active = {}
    removed_pending = set()
    event_ids = set()
    merchants = set()
    changes = Counter()
    previous_time = ""

    for event in read_jsonl(root / "events.jsonl"):
        assert event["source"] == "synthetic"
        assert "scenario" not in event
        assert event["event_id"] not in event_ids
        event_ids.add(event["event_id"])

        observed_at = event["observed_at"]
        assert observed_at >= previous_time
        previous_time = observed_at

        customer_id = event["customer_id"]
        item_id = event["item_id"]
        transaction = event["transaction"]
        change_type = event["change_type"]

        assert customer_id in customers
        assert (customer_id, item_id) in items

        identity = (
            customer_id,
            item_id,
            transaction["transaction_id"],
        )
        changes[change_type] += 1

        if change_type in ("added", "modified"):
            account_id = transaction["account_id"]
            assert (
                customer_id,
                item_id,
                account_id,
            ) in accounts

            merchant = transaction.get("merchant_name")
            if merchant:
                merchants.add(merchant)

        if change_type == "added":
            assert identity not in active

            pending_id = transaction.get(
                "pending_transaction_id"
            )
            if pending_id:
                assert (
                    customer_id,
                    item_id,
                    pending_id,
                ) in removed_pending

            active[identity] = transaction

        elif change_type == "modified":
            assert identity in active
            active[identity] = transaction

        elif change_type == "removed":
            assert identity in active
            previous = active.pop(identity)

            if previous["pending"]:
                removed_pending.add(identity)

        else:
            raise ValueError(
                f"Unexpected change type: {change_type}"
            )

    labels = {}

    for row in read_jsonl(
        root / "evaluation_labels.jsonl"
    ):
        identity = (
            row["customer_id"],
            row["item_id"],
            row["transaction_id"],
        )
        assert identity not in labels
        labels[identity] = row

    # Every labeled transaction must be active after replay,
    # and every active transaction must have one evaluation label.
    assert set(active) == set(labels)

    print("Validation passed.")
    print("Customers:", len(customers))
    print("Items:", len(items))
    print("Accounts:", len(accounts))
    print("Change events:", len(event_ids))
    print("Change types:", dict(changes))
    print("Active labeled transactions:", len(active))
    print("Distinct merchant names:", len(merchants))


if __name__ == "__main__":
    main()
