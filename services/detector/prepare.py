import json
import math
import os
from collections import defaultdict
from datetime import date, timedelta
from itertools import groupby
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "data" / "ml_source_v2.tsv"
OUTPUT = ROOT / "data" / "ml_training_rows.jsonl"
MIN_PRIOR_OUTFLOWS = 5

# First, reconstruct one latest value per Kafka transaction key.
latest = {}

with SOURCE.open(encoding="utf-8") as source:
    for line in source:
        key_text, value_text = line.rstrip("\n").split("\t", 1)
        key = json.loads(key_text)
        value = json.loads(value_text)

        identity = (
            key["customer_id"],
            key["item_id"],
            key["transaction_id"],
        )

        if value is None:
            latest.pop(identity, None)
        else:
            if any(
                value.get(field) != key[field]
                for field in ("customer_id", "item_id", "transaction_id")
            ):
                raise ValueError(f"Key/value mismatch: {identity}")
            latest[identity] = value

# Keep eligible current purchases and group them by account.
accounts = defaultdict(list)
invalid_dates = 0

for transaction in latest.values():
    amount = transaction.get("posted_outflow_amount")

    if (
        transaction.get("change_type") == "removed"
        or transaction.get("is_posted_outflow") is not True
        or amount is None
        or amount <= 0
        or not transaction.get("account_id")
    ):
        continue

    try:
        day = date.fromisoformat(transaction["transaction_date"])
    except (TypeError, ValueError):
        invalid_dates += 1
        continue

    account = (
        transaction["customer_id"],
        transaction["item_id"],
        transaction["account_id"],
    )
    accounts[account].append((day, transaction))

# Produce each day's examples using only transactions from earlier dates.
written = 0
cold_start = 0

descriptor = os.open(
    OUTPUT,
    os.O_WRONLY | os.O_CREAT | os.O_TRUNC,
    0o600,
)
os.fchmod(descriptor, 0o600)

with os.fdopen(descriptor, "w", encoding="utf-8") as output:
    for account, transactions in sorted(accounts.items()):
        transactions.sort(
            key=lambda entry: (entry[0], entry[1]["transaction_id"])
        )

        # Each entry is (date, amount, normalized merchant name).
        history = []

        for day, day_group in groupby(transactions, key=lambda entry: entry[0]):
            todays_transactions = list(day_group)
            prior_count = len(history)

            if prior_count < MIN_PRIOR_OUTFLOWS:
                cold_start += len(todays_transactions)
            else:
                prior_mean = math.fsum(
                    old_amount for _, old_amount, _ in history
                ) / prior_count

                prior_seven_day_count = sum(
                    day - timedelta(days=7) <= old_day < day
                    for old_day, _, _ in history
                )

                prior_merchants = {
                    old_merchant
                    for _, _, old_merchant in history
                    if old_merchant
                }

                for _, transaction in todays_transactions:
                    amount = float(transaction["posted_outflow_amount"])
                    merchant = (
                        transaction.get("merchant_name") or ""
                    ).strip().casefold()

                    example = {
                        "customer_id": account[0],
                        "item_id": account[1],
                        "account_id": account[2],
                        "transaction_id": transaction["transaction_id"],
                        "transaction_date": day.isoformat(),
                        "amount": amount,
                        "prior_count": prior_count,
                        "prior_mean": prior_mean,
                        "features": {
                            "log_amount": math.log1p(amount),
                            "log_amount_ratio": math.log1p(
                                amount / max(prior_mean, 1.0)
                            ),
                            "log_prior_count": math.log1p(prior_count),
                            "prior_7d_count": prior_seven_day_count,
                            "merchant_is_new": int(
                                bool(merchant)
                                and merchant not in prior_merchants
                            ),
                            "merchant_unknown": int(not merchant),
                            "is_weekend": int(day.weekday() >= 5),
                        },
                    }

                    output.write(json.dumps(example) + "\n")
                    written += 1

            # Only now do today's purchases enter the account history.
            for _, transaction in todays_transactions:
                merchant = (
                    transaction.get("merchant_name") or ""
                ).strip().casefold()
                history.append(
                    (
                        day,
                        float(transaction["posted_outflow_amount"]),
                        merchant,
                    )
                )

print(f"Latest transaction identities: {len(latest)}")
print(f"Accounts with posted outflows: {len(accounts)}")
print(f"Training examples written: {written}")
print(f"Skipped for insufficient earlier history: {cold_start}")
print(f"Skipped for invalid dates: {invalid_dates}")
print(f"Saved to: {OUTPUT}")
