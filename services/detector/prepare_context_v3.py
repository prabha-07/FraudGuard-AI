import json
import math
import os
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "data"
CONTEXT = DATA / "ml_account_context_v2.jsonl"
V2_ROWS = DATA / "ml_training_rows_v2.jsonl"
OUTPUT = DATA / "ml_training_rows_v3.jsonl"

IDENTITY_FIELDS = (
    "customer_id", "item_id", "account_id", "transaction_id"
)


def identity(row):
    return tuple(row[field] for field in IDENTITY_FIELDS)


context = {}

with CONTEXT.open(encoding="utf-8") as source:
    for line in source:
        row = json.loads(line)
        key = identity(row)

        if key in context:
            raise ValueError(f"Duplicate account context identity: {key}")

        context[key] = {
            "observed_at": row["observed_at"],
            "amount": row["amount"],
            "transaction_name": row["transaction_name"],
            "prior_matching_90d_count": row["prior_matching_90d_count"],
            "prior_matching_90d_mean": row["prior_matching_90d_mean"],
            "days_since_previous_match": row["days_since_previous_match"],
        }

written = 0
with tempfile.NamedTemporaryFile(
    mode="w",
    encoding="utf-8",
    dir=OUTPUT.parent,
    prefix=".ml-training-v3-",
    delete=False,
) as output:
    temporary = Path(output.name)

try:
    with V2_ROWS.open(encoding="utf-8") as source, temporary.open(
        "w", encoding="utf-8"
    ) as output:
        for line in source:
            row = json.loads(line)
            key = identity(row)

            if key not in context:
                raise ValueError(f"Missing v2 account context: {key}")

            earlier = context[key]
            if (
                row["observed_at"] != earlier["observed_at"]
                or row["amount"] != earlier["amount"]
            ):
                raise ValueError(f"Context and example disagree: {key}")

            count = earlier["prior_matching_90d_count"]
            mean = earlier["prior_matching_90d_mean"]
            days = earlier["days_since_previous_match"]

            if not 0 <= count <= row["prior_count"]:
                raise ValueError(f"Invalid matching count: {key}")
            if (count == 0) != (mean is None):
                raise ValueError(f"Invalid matching mean: {key}")
            if (count == 0) != (days is None):
                raise ValueError(f"Invalid matching date: {key}")

            row["transaction_name"] = earlier["transaction_name"]
            row["prior_matching_90d_count"] = count
            row["prior_matching_90d_mean"] = mean
            row["days_since_previous_match"] = days

            row["features"]["log_matching_count"] = math.log1p(count)
            row["features"]["log_amount_ratio_matching"] = (
                math.log1p(row["amount"] / max(mean, 1.0))
                if count
                else row["features"]["log_amount_ratio"]
            )

            output.write(json.dumps(row, allow_nan=False) + "\n")
            written += 1

    if written != 123654:
        raise ValueError(f"Expected 123654 examples, wrote {written}")

    os.replace(temporary, OUTPUT)
finally:
    temporary.unlink(missing_ok=True)

print("Context rows indexed:", len(context))
print("V3 detector examples:", written)
print("Saved:", OUTPUT)
