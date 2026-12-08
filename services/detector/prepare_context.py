import json
import math
import os
import tempfile
from datetime import date, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "data" / "ml_account_context_v1.jsonl"
OUTPUT = ROOT / "data" / "ml_training_rows_v2.jsonl"
MIN_PRIOR_PURCHASES = 5


def prepare():
    seen = set()
    written = 0
    skipped = 0
    observed_days = set()

    with tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=OUTPUT.parent, delete=False
    ) as output:
        temporary = Path(output.name)
        try:
            with SOURCE.open(encoding="utf-8") as source:
                for line in source:
                    row = json.loads(line)
                    identity = tuple(
                        row[field]
                        for field in ("source", "customer_id", "item_id", "transaction_id")
                    )
                    if identity in seen:
                        raise ValueError(f"Duplicate transaction in context: {identity}")
                    seen.add(identity)

                    prior_count = row["prior_count"]
                    recent_count = row["prior_7d_count"]
                    if not 0 <= recent_count <= prior_count:
                        raise ValueError(f"Invalid history counts: {identity}")
                    if prior_count < MIN_PRIOR_PURCHASES:
                        skipped += 1
                        continue

                    amount = float(row["amount"])
                    prior_mean = float(row["prior_mean"])
                    if not all(math.isfinite(v) and v > 0 for v in (amount, prior_mean)):
                        raise ValueError(f"Invalid amount or prior mean: {identity}")

                    observed_day = datetime.fromisoformat(row["observed_at"]).date()
                    observed_days.add(observed_day)
                    purchase_date = date.fromisoformat(row["transaction_date"])

                    row["features"] = {
                        "log_amount": math.log1p(amount),
                        "log_amount_ratio": math.log1p(amount / max(prior_mean, 1.0)),
                        "log_prior_count": math.log1p(prior_count),
                        "prior_7d_count": recent_count,
                        "merchant_is_new": int(row["merchant_is_new"] is True),
                        "merchant_unknown": int(row["merchant_unknown"] is True),
                        "is_weekend": int(purchase_date.weekday() >= 5),
                    }
                    output.write(json.dumps(row, allow_nan=False) + "\n")
                    written += 1

            if not written:
                raise ValueError("No eligible rows to write.")

            output.close()
            os.replace(temporary, OUTPUT)
        finally:
            temporary.unlink(missing_ok=True)

    print("Context transactions:", len(seen))
    print("Skipped for fewer than five prior purchases:", skipped)
    print("Detector examples written:", written)
    print("Observation dates:", min(observed_days), "to", max(observed_days))
    print("Saved:", OUTPUT)


if __name__ == "__main__":
    prepare()
