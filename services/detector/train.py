import hashlib
import json
import os
from collections import Counter
from pathlib import Path

import joblib
import numpy as np
import sklearn
from sklearn.ensemble import IsolationForest


SOURCE = Path("/data/ml_training_rows.jsonl")
OUTPUT = Path("/data/models/iforest_v1.joblib")

FEATURE_NAMES = (
    "log_amount",
    "log_amount_ratio",
    "log_prior_count",
    "prior_7d_count",
    "merchant_is_new",
    "merchant_unknown",
    "is_weekend",
)

# This sets a demonstration alert budget, not an assumed fraud rate.
TRAINING_ALERT_FRACTION = 0.03

rows = [
    json.loads(line)
    for line in SOURCE.read_text(encoding="utf-8").splitlines()
    if line.strip()
]

dates = sorted({row["transaction_date"] for row in rows})
if len(dates) < 2:
    raise SystemExit("Need transactions on at least two dates.")

# Keep all rows from a given date on the same side of the split.
split_index = max(1, min(len(dates) - 1, int(len(dates) * 0.70)))
cutoff_date = dates[split_index - 1]

training = [
    row for row in rows if row["transaction_date"] <= cutoff_date
]
later = [
    row for row in rows if row["transaction_date"] > cutoff_date
]

if len(training) < 100 or len(later) < 20:
    raise SystemExit(
        f"Insufficient date split: {len(training)} training, "
        f"{len(later)} later rows."
    )


def matrix(examples):
    values = np.asarray(
        [
            [row["features"][name] for name in FEATURE_NAMES]
            for row in examples
        ],
        dtype=np.float64,
    )
    if not np.isfinite(values).all():
        raise ValueError("A model feature is not finite.")
    return values


model = IsolationForest(
    n_estimators=200,
    max_samples="auto",
    contamination="auto",
    n_jobs=2,
    random_state=42,
)
model.fit(matrix(training))

training_scores = model.score_samples(matrix(training))
threshold = float(
    np.quantile(training_scores, TRAINING_ALERT_FRACTION)
)

later_scores = model.score_samples(matrix(later))
later_flags = later_scores <= threshold

OUTPUT.parent.mkdir(parents=True, exist_ok=True)

bundle = {
    "model": model,
    "feature_names": FEATURE_NAMES,
    "alert_threshold": threshold,
    "training_alert_fraction": TRAINING_ALERT_FRACTION,
    "cutoff_date": cutoff_date,
    "training_count": len(training),
    "source_sha256": hashlib.sha256(SOURCE.read_bytes()).hexdigest(),
    "sklearn_version": sklearn.__version__,
    "numpy_version": np.__version__,
}
joblib.dump(bundle, OUTPUT)
os.chmod(OUTPUT, 0o600)

print("Training rows:", len(training))
print("Later diagnostic rows:", len(later))
print("Training cutoff date:", cutoff_date)
print("Training rows by customer:", dict(Counter(
    row["customer_id"] for row in training
)))
print("Later rows by customer:", dict(Counter(
    row["customer_id"] for row in later
)))
print("Alert threshold:", threshold)
print("Later rows below threshold:", int(later_flags.sum()))

print("Five lowest-scoring later examples:")
for row, score in sorted(
    zip(later, later_scores),
    key=lambda pair: pair[1],
)[:5]:
    print(
        row["transaction_date"],
        row["customer_id"],
        "amount:", row["amount"],
        "prior_mean:", round(row["prior_mean"], 2),
        "score:", round(float(score), 4),
        "flagged:", bool(score <= threshold),
    )

print("Saved model:", OUTPUT)
