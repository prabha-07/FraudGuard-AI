import hashlib
import json
from collections import Counter
from datetime import datetime
from pathlib import Path

import joblib
import numpy as np
import sklearn
from sklearn.ensemble import IsolationForest
from sklearn.metrics import average_precision_score

DATA = Path("/data")
FEATURE_NAMES = (
    "log_amount",
    "log_amount_ratio",
    "log_matching_count",
    "log_amount_ratio_matching",
    "prior_7d_count",
    "merchant_is_new",
    "merchant_unknown",
    "is_weekend",
)
ALERT_FRACTION = 0.03
ANOMALY_SCENARIO = "injected_unusual_purchase"


def identity(row):
    return tuple(row[field] for field in (
        "customer_id", "item_id", "account_id", "transaction_id"
    ))


def train(data_dir):
    features_path = data_dir / "ml_training_rows_v3.jsonl"
    labels_path = data_dir / "synthetic" / "v2" / "evaluation_labels.jsonl"

    with features_path.open(encoding="utf-8") as file:
        rows = [json.loads(line) for line in file]

    days = np.asarray([
        datetime.fromisoformat(row["observed_at"]).date() for row in rows
    ])
    unique_days = sorted(set(days))
    if len(unique_days) < 10:
        raise ValueError("Need at least ten observation dates.")

    fit_end = unique_days[int(0.60 * len(unique_days)) - 1]
    calibration_end = unique_days[int(0.80 * len(unique_days)) - 1]
    fit_mask = days <= fit_end
    calibration_mask = (days > fit_end) & (days <= calibration_end)
    test_mask = days > calibration_end

    features = np.asarray([
        [row["features"][name] for name in FEATURE_NAMES] for row in rows
    ], dtype=np.float32)
    if not np.isfinite(features).all():
        raise ValueError("Detector inputs contain non-finite numbers.")

    model = IsolationForest(
        n_estimators=200,
        max_samples=min(1024, int(fit_mask.sum())),
        contamination="auto",
        n_jobs=2,
        random_state=42,
    )
    model.fit(features[fit_mask])

    calibration_scores = model.score_samples(features[calibration_mask])
    threshold = float(np.quantile(calibration_scores, ALERT_FRACTION))
    test_scores = model.score_samples(features[test_mask])
    test_flags = test_scores <= threshold

    labels = {}
    with labels_path.open(encoding="utf-8") as file:
        for line in file:
            row = json.loads(line)
            key = identity(row)
            if key in labels:
                raise ValueError(f"Duplicate evaluation label: {key}")
            labels[key] = row["scenario"]

    test_indices = np.flatnonzero(test_mask)
    scenarios = [labels.get(identity(rows[index])) for index in test_indices]
    labeled = np.asarray([scenario is not None for scenario in scenarios])
    anomalous = np.asarray([scenario == ANOMALY_SCENARIO for scenario in scenarios])
    if not anomalous.any() or not (labeled & ~anomalous).any():
        raise ValueError("The test period needs labeled anomalies and benign examples.")

    totals = Counter(scenario for scenario in scenarios if scenario is not None)
    flagged = Counter(
        scenario for scenario, flag in zip(scenarios, test_flags)
        if scenario is not None and flag
    )
    true_positives = int((test_flags & anomalous).sum())
    false_positives = int((test_flags & labeled & ~anomalous).sum())
    labeled_alerts = true_positives + false_positives

    metrics = {
        "model_version": "iforest_v3",
        "feature_names": FEATURE_NAMES,
        "fit_through": fit_end.isoformat(),
        "calibration_through": calibration_end.isoformat(),
        "fit_rows": int(fit_mask.sum()),
        "calibration_rows": int(calibration_mask.sum()),
        "test_rows": int(test_mask.sum()),
        "alert_threshold": threshold,
        "calibration_target_alert_rate": ALERT_FRACTION,
        "calibration_actual_alert_rate": float((calibration_scores <= threshold).mean()),
        "test_alert_rate": float(test_flags.mean()),
        "test_labeled_rows": int(labeled.sum()),
        "test_unmatched_rows": int((~labeled).sum()),
        "test_positive_rate": float(anomalous[labeled].mean()),
        "test_average_precision": float(average_precision_score(
            anomalous[labeled], -test_scores[labeled]
        )),
        "test_precision": true_positives / labeled_alerts if labeled_alerts else None,
        "test_recall": true_positives / int(anomalous.sum()),
        "test_false_positive_rate": false_positives / int((labeled & ~anomalous).sum()),
        "test_by_scenario": {
            name: {"rows": total, "flagged": flagged[name]}
            for name, total in sorted(totals.items())
        },
    }

    models = data_dir / "models"
    models.mkdir(exist_ok=True)
    bundle = {
        "model": model,
        "model_version": metrics["model_version"],
        "feature_names": FEATURE_NAMES,
        "alert_threshold": threshold,
        "fit_through": fit_end.isoformat(),
        "calibration_through": calibration_end.isoformat(),
        "sklearn_version": sklearn.__version__,
        "numpy_version": np.__version__,
    }
    for name, path in (("features", features_path), ("labels", labels_path)):
        with path.open("rb") as file:
            bundle[f"{name}_sha256"] = hashlib.file_digest(file, "sha256").hexdigest()

    joblib.dump(bundle, models / "iforest_v3.joblib")
    payload = json.dumps(metrics, indent=2, allow_nan=False)
    (models / "iforest_v3_metrics.json").write_text(payload + "\n", encoding="utf-8")
    print(payload)


if __name__ == "__main__":
    train(DATA)
