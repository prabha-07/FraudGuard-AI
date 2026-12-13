#!/usr/bin/env python3
"""Build tables, plots and interpretation from saved FraudGuard runs."""

import argparse
import csv
import json
import math
import re
import statistics
from collections import defaultdict
from datetime import datetime
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt


BASELINES = {
    5: "stage3_n5_20261212T214159Z.json",
    20: "stage3_n20_20261212T222433Z.json",
    50: "stage3_n50_20261212T223035Z.json",
}
REPEAT = "stage3_n20_20261212T224653Z.json"

UNITS = {
    "B": 1,
    "kB": 1000,
    "MB": 1000**2,
    "GB": 1000**3,
    "TB": 1000**4,
    "KiB": 1024,
    "MiB": 1024**2,
    "GiB": 1024**3,
    "TiB": 1024**4,
}


def quantity(value):
    match = re.fullmatch(
        r"\s*([\d.]+)\s*([A-Za-z]+)\s*",
        value,
    )
    if not match or match.group(2) not in UNITS:
        raise ValueError(
            f"Unrecognized Docker quantity: {value!r}"
        )
    return float(match.group(1)) * UNITS[match.group(2)]


def p95(values):
    ordered = sorted(values)
    return ordered[math.ceil(0.95 * len(ordered)) - 1]


def save_plot(path):
    plt.tight_layout()
    plt.savefig(path, dpi=200, bbox_inches="tight")
    plt.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--evaluation-dir",
        type=Path,
        default=Path("/data/evaluation"),
    )
    parser.add_argument(
        "--cases-dir",
        type=Path,
        default=Path("/data/investigations"),
    )
    args = parser.parse_args()

    base = args.evaluation_dir
    cases = args.cases_dir
    output = base / "stage4_report"
    output.mkdir(parents=True, exist_ok=True)

    plt.rcParams.update({
        "font.size": 11,
        "figure.facecolor": "white",
        "axes.spines.top": False,
        "axes.spines.right": False,
        "axes.grid": True,
    })

    # Select only the complete runs after the timestamp fix.
    with (
        base / "stage4_case_latency_baseline.csv"
    ).open(newline="") as handle:
        case_rows = list(csv.DictReader(handle))

    required_columns = {
        "users",
        "run_file",
        "event_to_case_seconds",
    }
    if (
        not case_rows
        or not required_columns.issubset(case_rows[0])
    ):
        actual = (
            list(case_rows[0])
            if case_rows
            else "empty CSV"
        )
        raise RuntimeError(
            "Unexpected case-latency CSV columns. "
            f"Expected {sorted(required_columns)}; "
            f"found {actual}"
        )

    results = []
    distributions = {}

    for users, filename in BASELINES.items():
        run = json.loads((base / filename).read_text())

        if (
            run["accepted"] != users
            or run["failures"]
            or run["missing_context_event_ids"]
            or run["missing_case_ids"]
            or run["bad_postgresql_evidence_event_ids"]
        ):
            raise RuntimeError(
                f"Baseline is incomplete: {filename}"
            )

        alerts = run["alerts_observed"]

        latencies = [
            float(row["event_to_case_seconds"])
            for row in case_rows
            if (
                int(row["users"]) == users
                and Path(row["run_file"]).name == filename
            )
        ]
        if len(latencies) != len(alerts):
            raise RuntimeError(
                f"{filename}: expected {len(alerts)} "
                f"case latencies; found {len(latencies)}"
            )

        distributions[users] = latencies
        start = datetime.fromisoformat(
            run["started_at_utc"]
        )

        case_times = [
            datetime.fromisoformat(
                json.loads(
                    (
                        cases / f"{alert_id}-case.json"
                    ).read_text()
                )["created_at"]
            )
            for alert_id in alerts.values()
        ]
        last_case_s = (
            max(case_times) - start
        ).total_seconds()

        results.append({
            "users": users,
            "accepted": run["accepted"],
            "contexts": users - len(
                run["missing_context_event_ids"]
            ),
            "busy_503_retries": run[
                "503_busy_retries"
            ],
            "other_failures": len(run["failures"]),
            "alerts_with_cases": len(case_times),
            "accept_p50_s": float(
                run["p50_accept_latency_s"]
            ),
            "accept_p95_s": float(
                run["p95_accept_latency_s"]
            ),
            "admission_wall_s": float(
                run["admission_wall_s"]
            ),
            "context_wall_s": float(
                run["context_wall_s"]
            ),
            "context_per_min": float(
                run["contexts_per_minute"]
            ),
            "case_p50_s": statistics.median(
                latencies
            ),
            "case_p95_s": p95(latencies),
            "last_case_s": last_case_s,
            "case_per_min": (
                60 * len(case_times) / last_case_s
            ),
        })

    with (
        output / "results_summary.csv"
    ).open("w", newline="") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=results[0].keys(),
        )
        writer.writeheader()
        writer.writerows(results)

    # Align resource samples with the repeat run,
    # from its first submitted request to its last case.
    repeat = json.loads(
        (base / REPEAT).read_text()
    )
    repeat_start = datetime.fromisoformat(
        repeat["started_at_utc"]
    )
    repeat_alerts = repeat["alerts_observed"]

    repeat_end = max(
        datetime.fromisoformat(
            json.loads(
                (
                    cases / f"{alert_id}-case.json"
                ).read_text()
            )["created_at"]
        )
        for alert_id in repeat_alerts.values()
    )

    per_container = defaultdict(list)
    inflight_samples = []
    window_samples = 0

    with (
        base / "stage4_vm2_repeat20.jsonl"
    ).open() as handle:
        for line in handle:
            sample = json.loads(line)
            when = datetime.fromisoformat(
                sample["utc"]
            )

            if not repeat_start <= when <= repeat_end:
                continue

            window_samples += 1
            if "ingress" in sample:
                inflight_samples.append(
                    int(
                        sample["ingress"][
                            "inflight"
                        ]
                    )
                )

            for container in sample.get(
                "containers", []
            ):
                name = container["Name"]
                if "fraudguard-ai-" not in name:
                    continue

                received, sent = (
                    quantity(part)
                    for part in container[
                        "NetIO"
                    ].split("/")
                )
                cpu = float(
                    container["CPUPerc"].rstrip("%")
                )
                memory = quantity(
                    container["MemUsage"].split("/")[0]
                )

                per_container[name].append((
                    when,
                    received,
                    sent,
                    cpu,
                    memory,
                ))

    network = []

    for name, samples in sorted(
        per_container.items()
    ):
        samples.sort(key=lambda item: item[0])

        if len(samples) < 2:
            continue

        # Docker NetIO counters accumulate over time.
        received = (
            samples[-1][1] - samples[0][1]
        )
        sent = (
            samples[-1][2] - samples[0][2]
        )

        if received < 0 or sent < 0:
            print(
                "Skipping reset network counters:",
                name,
            )
            continue

        network.append({
            "container": name,
            "samples": len(samples),
            "received_MB": round(
                received / 1_000_000, 3
            ),
            "sent_MB": round(
                sent / 1_000_000, 3
            ),
            "cpu_mean_percent": round(
                statistics.mean(
                    row[3] for row in samples
                ),
                2,
            ),
            "cpu_peak_percent": round(
                max(row[3] for row in samples),
                2,
            ),
            "memory_peak_MiB": round(
                max(row[4] for row in samples)
                / 1024**2,
                1,
            ),
        })

    if not network or not inflight_samples:
        raise RuntimeError(
            "No VM2 resource and ingress samples "
            "were found inside the repeat-run window"
        )

    with (
        output / "vm2_network_resources_repeat20.csv"
    ).open("w", newline="") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=network[0].keys(),
        )
        writer.writeheader()
        writer.writerows(network)

    labels = [
        str(row["users"]) for row in results
    ]

    fig, axes = plt.subplots(
        1, 2, figsize=(12, 4.2)
    )
    for ax, prefix, title in (
        (
            axes[0],
            "accept",
            "Submission to HTTP 202 "
            "(including retries)",
        ),
        (
            axes[1],
            "case",
            "Event to completed case "
            "(flagged events)",
        ),
    ):
        ax.plot(
            labels,
            [
                row[f"{prefix}_p50_s"]
                for row in results
            ],
            "o-",
            label="Median",
        )
        ax.plot(
            labels,
            [
                row[f"{prefix}_p95_s"]
                for row in results
            ],
            "s-",
            label="p95",
        )
        ax.set(
            title=title,
            xlabel="Concurrent customers",
            ylabel="Seconds",
        )
        ax.legend()
    save_plot(output / "latency.png")

    fig, axes = plt.subplots(
        1, 2, figsize=(12, 4.2)
    )
    axes[0].plot(
        labels,
        [
            row["context_per_min"]
            for row in results
        ],
        "o-",
        color="#156b7d",
    )
    axes[0].set(
        title="Finite-batch context completion",
        xlabel="Concurrent customers",
        ylabel="Contexts / minute",
    )
    axes[1].bar(
        labels,
        [
            row["busy_503_retries"]
            for row in results
        ],
        color="#e39635",
    )
    axes[1].set(
        title="Retryable admission rejections",
        xlabel="Concurrent customers",
        ylabel="HTTP 503 attempts",
    )
    save_plot(output / "capacity.png")

    plt.figure(figsize=(8, 4.5))
    plt.boxplot(
        [
            distributions[users]
            for users in BASELINES
        ],
        tick_labels=[
            str(users) for users in BASELINES
        ],
        showmeans=True,
    )
    plt.xlabel("Concurrent customers")
    plt.ylabel("Event-to-case seconds")
    plt.title(
        "Completed investigation latency"
    )
    save_plot(
        output / "case_latency_distribution.png"
    )

    selected = sorted(
        network,
        key=lambda row: (
            row["received_MB"]
            + row["sent_MB"]
        ),
        reverse=True,
    )[:8]

    fig, ax = plt.subplots(
        figsize=(11, 4.7)
    )
    positions = list(
        range(len(selected))
    )

    ax.bar(
        [position - 0.2 for position in positions],
        [
            row["received_MB"]
            for row in selected
        ],
        width=0.4,
        label="Received",
    )
    ax.bar(
        [position + 0.2 for position in positions],
        [
            row["sent_MB"]
            for row in selected
        ],
        width=0.4,
        label="Sent",
    )
    ax.set_xticks(
        positions,
        [
            row["container"]
            .removeprefix("fraudguard-ai-")
            .removesuffix("-1")
            for row in selected
        ],
        rotation=35,
        ha="right",
    )
    ax.set(
        ylabel="Approximate MB during repeat run",
        title="VM2 container network activity",
    )
    ax.legend()
    save_plot(output / "vm2_network.png")

    lines = [
        "# FraudGuard AI: Stage 3 and Stage 4 evaluation",
        "",
        "## Method",
        "",
        "One transaction per distinct customer at 5, "
        "20 and 50 concurrent callers. Ingress admits "
        "at most eight transactions awaiting context. "
        "The load client retries HTTP 503 responses "
        "until accepted. HTTP 202 means the API "
        "published to Kafka. The baseline files below "
        "are the successful runs after the event-time "
        "fix. The repeat 20-user run supplies resource "
        "measurements. Times are UTC.",
        "",
        "## Completed baseline runs",
        "",
        "| Users | Accepted / context ready | "
        "503 retry attempts | Other failures | "
        "Alerts / investigated cases | "
        "Acceptance p50 / p95 (s) | "
        "Contexts/min | Case median / p95 (s) | "
        "Batch start to last case (s) | "
        "Cases/min to last case |",
        "|---:|---:|---:|---:|---:|---:|"
        "---:|---:|---:|---:|",
    ]

    for row in results:
        lines.append(
            f"| {row['users']} "
            f"| {row['accepted']} / {row['contexts']} "
            f"| {row['busy_503_retries']} "
            f"| {row['other_failures']} "
            f"| {row['alerts_with_cases']} "
            f"| {row['accept_p50_s']:.2f} / "
            f"{row['accept_p95_s']:.2f} "
            f"| {row['context_per_min']:.2f} "
            f"| {row['case_p50_s']:.2f} / "
            f"{row['case_p95_s']:.2f} "
            f"| {row['last_case_s']:.2f} "
            f"| {row['case_per_min']:.2f} |"
        )

    lines += [
        "",
        "![Measured latencies](latency.png)",
        "",
        "![Context rate and 503 attempts](capacity.png)",
        "",
        "![Case latency distribution]"
        "(case_latency_distribution.png)",
        "",
        "## Repeat 20-user run: utilization and network",
        "",
        f"Measurement window: "
        f"{repeat_start.isoformat()} through "
        f"{repeat_end.isoformat()} "
        f"({(repeat_end - repeat_start).total_seconds():.1f} "
        f"seconds). VM2 contributed {window_samples} "
        f"in-window samples. Peak ingress inflight: "
        f"{max(inflight_samples)} / 8. The repeat "
        f"accepted {repeat['accepted']} / 20, "
        f"recorded {repeat['503_busy_retries']} "
        f"retryable 503 attempts, completed "
        f"{20 - len(repeat['missing_context_event_ids'])} "
        f"contexts, and produced "
        f"{len(repeat_alerts)} investigated cases.",
        "",
        "| VM2 container | Received MB | Sent MB | "
        "Mean / peak CPU % | Peak Docker memory MiB |",
        "|---|---:|---:|---:|---:|",
    ]

    for row in network:
        lines.append(
            f"| {row['container']} "
            f"| {row['received_MB']:.3f} "
            f"| {row['sent_MB']:.3f} "
            f"| {row['cpu_mean_percent']:.2f} / "
            f"{row['cpu_peak_percent']:.2f} "
            f"| {row['memory_peak_MiB']:.1f} |"
        )

    lines += [
        "",
        "![VM2 container network activity]"
        "(vm2_network.png)",
        "",
        "Docker NetIO counters are cumulative. "
        "The table subtracts the first in-window "
        "sample from the last for each container. "
        "Docker's displayed quantities are rounded, "
        "so network differences are approximate. "
        "Internal container traffic can appear at "
        "both endpoints: summing these rows does "
        "not give external VM bandwidth. Docker CPU "
        "can exceed 100% on multiple cores. Docker "
        "memory is not total host memory.",
        "",
        "VM3 PostgreSQL, from 31 samples within the "
        "same repeat window: mean CPU 0.51%, peak "
        "CPU 3.4%, peak Docker memory 51.1 MiB, "
        "approximately 0.10 MB received and "
        "0.08 MB sent. GPU VM, from 45 samples "
        "within that window: mean GPU activity "
        "64.1%, peak 88.0%, mean GPU memory "
        "activity 43.6%, peak allocated VRAM "
        "18,167 / 20,480 MiB. These VM3 and GPU "
        "figures come from the earlier measured "
        "summaries; this VM2 script does not "
        "recalculate their source files.",
        "",
        "## Performance interpretation",
        "",
        "- All 5, 20 and 50 distinct customer requests "
        "were eventually accepted and completed "
        "account context. Every observed alert "
        "had a completed case with PostgreSQL "
        "evidence. Other request failures were zero "
        "in these selected runs. The 742 HTTP 503 "
        "responses at 50 callers were retry "
        "attempts, not 742 failed customers.",
        "- Acceptance latency includes time waiting "
        "through client retries. The accepted/minute "
        "figure extrapolated from the extremely short "
        "5-user admission burst is not sustained "
        "throughput. The table reports measured "
        "finite-batch context completion rates.",
        "- Event-to-case median increased from about "
        "37.50 to 115.12 to 175.27 seconds as "
        "concurrent callers increased. The "
        "investigation worker and GPU were active "
        "during the repeat run. These observations "
        "are consistent with investigation work "
        "accumulating, but they do not separately "
        "measure time spent in CrewAI, vLLM, or "
        "PostgreSQL.",
        "- The earlier incomplete 20- and 50-user "
        "runs exposed a Redis millisecond timestamp "
        "collision. They predate the microsecond "
        "event-time fix and are excluded from the "
        "successful-run performance baseline.",
        "- The original 20-user run produced eight "
        "alerts, while its repeat produced twelve. "
        "Their alert fractions depend on input "
        "and evolving account history.",
        "- These tests represent finite synthetic "
        "batches with one request per customer. "
        "Sustained traffic, repeated requests per "
        "customer, per-stage latency breakdowns, "
        "and scaling/configuration comparisons "
        "were not measured.",
        "",
        "## Source files",
        "",
        *[
            f"- {filename}"
            for filename in BASELINES.values()
        ],
        "- stage4_case_latency_baseline.csv",
        f"- {REPEAT}",
        "- stage4_vm2_repeat20.jsonl",
        "- VM3: "
        "evaluation/stage4_vm3_repeat20.jsonl",
        "- GPU VM: "
        "~/fraudguard-evaluation/"
        "stage4_gpu_repeat20.csv",
        "",
    ]

    (output / "performance_report.md").write_text(
        "\n".join(lines)
    )

    print("Saved:", output)
    for row in results:
        print(
            f"N={row['users']}: "
            f"contexts={row['contexts']}, "
            f"cases={row['alerts_with_cases']}, "
            f"case median={row['case_p50_s']:.3f}s"
        )

    print("\nSelected VM2 network differences:")
    for row in network:
        if any(
            name in row["container"]
            for name in (
                "kafka",
                "flink",
                "investigation-worker",
                "transaction-ingress",
                "warehouse-loader",
            )
        ):
            print(
                f"{row['container']}: "
                f"received={row['received_MB']:.3f} MB, "
                f"sent={row['sent_MB']:.3f} MB"
            )


if __name__ == "__main__":
    main()
