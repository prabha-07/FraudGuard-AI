# FraudGuard AI

**Streaming transaction screening and evidence-backed fraud investigation on Jetstream2.**

FraudGuard AI turns a stream of test transactions into reviewable cases. An anomaly detector screens each eligible transaction using its account history. When a transaction is flagged, an investigation worker combines the alert with PostgreSQL evidence and prepares a brief for a human analyst.

[Architecture](#high-level-design) · [Transaction journey](#transaction-journey) · [Running and evaluation](#running-and-evaluation) · [Repository guide](#repository-guide)

## High-level design

![FraudGuard AI overview: stream transactions, score for anomalies, and investigate flagged events for analyst review.](docs/assets/fraudguard-overview.svg)

Kafka connects the stream processing stages and separates scoring from investigation. PostgreSQL stores evidence for the investigation worker. The GPU VM serves inference for case analysis and review.

## Transaction journey

| Step | What happens |
| --- | --- |
| **1. Submit** | The live demo producer or HTTP intake publishes a synthetic transaction to Kafka. A separate Plaid Sandbox connector supports test ingestion. |
| **2. Enrich** | Flink normalizes the event and derives transaction features. Context workers use Redis account history to add behavioral features such as recent outflow counts and merchant novelty. |
| **3. Score** | Isolation Forest v3 scores eligible transactions against the configured threshold. Flagged events publish to the Kafka alerts topic. |
| **4. Investigate** | CrewAI reads the alert and matching PostgreSQL evidence, including account context and recent activity. It uses vLLM for analysis and review, then saves a structured case. |
| **5. Review** | The Streamlit dashboard shows the alert, evidence, possible explanations, and recommended checks. A human analyst makes the final decision. |

## Running and evaluation

The live workflow uses Docker Compose on VM2, a PostgreSQL service on VM3, and a separate vLLM service on the GPU VM. A working deployment also needs a trained model, seeded accounts or test data, and local service configuration. For an existing deployment, use the matching Flink savepoints and persisted Kafka and Redis state when resuming.

- **Live demo.** [Demo producer](services/detector/demo_stream_v3.py) submits synthetic transactions and follows their progress through Kafka. Flagged transactions appear as case reports for the dashboard.
- **Concurrency.** [Stage 3 load test](services/detector/load_test_stage3_v1.py) exercises concurrent HTTP submissions. We tested bursts of 5, 20, and 50 synthetic customers and checked that the API returned a retryable `503 Server Busy` when admission was full.
- **Performance.** [Stage 4 report generator](services/evaluation/stage4_report_v1.py) reads saved evaluation results to produce tables and plots for latency, throughput, and resource use.

The evaluation used test transactions and finite bursts. An anomaly score measures unusual activity under the model and gives analysts a starting point for review.

## Repository guide

| Path | Contents |
| --- | --- |
| [`compose.yaml`](compose.yaml) | Container definitions for the application and streaming services |
| [`services/plaid/`](services/plaid/) and [`services/simulator/`](services/simulator/) | Plaid Sandbox integration and synthetic data generation |
| [`services/flink/sql/`](services/flink/sql/) and [`services/detector/`](services/detector/) | Stream transformations, live account context, scoring, intake, and demo tools |
| [`services/warehouse/`](services/warehouse/) and [`services/investigation/`](services/investigation/) | Warehouse loading, evidence retrieval, and case generation |
| [`services/dashboard/`](services/dashboard/) and [`services/evaluation/`](services/evaluation/) | Analyst UI and performance reporting |
| [`docs/`](docs/) | [Deployment notes](docs/deployment-plan.md), [live pipeline checkpoint](docs/checkpoint-2026-12-09.md), and [resume notes](docs/resume-state.md) |

Built for **E516 Engineering Cloud Computing**.
