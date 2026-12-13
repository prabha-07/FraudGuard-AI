# FraudGuard AI

**Streaming transaction screening and evidence-backed fraud investigation on Jetstream2.**

FraudGuard AI turns a stream of test transactions into reviewable cases. An anomaly detector screens each eligible transaction using its account history. When a transaction is flagged, an investigation worker combines the alert with PostgreSQL evidence and prepares a brief for a human analyst.

[Architecture](#high-level-design) · [Transaction journey](#transaction-journey) · [Running and evaluation](#running-and-evaluation) · [Repository guide](#repository-guide)

## High-level design

```mermaid
flowchart TB
    accTitle: FraudGuard AI high-level design
    accDescr: VM2 screens Kafka transactions and sends flagged events for CrewAI review. The warehouse loader writes evidence to PostgreSQL on VM3. CrewAI reads that evidence and calls vLLM on the GPU VM before saving an analyst case.
    subgraph APP["VM2 · Streaming and application"]
        IN["Synthetic producer or HTTP intake"]
        FLINK["Flink · Normalize and derive features"]
        CTX["Context workers · Redis account history"]
        SCORE["Isolation Forest v3 · Anomaly scoring"]
        LOAD["Warehouse loader"]
        CREW["CrewAI · Evidence and case review"]
        UI["Streamlit · Analyst dashboard"]

        IN -->|"Kafka raw events"| FLINK
        FLINK -->|"Kafka transaction features"| CTX
        CTX -->|"Kafka account context"| SCORE
        SCORE -->|"Kafka alerts for flagged events"| CREW
        CREW -->|"Structured case report"| UI
        FLINK -->|"Transaction features"| LOAD
        CTX -->|"Account context"| LOAD
    end

    subgraph WAREHOUSE["VM3 · Warehouse"]
        DB[("PostgreSQL · Transaction and account evidence")]
    end

    subgraph GPU["GPU VM · Model serving"]
        LLM["vLLM · Qwen3-8B-AWQ"]
    end

    LOAD -->|"Write evidence"| DB
    CREW -->|"Read evidence"| DB
    CREW -->|"Request inference"| LLM

    classDef stream fill:#e6f4ff,stroke:#2563a0,color:#102840
    classDef investigation fill:#dbf6ef,stroke:#137c6b,color:#133630
    classDef dependency fill:#f4eafb,stroke:#7950a4,color:#342143

    class IN,FLINK,CTX,SCORE,LOAD stream
    class CREW,UI investigation
    class DB,LLM dependency
```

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
