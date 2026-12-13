# FraudGuard AI

FraudGuard AI is a cloud computing project for screening streamed transactions and preparing investigation cases for human review. It combines event processing, account history, anomaly detection, and evidence retrieval across three Jetstream2 instances.

## How it works

1. A transaction producer sends events to Kafka. The project includes a Plaid Sandbox integration and a reproducible synthetic workload for demonstrations and testing.
2. Apache Flink normalizes each event and derives transaction features. Redis keeps the account history and state needed to build live account context.
3. An Isolation Forest scores each eligible transaction against its context. Flagged events go to a Kafka alerts topic.
4. A CrewAI worker joins each alert with transaction and account evidence from PostgreSQL. It calls a Qwen model served by vLLM on the GPU instance and saves a structured case.
5. A Streamlit dashboard presents the case, the supporting evidence, and suggested checks for a human analyst.

The score indicates unusual behavior under the model. The case supports review and leaves the final decision with the analyst.

## Deployment

| Node | Responsibilities |
| --- | --- |
| Streaming and application VM | Kafka, Flink, Redis, scoring, transaction intake, investigation worker, and dashboard |
| Database VM | PostgreSQL warehouse and evidence lookup |
| GPU VM | vLLM inference for case analysis and synthesis |

Docker Compose describes the application services. Flink SQL lives in `services/flink/sql/`. The Plaid and synthetic producers, detector, warehouse loader, investigation worker, and dashboard live under `services/`.

## Working with the project

- See [deployment notes](docs/deployment-plan.md) and [resume notes](docs/resume-state.md) for the development setup and state recovery.
- See the [live pipeline checkpoint](https://github.com/prabha-07/FraudGuard-AI/blob/feature/live-v3-context/docs/checkpoint-2026-12-09.md) for the live context and investigation cutover.
- Configure service credentials locally. The running system also needs the appropriate model artifacts, synthetic input or sandbox credentials, and service state for a restored deployment.
- The demo uses test data. Evaluation covers process recovery, concurrent submissions, HTTP backpressure, and the time from submission through case creation.

Built as a team project for E516 Engineering Cloud Computing.
