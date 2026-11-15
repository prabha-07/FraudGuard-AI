# FraudGuard AI deployment plan

## Current milestone: Phase 0

The private GitHub repository and SSH access to the Jetstream2 VM are in place. Next: prepare the VM, install Docker Engine and the Compose plugin, then run a container smoke test before adding application services.

## Development layout (one Jetstream2 m3.medium CPU VM)

Use one Docker Compose project in this repository. Add services incrementally:

| Stage | Container(s) | Responsibility |
| --- | --- | --- |
| 1 | Plaid connector | Create Sandbox Items, generate controlled transactions, synchronize updates, and publish canonical events |
| 2 | Kafka broker (KRaft) | Hold the `txn.raw` topic and decouple producers from consumers |
| 3 | Flink JobManager and TaskManager | Compute per-account streaming features from `txn.raw` |
| 4 | Redis | Store online features for later scoring and investigation |

The m3.medium flavor is listed as 8 vCPUs, 30 GB RAM, and 60 GB local storage. Measure actual free memory and disk space on this VM before choosing container memory limits or producing large test workloads.

## Network and data rules

- The VM has a host firewall allowing inbound SSH from the developer's Mac address. Keep the current SSH session open while checking access after any firewall change.
- Use a Compose bridge network and service names for container-to-container communication. Kafka, Redis, and Flink services need no public inbound ports in this development stage.
- Do not publish Docker ports on all interfaces. Docker port publishing can bypass assumptions about UFW filtering. If a UI is needed on the Mac, bind only to `127.0.0.1` on the VM and use an SSH tunnel.
- Keep Plaid keys in a local `.env` file excluded from Git. Keep broker logs, Redis state, and generated records in ignored local data or Docker volumes. Commit only code, sample configurations, and non-sensitive documentation.

## Later final-demo layout

After the phases work end to end, split the connector, Kafka, Flink and Redis, scoring/database, agents/RAG, and GPU inference into separate VM groups. Revisit Kafka advertised listeners, private inter-VM routing, authentication, storage, and resource limits at that point. This development Compose setup is intentionally sized and networked for one VM.

## Planned repository layout

- `compose.yaml`: single-VM service definitions, added during infrastructure setup
- `services/plaid/`: connector, generator, and transaction normalization
- `services/flink/`: streaming job and configuration
- `docs/`: setup, schema, and experiment notes
- `.env.example`: documented environment variable names without credentials
