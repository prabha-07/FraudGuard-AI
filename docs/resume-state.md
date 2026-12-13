# Current FraudGuard resume state

Use [the 2026-12-09 checkpoint](checkpoint-2026-12-09.md) for the live v3 pipeline. The older notes below describe earlier prototypes.

---

# FraudGuard resume state — 2026-12-07

## Flink savepoints

- Normalize (`services/flink/sql/normalize.sql`):
  `file:///opt/flink/checkpoints/savepoints/savepoint-28f1f5-4f7db60ee787`
- Transaction features v2 (`services/flink/sql/features-v2.sql`):
  `file:///opt/flink/checkpoints/savepoints/savepoint-10c765-d97775ae9d4a`
- Account features v1 (`services/flink/sql/account-features.sql`):
  `file:///opt/flink/checkpoints/savepoints/savepoint-98bc01-ef727613dc6a`

Restore each SQL job from its corresponding savepoint using
`-Dexecution.state-recovery.path=...`. Start Kafka and the Flink
JobManager/TaskManagers before submitting the jobs. Restore all three
jobs, not just normalization.

## Other state

- Kafka topics and offsets: `kafka_data` Docker volume.
- Flink savepoint files: `flink_checkpoints` Docker volume.
- Redis persistence: `redis_data` Docker volume.
- Model and project data: ignored `data/` directory on the CPU VM.
- Analyst cases: `data/investigations/*-case.json`.
- GPU inference: `fraudguard-vllm.service` on the GPU VM.
- Dashboard: `analyst-dashboard` Compose service; access via SSH tunnel.
- Current investigation demonstration uses `offline_replay`.
- The detector is not yet a continuous Kafka-to-alert service.
