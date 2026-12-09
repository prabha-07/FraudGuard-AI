# FraudGuard closure — 2026-12-09

Recorded at 2026-12-09T08:55:52.411683+00:00.

## Live Flink jobs stopped with savepoints

- Normalize SQL: `services/flink/sql/normalize-synthetic-live-v1.sql`
- Normalize savepoint: `file:///opt/flink/checkpoints/savepoints/savepoint-5a8a04-06f09d8ea33d`
- Features SQL: `services/flink/sql/features-synthetic-live-v1.sql`
- Features savepoint: `file:///opt/flink/checkpoints/savepoints/savepoint-8493b2-2ec106110ed9`

The savepoints live in VM2's persistent `flink_checkpoints` volume.
Restore each matching SQL job with
`-Dexecution.state-recovery.path=FILE_URI` after starting Kafka and
the Flink JobManager and TaskManagers. Restore normalization and
features from their respective savepoints. Do not rerun the SQL from
its original specific cutover offsets without restoration.

## Other retained state

- VM2 archive folder: `/home/exouser/fraudguard-checkpoints/20261209T085215Z`
- Kafka topics and consumer offsets: `kafka_data` volume.
- Online account state and pending/outbox cursors: `redis_data` volume.
- V3 model, case reports, and private investigation configuration:
  ignored VM2 `data/` directory and its restricted backup archive.
- VM3 database backup location:
  `~/fraudguard-db-backups/latest-backup.txt` on VM3.
- GPU model service: `fraudguard-vllm.service` on `fraudguardai-gpu`.

## Tested live result

Raw synthetic event -> full normalization -> full features ->
Redis account context -> v3 detector -> Kafka alert ->
PostgreSQL-enriched CrewAI case -> analyst dashboard.
Case `98f7e91d8337c837d59d7096` is pending human review.

`live_pipeline_probe_v1.py` was a one-off validation harness. Its
hard-coded score preview is stale after the test purchases; update
its context assumptions before any future use. Do not republish
tonight's raw test transactions.
