# FraudGuard checkpoint — 2026-12-08

Selected detector: iforest_v3. V4 was an experiment.
Warehouse loader stopped after checking consumer lag.
V3 Kafka replay checker has not been validated or deployed.

## Flink jobs before shutdown
Waiting for response...
No running jobs.

## New savepoints
No new savepoints; no running jobs were stopped.

## Warehouse offsets before shutdown

GROUP                   TOPIC                       PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                  HOST            CLIENT-ID
fraudguard-warehouse-v1 txn.account-context.full.v2 0          42776           42776           0               rdkafka-9ba8ce5c-a1dc-4b91-a729-ba3bf61746ea /172.20.0.5     rdkafka
fraudguard-warehouse-v1 txn.account-context.full.v2 1          43165           43165           0               rdkafka-9ba8ce5c-a1dc-4b91-a729-ba3bf61746ea /172.20.0.5     rdkafka
fraudguard-warehouse-v1 txn.features.full.v3        1          76452           76452           0               rdkafka-9ba8ce5c-a1dc-4b91-a729-ba3bf61746ea /172.20.0.5     rdkafka
fraudguard-warehouse-v1 txn.features.full.v3        2          76916           76916           0               rdkafka-9ba8ce5c-a1dc-4b91-a729-ba3bf61746ea /172.20.0.5     rdkafka
fraudguard-warehouse-v1 txn.features.full.v3        0          76923           76923           0               rdkafka-9ba8ce5c-a1dc-4b91-a729-ba3bf61746ea /172.20.0.5     rdkafka
fraudguard-warehouse-v1 txn.account-context.full.v2 2          43059           43059           0               rdkafka-9ba8ce5c-a1dc-4b91-a729-ba3bf61746ea /172.20.0.5     rdkafka
