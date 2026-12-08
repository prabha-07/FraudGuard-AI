SET 'pipeline.name' = 'fraudguard-synthetic-smoke-preview';
SET 'sql-client.execution.result-mode' = 'TABLEAU';
SET 'execution.runtime-mode' = 'batch';

CREATE TABLE synthetic_smoke (
    payload STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'txn.synthetic.smoke.v1',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'fraudguard-synthetic-smoke-preview',
    'scan.startup.mode' = 'earliest-offset',
    'scan.bounded.mode' = 'latest-offset',
    'format' = 'raw'
);

SELECT
    JSON_VALUE(payload, '$.change_type') AS change_type,
    COUNT(*) AS event_count
FROM synthetic_smoke
GROUP BY JSON_VALUE(payload, '$.change_type');
