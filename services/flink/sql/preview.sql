SET 'sql-client.execution.result-mode' = 'tableau';
SET 'execution.runtime-mode' = 'batch';

CREATE TABLE plaid_events (
    payload STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'txn.raw',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'fraudguard-preview',
    'scan.startup.mode' = 'earliest-offset',
    'scan.bounded.mode' = 'latest-offset',
    'format' = 'raw'
);

SELECT
    JSON_VALUE(payload, '$.customer_id') AS customer_id,
    JSON_VALUE(payload, '$.change_type') AS change_type,
    JSON_VALUE(payload, '$.transaction.date') AS transaction_date,
    CAST(JSON_VALUE(payload, '$.transaction.amount') AS DOUBLE) AS amount
FROM plaid_events
LIMIT 5;
