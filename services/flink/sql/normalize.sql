SET 'pipeline.name' = 'fraudguard-normalize';
SET 'execution.runtime-mode' = 'streaming';
SET 'execution.checkpointing.interval' = '30 s';
SET 'execution.checkpointing.storage' = 'filesystem';
SET 'execution.checkpointing.dir' = 'file:///opt/flink/checkpoints';

CREATE TABLE raw_transactions (
    payload STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'txn.raw',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'fraudguard-normalize',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'raw'
);

CREATE TABLE normalized_transactions (
    customer_id STRING,
    item_id STRING,
    change_type STRING,
    transaction_id STRING,
    account_id STRING,
    transaction_date STRING,
    amount DOUBLE,
    pending BOOLEAN,
    transaction_name STRING,
    merchant_name STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'txn.normalized',
    'properties.bootstrap.servers' = 'kafka:9092',
    'key.format' = 'raw',
    'key.fields' = 'customer_id',
    'value.format' = 'json',
    'value.fields-include' = 'ALL',
    'sink.delivery-guarantee' = 'at-least-once'
);

INSERT INTO normalized_transactions
SELECT
    JSON_VALUE(payload, '$.customer_id'),
    JSON_VALUE(payload, '$.item_id'),
    JSON_VALUE(payload, '$.change_type'),
    JSON_VALUE(payload, '$.transaction.transaction_id'),
    JSON_VALUE(payload, '$.transaction.account_id'),
    JSON_VALUE(payload, '$.transaction.date'),
    TRY_CAST(JSON_VALUE(payload, '$.transaction.amount') AS DOUBLE),
    TRY_CAST(JSON_VALUE(payload, '$.transaction.pending') AS BOOLEAN),
    JSON_VALUE(payload, '$.transaction.name'),
    JSON_VALUE(payload, '$.transaction.merchant_name')
FROM raw_transactions;
