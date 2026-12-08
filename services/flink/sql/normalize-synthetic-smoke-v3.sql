SET 'pipeline.name' = 'fraudguard-normalize-synthetic-smoke-v3';
SET 'execution.runtime-mode' = 'streaming';
SET 'execution.checkpointing.interval' = '30 s';
SET 'execution.checkpointing.storage' = 'filesystem';
SET 'execution.checkpointing.dir' = 'file:///opt/flink/checkpoints';

CREATE TABLE synthetic_raw (
    payload STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'txn.synthetic.smoke.v1',
    'properties.bootstrap.servers' = 'kafka:9092',
    'properties.group.id' = 'fraudguard-normalize-synthetic-smoke-v3',
    'scan.startup.mode' = 'earliest-offset',
    'scan.bounded.mode' = 'latest-offset',
    'format' = 'raw'
);

CREATE TABLE normalized_smoke (
    schema_version INT,
    source STRING,
    event_id STRING,
    observed_at STRING,
    customer_id STRING,
    item_id STRING,
    change_type STRING,
    transaction_id STRING,
    account_id STRING,
    authorized_date STRING,
    transaction_date STRING,
    amount DOUBLE,
    pending BOOLEAN,
    pending_transaction_id STRING,
    transaction_name STRING,
    merchant_name STRING,
    payment_channel STRING,
    iso_currency_code STRING,
    category_primary STRING,
    category_detailed STRING,
    category_confidence STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'txn.normalized.smoke.v3',
    'properties.bootstrap.servers' = 'kafka:9092',
    'key.format' = 'json',
    'key.fields' = 'customer_id;item_id;transaction_id',
    'value.format' = 'json',
    'value.fields-include' = 'ALL',
    'sink.delivery-guarantee' = 'at-least-once'
);

INSERT INTO normalized_smoke
SELECT
    3,
    JSON_VALUE(payload, '$.source'),
    JSON_VALUE(payload, '$.event_id'),
    JSON_VALUE(payload, '$.observed_at'),
    JSON_VALUE(payload, '$.customer_id'),
    JSON_VALUE(payload, '$.item_id'),
    JSON_VALUE(payload, '$.change_type'),
    JSON_VALUE(payload, '$.transaction.transaction_id'),
    JSON_VALUE(payload, '$.transaction.account_id'),
    JSON_VALUE(payload, '$.transaction.authorized_date'),
    JSON_VALUE(payload, '$.transaction.date'),
    TRY_CAST(JSON_VALUE(payload, '$.transaction.amount') AS DOUBLE),
    TRY_CAST(JSON_VALUE(payload, '$.transaction.pending') AS BOOLEAN),
    JSON_VALUE(payload, '$.transaction.pending_transaction_id'),
    JSON_VALUE(payload, '$.transaction.name'),
    JSON_VALUE(payload, '$.transaction.merchant_name'),
    JSON_VALUE(payload, '$.transaction.payment_channel'),
    JSON_VALUE(payload, '$.transaction.iso_currency_code'),
    JSON_VALUE(payload, '$.transaction.personal_finance_category.primary'),
    JSON_VALUE(payload, '$.transaction.personal_finance_category.detailed'),
    JSON_VALUE(payload, '$.transaction.personal_finance_category.confidence_level')
FROM synthetic_raw
WHERE JSON_VALUE(payload, '$.customer_id') IS NOT NULL
  AND JSON_VALUE(payload, '$.item_id') IS NOT NULL
  AND JSON_VALUE(payload, '$.transaction.transaction_id') IS NOT NULL;
