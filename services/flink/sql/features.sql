SET 'pipeline.name' = 'fraudguard-transaction-features';
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '3';
SET 'execution.checkpointing.interval' = '30 s';
SET 'execution.checkpointing.storage' = 'filesystem';
SET 'execution.checkpointing.dir' = 'file:///opt/flink/checkpoints';

CREATE TABLE normalized_input (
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
    'properties.group.id' = 'fraudguard-transaction-features',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json'
);

CREATE TABLE transaction_features (
    customer_id STRING,
    item_id STRING,
    transaction_id STRING,
    change_type STRING,
    account_id STRING,
    transaction_date STRING,
    amount DOUBLE,
    pending BOOLEAN,
    merchant_name STRING,
    is_active BOOLEAN,
    is_outflow BOOLEAN,
    is_large_outflow BOOLEAN
) WITH (
    'connector' = 'kafka',
    'topic' = 'txn.features',
    'properties.bootstrap.servers' = 'kafka:9092',
    'key.format' = 'json',
    'key.fields' = 'customer_id;item_id;transaction_id',
    'value.format' = 'json',
    'value.fields-include' = 'ALL',
    'sink.delivery-guarantee' = 'at-least-once'
);

INSERT INTO transaction_features
SELECT
    customer_id,
    item_id,
    transaction_id,
    change_type,
    account_id,
    transaction_date,
    amount,
    pending,
    merchant_name,
    CASE WHEN change_type = 'removed' THEN FALSE ELSE TRUE END,
    CASE WHEN change_type = 'removed' THEN FALSE ELSE amount > 0 END,
    CASE WHEN change_type = 'removed' THEN FALSE ELSE amount >= 500 END
FROM normalized_input
WHERE customer_id IS NOT NULL
  AND item_id IS NOT NULL
  AND transaction_id IS NOT NULL;
