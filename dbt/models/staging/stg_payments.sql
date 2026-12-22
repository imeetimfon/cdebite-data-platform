select
    nullif(trim("payment_id"), '') as payment_id,
    nullif(trim("order_id"), '') as order_id,
    "amount",
    upper(nullif(trim("currency"), '')) as currency,
    nullif(trim("provider_txn_ref"), '') as provider_txn_ref,
    lower(nullif(trim("payment_method"), '')) as payment_method,
    lower(nullif(trim("payment_status"), '')) as payment_status,
    "attempt_number",
    "created_at",
    "updated_at",
    "_source_system",
    "_source_dataset",
    "_ingested_at",
    "_batch_id"
from {{ source('raw', 'payments') }}
