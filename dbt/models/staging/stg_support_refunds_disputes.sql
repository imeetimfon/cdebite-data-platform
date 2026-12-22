select
    nullif(trim("ticket_id"), '') as ticket_id,
    nullif(trim("order_id"), '') as order_id,
    lower(nullif(trim("reason"), '')) as reason,
    try_to_decimal(nullif(trim("refund_amount"), ''), 18, 2) as refund_amount,
    lower(nullif(trim("status"), '')) as status,
    try_to_timestamp_ntz(nullif(trim("created_at"), '')) as created_at,
    "_source_system",
    "_source_dataset",
    "_ingested_at",
    "_batch_id"
from {{ source('raw', 'support_refunds_disputes') }}
qualify row_number() over (
    partition by "ticket_id"
    order by "_ingested_at" desc, "_batch_id" desc
) = 1
