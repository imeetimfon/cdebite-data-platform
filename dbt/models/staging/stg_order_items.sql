select
    nullif(trim("order_item_id"), '') as order_item_id,
    nullif(trim("order_id"), '') as order_id,
    nullif(trim("item_name"), '') as item_name,
    lower(nullif(trim("item_category"), '')) as item_category,
    "quantity",
    "unit_price",
    "line_total",
    "created_at",
    "_source_system",
    "_source_dataset",
    "_ingested_at",
    "_batch_id"
from {{ source('raw', 'order_items') }}
qualify row_number() over (
    partition by "order_item_id"
    order by "_ingested_at" desc, "_batch_id" desc
) = 1
