select
    nullif(trim("campaign_promo_id"), '') as campaign_promo_id,
    nullif(trim("campaign_name"), '') as campaign_name,
    upper(nullif(trim("promo_code"), '')) as promo_code,
    lower(nullif(trim("discount_type"), '')) as discount_type,
    try_to_decimal(nullif(trim("discount_value"), ''), 18, 4) as discount_value,
    try_to_decimal(nullif(trim("min_order_subtotal"), ''), 18, 2) as min_order_subtotal,
    try_to_date(nullif(trim("start_date"), '')) as start_date,
    try_to_date(nullif(trim("end_date"), '')) as end_date,
    nullif(trim("target_city"), '') as target_city,
    "_source_system",
    "_source_dataset",
    "_ingested_at",
    "_batch_id"
from {{ source('raw', 'marketing_campaigns_promos') }}
qualify row_number() over (
    partition by "campaign_promo_id"
    order by "_ingested_at" desc, "_batch_id" desc
) = 1
