select
    nullif(trim("contract_id"), '') as contract_id,
    nullif(trim("restaurant_id"), '') as restaurant_id,
    nullif(trim("restaurant_name"), '') as restaurant_name,
    try_to_decimal(nullif(trim("commission_pct"), ''), 10, 4) as commission_pct,
    try_to_decimal(nullif(trim("onboarding_fee"), ''), 18, 2) as onboarding_fee,
    try_to_date(nullif(trim("effective_from"), '')) as effective_from,
    try_to_date(nullif(trim("effective_to"), '')) as effective_to,
    "_source_system",
    "_source_dataset",
    "_ingested_at",
    "_batch_id"
from {{ source('raw', 'restaurant_commission_contracts') }}
qualify row_number() over (
    partition by "contract_id"
    order by "_ingested_at" desc, "_batch_id" desc
) = 1
