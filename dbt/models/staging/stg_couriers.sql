select
    nullif(trim("courier_id"), '') as courier_id,
    nullif(trim("full_name"), '') as full_name,
    nullif(trim("phone_number"), '') as phone_number,
    nullif(trim("city"), '') as city,
    lower(nullif(trim("vehicle_type"), '')) as vehicle_type,
    "created_at",
    "_source_system",
    "_source_dataset",
    "_ingested_at",
    "_batch_id"
from {{ source('raw', 'couriers') }}
qualify row_number() over (
    partition by "courier_id"
    order by "_ingested_at" desc, "_batch_id" desc
) = 1
