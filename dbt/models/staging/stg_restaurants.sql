select
    nullif(trim("restaurant_id"), '') as restaurant_id,
    nullif(trim("restaurant_name"), '') as restaurant_name,
    lower(nullif(trim("cuisine_type"), '')) as cuisine_type,
    nullif(trim("city"), '') as city,
    nullif(trim("street_address"), '') as street_address,
    "latitude",
    "longitude",
    "avg_prep_time_mins",
    "is_active",
    "created_at",
    "updated_at",
    "_source_system",
    "_source_dataset",
    "_ingested_at",
    "_batch_id"
from {{ source('raw', 'restaurants') }}
