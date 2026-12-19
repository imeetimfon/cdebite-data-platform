select
    nullif(trim("event_id"), '') as event_id,
    nullif(trim("session_id"), '') as session_id,
    nullif(trim("user_id"), '') as user_id,
    nullif(trim("order_id"), '') as order_id,
    nullif(trim("restaurant_id"), '') as restaurant_id,
    nullif(trim("promo_code"), '') as promo_code,
    lower(nullif(trim("device_platform"), '')) as device_platform,
    nullif(trim("app_version"), '') as app_version,
    nullif(trim("city"), '') as city,
    lower(nullif(trim("event_name"), '')) as event_name,
    "event_timestamp" as event_timestamp,
    "ingested_at" as ingested_at,
    "event_properties" as event_properties
from {{ source('raw', 'app_events') }}
