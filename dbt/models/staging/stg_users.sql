select
    nullif(trim("user_id"), '') as user_id,
    nullif(trim("full_name"), '') as full_name,
    lower(nullif(trim("email"), '')) as email,
    nullif(trim("phone_number"), '') as phone_number,
    nullif(trim("city"), '') as city,
    "signup_at",
    lower(nullif(trim("account_status"), '')) as account_status,
    "updated_at",
    "_source_system",
    "_source_dataset",
    "_ingested_at",
    "_batch_id"
from {{ source('raw', 'users') }}
