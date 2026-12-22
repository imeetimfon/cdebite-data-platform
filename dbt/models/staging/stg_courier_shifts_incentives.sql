select
    nullif(trim("shift_id"), '') as shift_id,
    nullif(trim("courier_id"), '') as courier_id,
    nullif(trim("city"), '') as city,
    lower(nullif(trim("vehicle_type"), '')) as vehicle_type,
    try_to_timestamp_ntz(nullif(trim("shift_start_ts"), '')) as shift_start_ts,
    try_to_timestamp_ntz(nullif(trim("shift_end_ts"), '')) as shift_end_ts,
    try_to_decimal(nullif(trim("base_hourly_rate"), ''), 18, 2) as base_hourly_rate,
    try_to_decimal(nullif(trim("peak_bonus_per_order"), ''), 18, 2) as peak_bonus_per_order,
    "_source_system",
    "_source_dataset",
    "_ingested_at",
    "_batch_id"
from {{ source('raw', 'courier_shifts_incentives') }}
qualify row_number() over (
    partition by "shift_id"
    order by "_ingested_at" desc, "_batch_id" desc
) = 1
