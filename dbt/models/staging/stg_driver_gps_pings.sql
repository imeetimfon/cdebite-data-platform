with source_data as (

    select
        nullif(trim("ping_id"), '') as ping_id,
        nullif(trim("courier_id"), '') as courier_id,
        nullif(trim("order_id"), '') as order_id,
        "battery_pct" as battery_pct,
        "ping_timestamp" as ping_timestamp,
        "received_at" as received_at,
        "latitude" as latitude,
        "longitude" as longitude,
        "heading_deg" as heading_deg,
        "accuracy_m" as accuracy_m,
        "speed_kmh" as speed_kmh,
        lower(nullif(trim("courier_status"), '')) as courier_status
    from {{ source('raw', 'driver_gps_pings') }}

),

ranked as (

    select
        *,
        row_number() over (
            partition by ping_id
            order by received_at desc
        ) as row_num
    from source_data

)

select
    ping_id,
    courier_id,
    order_id,
    battery_pct,
    ping_timestamp,
    received_at,
    latitude,
    longitude,
    heading_deg,
    accuracy_m,
    speed_kmh,
    courier_status
from ranked
where row_num = 1
