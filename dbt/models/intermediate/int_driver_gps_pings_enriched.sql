with pings as (

    select *
    from {{ ref('stg_driver_gps_pings') }}

),

enriched as (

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
        courier_status,

        cast(ping_timestamp as date) as ping_date,

        case
            when latitude between -90 and 90
             and longitude between -180 and 180
                then true
            else false
        end as is_valid_coordinate,

        case
            when speed_kmh is null then 'unknown'
            when speed_kmh < 5 then 'low'
            when speed_kmh < 25 then 'moderate'
            else 'high'
        end as speed_band,

        case
            when accuracy_m is null then 'unknown'
            when accuracy_m <= 20 then 'high'
            when accuracy_m <= 50 then 'medium'
            else 'low'
        end as accuracy_band

    from pings

)

select *
from enriched
