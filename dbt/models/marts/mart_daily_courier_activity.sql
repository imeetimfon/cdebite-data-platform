select
    ping_date,
    courier_id,

    count(*) as total_gps_pings,
    count(distinct order_id) as distinct_orders,

    avg(speed_kmh) as average_speed_kmh,
    max(speed_kmh) as maximum_speed_kmh,
    avg(battery_pct) as average_battery_pct,

    count_if(is_valid_coordinate) as valid_coordinate_pings,
    count_if(not is_valid_coordinate) as invalid_coordinate_pings,

    round(
        100.0 * count_if(is_valid_coordinate) / nullif(count(*), 0),
        2
    ) as valid_coordinate_percentage

from {{ ref('int_driver_gps_pings_enriched') }}

group by
    ping_date,
    courier_id
