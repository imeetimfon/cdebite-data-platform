select
    event_date,
    coalesce(city, 'unknown') as city,
    coalesce(device_platform, 'unknown') as device_platform,
    event_category,

    count(*) as total_events,
    count(distinct user_id) as unique_users,
    count(distinct session_id) as unique_sessions,
    count(distinct order_id) as events_linked_to_orders

from {{ ref('int_app_events_enriched') }}

group by
    event_date,
    coalesce(city, 'unknown'),
    coalesce(device_platform, 'unknown'),
    event_category
