with events as (

    select *
    from {{ ref('stg_app_events') }}

),

enriched as (

    select
        event_id,
        session_id,
        user_id,
        order_id,
        restaurant_id,
        promo_code,
        device_platform,
        app_version,
        city,
        event_name,
        event_timestamp,
        ingested_at,
        event_properties,

        cast(event_timestamp as date) as event_date,
        date_part('hour', event_timestamp) as event_hour,

        case
            when event_name ilike '%order%' then 'order'
            when event_name ilike '%payment%' then 'payment'
            when event_name ilike '%restaurant%' then 'restaurant'
            when event_name ilike '%courier%' then 'courier'
            when event_name ilike '%promo%' then 'promotion'
            when event_name ilike '%login%'
              or event_name ilike '%signup%' then 'authentication'
            else 'other'
        end as event_category,

        count(*) over (
            partition by coalesce(session_id, event_id)
        ) as session_event_count

    from events

)

select *
from enriched
