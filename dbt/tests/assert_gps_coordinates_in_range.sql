select *
from {{ ref('stg_driver_gps_pings') }}
where (latitude is not null and (latitude < -90 or latitude > 90))
   or (longitude is not null and (longitude < -180 or longitude > 180))
