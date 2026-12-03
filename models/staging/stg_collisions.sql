with source as (
    select *
    from {{ source('raw', 'collisions') }}
),

renamed as (
    select
        collision_id::varchar as collision_id,
        crash_date::date as crash_date,
        crash_time::varchar as crash_time,
        latitude::double as lat,
        longitude::double as lon,
        borough::varchar as borough,
        contributing_factor_vehicle_1::varchar as factor_1,
        contributing_factor_vehicle_2::varchar as factor_2,
        contributing_factor_vehicle_3::varchar as factor_3,
        contributing_factor_vehicle_4::varchar as factor_4,
        contributing_factor_vehicle_5::varchar as factor_5,
        number_of_persons_injured::integer as persons_injured,
        number_of_persons_killed::integer as persons_killed
    from source
    where latitude is not null
      and longitude is not null
)

select *
from renamed