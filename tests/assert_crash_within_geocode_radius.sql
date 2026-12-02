-- Every geocoded crash must sit within the pre-filter radius of its matched segment.
-- Fails if the spatial join ever returns a match outside geocode_radius_deg.
select
    c.collision_id,
    ST_Distance(c.crash_point, s.geom) as distance_deg
from {{ ref('fct_crashes_enriched') }} c
join {{ ref('dim_street_segments') }} s using (segment_id)
where ST_Distance(c.crash_point, s.geom) > {{ var('geocode_radius_deg') }}
