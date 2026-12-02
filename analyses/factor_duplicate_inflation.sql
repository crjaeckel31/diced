-- Quantifies the per-vehicle duplicate problem that fct_crash_factors fixes with DISTINCT.
-- Without it, a factor cited by several vehicles in one crash is counted once per vehicle.
select
    (select count(*) from {{ ref('int_crash_factors_unpivoted') }})  as rows_before_dedup,
    (select count(*) from {{ ref('fct_crash_factors') }})            as rows_after_dedup,
    round(100.0 * (
        (select count(*) from {{ ref('int_crash_factors_unpivoted') }})
        / (select count(*) from {{ ref('fct_crash_factors') }}) - 1
    ), 2)                                                            as inflation_pct
