-- rpt_personal_kpis: the KPI row on /admin/personal, one row per range
-- preset (30d, 90d, 6m, ytd, 1y, all), current period vs the equally long
-- period just before it.
--
-- Range rules (formerly computed in the browser):
--   anchor_date = the newest day in rpt_metrics (today, UTC)
--   30d  = anchor - 29 days .. anchor        90d = anchor - 89 .. anchor
--   6m   = anchor - 6 months + 1 day ..      1y  = anchor - 12 months + 1 day ..
--   ytd  = Jan 1 of the anchor year ..       all = 2023-01-01 .. (the page's floor)
--   previous period = the span_days days immediately before range_start
-- Sums treat a missing day as 0. latest_weight is the last measured weight
-- inside the window. *_delta_pct is null when the previous window has no
-- data at all or its value is 0, so the page shows no arrow.
{{ config(materialized='table') }}

with daily as (
    select *
    from {{ ref('rpt_metrics') }}
    where date >= date '2023-01-01'
)

, anchor as (
    select max(date) as anchor_date, min(date) as floor_date from daily
)

, ranges as (
    select r.range_key, r.sort_order, a.anchor_date,
        case r.range_key
            when '30d' then date_sub(a.anchor_date, interval 29 day)
            when '90d' then date_sub(a.anchor_date, interval 89 day)
            when '6m' then date_add(date_sub(a.anchor_date, interval 6 month), interval 1 day)
            when 'ytd' then date_trunc(a.anchor_date, year)
            when '1y' then date_add(date_sub(a.anchor_date, interval 12 month), interval 1 day)
            when 'all' then a.floor_date
        end as range_start
    from anchor a
    cross join unnest([
        struct('30d' as range_key, 1 as sort_order),
        struct('90d', 2), struct('6m', 3), struct('ytd', 4), struct('1y', 5), struct('all', 6)
    ]) r
)

, windows as (
    select
        range_key, sort_order, anchor_date, range_start,
        date_diff(anchor_date, range_start, day) + 1 as span_days,
        date_sub(range_start, interval date_diff(anchor_date, range_start, day) + 1 day) as prev_start,
        date_sub(range_start, interval 1 day) as prev_end
    from ranges
)

, flagged as (
    select
        d.*,
        coalesce(total_workouts, total_reps, total_sets, total_volume_load_lbs,
                 total_runs, minutes_run, miles_run, calories_burned,
                 total_expenses, total_revenue, total_dishes, recipe_cost,
                 total_spend, avg_weight, avg_lean_body_mass) is not null as has_data
    from daily d
)

, agg as (
    select
        w.range_key,
        period,
        sum(f.total_workouts) as workouts,
        sum(f.miles_run) as miles_run,
        sum(f.total_volume_load_lbs) as volume_load_lbs,
        sum(f.total_expenses) as expenses,
        sum(f.total_dishes) as dishes,
        sum(f.recipe_cost) as recipe_cost,
        array_agg(f.avg_weight ignore nulls order by f.date desc limit 1)[safe_offset(0)] as latest_weight,
        logical_or(f.has_data) as has_data
    from windows w
    cross join unnest(['cur', 'prev']) as period
    join flagged f
      on f.date between if(period = 'cur', w.range_start, w.prev_start)
                    and if(period = 'cur', w.anchor_date, w.prev_end)
    group by 1, 2
)

, cur as (select * from agg where period = 'cur')
, prev as (select * from agg where period = 'prev')

, last_weigh_in as (
    select max(date) as last_weight_date from {{ ref('cln_weights') }} where weight is not null
)

select
    w.range_key,
    w.sort_order,
    w.anchor_date,
    w.range_start,
    w.span_days,
    w.prev_start,
    w.prev_end,
    coalesce(c.workouts, 0) as workouts,
    coalesce(c.miles_run, 0) as miles_run,
    coalesce(c.volume_load_lbs, 0) as volume_load_lbs,
    coalesce(c.expenses, 0) as expenses,
    coalesce(c.dishes, 0) as dishes,
    coalesce(c.recipe_cost, 0) as recipe_cost,
    c.latest_weight,
    coalesce(p.workouts, 0) as prev_workouts,
    coalesce(p.miles_run, 0) as prev_miles_run,
    coalesce(p.volume_load_lbs, 0) as prev_volume_load_lbs,
    coalesce(p.expenses, 0) as prev_expenses,
    coalesce(p.dishes, 0) as prev_dishes,
    p.latest_weight as prev_latest_weight,
    coalesce(p.has_data, false) as prev_has_data,
    if(coalesce(p.has_data, false) and coalesce(p.workouts, 0) != 0,
       (coalesce(c.workouts, 0) - p.workouts) / abs(p.workouts) * 100, null) as workouts_delta_pct,
    if(coalesce(p.has_data, false) and coalesce(p.miles_run, 0) != 0,
       (coalesce(c.miles_run, 0) - p.miles_run) / abs(p.miles_run) * 100, null) as miles_run_delta_pct,
    if(coalesce(p.has_data, false) and coalesce(p.volume_load_lbs, 0) != 0,
       (coalesce(c.volume_load_lbs, 0) - p.volume_load_lbs) / abs(p.volume_load_lbs) * 100, null) as volume_load_delta_pct,
    if(coalesce(p.has_data, false) and coalesce(p.expenses, 0) != 0,
       (coalesce(c.expenses, 0) - p.expenses) / abs(p.expenses) * 100, null) as expenses_delta_pct,
    if(coalesce(p.has_data, false) and coalesce(p.dishes, 0) != 0,
       (coalesce(c.dishes, 0) - p.dishes) / abs(p.dishes) * 100, null) as dishes_delta_pct,
    if(coalesce(p.has_data, false) and c.latest_weight is not null and coalesce(p.latest_weight, 0) != 0,
       (c.latest_weight - p.latest_weight) / abs(p.latest_weight) * 100, null) as weight_delta_pct,
    lw.last_weight_date
from windows w
left join cur c using (range_key)
left join prev p using (range_key)
cross join last_weigh_in lw
