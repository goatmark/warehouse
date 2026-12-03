-- rpt_personal_series: the /admin/personal charts, pre-aggregated per grain.
-- One row per (grain, period_start) for grain in day | week | month, only for
-- periods that hold at least one measured value (no empty future buckets).
--
-- Rules the page used to apply in the browser, now owned here:
--   * weeks are ISO weeks (Monday start)
--   * sums treat a missing day as 0
--   * weight and lean body mass are means over measured days only and stay
--     null when nothing was measured in the period
--   * unique_plants is COUNT(DISTINCT plant) over the whole period, not a sum
--     of daily distinct counts (the browser summed daily counts, which counted
--     the same plant once per day it was eaten)
{{ config(materialized='table') }}

with daily as (
    select *
    from {{ ref('rpt_metrics') }}
    where date >= date '2023-01-01'
)

, grains as (
    select 'day' as grain union all
    select 'week' union all
    select 'month'
)

, bucketed as (
    select
        g.grain,
        case g.grain
            when 'day' then d.date
            when 'week' then date_trunc(d.date, isoweek)
            else date_trunc(d.date, month)
        end as period_start,
        d.*
    from daily d
    cross join grains g
)

, sums as (
    select
        grain,
        period_start,
        sum(total_workouts) as workouts,
        sum(total_reps) as reps,
        sum(total_sets) as sets,
        sum(total_volume_load_lbs) as volume_load_lbs,
        sum(total_runs) as runs,
        sum(minutes_run) as minutes_run,
        sum(miles_run) as miles_run,
        sum(calories_burned) as calories_burned,
        sum(total_expenses) as expenses,
        sum(total_revenue) as revenue,
        sum(total_dishes) as dishes,
        sum(recipe_cost) as recipe_cost,
        sum(total_spend) as shopping_spend,
        avg(avg_weight) as avg_weight,
        avg(avg_lean_body_mass) as avg_lean_body_mass,
        countif(avg_weight is not null) as weigh_in_days,
        countif(
            coalesce(total_workouts, total_reps, total_sets, total_volume_load_lbs,
                     total_runs, minutes_run, miles_run, calories_burned,
                     total_expenses, total_revenue, total_dishes, recipe_cost,
                     total_spend, avg_weight, avg_lean_body_mass) is not null
        ) as days_with_data
    from bucketed
    group by 1, 2
)

, plants as (
    select
        g.grain,
        case g.grain
            when 'day' then p.date
            when 'week' then date_trunc(p.date, isoweek)
            else date_trunc(p.date, month)
        end as period_start,
        count(distinct p.plant) as unique_plants
    from {{ ref('cln_recipe_log_flattened_plant') }} p
    cross join grains g
    where p.date >= date '2023-01-01'
    group by 1, 2
)

select
    s.grain,
    s.period_start,
    case s.grain
        when 'day' then s.period_start
        when 'week' then date_add(s.period_start, interval 6 day)
        else last_day(s.period_start, month)
    end as period_end,
    s.workouts,
    s.reps,
    s.sets,
    s.volume_load_lbs,
    s.runs,
    s.minutes_run,
    s.miles_run,
    s.calories_burned,
    s.expenses,
    s.revenue,
    s.dishes,
    p.unique_plants,
    s.recipe_cost,
    s.shopping_spend,
    s.avg_weight,
    s.avg_lean_body_mass,
    s.weigh_in_days,
    s.days_with_data
from sums s
left join plants p using (grain, period_start)
where s.days_with_data > 0
