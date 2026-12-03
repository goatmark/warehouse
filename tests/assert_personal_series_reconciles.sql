-- Every grain of rpt_personal_series must add back to the same daily totals,
-- and the 'all' KPI row must equal the day-grain sums since its range_start.
with by_grain as (
  select grain,
         round(sum(coalesce(workouts, 0)), 4) as workouts,
         round(sum(coalesce(miles_run, 0)), 4) as miles_run,
         round(sum(coalesce(volume_load_lbs, 0)), 4) as volume_load_lbs,
         round(sum(coalesce(dishes, 0)), 4) as dishes
  from {{ ref('rpt_personal_series') }}
  group by 1
), day_totals as (
  select * from by_grain where grain = 'day'
), kpi_all as (
  select round(workouts, 4) as workouts, round(miles_run, 4) as miles_run,
         round(volume_load_lbs, 4) as volume_load_lbs, round(dishes, 4) as dishes
  from {{ ref('rpt_personal_kpis') }} where range_key = 'all'
)
select g.grain, 'grain' as check_name
from by_grain g cross join day_totals d
where g.workouts != d.workouts or g.miles_run != d.miles_run
   or g.volume_load_lbs != d.volume_load_lbs or g.dishes != d.dishes
union all
select 'all', 'kpi_all'
from kpi_all k cross join day_totals d
where k.workouts != d.workouts or k.miles_run != d.miles_run
   or k.volume_load_lbs != d.volume_load_lbs or k.dishes != d.dishes
