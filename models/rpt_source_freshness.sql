-- rpt_source_freshness: one row per monitored raw source with its latest
-- BUSINESS date (the day the workout, weigh-in, meal or transaction
-- happened), the per-source thresholds, and a status.
--
-- Generated from the dbt graph: every source with a freshness block in
-- models/*sources*.yml gets a row, using that block's loaded_at_field and
-- thresholds. Add or change a threshold there, never here.
--
-- A view, so status is computed when it is read (the admin homepage reads it
-- on render) and cannot itself go stale between dbt builds.
--
-- source = '<source_name>.<table_name>'.
-- status: ok | warn | error | empty (no rows at all).
--   warn  when days_behind >= warn_after_days
--   error when days_behind >= error_after_days
-- This matches `dbt source freshness`, because each loaded_at_field is the
-- business date cast to midnight UTC.
{{ config(materialized='view') }}

{%- set monitored = [] -%}
{%- if execute -%}
  {%- for node in graph.sources.values() | sort(attribute='unique_id') -%}
    {%- set fresh = node.freshness or {} -%}
    {%- if node.loaded_at_field and fresh.warn_after and fresh.warn_after.count -%}
      {%- do monitored.append(node) -%}
    {%- endif -%}
  {%- endfor -%}
{%- endif %}



with latest as (
{%- for node in monitored %}
  {%- set meta = node.meta or {} %}
  {%- set fresh = node.freshness %}
  select
    '{{ node.source_name }}' as source_name,
    '{{ node.name }}' as table_name,
    '{{ node.database }}.{{ node.schema }}.{{ node.identifier }}' as relation,
    '{{ meta.get("business_date", node.loaded_at_field) }}' as business_date_field,
    '{{ meta.get("entry", "loader") }}' as entry,
    '{{ meta.get("surface", "none") }}' as surface,
    date(max({{ node.loaded_at_field }})) as latest_business_date,
    {% if meta.get("load_stamp") -%}
    max(`{{ meta.get("load_stamp") }}`)
    {%- else -%}
    cast(null as timestamp)
    {%- endif %} as last_loaded_at,
    count(*) as row_count,
    cast({{ fresh.warn_after.count * {'day': 1, 'hour': 1/24, 'minute': 1/1440}[fresh.warn_after.period] }} as numeric) as warn_after_days,
    {% if fresh.error_after and fresh.error_after.count -%}
    cast({{ fresh.error_after.count * {'day': 1, 'hour': 1/24, 'minute': 1/1440}[fresh.error_after.period] }} as numeric)
    {%- else -%}
    cast(null as numeric)
    {%- endif %} as error_after_days
  from {{ source(node.source_name, node.name) }}
  {%- if not loop.last %}
  union all
  {%- endif %}
{%- endfor %}
{%- if monitored | length == 0 %}
  select
    cast(null as string) as source_name, cast(null as string) as table_name,
    cast(null as string) as relation, cast(null as string) as business_date_field,
    cast(null as string) as entry, cast(null as string) as surface,
    cast(null as date) as latest_business_date, cast(null as timestamp) as last_loaded_at,
    0 as row_count, cast(null as numeric) as warn_after_days, cast(null as numeric) as error_after_days
  limit 0
{%- endif %}
)

select
  concat(source_name, '.', table_name) as source,
  source_name,
  table_name,
  relation,
  business_date_field,
  entry,
  surface,
  latest_business_date,
  date_diff(current_date(), latest_business_date, day) as days_behind,
  warn_after_days,
  error_after_days,
  -- First threshold at which the source stops being ok (the warn line), in
  -- hours past the end of the latest business day, for hour-based readers.
  warn_after_days * 24 as threshold_hours,
  case
    when latest_business_date is null then 'empty'
    when error_after_days is not null
      and date_diff(current_date(), latest_business_date, day) >= error_after_days then 'error'
    when date_diff(current_date(), latest_business_date, day) >= warn_after_days then 'warn'
    else 'ok'
  end as status,
  last_loaded_at,
  row_count,
  current_timestamp() as checked_at
from latest
