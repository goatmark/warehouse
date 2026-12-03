-- rpt_spend_daily.sql
{{ config(materialized='table') }}

-- Personal card spend per day, same definitions as rpt_spend_merchant_monthly
-- (gross_spend, credits, net_spend). Feeds daily pace charts and the
-- total_expenses column of rpt_metrics, so the personal metrics series and the
-- spend reports cannot drift apart.

with expenses as (
    select
        f.date
        , f.total_amount
    from {{ ref('rpt_finance') }} as f
    where f.transaction_type = 'Expense'
)

, as_of as (
    select max(posted_date) as as_of_date
    from {{ ref('rpt_finance') }}
)

select
    e.date
    , round(sum(if(e.total_amount < 0, -e.total_amount, 0)), 2) as gross_spend
    , round(sum(if(e.total_amount > 0, e.total_amount, 0)), 2)  as credits
    , round(-sum(e.total_amount), 2)                            as net_spend
    , count(*)                                                  as transactions
    , any_value(a.as_of_date)                                   as as_of_date
from expenses e
cross join as_of a
group by 1
