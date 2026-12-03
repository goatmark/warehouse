-- rpt_spend_monthly.sql
{{ config(materialized='table') }}

-- Personal card spend at month x category grain. Every surface that shows a
-- monthly or category spend figure reads this model (or the merchant grain it
-- rolls up from). net_spend is the headline number; gross_spend and credits
-- are its two named components. month_* columns carry the month totals on
-- every row so no consumer has to add categories up itself.

with by_category as (
    select
        month
        , category
        , sum(gross_spend)   as gross_spend
        , sum(credits)       as credits
        , sum(net_spend)     as net_spend
        , sum(transactions)  as transactions
        , any_value(as_of_date) as as_of_date
    from {{ ref('rpt_spend_merchant_monthly') }}
    group by 1, 2
)

select
    month
    , category
    , round(gross_spend, 2) as gross_spend
    , round(credits, 2)     as credits
    , round(net_spend, 2)   as net_spend
    , transactions
    , round(sum(gross_spend) over (partition by month), 2) as month_gross_spend
    , round(sum(credits) over (partition by month), 2)     as month_credits
    , round(sum(net_spend) over (partition by month), 2)   as month_net_spend
    , as_of_date
    -- The month containing as_of_date is still accruing transactions.
    , month = date_trunc(as_of_date, month) as is_as_of_month
    , month > date_trunc(as_of_date, month) as is_after_as_of
from by_category
