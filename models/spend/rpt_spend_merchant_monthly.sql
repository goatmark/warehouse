-- rpt_spend_merchant_monthly.sql
{{ config(materialized='table') }}

-- Personal card spend at month x category x subcategory x merchant grain.
-- The single source of personal spend numbers: rpt_spend_monthly and
-- rpt_spend_daily derive from the same expense rows and must reconcile to it
-- (tests/assert_spend_models_reconcile.sql).
--
-- Definitions (transaction_type = 'Expense' rows of rpt_finance):
--   gross_spend = money out: sum of charges (amount < 0), as a positive number
--   credits     = money back: refunds, reimbursements, statement credits
--                 (amount > 0), as a positive number
--   net_spend   = gross_spend - credits. The headline spend figure.
-- `month` follows rpt_finance.date, which attributes a rent reimbursement
-- received on or after the 20th to the month whose rent it covers.
-- as_of_date is the latest transaction posting date in the warehouse, not the
-- sync time: the date through which these numbers are complete.

with expenses as (
    select
        date_trunc(f.date, month) as month
        , f.category
        , f.subcategory
        , f.merchant
        , f.total_amount
    from {{ ref('rpt_finance') }} as f
    where f.transaction_type = 'Expense'
)

, as_of as (
    select max(posted_date) as as_of_date
    from {{ ref('rpt_finance') }}
)

select
    e.month
    , e.category
    , e.subcategory
    , e.merchant
    , round(sum(if(e.total_amount < 0, -e.total_amount, 0)), 2) as gross_spend
    , round(sum(if(e.total_amount > 0, e.total_amount, 0)), 2)  as credits
    , round(-sum(e.total_amount), 2)                            as net_spend
    , count(*)                                                  as transactions
    , countif(e.total_amount < 0)                               as charge_count
    , countif(e.total_amount > 0)                               as credit_count
    , any_value(a.as_of_date)                                   as as_of_date
from expenses e
cross join as_of a
group by 1, 2, 3, 4
