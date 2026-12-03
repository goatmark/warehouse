-- Every spend model must produce the same monthly gross, credits and net as
-- the raw Expense rows of rpt_finance, and net must equal gross - credits.
-- Returns offending months; zero rows passes.

with raw as (
    select
        date_trunc(date, month) as month
        , sum(if(total_amount < 0, -total_amount, 0)) as gross
        , sum(if(total_amount > 0, total_amount, 0))  as credits
        , -sum(total_amount)                          as net
    from {{ ref('rpt_finance') }}
    where transaction_type = 'Expense'
    group by 1
)

, merchant as (
    select month, sum(gross_spend) gross, sum(credits) credits, sum(net_spend) net
    from {{ ref('rpt_spend_merchant_monthly') }}
    group by 1
)

, monthly as (
    select
        month
        , sum(gross_spend) gross, sum(credits) credits, sum(net_spend) net
        , any_value(month_gross_spend) m_gross
        , any_value(month_credits) m_credits
        , any_value(month_net_spend) m_net
        , count(distinct month_net_spend) n_month_totals
    from {{ ref('rpt_spend_monthly') }}
    group by 1
)

, daily as (
    select date_trunc(date, month) as month, sum(gross_spend) gross, sum(credits) credits, sum(net_spend) net
    from {{ ref('rpt_spend_daily') }}
    group by 1
)

, metrics as (
    select date_trunc(date, month) as month, sum(total_expenses) net
    from {{ ref('rpt_metrics_daily') }}
    group by 1
)

select r.month, r.gross, r.credits, r.net, me.net merchant_net, mo.net monthly_net, mo.m_net, d.net daily_net, mt.net metrics_net
from raw r
left join merchant me using (month)
left join monthly mo using (month)
left join daily d using (month)
left join metrics mt using (month)
where abs(r.gross - me.gross) > 0.01 or abs(r.credits - me.credits) > 0.01 or abs(r.net - me.net) > 0.01
   or abs(r.gross - mo.gross) > 0.01 or abs(r.credits - mo.credits) > 0.01 or abs(r.net - mo.net) > 0.01
   or abs(r.gross - mo.m_gross) > 0.01 or abs(r.credits - mo.m_credits) > 0.01 or abs(r.net - mo.m_net) > 0.01
   or mo.n_month_totals != 1
   or abs(r.gross - d.gross) > 0.01 or abs(r.credits - d.credits) > 0.01 or abs(r.net - d.net) > 0.01
   or abs(r.net - (r.gross - r.credits)) > 0.01
   or abs(r.net - coalesce(mt.net, 0)) > 0.01
   or me.month is null or mo.month is null or d.month is null
