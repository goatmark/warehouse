-- rpt_spend_monthly is one row per month x category; the merchant model is
-- one row per month x category x subcategory x merchant.
select 'monthly' as model, month, category, cast(null as string) subcategory, cast(null as string) merchant, count(*) n
from {{ ref('rpt_spend_monthly') }}
group by 1, 2, 3, 4, 5
having count(*) > 1
union all
select 'merchant', month, category, subcategory, merchant, count(*)
from {{ ref('rpt_spend_merchant_monthly') }}
group by 1, 2, 3, 4, 5
having count(*) > 1
