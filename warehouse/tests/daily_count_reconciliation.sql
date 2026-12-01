select venue,market_type,symbol,event_date
from (
  select venue,market_type,symbol,event_date,toInt64(aggregate_event_count) as delta
  from {{ ref('mart_market_daily') }}
  union all
  select venue,market_type,symbol,event_date,-toInt64(count()) as delta
  from {{ source('silver','fact_agg_trades') }}
  group by venue,market_type,symbol,event_date
)
group by venue,market_type,symbol,event_date
having sum(delta)!=0
