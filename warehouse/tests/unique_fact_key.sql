select venue,market_type,symbol,agg_trade_id
from {{ source('silver','fact_agg_trades') }}
group by venue,market_type,symbol,agg_trade_id
having count()>1
