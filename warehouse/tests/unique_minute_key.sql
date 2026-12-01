select venue,market_type,symbol,event_date,minute_us
from {{ ref('mart_market_1m') }}
group by venue,market_type,symbol,event_date,minute_us
having count()>1
