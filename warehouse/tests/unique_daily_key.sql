select venue,market_type,symbol,event_date
from {{ ref('mart_market_daily') }}
group by venue,market_type,symbol,event_date
having count()>1
