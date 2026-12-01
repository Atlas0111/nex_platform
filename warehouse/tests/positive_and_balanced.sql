select * from {{ ref('mart_market_1m') }}
where aggregate_event_count=0 or base_quantity<=0 or quote_notional<=0
   or maker_quantity+nonmaker_quantity!=base_quantity
   or low_price>open_price or high_price<open_price
   or low_price>close_price or high_price<close_price
