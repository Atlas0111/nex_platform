select venue, market_type, symbol, event_date, agg_trade_id, event_time_us,
       event_time, price, quantity, buyer_is_maker, archive_sha256,
       multiplyDecimal(toDecimal256(price,18),toDecimal256(quantity,18),36) as quote_notional
from {{ source('silver','fact_agg_trades') }}
