{{ config(materialized='incremental', incremental_strategy='insert_overwrite',
          engine='MergeTree()', partition_by='(event_date,symbol)',
          order_by='(venue,market_type,symbol,minute_us)') }}
with grouped as (
    select src.venue, src.market_type, src.symbol, src.event_date,
           intDiv(src.event_time_us,60000000)*60000000 as minute_us,
           count() as event_count,
           sum(toDecimal256(src.quantity,18)) as quantity_total,
           sum(src.quote_notional) as notional_total,
           argMin(src.price,tuple(src.event_time_us,src.agg_trade_id)) as opening,
           max(src.price) as highest,
           min(src.price) as lowest,
           argMax(src.price,tuple(src.event_time_us,src.agg_trade_id)) as closing,
           sumIf(toDecimal256(src.quantity,18),src.buyer_is_maker) as maker_total,
           sumIf(toDecimal256(src.quantity,18),not src.buyer_is_maker) as nonmaker_total
    from {{ ref('stg_agg_trades') }} as src
    {% if is_incremental() %}
    where src.event_date=toDate('{{ var("source_date") }}') and src.symbol='{{ var("symbol") }}'
    {% endif %}
    group by src.venue, src.market_type, src.symbol, src.event_date, minute_us
)
select venue, market_type, symbol, event_date, minute_us,
       event_count as aggregate_event_count,
       quantity_total as base_quantity,
       notional_total as quote_notional,
       divideDecimal(notional_total,quantity_total,18) as vwap,
       opening as open_price, highest as high_price,
       lowest as low_price, closing as close_price,
       maker_total as maker_quantity, nonmaker_total as nonmaker_quantity
from grouped
