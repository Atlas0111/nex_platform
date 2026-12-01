{{ config(materialized='incremental', incremental_strategy='insert_overwrite',
          engine='MergeTree()', partition_by='(event_date,symbol)',
          order_by='(venue,market_type,symbol,event_date)') }}
with grouped as (
    select src.venue, src.market_type, src.symbol, src.event_date,
           sum(src.aggregate_event_count) as event_count,
           sum(src.base_quantity) as quantity_total,
           sum(src.quote_notional) as notional_total,
           argMin(src.open_price,src.minute_us) as opening,
           max(src.high_price) as highest,
           min(src.low_price) as lowest,
           argMax(src.close_price,src.minute_us) as closing,
           sum(src.maker_quantity) as maker_total,
           sum(src.nonmaker_quantity) as nonmaker_total
    from {{ ref('mart_market_1m') }} as src
    {% if is_incremental() %}
    where src.event_date=toDate('{{ var("source_date") }}') and src.symbol='{{ var("symbol") }}'
    {% endif %}
    group by src.venue, src.market_type, src.symbol, src.event_date
)
select venue, market_type, symbol, event_date,
       event_count as aggregate_event_count,
       quantity_total as base_quantity,
       notional_total as quote_notional,
       divideDecimal(notional_total,quantity_total,18) as vwap,
       opening as open_price, highest as high_price,
       lowest as low_price, closing as close_price,
       maker_total as maker_quantity, nonmaker_total as nonmaker_quantity
from grouped
