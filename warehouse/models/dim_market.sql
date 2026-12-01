{{ config(materialized='table', engine='MergeTree()', order_by='(venue,market_type,symbol)') }}
select distinct venue, market_type, symbol
from {{ ref('stg_agg_trades') }}
