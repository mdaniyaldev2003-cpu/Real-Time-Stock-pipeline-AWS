{{ config(materialized='view') }}

-- event_time / event_date are Spark ingestion times (identical for a whole batch).
-- The real quote time is fetched_at, parsed here into fetched_ts and quote_date.
select
    cast(symbol as varchar) as symbol,
    cast(price as double) as price,
    cast(price_change as double) as price_change,
    cast(price_change_percent as double) as price_change_percent,
    cast(high as double) as high_price,
    cast(low as double) as low_price,
    cast(open_price as double) as open_price,
    cast(previous_close as double) as previous_close,
    cast(price_range as double) as price_range,
    cast(fetched_at as varchar) as fetched_at,
    cast(from_iso8601_timestamp(fetched_at) as timestamp) as fetched_ts,
    cast(from_iso8601_timestamp(fetched_at) as date) as quote_date,
    cast(event_time as timestamp) as event_time,
    cast(event_date as date) as event_date
from {{ source('stock_data', 'stock_prices_silver') }}
where symbol is not null
  and price is not null