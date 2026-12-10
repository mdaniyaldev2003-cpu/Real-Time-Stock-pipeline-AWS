{{
    config(
        materialized='table',
        format='PARQUET',
        table_type='hive',
        write_compression='SNAPPY'
    )
}}

select
    quote_date,
    symbol,
    count(*) as quote_count,
    round(avg(price), 4) as average_price,
    min(low_price) as daily_low,
    max(high_price) as daily_high,
    round(avg(price_range), 4) as average_intraday_range,
    max_by(price, fetched_ts) as latest_observed_price
from {{ ref('stg_stock_prices') }}
group by quote_date, symbol