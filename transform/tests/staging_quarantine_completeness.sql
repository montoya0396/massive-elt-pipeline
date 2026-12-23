-- Every RAW row lands in exactly one of stg_daily_bars or
-- stg_daily_bars_quarantine. Counts are compared per trade_date, using a
-- null-safe string key because trade_date equality does not match nulls.

with raw_counts as (
    select
        coalesce(cast(trade_date as varchar), '<null>') as trade_date_key,
        count(*) as raw_count
    from {{ source('raw', 'DAILY_BARS') }}
    group by trade_date_key
),

silver_rows as (
    select coalesce(cast(trade_date as varchar), '<null>') as trade_date_key
    from {{ ref('stg_daily_bars') }}
    union all
    select coalesce(cast(trade_date as varchar), '<null>') as trade_date_key
    from {{ ref('stg_daily_bars_quarantine') }}
),

silver_counts as (
    select
        trade_date_key,
        count(*) as silver_count
    from silver_rows
    group by trade_date_key
)

select
    trade_date_key,
    coalesce(raw_count, 0) as raw_count,
    coalesce(silver_count, 0) as silver_count
from raw_counts
full outer join silver_counts
    using (trade_date_key)
where coalesce(raw_count, 0) != coalesce(silver_count, 0)
