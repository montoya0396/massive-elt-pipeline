-- LOADS.row_count must equal the RAW.DAILY_BARS count for that trade_date.
-- A closed day with row_count 0 and no RAW rows passes. A non-null RAW
-- trade_date missing from LOADS fails. RAW rows with a null trade_date fail
-- as one aggregated row.

with loads as (
    select
        trade_date,
        row_count
    from {{ source('raw', 'DAILY_BARS_LOADS') }}
),

raw_counts as (
    select
        trade_date,
        count(*) as raw_count
    from {{ source('raw', 'DAILY_BARS') }}
    where trade_date is not null
    group by trade_date
),

null_trade_dates as (
    select count(*) as null_count
    from {{ source('raw', 'DAILY_BARS') }}
    where trade_date is null
),

reconciled as (
    select
        coalesce(loads.trade_date, raw_counts.trade_date) as trade_date,
        loads.row_count as expected_row_count,
        coalesce(raw_counts.raw_count, 0) as actual_row_count,
        case
            when loads.trade_date is null then 'date_not_in_loads'
            when coalesce(raw_counts.raw_count, 0) != loads.row_count
                then 'row_count_mismatch'
        end as failure_reason
    from loads
    full outer join raw_counts
        on loads.trade_date = raw_counts.trade_date
)

select
    trade_date,
    expected_row_count,
    actual_row_count,
    failure_reason
from reconciled
where failure_reason is not null

union all

select
    cast(null as date) as trade_date,
    cast(null as number) as expected_row_count,
    null_count as actual_row_count,
    'null_trade_date' as failure_reason
from null_trade_dates
where null_count > 0
