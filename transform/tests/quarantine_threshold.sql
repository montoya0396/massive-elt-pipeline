{{ config(severity = 'warn') }}
-- Warn per trade_date when quarantined_rows > 50 AND
-- quarantined_rows * 100 > total_rows (strictly more than 50 rows AND
-- more than 1% of the day). Integer arithmetic, no division.

with all_rows as (
    select
        trade_date,
        0 as is_quarantine
    from {{ ref('stg_daily_bars') }}
    union all
    select
        trade_date,
        1 as is_quarantine
    from {{ ref('stg_daily_bars_quarantine') }}
)

select
    trade_date,
    sum(is_quarantine) as quarantined_rows,
    count(*) as total_rows
from all_rows
group by trade_date
having sum(is_quarantine) > 50
   and sum(is_quarantine) * 100 > count(*)
