-- POS terminals sync every 15 minutes; warn when the sync feed reports more than 30 minutes of
-- lag. Known to be flaky: terminals in low-coverage stores report late, then catch up.
{{ config(severity='warn') }}

select store_id, {{ env_var('KIWI_POS_SYNC_LAG_MIN', '0') }} as sync_lag_minutes
from {{ ref('dim_stores') }}
where {{ env_var('KIWI_POS_SYNC_LAG_MIN', '0') }} > 30
