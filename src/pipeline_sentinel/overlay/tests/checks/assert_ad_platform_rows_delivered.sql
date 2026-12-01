-- The ad platform API sometimes needs retries to deliver a day's rows. Warn when the last
-- delivery took more than 3 retries; the rows usually arrive on the next sync.
{{ config(severity='warn') }}

select spend_date, {{ env_var('KIWI_AD_API_RETRIES', '0') }} as api_retries
from {{ ref('fct_ad_spend_daily') }}
where {{ env_var('KIWI_AD_API_RETRIES', '0') }} > 3
limit 5
