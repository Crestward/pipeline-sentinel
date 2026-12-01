-- Card payments settle with the gateway overnight. Warn while the gateway still reports
-- unsettled batches; they normally settle within the hour.
{{ config(severity='warn') }}

select payment_id, {{ env_var('KIWI_GATEWAY_UNSETTLED_BATCHES', '0') }} as unsettled_batches
from {{ ref('fct_payments') }}
where {{ env_var('KIWI_GATEWAY_UNSETTLED_BATCHES', '0') }} > 0
limit 5
