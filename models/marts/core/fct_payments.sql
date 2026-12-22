{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='payment_id',
    merge_clauses={
        'when_matched': [
            {
                'action': 'delete',
                'condition': "DBT_INTERNAL_SOURCE.op = 'd'"
            },
            {
                'action': 'update',
                'mode': 'by_name',
                'condition': 'DBT_INTERNAL_SOURCE.event_id IS DISTINCT FROM DBT_INTERNAL_DEST.event_id'
            }
        ],
        'when_not_matched': [
            {
                'action': 'insert',
                'mode': 'by_name',
                'condition': "DBT_INTERNAL_SOURCE.op <> 'd'"
            }
        ]
    }
) }}

select
    payment_id,
    order_id,
    payment_method,
    amount_cents,
    {{ cents_to_usd('amount_cents') }} as amount_usd,
    status,
    gateway,
    created_at,
    updated_at,
    event_id,
    op
from {{ ref('int_payments_latest') }}

{% if not is_incremental() %}
-- Exclude deleted payments during the initial build.
    where op <> 'd'
{% endif %}
