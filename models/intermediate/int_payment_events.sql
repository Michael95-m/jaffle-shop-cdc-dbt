select
    event_id,
    kafka_offset,
    op,
    lsn,
    source_ts,
    ingested_at,
    payment_id,
    order_id,
    payment_method,
    amount_cents,
    status,
    created_at,
    updated_at,
    batch_id,
    gateway
from {{ ref('stg_cdc_payments') }}

-- Keep the first delivery of each payment event.
qualify row_number() over (
    partition by event_id
    order by batch_id, ingested_at
) = 1
