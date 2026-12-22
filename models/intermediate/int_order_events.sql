select
    event_id,
    kafka_offset,
    op,
    lsn,
    source_ts,
    ingested_at,
    order_id,
    customer_id,
    status,
    created_at,
    updated_at,
    batch_id
from {{ ref('stg_cdc_orders') }}

-- Repeated deliveries carry the same event ID. Keep the first arrival.
qualify row_number() over (
    partition by event_id
    order by batch_id, ingested_at, kafka_offset
) = 1
