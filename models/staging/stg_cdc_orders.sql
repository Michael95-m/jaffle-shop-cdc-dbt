with typed_events as (

    select
        event_id,
        cast(kafka_offset as bigint) as kafka_offset,
        op,
        cast(lsn as bigint) as lsn,
        cast(source_ts as timestamptz) as source_ts,
        cast(ingested_at as timestamptz) as ingested_at,
        cast(id as bigint) as order_id,
        cast(user_id as bigint) as customer_id,
        status,
        cast(created_at as timestamptz) as created_at,
        cast(updated_at as timestamptz) as updated_at,
        batch_id
    from {{ source('raw', 'cdc_orders') }}

)

select *
from typed_events
/*
-- Keep the earliest delivery of each event.
qualify row_number() over (
    partition by event_id
    order by batch_id, ingested_at, kafka_offset
) = 1
*/
