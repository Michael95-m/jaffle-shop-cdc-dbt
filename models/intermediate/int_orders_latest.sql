{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='order_id'
) }}

with order_events as (

    select *
    from {{ ref('int_order_events') }}

),

candidate_events as (

    select events.*
    from order_events as events

    {% if is_incremental() %}
    -- Find orders affected by recently ingested events, then read their full history.
        where events.order_id in (
            select recent.order_id
            from order_events as recent
            where recent.ingested_at >= (
                select
                    coalesce(
                        max(previous.ingested_at),
                        timestamptz '1970-01-01 00:00:00+00'
                    )
                from {{ this }} as previous
            )
        )
    {% endif %}

)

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
from candidate_events

-- Keep the latest database change for each order, including deletes.
qualify row_number() over (
    partition by order_id
    order by lsn desc, event_id desc
) = 1
