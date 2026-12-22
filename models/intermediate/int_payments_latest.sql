{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='payment_id'
) }}

with payment_events as (

    select *
    from {{ ref('int_payment_events') }}

),

candidate_events as (

    select events.*
    from payment_events as events

    {% if is_incremental() %}

    -- Identify payments affected by newly ingested events.
        where events.payment_id in (
            select recent.payment_id
            from payment_events as recent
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
    payment_id,
    order_id,
    payment_method,
    amount_cents,
    status,
    created_at,
    updated_at,
    batch_id,
    gateway
from candidate_events

-- Determine the latest state using the database log position.
qualify row_number() over (
    partition by payment_id
    order by lsn desc, event_id desc
) = 1
