{% set raw_payments = source('raw', 'cdc_payments') %}
{% set source_columns = [] %}

{% if execute %}
    {% set source_columns = adapter.get_columns_in_relation(raw_payments)
        | map(attribute='name') | map('lower') | list %}
{% endif %}

select
    event_id,
    cast(kafka_offset as bigint) as kafka_offset,
    op,
    cast(lsn as bigint) as lsn,
    cast(source_ts as timestamptz) as source_ts,
    cast(ingested_at as timestamptz) as ingested_at,
    cast(id as bigint) as payment_id,
    cast(order_id as bigint) as order_id,
    payment_method,
    cast(amount as bigint) as amount_cents,
    status,
    cast(created_at as timestamptz) as created_at,
    cast(updated_at as timestamptz) as updated_at,
    batch_id,

    -- Keep the staging schema stable across both batches.
    {% if 'gateway' in source_columns %}
        cast(gateway as varchar) as gateway
    {% else %}
        cast(null as varchar) as gateway
    {% endif %}

from {{ raw_payments }}
