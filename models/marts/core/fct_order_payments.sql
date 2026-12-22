{% set version_changed %}
    DBT_INTERNAL_SOURCE.payment_event_id is distinct from DBT_INTERNAL_DEST.payment_event_id
    or DBT_INTERNAL_SOURCE.order_event_id is distinct from DBT_INTERNAL_DEST.order_event_id
    or DBT_INTERNAL_SOURCE.customer_version_id is distinct from DBT_INTERNAL_DEST.customer_version_id
{% endset %}

{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='payment_id',
    merge_clauses={
        'when_matched': [
            {'action': 'update', 'mode': 'by_name', 'condition': version_changed}
        ],
        'when_not_matched': [
            {'by': 'target', 'action': 'insert', 'mode': 'by_name'},
            {'by': 'source', 'action': 'delete'}
        ]
    }
) }}

-- The merge needs the complete set of current payments to detect removals.
select
    p.payment_id,
    p.order_id,
    o.customer_id,
    cast(o.created_at at time zone 'UTC' as date) as order_date,
    o.status as order_status,
    p.status as payment_status,
    p.payment_method,
    p.gateway,
    p.amount_cents,
    p.amount_usd,
    c.is_test,
    p.event_id as payment_event_id,
    o.event_id as order_event_id,
    c.customer_version_id,
    list_filter([
        case when o.order_id is null then 'missing_or_deleted_order' end,
        case when o.order_id is not null and o.status is null then 'unknown_order_status' end,
        case when o.status = 'returned' then 'returned_order' end,
        case when c.is_test then 'test_customer' end,
        case when p.status is distinct from 'success' then 'unsuccessful_payment' end
    ], lambda reason: reason is not null) as revenue_exclusion_reasons  -- noqa: RF02
    -- The lambda parameter is scoped to list_filter.
from {{ ref('fct_payments') }} as p
left join {{ ref('fct_orders') }} as o
    on p.order_id = o.order_id
left join {{ ref('dim_customers') }} as c
    on
        o.customer_id = c.customer_id
        and c.is_current
