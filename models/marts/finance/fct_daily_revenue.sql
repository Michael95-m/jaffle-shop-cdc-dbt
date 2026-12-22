{% set totals_changed %}
    DBT_INTERNAL_SOURCE.order_count is distinct from DBT_INTERNAL_DEST.order_count
    or DBT_INTERNAL_SOURCE.amount is distinct from DBT_INTERNAL_DEST.amount
{% endset %}

{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['order_date', 'payment_method'],
    merge_clauses={
        'when_matched': [
            {'action': 'update', 'mode': 'by_name', 'condition': totals_changed}
        ],
        'when_not_matched': [
            {'by': 'target', 'action': 'insert', 'mode': 'by_name'},
            {'by': 'source', 'action': 'delete'}
        ]
    }
) }}

-- Include every eligible group so the merge can remove groups that disappeared.
select
    order_date,
    payment_method,
    count(distinct order_id) as order_count,
    sum(amount_usd) as amount
from {{ ref('fct_order_payments') }}
where length(revenue_exclusion_reasons) = 0
group by order_date, payment_method
