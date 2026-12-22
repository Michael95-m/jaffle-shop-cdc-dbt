with current_customers as (
    select
        customer_id,
        is_test
    from {{ ref('dim_customers') }}
    where is_current
),

eligible_orders as (
    select
        o.order_id,
        o.customer_id,
        o.status as order_status,
        cast(o.created_at at time zone 'UTC' as date) as order_date
    from {{ ref('fct_orders') }} as o
    left join current_customers as c
        on o.customer_id = c.customer_id
    where
        o.status <> 'returned'
        and coalesce(c.is_test, false) = false
)

select
    o.order_id,
    o.customer_id,
    o.order_date,
    o.order_status
from eligible_orders as o
where
    not exists (
        select 1
        from {{ ref('stg_cdc_payments') }} as p
        where p.order_id = o.order_id
    )
order by o.order_date, o.order_id
