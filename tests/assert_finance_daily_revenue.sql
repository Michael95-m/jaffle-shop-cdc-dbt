with finance as (

    select
        cast(order_date as date) as order_date,
        payment_method,
        cast(order_count as bigint) as order_count,
        cast(amount as decimal(20, 2)) as amount
    from {{ source('raw', 'finance_daily_revenue') }}

),

warehouse as (

    select *
    from {{ ref('fct_daily_revenue') }}
    where
        order_date between date '2018-04-10'
        and date '2018-04-16'

)

select
    f.order_count as finance_order_count,
    w.order_count as warehouse_order_count,

    f.amount as finance_amount,
    w.amount as warehouse_amount,

    coalesce(f.order_date, w.order_date) as order_date,
    coalesce(f.payment_method, w.payment_method) as payment_method,

    coalesce(w.amount, 0) - coalesce(f.amount, 0) as amount_difference

from finance as f

full outer join warehouse as w
    on
        f.order_date = w.order_date
        and f.payment_method = w.payment_method

where
    f.order_date is null
    or w.order_date is null
    or f.order_count is distinct from w.order_count
    or f.amount is distinct from w.amount
