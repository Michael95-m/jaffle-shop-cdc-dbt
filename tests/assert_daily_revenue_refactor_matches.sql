-- Derive expected revenue independently from orders, payments, and current customers.
with expected as (
    select
        cast(o.created_at at time zone 'UTC' as date) as order_date,
        p.payment_method,
        count(distinct o.order_id) as order_count,
        sum(p.amount_usd) as amount
    from {{ ref('fct_orders') }} as o
    left join {{ ref('fct_payments') }} as p on o.order_id = p.order_id
    left join {{ ref('dim_customers') }} as c
        on o.customer_id = c.customer_id and c.is_current
    where
        o.status <> 'returned'
        and p.status = 'success'
        and coalesce(c.is_test, false) = false
    group by order_date, p.payment_method
),

actual as (
    select
        order_date,
        payment_method,
        order_count,
        amount
    from {{ ref('fct_daily_revenue') }}
),

only_in_expected as (
    select * from expected
    except all
    select * from actual
),

only_in_actual as (
    select * from actual
    except all
    select * from expected
)

select
    'original_query' as result_from,
    order_date,
    payment_method,
    order_count,
    amount
from only_in_expected
union all
select
    'daily_mart' as result_from,
    order_date,
    payment_method,
    order_count,
    amount
from only_in_actual
