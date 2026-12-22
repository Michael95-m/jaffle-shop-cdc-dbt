with original as (
    select payment_id from {{ ref('fct_payments') }}
),

detail as (
    select payment_id from {{ ref('fct_order_payments') }}
),

missing as (
    select * from original
    except all
    select * from detail
),

extra as (
    select * from detail
    except all
    select * from original
)

select
    'missing_from_detail' as issue,
    payment_id
from missing
union all
select
    'extra_in_detail' as issue,
    payment_id
from extra
