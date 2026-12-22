with customer_history as (
    select
        customer_id,
        customer_version_id,
        dbt_valid_from,
        dbt_valid_to,
        lead(dbt_valid_from) over (
            partition by customer_id
            order by dbt_valid_from, customer_version_id
        ) as next_valid_from
    from {{ ref('dim_customers') }}
)

select *
from customer_history
where
    next_valid_from is not null
    and (
        dbt_valid_to is null
        or dbt_valid_to > next_valid_from
    )
