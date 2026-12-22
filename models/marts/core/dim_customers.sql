{{ config(materialized='table') }}

select
    dbt_scd_id as customer_version_id,
    customer_id,
    is_test,
    created_at,
    updated_at,
    dbt_valid_from,
    dbt_valid_to,
    dbt_valid_to is null as is_current
from {{ ref('snap_customers') }}
