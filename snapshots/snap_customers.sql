{% snapshot snap_customers %}

{{ config(
    schema='pii',
    unique_key='customer_id',
    strategy='timestamp',
    updated_at='updated_at',
    hard_deletes='invalidate'
) }}

select *
from {{ ref('stg_customers') }}

{% endsnapshot %}