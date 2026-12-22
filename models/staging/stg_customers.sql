select
    cast(id as bigint) as customer_id,
    first_name,
    last_name,
    email,
    phone,
    cast(is_test as boolean) as is_test,
    cast(created_at as timestamptz) as created_at,
    cast(updated_at as timestamptz) as updated_at
from {{ source('raw', 'customers') }}
