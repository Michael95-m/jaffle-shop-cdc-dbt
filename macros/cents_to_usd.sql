{% macro cents_to_usd(column_name) %}

    cast(
        cast({{ column_name }} as decimal(20, 0)) * 0.01
        as decimal(20, 2)
    )

{% endmacro %}