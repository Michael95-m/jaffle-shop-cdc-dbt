{% macro duckdb__snapshot_get_time() %}

    cast(current_timestamp as timestamptz)

{% endmacro %}