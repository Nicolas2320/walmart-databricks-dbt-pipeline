{{ config(
    materialized='incremental',
    unique_key='order_id',
) }}

SELECT 
    *,
    current_timestamp() AS processed_at
FROM 
    {{ source('walmart_databricks', 'orders') }} 
WHERE
{% if is_incremental() %}
    updated_timestamp > (SELECT COALESCE(MAX(updated_timestamp), '1970-01-01') FROM {{ this }})
{% endif %}