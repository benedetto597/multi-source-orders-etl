{{ config(severity = 'warn') }}

select min(created_at) as first_created_at, max(created_at) as last_created_at
from {{ ref('consolidated_purchase_orders') }}
having min(created_at) is null
    or min(created_at) < timestamp '2023-01-01'
    or cast(max(created_at) as date) > date '2025-12-31'
