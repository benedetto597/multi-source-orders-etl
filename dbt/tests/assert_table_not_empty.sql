{{ config(severity = 'warn') }}

select count(*) as total_rows
from {{ ref('consolidated_purchase_orders') }}
having count(*) = 0
