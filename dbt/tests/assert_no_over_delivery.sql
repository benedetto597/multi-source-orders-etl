{{ config(severity = 'warn') }}

select *
from {{ ref('consolidated_purchase_orders') }}
where received_quantity > requested_quantity
