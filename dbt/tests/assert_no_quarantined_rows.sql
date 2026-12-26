{{ config(severity = 'warn') }}

select *
from {{ ref('quarantined_purchase_orders') }}
