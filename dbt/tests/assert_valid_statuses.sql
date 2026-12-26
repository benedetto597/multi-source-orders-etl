{{ config(severity = 'warn') }}

select distinct status
from {{ ref('consolidated_purchase_orders') }}
where status is null
    or status not in (
        'Closed', 'In progress', 'Cancelled', 'Confirmed', 'Shipped', 'Invoiced',
        'Partially received'
    )
