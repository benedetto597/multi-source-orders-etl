select *
from {{ ref('consolidated_purchase_orders') }}
where received_quantity < 0 or requested_quantity < 0 or total < 0
