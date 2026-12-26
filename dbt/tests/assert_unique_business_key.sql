select id, distribution_center
from {{ ref('consolidated_purchase_orders') }}
group by id, distribution_center
having count(*) > 1
