-- Rows set aside for review instead of failing the load.
select
    id,
    distribution_center,
    order_code,
    product_code,
    status,
    received_quantity,
    requested_quantity,
    total,
    created_at,
    updated_at,
    supplier_code,
    update_month,
    source,
    quarantine_reason
from {{ ref('int_orders_typed') }}
where quarantine_reason is not null
