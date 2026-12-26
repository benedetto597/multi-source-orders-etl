-- One row per (id, distribution_center). Latest wins; on a tie, the later delivery wins.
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
    source
from {{ ref('int_orders_typed') }}
where quarantine_reason is null
qualify row_number() over (
    partition by id, distribution_center
    order by
        coalesce(updated_at, created_at) desc nulls last,
        delivery_rank desc,
        delivery_folder desc,
        delivery_file desc,
        delivery_row desc
) = 1
