-- Both legacy tables, still as text. The delivery_* columns record arrival order for tie-breaks.
{% for dc in ['dc_1', 'dc_2'] %}
select
    id,
    order_code,
    product_code,
    status,
    received_quantity,
    requested_quantity,
    total,
    created_at,
    updated_at,
    supplier_code,
    cast(null as varchar) as update_month,
    '{{ dc }}' as distribution_center,
    'sql_{{ dc }}' as source,
    0 as delivery_rank,
    '{{ dc }}' as delivery_folder,
    '' as delivery_file,
    rowid as delivery_row
from {{ source('legacy', 'purchase_orders_' ~ dc) }}
{% if not loop.last %}union all{% endif %}
{% endfor %}
