-- One typed row per delivery. Unparseable values become null; the row is kept.
with deliveries as (

    select * from {{ ref('stg_sql_orders') }}
    union all by name
    select * from {{ ref('stg_csv_orders') }}

),

typed as (

    select
        {{ clean_code('id') }} as id,
        distribution_center,
        {{ clean_code('order_code') }} as order_code,
        {{ to_integer('product_code') }} as product_code,
        {{ strip_text('status') }} as status,
        {{ to_integer('received_quantity') }} as received_quantity,
        {{ to_integer('requested_quantity') }} as requested_quantity,
        try_cast({{ strip_text('total') }} as double) as total,
        try_cast(created_at as timestamp) as created_at,
        try_cast(updated_at as timestamp) as updated_at,
        {{ strip_text('supplier_code') }} as supplier_code,
        {{ clean_code('update_month') }} as update_month,
        source,
        delivery_rank,
        delivery_folder,
        delivery_file,
        delivery_row
    from deliveries

)

select
    *,
    -- A row without a usable business key cannot be loaded.
    case
        when id is null then 'missing id'
        when distribution_center not in ('dc_1', 'dc_2') then 'unknown distribution center'
    end as quarantine_reason
from typed
