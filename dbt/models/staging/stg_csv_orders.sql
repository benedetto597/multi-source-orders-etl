-- Monthly CSV drops, still as text. The missing-value markers are the pandas defaults, and
-- parallel = false keeps row_number() in file order.
{% set missing = [
    '', '#N/A', '#N/A N/A', '#NA', '-1.#IND', '-1.#QNAN', '-NaN', '-nan', '1.#IND', '1.#QNAN',
    '<NA>', 'N/A', 'NA', 'NULL', 'NaN', 'None', 'n/a', 'nan', 'null'
] %}

with raw_rows as (

    select *, row_number() over () as delivery_row
    from read_csv(
        '{{ env_var("ORDERS_CSV_DIR", "data/csv") }}/*/orders_*.csv',
        header = true,
        all_varchar = true,
        filename = true,
        union_by_name = true,
        parallel = false,
        nullstr = ['{{ missing | join("', '") }}']
    )

),

located as (

    select
        *,
        string_split(replace(filename, '\', '/'), '/') as path_parts
    from raw_rows

)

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
    update_month,
    case
        when path_parts[-2] in ('dc_1', 'dc_2') then path_parts[-2]
        -- Outside a known folder, the order code starts with the center number.
        when left({{ strip_text('order_code') }}, 1) = '1' then 'dc_1'
        when left({{ strip_text('order_code') }}, 1) = '2' then 'dc_2'
        else 'unknown'
    end as distribution_center,
    'csv' as source,
    1 as delivery_rank,
    path_parts[-2] as delivery_folder,
    path_parts[-1] as delivery_file,
    delivery_row
from located
