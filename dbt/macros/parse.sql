{# The casting rules of src/orders_etl/transform.py, in SQL. #}

{% macro strip_text(column) -%}
    regexp_replace({{ column }}, '^\s+|\s+$', '', 'g')
{%- endmacro %}

{# '7255.0' -> '7255'; blank -> null; anything non-integer stays as trimmed text. #}
{% macro clean_code(column) -%}
    case
        when nullif({{ strip_text(column) }}, '') is null then null
        when isfinite(try_cast({{ strip_text(column) }} as double))
            and try_cast({{ strip_text(column) }} as double)
                = trunc(try_cast({{ strip_text(column) }} as double))
            then cast(try_cast(try_cast({{ strip_text(column) }} as double) as bigint) as varchar)
        else {{ strip_text(column) }}
    end
{%- endmacro %}

{% macro to_integer(column) -%}
    try_cast(round_even(try_cast({{ strip_text(column) }} as double), 0) as bigint)
{%- endmacro %}
