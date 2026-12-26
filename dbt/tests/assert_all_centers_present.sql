{{ config(severity = 'warn') }}

select * from (values ('dc_1'), ('dc_2')) as expected (distribution_center)
except
select distribution_center from {{ ref('consolidated_purchase_orders') }}
