-- Grano: 1 fila por producto.
select
    product_id,
    product_category_name as category_name
from {{ source('olist_raw', 'products') }}
