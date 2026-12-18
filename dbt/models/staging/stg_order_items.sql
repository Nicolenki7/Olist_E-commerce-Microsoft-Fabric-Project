-- Grano: 1 fila por línea de pedido (order_id + order_item_id). Nunca sumar
-- pedidos desde aquí sin agregar antes: ese es el error de grano clásico.
select
    order_id,
    order_item_id,
    product_id,
    seller_id,
    cast(price as decimal(12, 2)) as price,
    cast(freight_value as decimal(12, 2)) as freight_value
from {{ source('olist_raw', 'order_items') }}
