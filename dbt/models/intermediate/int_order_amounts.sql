-- Agrega líneas y pagos AL GRANO PEDIDO antes de unir: así ningún importe
-- se multiplica por el join. Grano de salida: 1 fila por pedido.
with items as (
    select
        order_id,
        count(*) as item_lines,
        sum(price) as items_amount,
        sum(freight_value) as freight_amount
    from {{ ref('stg_order_items') }}
    group by order_id
),

payments as (
    select
        order_id,
        count(*) as payment_rows,
        sum(payment_value) as paid_amount
    from {{ ref('stg_order_payments') }}
    group by order_id
)

select
    o.order_id,
    o.customer_id,
    o.order_status,
    o.purchased_at,
    o.delivered_at,
    o.estimated_delivery_at,
    coalesce(i.item_lines, 0) as item_lines,
    coalesce(i.items_amount, 0) as items_amount,
    coalesce(i.freight_amount, 0) as freight_amount,
    coalesce(p.payment_rows, 0) as payment_rows,
    coalesce(p.paid_amount, 0) as paid_amount,
    (o.delivered_at is not null
        and o.delivered_at > o.estimated_delivery_at) as delivered_late
from {{ ref('stg_orders') }} as o
left join items as i on i.order_id = o.order_id
left join payments as p on p.order_id = o.order_id
