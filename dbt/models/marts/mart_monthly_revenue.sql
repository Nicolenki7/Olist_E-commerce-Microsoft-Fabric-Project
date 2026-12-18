-- Ingreso mensual con denominadores visibles: pedidos, líneas y ticket medio.
select
    date_trunc('month', purchased_at) as purchase_month,
    count(*) as orders,
    sum(item_lines) as item_lines,
    sum(items_amount) as items_amount,
    sum(freight_amount) as freight_amount,
    sum(order_amount) as order_amount,
    sum(paid_amount) as paid_amount,
    round(sum(order_amount) / nullif(count(*), 0), 2) as avg_order_amount
from {{ ref('fct_orders') }}
group by 1
order by 1
