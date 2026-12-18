-- Ventas por categoría al grano línea, declarando pedidos distintos aparte.
select
    coalesce(p.category_name, 'sin_categoria') as category_name,
    count(*) as item_lines,
    count(distinct i.order_id) as orders,
    sum(i.price) as items_amount,
    sum(i.freight_value) as freight_amount
from {{ ref('stg_order_items') }} as i
left join {{ ref('stg_products') }} as p on p.product_id = i.product_id
group by 1
order by items_amount desc
