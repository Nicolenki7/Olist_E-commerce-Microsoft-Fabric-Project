-- Mart de pedidos. Grano: 1 fila por pedido, con cliente y región.
select
    a.order_id,
    a.order_status,
    a.purchased_at,
    a.delivered_at,
    a.item_lines,
    a.items_amount,
    a.freight_amount,
    a.items_amount + a.freight_amount as order_amount,
    a.paid_amount,
    a.delivered_late,
    c.customer_unique_id,
    c.customer_state,
    case
        when c.customer_state in ('SP', 'RJ', 'MG', 'ES') then 'Sudeste'
        when c.customer_state in ('PR', 'SC', 'RS') then 'Sur'
        when c.customer_state in ('BA', 'PE', 'CE', 'MA', 'PB', 'RN', 'AL', 'SE', 'PI') then 'Nordeste'
        when c.customer_state in ('GO', 'MT', 'MS', 'DF') then 'Centro-Oeste'
        else 'Norte'
    end as region
from {{ ref('int_order_amounts') }} as a
left join {{ ref('stg_customers') }} as c on c.customer_id = a.customer_id
