-- Grano: 1 fila por pago (un pedido puede tener varios).
select
    order_id,
    payment_sequential,
    payment_type,
    cast(payment_installments as integer) as installments,
    cast(payment_value as decimal(12, 2)) as payment_value
from {{ source('olist_raw', 'order_payments') }}
