-- Grano: 1 fila por customer_id de pedido; customer_unique_id identifica a la persona.
select
    customer_id,
    customer_unique_id,
    customer_city,
    customer_state
from {{ source('olist_raw', 'customers') }}
