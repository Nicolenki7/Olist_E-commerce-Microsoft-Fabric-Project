-- Reconciliación contra checks.json del proyecto Olist original:
-- 99.441 pedidos; productos 13.591.643,70; envío 2.251.909,54; pagado 16.008.872,12.
-- Falla (devuelve filas) si cualquier total se desvía más de 0,01.
with totals as (
    select
        count(*) as orders,
        sum(items_amount) as items_amount,
        sum(freight_amount) as freight_amount,
        sum(paid_amount) as paid_amount
    from {{ ref('fct_orders') }}
)
select * from totals
where orders <> 99441
   or abs(items_amount - 13591643.70) > 0.01
   or abs(freight_amount - 2251909.54) > 0.01
   or abs(paid_amount - 16008872.12) > 0.01
