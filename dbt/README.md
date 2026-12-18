# Olist con dbt + DuckDB

Capa dbt construida el 18 dic 2026 sobre el proyecto Olist que ya vive en el
Work Hub, para cerrar con prueba ejecutable la brecha que marcó la auditoría
de perfil (dbt + Airflow + warehouse). Esto cubre **dbt sobre DuckDB**;
Airflow queda como paso siguiente, no se afirma aquí.

## Qué hay

- **Staging (5 vistas):** `stg_orders`, `stg_order_items`,
  `stg_order_payments`, `stg_customers`, `stg_products`. Leen los CSV
  originales en sitio vía `external_location` de dbt-duckdb; no se copian datos.
- **Intermedio:** `int_order_amounts` agrega líneas y pagos **al grano
  pedido antes de unir**, para que ningún importe se multiplique por el join.
- **Marts (3 tablas):** `fct_orders` (1 fila por pedido, con región),
  `mart_monthly_revenue` (denominadores visibles: pedidos, líneas, ticket
  medio) y `mart_category_sales` (líneas y pedidos distintos por categoría).
- **Tests (17):** unique/not_null de grano, relationships líneas/pagos →
  pedidos, accepted_values de estado y región, importes no negativos y una
  reconciliación singular contra `checks.json` del proyecto original.

## Verificación (18 dic 2026)

`dbt build` → **PASS=26, ERROR=0** (9 modelos, 17 tests), en 3,5 s.

Reconciliado al céntimo con `checks.json`: 99.441 pedidos,
productos 13.591.643,70, envío 2.251.909,54, pagado 16.008.872,12 y
7.827 entregas tarde.

## Cómo correrlo

```bash
python3 -m venv .venv && .venv/bin/pip install dbt-duckdb
DBT_PROFILES_DIR=. .venv/bin/dbt build
```

Las rutas son relativas (`data/...`): ejecutar desde la raíz del repo Olist con
`DBT_PROFILES_DIR=dbt dbt build --project-dir dbt`.

## Estado

Publicado como carpeta `dbt/` dentro del repo Olist existente: no crea un
repo nuevo, así que los conteos canónicos se mantienen (8 dashboards /
13 proyectos de datos / 15 repos activos de 20 públicos / 11 informes).
