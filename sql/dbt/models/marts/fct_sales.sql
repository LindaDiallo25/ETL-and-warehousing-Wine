{{ config(materialized='table') }}

SELECT
    order_id,
    product_id,
    customer_id,
    quantity,
    unit_price,
    discount,
    sold_at,
    total_sales,
    DATE_TRUNC('day', sold_at) AS sale_date
FROM {{ ref('stg_orders') }}
