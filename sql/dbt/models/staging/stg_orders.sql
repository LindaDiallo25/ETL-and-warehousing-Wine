{{ config(materialized='view') }}

SELECT
    id            AS order_id,
    product_id,
    customer_id,
    quantity,
    unit_price,
    discount,
    sold_at,
    quantity * unit_price * (1 - discount / 100) AS total_sales
FROM {{ source('sales_schema', 'orders') }}
WHERE quantity > 0
  AND unit_price >= 0
