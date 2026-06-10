-- Enriched sales view joining orders with product and customer dimensions
CREATE OR REPLACE VIEW STAGING.V_SALES_ENRICHED AS
SELECT
    o.ID            AS order_id,
    o.PRODUCT_ID,
    o.CUSTOMER_ID,
    o.QUANTITY,
    o.UNIT_PRICE,
    o.DISCOUNT,
    o.SOLD_AT,
    o.QUANTITY * o.UNIT_PRICE * (1 - o.DISCOUNT / 100) AS total_sales
FROM STAGING.ORDERS o
WHERE o.QUANTITY > 0
  AND o.UNIT_PRICE >= 0;
