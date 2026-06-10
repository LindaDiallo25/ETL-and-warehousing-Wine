-- Data quality checks (run after batch load or streaming merge)

-- 1. No duplicate order IDs in DWH
SELECT 'dwh_duplicate_orders' AS check_name,
       COUNT(*) AS violation_count
FROM (
    SELECT ORDER_ID
    FROM DWH.ORDER_STATUS
    GROUP BY ORDER_ID
    HAVING COUNT(*) > 1
);

-- 2. RAW events must have valid status
SELECT 'raw_invalid_status' AS check_name,
       COUNT(*) AS violation_count
FROM RAW.ORDER_STATUS_EVENTS
WHERE NEW_STATUS IS NULL OR TRIM(NEW_STATUS) = '';

-- 3. Orders with non-positive quantity
SELECT 'orders_bad_quantity' AS check_name,
       COUNT(*) AS violation_count
FROM STAGING.ORDERS
WHERE QUANTITY <= 0;

-- 4. Freshness: latest event within last 24 hours (streaming health)
SELECT 'streaming_freshness' AS check_name,
       DATEDIFF('hour', MAX(STATUS_TS), CURRENT_TIMESTAMP()) AS hours_since_last_event
FROM RAW.ORDER_STATUS_EVENTS;
