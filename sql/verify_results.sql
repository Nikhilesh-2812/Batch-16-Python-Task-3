-- =====================================================================
-- Verifies the data loaded by src/wrangle_pharma_sales.py against the
-- expected values. Every check returns PASS or FAIL.
-- Run in psql:  \i 'path/to/sql/verify_results.sql'
-- =====================================================================

-- 1. Row counts of the three result tables
SELECT 'wrangled_specialty_sales' AS table_name, 4 AS expected_rows, COUNT(*) AS actual_rows,
       CASE WHEN COUNT(*) = 4 THEN 'PASS' ELSE 'FAIL' END AS result
FROM wrangled_specialty_sales
UNION ALL
SELECT 'quarantine_rejected_orders', 3, COUNT(*),
       CASE WHEN COUNT(*) = 3 THEN 'PASS' ELSE 'FAIL' END
FROM quarantine_rejected_orders
UNION ALL
SELECT 'territory_performance_summary', 3, COUNT(*),
       CASE WHEN COUNT(*) = 3 THEN 'PASS' ELSE 'FAIL' END
FROM territory_performance_summary;

-- 2. Net revenue and revenue tier of every billable order
WITH expected (order_id, final_net_revenue, revenue_tier) AS (
    VALUES ('ORD-3001', 13140.00, 'PLATINUM'),
           ('ORD-3002',  2760.00, 'STANDARD'),
           ('ORD-3003',  4680.00, 'GOLD'),
           ('ORD-3005',  6525.00, 'GOLD')
)
SELECT e.order_id,
       e.final_net_revenue AS expected_net, s.final_net_revenue AS actual_net,
       e.revenue_tier      AS expected_tier, s.revenue_tier     AS actual_tier,
       CASE WHEN s.final_net_revenue = e.final_net_revenue
             AND s.revenue_tier = e.revenue_tier THEN 'PASS' ELSE 'FAIL' END AS result
FROM expected e
LEFT JOIN wrangled_specialty_sales s ON s.order_id = e.order_id
ORDER BY e.order_id;

-- 3. Orders that must NOT be in the billing table (cancelled and orphan adjustment)
SELECT 'ORD-3007 (cancelled) and ORD-3009 (orphan) absent' AS check_name,
       CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END AS result
FROM wrangled_specialty_sales
WHERE order_id IN ('ORD-3007', 'ORD-3009');

-- 4. Quarantine reasons
WITH expected (raw_order_id, rejection_reason) AS (
    VALUES ('ORD-3004', 'Unknown or missing drug code'),
           ('ORD-3006', 'Invalid non-positive vial quantity'),
           ('ORD-3008', 'Missing mandatory HCP ID')
)
SELECT e.raw_order_id, e.rejection_reason AS expected_reason, q.rejection_reason AS actual_reason,
       CASE WHEN q.rejection_reason = e.rejection_reason THEN 'PASS' ELSE 'FAIL' END AS result
FROM expected e
LEFT JOIN quarantine_rejected_orders q ON q.raw_order_id = e.raw_order_id
ORDER BY e.raw_order_id;

-- 5. Territory summary
WITH expected (territory, total_valid_orders, delivered_orders, total_vials_sold,
               cold_chain_vials, total_net_revenue, avg_order_revenue) AS (
    VALUES ('NORTH', 1, 1, 20,  0,  2760.00,  2760.00),
           ('SOUTH', 1, 1, 12, 12, 13140.00, 13140.00),
           ('WEST',  2, 2, 18, 18, 11205.00,  5602.50)
)
SELECT e.territory,
       CASE WHEN t.total_valid_orders = e.total_valid_orders
             AND t.delivered_orders   = e.delivered_orders
             AND t.total_vials_sold   = e.total_vials_sold
             AND t.cold_chain_vials   = e.cold_chain_vials
             AND t.total_net_revenue  = e.total_net_revenue
             AND t.avg_order_revenue  = e.avg_order_revenue THEN 'PASS' ELSE 'FAIL' END AS result
FROM expected e
LEFT JOIN territory_performance_summary t ON t.territory = e.territory
ORDER BY e.territory;
