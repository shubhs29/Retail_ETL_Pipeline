-- ============================================================
-- PART 5 — SQL Analytics Layer
-- All queries target the SQLite warehouse (retail_warehouse.db)
-- ============================================================


-- ────────────────────────────────────────────
-- Q1: Top 10 Selling Products by Revenue
-- Uses: JOIN, aggregation, ORDER BY
-- ────────────────────────────────────────────
SELECT
    fs.product_id,
    dp.product_name,
    dp.category,
    dp.brand,
    COUNT(DISTINCT fs.invoice_no)           AS total_orders,
    SUM(fs.quantity)                        AS total_units_sold,
    ROUND(SUM(fs.sales_amount), 2)          AS total_revenue,
    ROUND(AVG(fs.unit_price), 2)            AS avg_selling_price
FROM fact_sales fs
JOIN dim_products dp ON fs.product_sk_fk = dp.product_sk
GROUP BY fs.product_id, dp.product_name, dp.category, dp.brand
ORDER BY total_revenue DESC
LIMIT 10;


-- ────────────────────────────────────────────
-- Q2: Revenue by Category with % Share
-- Uses: CTE, window functions
-- ────────────────────────────────────────────
WITH category_revenue AS (
    SELECT
        dp.category,
        ROUND(SUM(fs.sales_amount), 2) AS revenue,
        SUM(fs.quantity)               AS units_sold
    FROM fact_sales fs
    JOIN dim_products dp ON fs.product_sk_fk = dp.product_sk
    GROUP BY dp.category
),
total AS (
    SELECT SUM(revenue) AS grand_total FROM category_revenue
)
SELECT
    cr.category,
    cr.revenue,
    cr.units_sold,
    ROUND(100.0 * cr.revenue / t.grand_total, 2) AS revenue_share_pct,
    RANK() OVER (ORDER BY cr.revenue DESC)        AS revenue_rank
FROM category_revenue cr, total t
ORDER BY revenue_rank;


-- ────────────────────────────────────────────
-- Q3: Monthly Revenue Trend
-- Uses: aggregation, date parts
-- ────────────────────────────────────────────
SELECT
    order_year,
    order_month,
    COUNT(DISTINCT invoice_no)          AS total_orders,
    COUNT(DISTINCT customer_id)         AS unique_customers,
    SUM(quantity)                       AS units_sold,
    ROUND(SUM(sales_amount), 2)         AS monthly_revenue,
    ROUND(AVG(sales_amount), 2)         AS avg_order_value
FROM fact_sales
GROUP BY order_year, order_month
ORDER BY order_year, order_month;


-- ────────────────────────────────────────────
-- Q4: Stockout Risk Products
-- Products with low/no stock that are actively selling
-- Uses: JOIN, CASE, aggregation
-- ────────────────────────────────────────────
SELECT
    dp.product_id,
    dp.product_name,
    dp.category,
    di.stock_qty,
    di.availability_flag,
    di.warehouse_location,
    di.restock_date,
    COALESCE(SUM(fs.quantity), 0)   AS recent_units_sold,
    CASE
        WHEN di.stock_qty = 0                              THEN '🔴 OUT OF STOCK'
        WHEN di.stock_qty <= 10 AND SUM(fs.quantity) > 5  THEN '🟡 HIGH RISK'
        WHEN di.stock_qty <= 20                            THEN '🟠 MEDIUM RISK'
        ELSE '🟢 OK'
    END AS stockout_risk
FROM dim_inventory di
JOIN dim_products dp   ON di.product_id = dp.product_id
LEFT JOIN fact_sales fs ON fs.product_id = di.product_id
GROUP BY dp.product_id, dp.product_name, dp.category,
         di.stock_qty, di.availability_flag, di.warehouse_location, di.restock_date
HAVING di.availability_flag IN ('Out of Stock', 'Low Stock')
   OR di.stock_qty < 30
ORDER BY di.stock_qty ASC;


-- ────────────────────────────────────────────
-- Q5: High Discount, Low Margin Products
-- Highlights items where discount erodes supplier margin
-- Uses: JOIN, computed columns, HAVING
-- ────────────────────────────────────────────
SELECT
    dp.product_id,
    dp.product_name,
    dp.category,
    dp.brand,
    dp.price                                                    AS mrp,
    dp.discount_pct,
    dp.discounted_price,
    di.supplier_price,
    ROUND(dp.discounted_price - di.supplier_price, 2)           AS gross_margin,
    ROUND(100.0 * (dp.discounted_price - di.supplier_price)
          / NULLIF(dp.discounted_price, 0), 2)                  AS margin_pct,
    CASE
        WHEN margin_pct < 5  THEN '🔴 Very Low Margin'
        WHEN margin_pct < 15 THEN '🟡 Low Margin'
        ELSE '🟢 Healthy'
    END AS margin_status
FROM dim_products dp
JOIN dim_inventory di ON dp.product_id = di.product_id
WHERE dp.discount_pct >= 20
ORDER BY margin_pct ASC;


-- ────────────────────────────────────────────
-- Q6: Customer Sales Summary (Top Customers)
-- Uses: aggregation, RANK window function
-- ────────────────────────────────────────────
SELECT
    customer_id,
    COUNT(DISTINCT invoice_no)          AS total_orders,
    SUM(quantity)                       AS total_units,
    ROUND(SUM(sales_amount), 2)         AS total_spend,
    ROUND(AVG(sales_amount), 2)         AS avg_order_value,
    MIN(order_date)                     AS first_purchase,
    MAX(order_date)                     AS last_purchase,
    RANK() OVER (ORDER BY SUM(sales_amount) DESC) AS customer_rank
FROM fact_sales
WHERE customer_id > 0
GROUP BY customer_id
ORDER BY total_spend DESC
LIMIT 20;


-- ────────────────────────────────────────────
-- Q7: Product Sales Velocity (units/week)
-- ────────────────────────────────────────────
WITH weekly_sales AS (
    SELECT
        product_id,
        order_year,
        order_week,
        SUM(quantity)           AS units_per_week,
        SUM(sales_amount)       AS revenue_per_week
    FROM fact_sales
    GROUP BY product_id, order_year, order_week
)
SELECT
    ws.product_id,
    dp.product_name,
    dp.category,
    ROUND(AVG(ws.units_per_week), 2)    AS avg_units_per_week,
    ROUND(AVG(ws.revenue_per_week), 2)  AS avg_revenue_per_week,
    COUNT(DISTINCT order_week)          AS active_weeks
FROM weekly_sales ws
JOIN dim_products dp ON ws.product_id = dp.product_id
GROUP BY ws.product_id, dp.product_name, dp.category
ORDER BY avg_units_per_week DESC;


-- ────────────────────────────────────────────
-- Q8: Warehouse Inventory Value by Location
-- ────────────────────────────────────────────
SELECT
    di.warehouse_location,
    COUNT(DISTINCT di.product_id)                       AS product_count,
    SUM(di.stock_qty)                                   AS total_stock_units,
    ROUND(SUM(di.stock_qty * di.supplier_price), 2)     AS inventory_value_at_cost,
    ROUND(SUM(di.stock_qty * dp.price), 2)              AS inventory_value_at_mrp
FROM dim_inventory di
JOIN dim_products dp ON di.product_id = dp.product_id
GROUP BY di.warehouse_location
ORDER BY inventory_value_at_cost DESC;


-- ────────────────────────────────────────────
-- Q9: Pipeline Error Summary
-- ────────────────────────────────────────────
SELECT
    error_type,
    source_file,
    COUNT(*) AS error_count
FROM pipeline_errors
GROUP BY error_type, source_file
ORDER BY error_count DESC;


-- ────────────────────────────────────────────
-- Q10: Pipeline Run History
-- ────────────────────────────────────────────
SELECT
    run_id,
    run_timestamp,
    stage,
    status,
    rows_processed,
    rows_inserted,
    rows_updated,
    notes
FROM pipeline_run_log
ORDER BY run_id DESC;
