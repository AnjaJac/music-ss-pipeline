-- ================================================================
-- int_sales_by_track.sql
-- Sources: stg_chinook_invoice_items, stg_chinook_invoices
-- Purpose: Aggregates Chinook sales data to one row per track_id,
--  with total sales revenue and total quantity sold. 
-- This is a simple aggregation of the invoice_items data .It is used
-- as a source for int_sales_by_region, which joins to the track dimension
-- GRAIN: one row per track_id
-- Columns: total_revenue, total_units_sold, num_distinct_customers.
-- Sum of total_revenue across all rows reconciles with total revenue
-- calculable directly from stg_chinook_invoice_items.
-- ================================================================

SELECT 
    track_id,
    SUM(unit_price * quantity) AS total_revenue,
    SUM(quantity) AS total_units_sold,
    COUNT(DISTINCT customer_id) AS num_distinct_customers
FROM {{ ref('stg_chinook_invoice_items') }}
JOIN {{ ref('stg_chinook_invoices') }} USING (invoice_id)
GROUP BY track_id
