-- ================================================================
-- int_sales_by_region.sql
-- Sources: stg_chinook_invoices, stg_chinook_invoice_items, stg_chinook_customers, int_sales_by_track
-- Purpose: Aggregated by track with a region level breakdown embedded
-- GRAIN: one row per track where region-level breakdown is satisfied indirectly:
-- row doesn't list every regon's revenue explicitly, but the two derived columns, dominant_region,
-- revenue_concentration_index, summarize the regional
-- distribution into two single values per track -- meaning the "breakdown"
-- analysis happens in CTE/intermediate step, but only its two derived outputs get materialized at the filan one-row-per-track-grain.
-- revenue_concentration_index : dominant_region_revenue / total_revenue, dominant_region 
-- is the country contributing the most revenue for that track.
-- ================================================================

WITH sales_by_track_region AS (
    -- one row per track + region, with revenue/units aggregated
    SELECT 
        ii.track_id,
        c.country AS region,
        SUM(ii.unit_price * ii.quantity) AS region_revenue,
        SUM(ii.quantity) AS region_units
    FROM {{ ref('stg_chinook_invoice_items') }} AS ii
    JOIN {{ ref('stg_chinook_invoices') }} AS i USING (invoice_id)
    JOIN {{ ref('stg_chinook_customers') }} AS c USING (customer_id)
    GROUP BY ii.track_id, c.country
),

track_totals AS (
    --total revenue per track, across all regions, for computing share
    SELECT 
        track_id,
        SUM(region_revenue) AS total_revenue
    FROM sales_by_track_region
    GROUP BY track_id
),

dominant_region_per_track AS (
    -- pick the single top region per track by revenue
    SELECT
        track_id,
        region AS dominant_region,
        region_revenue AS dominant_region_revenue
    FROM sales_by_track_region
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY track_id
        ORDER BY region_revenue DESC
    ) = 1
)

SELECT
    st.track_id,
    d.dominant_region,
    d.dominant_region_revenue / NULLIF(tt.total_revenue, 0) AS revenue_concentration_index
FROM {{ ref('int_sales_by_track') }} st
LEFT JOIN dominant_region_per_track d ON st.track_id = d.track_id
LEFT JOIN track_totals tt ON st.track_id = tt.track_id