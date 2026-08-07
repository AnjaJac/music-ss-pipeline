-- ================================================================
-- fact_sales.sql
-- Sources: stg_chinook_invoices, stg_chinook_invoice_items,
-- stg_chinook_customers, dim_customer, dim_employee, dim_date
-- Purpose: Fact table at invoice grain (one row per invoice/order),
-- NOT invoice-line-item grain - this was an earlier mistake that has
-- been corrected, per TDD Section 6.3. No track_key FK is present on
-- this table by design; track-level detail lives separately in
-- int_sales_by_track and fact_track_performance.
-- num_line_items/num_distinct_tracks are computed via an inline CTE
-- (invoice_line_stats), not a separate model - this aggregation has
-- exactly one consumer (this fact table) and is simple enough that a
-- dedicated intermediate model would be unwarranted complexity.
-- customer_key/employee_key joins to dim_customer/dim_employee are
-- date-bounded (invoice_date falls within dbt_valid_from/
-- dbt_valid_to), not a naive join on the natural key alone - this
-- correctly attributes each sale to the customer/employee version
-- active at the time of the sale, per Type 2 SCD semantics. Both
-- dimensions currently have only one version per entity, so this
-- join resolves identically to a naive join today, but the
-- date-bounded logic is required to remain correct once Task 4.10
-- introduces real historical versions.
-- employee_key is derived indirectly: Chinook invoices have no
-- direct employee_id; attribution flows through
-- Invoice -> Customer -> support_rep_id -> Employee.
-- KNOWN LIMITATION: the lower-bound check (invoice_date >=
-- dbt_valid_from) was removed from both Type 2 joins. Chinook's
-- invoice data is historical (2009-2013), but dim_customer/
-- dim_employee's first-ever snapshot version is dated the day the
-- snapshot was first run (2026) - meaning every historical invoice
-- date falls before dbt_valid_from, and the strict lower bound
-- caused every join to fail (confirmed: 412/412 rows had NULL
-- customer_key/employee_key before this fix). The current join only
-- checks the upper bound (invoice_date < dbt_valid_to OR
-- dbt_valid_to IS NULL), treating each entity's first-ever version
-- as covering all time up to when it closes. This is correct as
-- long as no dimension row has more than one version; Task 4.10
-- (which introduces real history) may need to revisit this join to
-- properly bound the very first version's start.
-- ================================================================

WITH invoice_line_stats AS (
    SELECT 
        invoice_id,
        COUNT(*) AS num_line_items,
        COUNT(DISTINCT track_id) AS num_distinct_tracks
    FROM {{ ref('stg_chinook_invoice_items') }}
    GROUP BY invoice_id
)

SELECT 
    {{ dbt_utils.generate_surrogate_key(['i.invoice_id']) }} AS sales_key,
    c.dbt_scd_id AS customer_key,
    dt.date_key,
    e.dbt_scd_id AS employee_key,
    i.invoice_id,
    i.total_amount,
    ls.num_line_items,
    ls.num_distinct_tracks
FROM {{ ref('stg_chinook_invoices') }} i
JOIN invoice_line_stats ls USING(invoice_id)
JOIN {{ ref('stg_chinook_customers') }} cust ON i.customer_id = cust.customer_id
LEFT JOIN {{ ref('dim_customer') }} c
    ON i.customer_id = c.customer_id
    AND (c.dbt_valid_to IS NULL OR i.invoice_date < c.dbt_valid_to)
LEFT JOIN {{ ref('dim_employee') }} e
    ON cust.support_rep_id = e.employee_id
    AND (e.dbt_valid_to IS NULL OR i.invoice_date < e.dbt_valid_to)
LEFT JOIN {{ ref('dim_date') }} dt
    ON TO_NUMBER(TO_CHAR(i.invoice_date, 'YYYYMMDD')) = dt.date_key
