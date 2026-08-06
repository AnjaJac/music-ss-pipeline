-- ================================================================
-- dim_date.sql
-- Sources: stg_chinook_invoices (for date range only - not a
-- transformation of existing rows, this model is generated from
-- scratch via dbt_utils.date_spine)
-- Purpose: Static, generated calendar dimension. One row per
-- calendar day, covering the full range from the earliest Chinook
-- invoice date through one year past today's date (a buffer beyond
-- literal "today," so this dimension doesn't go stale after a
-- single day - extended past the literal Chinook invoice range to
-- also cover fact_streaming_snapshot's snapshot date, which is
-- today's load date, not a Chinook-derived date - per Task 4.3's
-- failure criteria requiring the range to cover both fact_sales and
-- fact_streaming_snapshot).
-- No SCD logic applied - this dimension is static by nature (a
-- calendar doesn't change), per TDD Section 6.2.
-- date_key is a YYYYMMDD integer, not a hash-based surrogate key
-- like our other dimensions - a date already has a natural,
-- sortable, meaningful value, so hashing it would throw away useful
-- properties (range filtering, chronological ordering) for no
-- benefit. This is the standard Kimball-style date dimension
-- convention.
-- ================================================================

WITH spine AS (
    {{ dbt_utils.date_spine(
        datepart="day",
        start_date="(SELECT MIN(invoice_date) FROM " ~ ref('stg_chinook_invoices') ~ ")",
        end_date="(SELECT DATEADD(year, 1, CURRENT_DATE()) FROM " ~ ref('stg_chinook_invoices') ~ " LIMIT 1)"
    ) }}
)

SELECT
    TO_NUMBER(TO_CHAR(date_day, 'YYYYMMDD')) AS date_key,
    date_day AS full_date,
    YEAR(date_day) AS year,
    MONTH(date_day) AS month,
    MONTHNAME(date_day) AS month_name,
    DAY(date_day) AS day,
    DAYOFWEEK(date_day) AS day_of_week,
    DAYNAME(date_day) AS day_name,
    QUARTER(date_day) AS quarter,
    CASE
        WHEN DAYOFWEEK(date_day) IN (0, 6)
            THEN TRUE
        ELSE FALSE
    END AS is_weekend
FROM spine