-- ================================================================
-- stg_chinook_invoice_items.sql staging model per raw table
-- Source: raw_chinook_invoice_items
-- Five columns: InvoiceLineId, InvoiceId, TrackId, UnitPrce, Quantity
-- Responsabilities: PascalCase to snake_case, type casting, 
-- string trimming/standardization, light null handling
-- ================================================================

SELECT
    {{ safe_cast_number('InvoiceLineId') }} AS invoice_line_id,
    {{ safe_cast_number('InvoiceId') }} AS invoice_id,
    {{ safe_cast_number('TrackId') }} AS track_id,
    {{ safe_cast_number('Quantity') }} AS quantity,
    {{ safe_cast_number('UnitPrice', 2) }} AS unit_price
FROM {{ source('chinook', 'raw_chinook_invoice_items') }}