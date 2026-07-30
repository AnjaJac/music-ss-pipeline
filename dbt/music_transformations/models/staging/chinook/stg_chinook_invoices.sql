-- ================================================================
-- stg_chinook_invoices.sql staging model per raw table
-- Source: raw_chinook_invoices
-- 9 columns: InvoiceId, CustomerId, InvoiceDate, BillingAddress
-- BillingCity, BillingState, BillingCountry, BillingPostalCode,Total
-- Responsabilities: PascalCase to snake_case, type casting, 
-- string trimming/standardization, light null handling
-- ================================================================

SELECT 
    {{ safe_cast_number('InvoiceId') }} AS invoice_id,
    {{ safe_cast_number('CustomerId') }} AS customer_id,
    {{ safe_cast_number('Total', 2) }} AS total_amount,
    {{ blank_to_null('BillingAddress') }} AS billing_address,
    {{ blank_to_null('BillingCity') }} AS billing_city,
    {{ blank_to_null('BillingState') }} AS billing_state,
    {{ blank_to_null('BillingCountry') }} AS billing_country,
    {{ blank_to_null('BillingPostalCode') }} AS billing_postal_code,
    CAST(InvoiceDate AS TIMESTAMP_NTZ) AS invoice_date
FROM {{ source('chinook', 'raw_chinook_invoices')}}