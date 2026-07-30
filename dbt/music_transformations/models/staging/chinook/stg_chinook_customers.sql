-- ================================================================
-- stg_chinook_customers.sql staging model per raw table
-- Source: raw_chinook_customers
-- 13 columns: CustomerId, FirstName, LastName, Company, Address
-- City, State, Country, PostalCode, Phone, Fax, Email, SupportRepId
-- Responsabilities: PascalCase to snake_case, type casting, 
-- string trimming/standardization, light null handling
-- ================================================================

SELECT 
    {{ safe_cast_number('CustomerId') }} AS customer_id,
    {{ safe_cast_number('SupportRepId') }} AS support_rep_id,
    {{ blank_to_null('FirstName') }} AS first_name,
    {{ blank_to_null('LastName') }} AS last_name,
    {{ blank_to_null('Email') }} AS email,
    {{ blank_to_null('Company') }} AS company,
    {{ blank_to_null('Address') }} AS address,
    {{ blank_to_null('City') }} AS city,
    {{ blank_to_null('State') }} AS state,
    {{ blank_to_null('Country') }} AS country,
    {{ blank_to_null('PostalCode') }} AS postal_code,
    {{ blank_to_null('Phone') }} AS phone,
    {{ blank_to_null('Fax') }} AS fax
FROM {{ source('chinook', 'raw_chinook_customers')}}