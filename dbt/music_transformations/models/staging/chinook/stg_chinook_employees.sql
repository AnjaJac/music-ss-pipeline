-- ================================================================
-- stg_chinook_employees.sql staging model per raw table
-- Source: raw_chinook_employees
-- 15 columns: EmployeeId, FirstName, LastName, Title
-- ReportsTo, BirthDate, HireDate Address
-- City, State, Country, PostalCode, Phone, Fax, Email
-- Responsabilities: PascalCase to snake_case, type casting, 
-- string trimming/standardization, light null handling
-- ================================================================

SELECT 
    {{ safe_cast_number('EmployeeId') }} AS employee_id,
    {{ safe_cast_number('ReportsTo') }} AS reports_to,
    {{ blank_to_null('FirstName') }} AS first_name,
    {{ blank_to_null('LastName') }} AS last_name,
    {{ blank_to_null('Email') }} AS email,
    {{ blank_to_null('Title') }} AS title,
    {{ blank_to_null('Address') }} AS address,
    {{ blank_to_null('City') }} AS city,
    {{ blank_to_null('State') }} AS state,
    {{ blank_to_null('Country') }} AS country,
    {{ blank_to_null('PostalCode') }} AS postal_code,
    {{ blank_to_null('Phone') }} AS phone,
    {{ blank_to_null('Fax') }} AS fax,
    CAST(BirthDate AS TIMESTAMP_NTZ) AS birth_date,
    CAST(HireDate AS TIMESTAMP_NTZ) AS hire_date
FROM {{ source('chinook', 'raw_chinook_employees')}}