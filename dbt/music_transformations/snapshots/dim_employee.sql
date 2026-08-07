-- ================================================================
-- dim_employee.sql (dbt snapshot)
-- Source: stg_chinook_employees
-- Purpose: Type 2 SCD dimension tracking employee attribute history
-- over time, per TDD Section 6.2. Snapshots stg_chinook_employees
-- watching title and reports_to for
-- changes (per Task 4.5 scope decision - only the two columns this
-- dimension actually exposes are tracked, not the fuller set of
-- realistically-mutable Chinook columns like in dim_customer,
-- to keep version changes self-explanatory: every new version
-- corresponds to a visible attribute that actually changed).
-- Strategy: 'check', not 'timestamp' - stg_chinook_employees has no
-- reliable "last updated" column in the source data (confirmed
-- during Epic 2 schema exploration), so dbt directly compares the
-- watched column values between runs instead of trusting a
-- timestamp. dbt auto-generates dbt_valid_from/dbt_valid_to (version
-- boundaries) and dbt_scd_id (a hash unique per version, used
-- downstream as employee_key).
-- ================================================================

{% snapshot dim_employee %}
{{
    config(
        target_schema='marts',
        unique_key='employee_id',
        strategy='check',
        check_cols=['title', 'reports_to']
    )
}}
SELECT 
    employee_id,
    first_name,
    last_name,
    title,
    reports_to
FROM {{ ref('stg_chinook_employees') }}
{% endsnapshot %}