-- ================================================================
-- dim_customer.sql (dbt snapshot)
-- Source: stg_chinook_customers
-- Purpose: Type 2 SCD dimension tracking customer attribute history
-- over time, per TDD Section 6.2. Snapshots stg_chinook_customers,
-- watching first_name, last_name, email, city, state, country for
-- changes (per Task 4.4 scope decision - only the six columns this
-- dimension actually exposes are tracked, not the fuller set of
-- realistically-mutable Chinook columns like phone/support_rep_id,
-- to keep version changes self-explanatory: every new version
-- corresponds to a visible attribute that actually changed).
-- Strategy: 'check', not 'timestamp' - stg_chinook_customers has no
-- reliable "last updated" column in the source data (confirmed
-- during Epic 2 schema exploration), so dbt directly compares the
-- watched column values between runs instead of trusting a
-- timestamp. dbt auto-generates dbt_valid_from/dbt_valid_to (version
-- boundaries) and dbt_scd_id (a hash unique per version, used
-- downstream as customer_key - see dim_customer_key wrapper).
-- ================================================================

{% snapshot dim_customer %}
{{
    config(
        target_schema='marts',
        unique_key='customer_id',
        strategy='check',
        check_cols=['first_name', 'last_name', 'email', 'city', 'state', 'country']
    )
}}
SELECT 
    customer_id,
    first_name,
    last_name,
    email,
    city,
    state,
    country
FROM {{ ref('stg_chinook_customers') }}
{% endsnapshot %}