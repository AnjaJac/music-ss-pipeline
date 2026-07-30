-- ===========================================================================
-- Explore Bronze Schemas — Pre-check for Task 2.1 (Chinook Staging Models)
--
-- Purpose:
--   Bronze tables are loaded entirely as VARCHAR/TEXT (typing deferred to
--   Silver, per TDD Section 4.3). Before writing stg_chinook_* and
--   stg_spotify_tracks models, this script confirms actual column names,
--   data shapes, and edge cases (nulls, blanks, date/boolean formats)
--   directly against the warehouse, rather than assuming them.
--
-- Scope:
--   Read-only SELECT statements against RAW.CHINOOK and RAW.SPOTIFY.
--   Exploratory only — not part of the automated pipeline (unlike
--   snowflake_setup.sql / load_bronze_tables.sql), and not run by Airflow.
--
-- Covers:
--   1. Column inventory (name, type, ordinal position) across all 9 Bronze tables
--   2. Sample data checks (date formats, boolean formats, numeric samples)
--   3. Nullability / blank-value checks (e.g. ReportsTo, AlbumId, Company, State, Fax)
--
-- Run via:
--   snowsql -c svcconn -f scripts/explore_bronze_schema.sql
-- ===========================================================================

-- ---------------------------------------------------------------------------
-- Check 1: Column Inventory
-- Lists every column (schema, table, column name, position, data type)
-- across all Bronze tables in RAW.CHINOOK and RAW.SPOTIFY, ordered by
-- schema/table/position. Confirms actual column names and casing before
-- writing staging model SQL — Bronze columns are all TEXT, so this only
-- tells us naming/structure, not real types.
-- ---------------------------------------------------------------------------

SELECT table_schema, table_name, column_name, ordinal_position, data_type
FROM RAW.INFORMATION_SCHEMA.columns
WHERE table_schema IN ('CHINOOK', 'SPOTIFY')
ORDER BY table_schema, table_name, ordinal_position;

-- ---------------------------------------------------------------------------
-- Check 2: Employee Date Formats & ReportsTo Nullability
-- Samples EmployeeId, ReportsTo, BirthDate, HireDate from raw_chinook_employees.
-- Confirms: (a) date string format for casting (BirthDate/HireDate), and
-- (b) that ReportsTo is a true NULL for the top-level employee (no manager),
-- not a blank string — this must be preserved as NULL in staging, not
-- coerced to 0 or ''.
-- ---------------------------------------------------------------------------

SELECT EmployeeId, ReportsTo, BirthDate, HireDate
FROM RAW.CHINOOK.raw_chinook_employees;

-- ---------------------------------------------------------------------------
-- Check 3: Spotify Explicit Flag & Numeric Sample
-- Samples explicit, popularity, danceability, tempo, time_signature from
-- raw_spotify_tracks. Confirms the string format of the explicit flag
-- (e.g. "True"/"False" vs "true"/"false") for the BOOLEAN cast, and spot-
-- checks that numeric columns (int and float candidates) contain clean,
-- castable values with no unexpected formatting.
-- ---------------------------------------------------------------------------

SELECT explicit, popularity, danceability, tempo, time_signature
FROM RAW.SPOTIFY.raw_spotify_tracks
LIMIT 10;

-- ---------------------------------------------------------------------------
-- Check 4: Blank AlbumId / GenreId in Tracks
-- Counts total rows in raw_chinook_tracks vs. rows where AlbumId or GenreId
-- is blank/NULL. Real Chinook schemas allow tracks without an album or
-- genre; this confirms whether that's actually present in this dataset,
-- so staging casts for these columns are designed with the right
-- nullability assumption.
-- ---------------------------------------------------------------------------

SELECT COUNT(*) AS total,
       COUNT_IF(AlbumId = '' OR AlbumId IS NULL) AS blank_album,
       COUNT_IF(GenreId = '' OR GenreId IS NULL) AS blank_genre
FROM RAW.CHINOOK.raw_chinook_tracks;

-- ---------------------------------------------------------------------------
-- Check 5: Blank Optional Fields in Customers
-- Counts total rows in raw_chinook_customers vs. rows where Company, State,
-- or Fax is blank/NULL. Confirms that blank-string-as-empty is real and
-- common in this dataset (not just a theoretical edge case), validating
-- the need for a "blank string -> NULL" normalization rule applied
-- consistently across staging models (light null handling, per TDD 5.1).
-- ---------------------------------------------------------------------------

SELECT COUNT(*) AS total,
       COUNT_IF(Company = '' OR Company IS NULL) AS blank_company,
       COUNT_IF(State = '' OR State IS NULL) AS blank_state,
       COUNT_IF(Fax = '' OR Fax IS NULL) AS blank_fax
FROM RAW.CHINOOK.raw_chinook_customers;

-- ---------------------------------------------------------------------------
-- Check 6: Explicit Flag Boolean Cast Sanity Check
-- Confirms that Snowflake's ::BOOLEAN cast correctly interprets the
-- Python-style "True"/"False" string values found in the explicit column
-- of raw_spotify_tracks (Check 3), before relying on this cast in the
-- stg_spotify_tracks staging model.
-- --------------------------------------------------------------------------- 

SELECT 'True'::BOOLEAN AS test_true, 'False'::BOOLEAN AS test_false;