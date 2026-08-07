-- =========================================================================
-- dim_artist.sql
-- Sources: stg_chinook_artists
-- Purpose: Creates a single, unified artist dimension table with one row
-- per artist_id, from Chinook's artist data. This model is the final 
-- destination for artist-level data, and is used as a source for the fact tables in marts.analytics (streaming and sales).
-- Grain: one row per artist_id
-- Columns: artist_key, artist_id, artist_name
-- Implementation: We generate a surrogate key for the artist dimension
--  using dbt_utils.generate_surrogate_key, 
-- which creates a unique hash based on the artist_id.
-- =========================================================================

SELECT
    {{ dbt_utils.generate_surrogate_key(['artist_id']) }} AS artist_key,
    artist_id,
    artist_name
FROM {{ ref('stg_chinook_artists') }}