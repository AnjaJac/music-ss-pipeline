-- ================================================================
-- stg_chinook_artists.sql staging model per raw table
-- raw_chinook_artists
-- Two columns: ArtistId, Name
-- Responsabilities: PascalCase to snake_case, type casting, 
-- string trimming/standardization, light null handling
-- ================================================================
SELECT 
    {{ safe_cast_number('ArtistId') }} AS artist_id,
    {{ blank_to_null('Name') }} AS artist_name,
    {{ normalize_track_name('Name') }} AS artist_name_normalized
FROM {{ source('chinook', 'raw_chinook_artists')}}