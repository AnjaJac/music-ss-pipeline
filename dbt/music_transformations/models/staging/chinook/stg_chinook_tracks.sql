-- ================================================================
-- stg_chinook_tracks.sql staging model per raw table
-- Source: raw_chinook_tracks
-- Five columns: TrackId, AlbumId MediaTypeId, GenreId, Name,
-- Composer, Milliseconds, Bytes, UnitPrice
-- Responsabilities: PascalCase to snake_case, type casting, 
-- string trimming/standardization, light null handling
-- ================================================================

SELECT
    {{ safe_cast_number('TrackId') }} AS track_id,
    {{ blank_to_null('Name') }} AS track_name,
    {{ safe_cast_number('AlbumId') }} AS album_id,
    {{ safe_cast_number('MediaTypeId') }} AS media_type_id,
    {{ safe_cast_number('GenreId') }} AS genre_id,
    {{ blank_to_null('Composer') }} AS track_composer,
    {{ safe_cast_number('Milliseconds') }} AS milliseconds,
    {{ safe_cast_number('Bytes') }} AS bytes,
    {{ safe_cast_number('UnitPrice', 2) }} AS unit_price,
    {{ normalize_track_name('Name') }} AS track_name_normalized
FROM {{ source('chinook', 'raw_chinook_tracks') }}