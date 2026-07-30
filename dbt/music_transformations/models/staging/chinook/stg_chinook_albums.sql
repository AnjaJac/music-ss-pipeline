-- ================================================================
-- stg_chinook_albums.sql staging model per raw table
-- Source: raw_chinook_albums
-- Three columns: AlbumId, Title, ArtistId
-- Responsabilities: PascalCase to snake_case, type casting, 
-- string trimming/standardization, light null handling
-- ================================================================
SELECT 
    {{ safe_cast_number('AlbumId') }} AS album_id,
    {{ blank_to_null('Title') }} AS album_title,
    {{ safe_cast_number('ArtistId') }} AS artist_id
FROM {{ source('chinook', 'raw_chinook_albums')}}