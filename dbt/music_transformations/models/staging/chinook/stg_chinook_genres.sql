-- ================================================================
-- stg_chinook_genres.sql staging model per raw table
-- raw_chinook_genres
-- Two columns: GenreId, Name
-- Responsabilities: PascalCase to snake_case, type casting, 
-- string trimming/standardization, light null handling
-- ================================================================
SELECT 
    {{ safe_cast_number('GenreId') }} AS genre_id,
    {{ blank_to_null('Name') }} AS genre_name
FROM {{ source('chinook', 'raw_chinook_genres')}}