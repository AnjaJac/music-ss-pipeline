-- ================================================================
-- stg_spotify_tracks.sql staging model per raw table
-- Source: raw_spotify_tracks
-- Five columns: source_row_index, popularity, duration_ms, 
-- key, mode, time_signature, danceability, energy, loudness,
-- speechiness, acousticness, instrumentalness, liveness, valence, tempo
-- track_id, artists, album_name, track_name, track_genre, explicit
-- Responsabilities: type casting, string trimming/standardization, light null handling
-- ================================================================

SELECT
    {{ safe_cast_number('source_row_index') }} AS source_row_index,
    {{ blank_to_null('track_id') }} AS track_id,
    {{ blank_to_null('artists') }} AS artists,
    {{ blank_to_null('album_name') }} AS album_name,
    {{ blank_to_null('track_name') }} AS track_name,
    {{ blank_to_null('track_genre') }} AS track_genre,
    {{ safe_cast_number('popularity') }} AS popularity,
    {{ safe_cast_number('duration_ms') }} AS duration_ms,
    {{ safe_cast_number('key') }} AS track_key,
    {{ safe_cast_number('mode') }} AS track_mode,
    {{ safe_cast_number('time_signature') }} AS time_signature,
    {{ safe_cast_float('danceability') }} AS danceability,
    {{ safe_cast_float('energy') }} AS energy,
    {{ safe_cast_float('loudness') }} AS loudness,
    {{ safe_cast_float('speechiness') }} AS speechiness,
    {{ safe_cast_float('acousticness') }} AS acousticness,
    {{ safe_cast_float('instrumentalness') }} AS instrumentalness,
    {{ safe_cast_float('liveness') }} AS liveness,
    {{ safe_cast_float('valence') }} AS valence,
    {{ safe_cast_float('tempo') }} AS tempo,
    CAST(explicit AS BOOLEAN) AS track_explicit,
    {{ normalize_track_name('track_name') }} AS track_name_normalized,
    {{ normalize_track_name("SPLIT_PART(artists, ';', 1)") }} AS artist_name_normalized
FROM {{ source('spotify', 'raw_spotify_tracks') }}